use crate::store::Store;
use crate::BufError;
use crate::lsync::atomic::{AtomicUsize, Ordering};

pub struct RbSpsc<T: Store> {
    store: T,
    write_idx: AtomicUsize,
    read_idx: AtomicUsize,
}

impl<T: Store> RbSpsc<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        RbSpsc {
            store: s,
            write_idx: AtomicUsize::new(0),
            read_idx: AtomicUsize::new(0),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        RbSpsc {
            store: s,
            write_idx: AtomicUsize::new(0),
            read_idx: AtomicUsize::new(0),
        }
    }

    // todo! we need to store some kind os splitted/not splitted check, to not allow splitting again
    pub fn split<'a>(&'a self) -> (Producer<'a, T>, Consumer<'a, T>) {
        (Producer { rb: self }, Consumer { rb: self })
    }

    pub fn capacity(&self) -> usize {
        // actual capacity is N - 1, keeping one sentinel slot
        self.store.capacity() - 1
    }

    fn advance_write_index(&self, count: usize) {
        // we use store's capacity to calculate index
        let next = (self.write_index() + count) % self.store.capacity();
        self.write_idx.store(next, Ordering::Release);
    }

    fn advance_read_index(&self, count: usize) {
        // we use store's capacity to calculate index
        let next = (self.read_index() + count) % self.store.capacity();
        self.read_idx.store(next, Ordering::Release);
    }

    fn read_index(&self) -> usize {
        self.read_idx.load(Ordering::Acquire)
    }

    fn write_index(&self) -> usize {
        self.write_idx.load(Ordering::Acquire)
    }
}

impl<T: Store> Drop for RbSpsc<T> {
    fn drop(&mut self) {
        let mut idx = self.read_index();
        let write_idx = self.write_index();
        while idx != write_idx {
            unsafe { self.store.drop_slot(idx) };
            idx = (idx + 1) % self.store.capacity();
        }
    }
}

pub struct Producer<'a, T: Store> {
    rb: &'a RbSpsc<T>,
}

impl<'a, T: Store> Producer<'a, T> {
    pub fn put(&self, t: T::Item) -> Option<BufError> {
        let write_idx = self.rb.write_index();
        let read_idx = self.rb.read_index();
        if (write_idx + 1) % self.rb.store.capacity() == read_idx {
            return Some(BufError::BufferFull);
        }
        self.rb.store.write_slot(write_idx, t);
        self.rb.advance_write_index(1);
        None
    }

    /// writes max(iter.len(), free slots) to a buffer, returns number of written items
    /// update write index at once
    pub fn put_many(&self, iter: impl IntoIterator<Item = T::Item>) -> usize {
        let write_idx = self.rb.write_index();
        let read_idx = self.rb.read_index();
        let cap = self.rb.store.capacity();
        let free = (read_idx + cap - write_idx - 1) % cap;

        let mut count = 0;
        for val in iter.into_iter().take(free) {
            self.rb.store.write_slot((write_idx + count) % cap, val);
            count += 1;
        }
        if count > 0 {
            self.rb.advance_write_index(count);
        }
        count
    }
}

pub struct Consumer<'a, T: Store> {
    rb: &'a RbSpsc<T>,
}

impl<'a, T: Store> Consumer<'a, T> {
    pub fn get(&self) -> Result<T::Item, BufError> {
        let read_idx = self.rb.read_index();
        let write_idx = self.rb.write_index();
        if read_idx == write_idx {
            return Err(BufError::BufferEmpty);
        }
        let t = unsafe { self.rb.store.read_slot(read_idx) };
        self.rb.advance_read_index(1);
        Ok(t)
    }

    /// pass all the readable items from buffer to f
    /// update read index at once
    pub fn drain_with(&self, mut f: impl FnMut(T::Item)) -> usize {
        let read_idx = self.rb.read_index();
        let write_idx = self.rb.write_index();
        let cap = self.rb.store.capacity();
        let filled = (write_idx + cap - read_idx) % cap;

        for i in 0..filled {
            let t = unsafe { self.rb.store.read_slot((read_idx + i) % cap) };
            f(t);
        }
        if filled > 0 {
            self.rb.advance_read_index(filled);
        }
        filled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::StaticArrStore;

    #[test]
    #[cfg(not(loom))]
    fn spsc_arr_store() {
        let buf = RbSpsc::new(StaticArrStore::<i32, 3>::new()); // actual size + 1
        let (producer, consumer) = buf.split();

        assert_eq!(consumer.get(), Err(BufError::BufferEmpty));
        assert_eq!(producer.put(5), None);
        assert_eq!(producer.put(10), None);
        assert_eq!(producer.put(15), Some(BufError::BufferFull));
        assert_eq!(producer.put(20), Some(BufError::BufferFull));

        assert_eq!(consumer.get(), Ok(5));
        assert_eq!(consumer.get(), Ok(10));
        assert_eq!(consumer.get(), Err(BufError::BufferEmpty));
    }

    #[test]
    #[cfg(not(loom))]
    fn spsc_putmany_and_drain() {
        let buf = RbSpsc::new(StaticArrStore::<i32, 4>::new()); // actual size + 1
        let (producer, consumer) = buf.split();

        assert_eq!(producer.put_many(0..10), 3);

        let mut sum = 0;
        consumer.drain_with(|x| {
            sum += x;
        });
        assert_eq!(sum, 3);
    }

    #[test]
    #[cfg(loom)]
    fn spsc_loom_threaded() {
        use loom::sync::Arc;
        use loom::thread;

        loom::model(|| {
            let buf = Arc::new(RbSpsc::new(StaticArrStore::<i32, 3>::new())); // actual size + 1

            let producer_buf = buf.clone();
            let prod_hndl = thread::spawn(move || {

                // Previously mentioned; todo! we need to store some kind os splitted/not splitted check, to not allow splitting again
                // Buf it might cause a problem here
                let (producer, _) = producer_buf.split();
                assert_eq!(producer.put(1), None);
                assert_eq!(producer.put(2), None);
            });

            let consumer_buf = buf.clone();
            let cons_hndl = thread::spawn(move || {
                let (_, consumer) = consumer_buf.split();

                let mut n = 0;
                let mut sum = 0;
                while n < 2 {
                    if let Ok(item) = consumer.get() {
                        n += 1;
                        sum += item;
                    } else {
                        thread::yield_now();
                    }
                }
                assert_eq!(sum, 3);
            });

            prod_hndl.join().unwrap();
            cons_hndl.join().unwrap();
        });
    }

    #[test]
    #[cfg(loom)]
    fn spsc_loom_threaded_freed() {
        use loom::sync::Arc;
        use loom::thread;

        loom::model(|| {
            let buf = Arc::new(RbSpsc::new(StaticArrStore::<i32, 3>::new())); // actual size + 1

            // Fill both slots: write_idx=2, slots[0]=1, slots[1]=2
            {
                let (producer, _) = buf.split();
                assert_eq!(producer.put(1), None);
                assert_eq!(producer.put(2), None);
            }

            let producer_buf = buf.clone();
            let prod_hndl = thread::spawn(move || {
                let (producer, _) = producer_buf.split();
                while let Some(BufError::BufferFull) = producer.put(3) {
                    thread::yield_now();
                }
                while let Some(BufError::BufferFull) = producer.put(4) {
                    thread::yield_now();
                }
            });

            let consumer_buf = buf.clone();
            let cons_hndl = thread::spawn(move || {
                let (_, consumer) = consumer_buf.split();
                let mut n = 0;
                while n < 4 {
                    if consumer.get().is_ok() {
                        n += 1;
                    } else {
                        thread::yield_now();
                    }
                }
            });

            prod_hndl.join().unwrap();
            cons_hndl.join().unwrap();
        });
    }

    #[cfg(not(loom))]
    static STATIC_RB: RbSpsc<StaticArrStore<i32, 3>> =
        RbSpsc::new(StaticArrStore::<i32, 3>::new()); // actual size + 1

    #[test]
    #[cfg(not(loom))]
    fn spsc_static_rb() {
        let (producer, consumer) = STATIC_RB.split();

        assert_eq!(producer.put(5), None);
        assert_eq!(producer.put(10), None);
        assert_eq!(producer.put(15), Some(BufError::BufferFull));

        assert_eq!(consumer.get(), Ok(5));
        assert_eq!(consumer.get(), Ok(10));
        assert_eq!(consumer.get(), Err(BufError::BufferEmpty));
    }
}
