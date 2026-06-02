
use crate::rb::RingBuffer;
use crate::store::Store;
use crate::BufError;
use crate::lsync::atomic::Ordering;
use crate::sbcore::SharedRbCoreSc;

pub struct RbSpsc<T: Store> {
    core: SharedRbCoreSc<T>
}

/// To use the buffer in two differnet threads (producer and consumer)
/// make a staic buffer or if alloc is available, wrap the buffer in Arc and clone the buffer for each thread
impl<T: Store> RbSpsc<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        RbSpsc {
            core: SharedRbCoreSc::<T>::new(s),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        RbSpsc {
            core: SharedRbCoreSc::<T>::new(s),
        }
    }

    #[inline]
    fn advance_write_index(&self, count: usize) {
        // we use store's capacity to calculate index
        let next = (self.write_index() + count) % self.bound();
        self.write_idx.store(next, Ordering::Release);
    }

    pub fn put(&self, t: T::Item) -> Result<(), BufError> {
        let write_idx = self.write_index_relaxed();
        let read_idx = self.read_index();
        if (write_idx + 1) % self.bound() == read_idx {
            return Err(BufError::BufferFull);
        }
        self.write_slot(write_idx, t);
        self.advance_write_index(1);
        Ok(())
    }

    /// writes max(iter.len(), free slots) to a buffer, returns number of written items
    /// update write index at once
    pub fn put_many(&self, iter: impl IntoIterator<Item = T::Item>) -> usize {
        let write_idx = self.write_index_relaxed();
        let read_idx = self.read_index();
        let bound = self.bound();
        let free = (read_idx + bound - write_idx - 1) % bound;

        let mut count = 0;
        for val in iter.into_iter().take(free) {
            self.write_slot((write_idx + count) % bound, val);
            count += 1;
        }
        if count > 0 {
            self.advance_write_index(count);
        }
        count
    }
}


impl<T: Store> core::ops::Deref for RbSpsc<T> {
    type Target = SharedRbCoreSc<T>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl<T: Store> RingBuffer<T> for RbSpsc<T> {
    #[inline]
    fn capacity(&self) -> usize {
        self.core.capacity()
    }

    fn get(&self) -> Result<T::Item, BufError> {
        self.core.get()
    }
    fn put(&self, item: T::Item) -> Result<(), BufError> {
        self.put(item)
    }
}


#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use super::*;
    use crate::store::ArrStore;
    use crate::blocking::BlockingRb;
    use crate::notify::SpinNotify;
    use std::thread;

    #[test]
    fn spsc_arr_store() {
        let buf = RbSpsc::new(ArrStore::<i32, 3>::new()); // actual size + 1

        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
        assert_eq!(buf.put(5), Ok(()));
        assert_eq!(buf.put(10), Ok(()));
        assert_eq!(buf.put(15), Err(BufError::BufferFull));
        assert_eq!(buf.put(20), Err(BufError::BufferFull));

        assert_eq!(buf.get(), Ok(5));
        assert_eq!(buf.get(), Ok(10));
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
    }

    #[test]
    fn spsc_putmany_and_drain() {
        let buf = RbSpsc::new(ArrStore::<i32, 4>::new()); // actual size + 1

        assert_eq!(buf.put_many(0..10), 3);

        let mut sum = 0;
        buf.drain_with(|x| {
            sum += x;
        });
        assert_eq!(sum, 3);
    }

    static STATIC_RB: RbSpsc<ArrStore<i32, 3>> =
        RbSpsc::new(ArrStore::<i32, 3>::new()); // actual size + 1

    #[test]
    #[cfg(not(loom))]
    fn spsc_static_rb() {

        assert_eq!(STATIC_RB.put(5), Ok(()));
        assert_eq!(STATIC_RB.put(10), Ok(()));
        assert_eq!(STATIC_RB.put(15), Err(BufError::BufferFull));

        assert_eq!(STATIC_RB.get(), Ok(5));
        assert_eq!(STATIC_RB.get(), Ok(10));
        assert_eq!(STATIC_RB.get(), Err(BufError::BufferEmpty));
    }

    static STATIC_BLOCKING_RB: BlockingRb::<ArrStore<i32,3>, RbSpsc<ArrStore<i32, 3>>, SpinNotify> =
        BlockingRb::
            new(RbSpsc::new(ArrStore::<i32, 3>::new()), SpinNotify::new(), SpinNotify::new()); // actual size + 1

    #[test]
    #[cfg(not(loom))]
    fn spsc_static_blocking_rb() {
        thread::scope(|s| {
            s.spawn(|| {
                assert_eq!(STATIC_BLOCKING_RB.get_blocking(), 5);
                assert_eq!(STATIC_BLOCKING_RB.get_blocking(), 10);
            });

            s.spawn(|| {
                assert_eq!(STATIC_BLOCKING_RB.put(5), Ok(()));
                assert_eq!(STATIC_BLOCKING_RB.put(10), Ok(()));
            });
        });
    }
}

#[cfg(loom)]
#[cfg(test)]
mod loom_tests {
    use super::*;
    use crate::store::ArrStore;
    use crate::blocking::BlockingRb;
    use crate::notify::SpinNotify;

    #[test]
    fn spsc_loom_threaded() {
        use loom::sync::Arc;
        use loom::thread;

        loom::model(|| {
            let buf = Arc::new(
                BlockingRb::
                    new(RbSpsc::new(ArrStore::<i32, 3>::new()), SpinNotify::new(), SpinNotify::new()) // actual size + 1
            );

            let producer_buf = buf.clone();
            let prod_hndl = thread::spawn(move || {

                // Previously mentioned; todo! we need to store some kind os splitted/not splitted check, to not allow splitting again
                // Buf it might cause a problem here
                assert_eq!(producer_buf.put(1), Ok(()));
                assert_eq!(producer_buf.put(2), Ok(()));
            });

            let consumer_buf = buf.clone();
            let cons_hndl = thread::spawn(move || {
                assert_eq!(consumer_buf.get_blocking(), 1);
                assert_eq!(consumer_buf.get_blocking(), 2);
            });

            prod_hndl.join().unwrap();
            cons_hndl.join().unwrap();
        });
    }

    #[test]
    fn spsc_loom_threaded_freed() {
        use loom::sync::Arc;
        use loom::thread;

        loom::model(|| {
            let buf = Arc::new(
                BlockingRb::
                    new(RbSpsc::new(ArrStore::<i32, 3>::new()), SpinNotify::new(), SpinNotify::new()) // actual size + 1
            );

            // Fill both slots: write_idx=2, slots[0]=1, slots[1]=2
            {
                assert_eq!(buf.put(1), Ok(()));
                assert_eq!(buf.put(2), Ok(()));
            }

            let producer_buf = buf.clone();
            let prod_hndl = thread::spawn(move || {
                producer_buf.put_blocking(3);
                producer_buf.put_blocking(4);
            });

            let consumer_buf = buf.clone();
            let cons_hndl = thread::spawn(move || {
                assert_eq!(consumer_buf.get_blocking(), 1);
                assert_eq!(consumer_buf.get_blocking(), 2);
                assert_eq!(consumer_buf.get_blocking(), 3);
                assert_eq!(consumer_buf.get_blocking(), 4);
            });

            prod_hndl.join().unwrap();
            cons_hndl.join().unwrap();
        });
    }
}
