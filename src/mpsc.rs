use crate::store::Store;
use crate::BufError;
use crate::lsync::atomic::{AtomicUsize, Ordering};
use crate::sbcore::SharedRbCore;

pub struct RbMpsc<T: Store> {
    core: SharedRbCore<T>,
    write_serial_no: AtomicUsize,
}

impl<T: Store> RbMpsc<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        RbMpsc {
            core: SharedRbCore::<T>::new(s),
            write_serial_no: AtomicUsize::new(0),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        RbMpsc {
            core: SharedRbCore::<T>::new(s),
            write_serial_no: AtomicUsize::new(0),
        }
    }

    pub fn split<'a>(&'a self) -> (Producer<'a, T>, Consumer<'a, T>) {
        // todo! we need to store some kind os splitted/not splitted check, to not allow splitting again
        //self.write_serial_no.store(self.write_index(), Ordering::Release);
        (
            Producer {rb: self, serial_no: &self.write_serial_no},
            Consumer { rb: self }
        )
    }

    fn commit_write(&self, expected: usize, new: usize) {
        while self.write_idx.compare_exchange_weak(expected, new, Ordering::AcqRel, Ordering::Acquire).is_err() {
            // spin look hint
            #[cfg(loom)]
            loom::hint::spin_loop();
        }
    }

    fn advance_read_index(&self, count: usize) {
        // we use store's capacity to calculate index
        let next = (self.read_index_relaxed() + count) % self.bound();
        self.read_idx.store(next, Ordering::Release);
    }
}

impl<T: Store> core::ops::Deref for RbMpsc<T> {
    type Target = SharedRbCore<T>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct Producer<'a, T: Store> {
    rb: &'a RbMpsc<T>,

    serial_no: &'a AtomicUsize, // to cordinate multiple producers
}

impl<'a, T: Store> Producer<'a, T> {
    pub fn put(&self, t: T::Item) -> Option<BufError> {
        let bound = self.rb.bound();

        let mut claiming;
        loop {
            let red_idx = self.rb.read_index();
            claiming = self.serial_no.load(Ordering::Relaxed);

            if (claiming + 1) % bound == red_idx {
                return Some(BufError::BufferFull);
            }

            // i guess relaxed works but i am kinda confused..??
            if self.serial_no.compare_exchange_weak(claiming, claiming + 1, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
                break
            }
            #[cfg(loom)]
            loom::hint::spin_loop();
        }

        let slot_idx = claiming % bound;
        self.rb.write_slot(slot_idx, t);  // first write data

        // and then commit in order i.e. we only commit once we see our slot_idx on write_index
        // this now waits for until other producer who acquired the previous slots write and update index
        self.rb.commit_write(slot_idx, (slot_idx + 1) % bound);
        None
    }
}

pub struct Consumer<'a, T: Store> {
    rb: &'a RbMpsc<T>,
}

impl<'a, T: Store> Consumer<'a, T> {
    pub fn get(&self) -> Result<T::Item, BufError> {
        let read_idx = self.rb.read_index_relaxed();
        let write_idx = self.rb.write_index();
        if read_idx == write_idx {
            return Err(BufError::BufferEmpty);
        }
        let t = unsafe { self.rb.read_slot(read_idx) };
        self.rb.advance_read_index(1);
        Ok(t)
    }

    /// pass all the readable items from buffer to f
    /// update read index at once
    pub fn drain_with(&self, mut f: impl FnMut(T::Item)) -> usize {
        let read_idx = self.rb.read_index();
        let write_idx = self.rb.write_index();
        let bound = self.rb.bound();
        let filled = (write_idx + bound - read_idx) % bound;

        for i in 0..filled {
            let t = unsafe { self.rb.read_slot((read_idx + i) % bound) };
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
    #[cfg(loom)]
    fn mpsc_loom_threaded() {
        use loom::sync::Arc;
        use loom::thread;

        let mut builder = loom::model::Builder::new();
        builder.max_permutations = Some(1000);
        builder.preemption_bound = Some(10);

        builder.check(|| {
            let buf = Arc::new(RbMpsc::new(StaticArrStore::<i32, 5>::new())); // actual size + 1

            let (_, consumer) = buf.split();

            let prod_buf = buf.clone() ;
            let p1_hndl = thread::spawn(move || {
                let (p,_) = prod_buf.split();
                assert_eq!(p.put(1), None);
                assert_eq!(p.put(2), None);
            });


            let prod2_buf = buf.clone() ;
            let p2_hndl = thread::spawn(move || {
                let (p,_) = prod2_buf.split();
                assert_eq!(p.put(3), None);
                assert_eq!(p.put(4), None);
            });


            let mut n = 0;
            let mut sum = 0;
            while n < 4 {
                if let Ok(item) = consumer.get() {
                    n += 1;
                    sum += item;
                } else {
                    thread::yield_now();
                }
            }
            assert_eq!(sum, 10);

            p1_hndl.join().unwrap();
            p2_hndl.join().unwrap();

        });
    }
}
