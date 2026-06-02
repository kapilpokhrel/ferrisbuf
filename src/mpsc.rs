use crate::rb::RingBuffer;
use crate::store::Store;
use crate::BufError;
use crate::lsync::atomic::{AtomicUsize, Ordering};
use crate::lsync::hint;
use crate::sbcore::SharedRbCoreSc;
use crate::cache_padded::CachePadded;

pub struct RbMpsc<T: Store> {
    core: SharedRbCoreSc<T>,
    claiming_idx: CachePadded<AtomicUsize>,
}

/// To use the buffer in differnet threads (multiple producers and consumer)
/// make a staic buffer or if alloc is available, wrap the buffer in Arc and clone the buffer for each thread
impl<T: Store> RbMpsc<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        RbMpsc {
            core: SharedRbCoreSc::<T>::new(s),
            claiming_idx: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        RbMpsc {
            core: SharedRbCoreSc::<T>::new(s),
            claiming_idx: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    #[inline]
    fn commit_write(&self, expected: usize, new: usize) {
        while self.write_idx.compare_exchange_weak(expected, new, Ordering::AcqRel, Ordering::Acquire).is_err() {
            // spin look hint
            hint::spin_loop();
        }
    }

    pub fn put(&self, t: T::Item) -> Result<(), BufError> {
        let bound = self.bound();

        let mut claiming;
        loop {
            let red_idx = self.read_index();
            claiming = self.claiming_idx.load(Ordering::Relaxed);

            if (claiming + 1) % bound == red_idx {
                return Err(BufError::BufferFull);
            }

            // i guess relaxed works but i am kinda confused..??
            if self.claiming_idx.compare_exchange_weak(
                claiming,
                (claiming + 1) % bound,
                Ordering::Relaxed,
                Ordering::Relaxed
            ).is_ok() {
                break
            }
            hint::spin_loop();
        }

        let slot_idx = claiming;
        self.write_slot(slot_idx, t);  // first write data

        // and then commit in order i.e. we only commit once we see our slot_idx on write_index
        // this now waits for until other producer who acquired the previous slots write and update index
        self.commit_write(slot_idx, (slot_idx + 1) % bound);
        Ok(())
    }
}

impl<T: Store> core::ops::Deref for RbMpsc<T> {
    type Target = SharedRbCoreSc<T>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl<T: Store> RingBuffer<T> for RbMpsc<T> {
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
#[cfg(loom)]
mod loom_tests {
    use super::*;
    use crate::store::ArrStore;
    use crate::blocking::BlockingRb;
    use crate::notify::SpinNotify;

    #[test]
    fn mpsc_loom_threaded() {
        use loom::sync::Arc;
        use loom::thread;

        let mut builder = loom::model::Builder::new();
        builder.max_permutations = Some(1000);
        builder.preemption_bound = Some(10);

        builder.check(|| {
            let buf = Arc::new(
                BlockingRb::
                    new(RbMpsc::new(ArrStore::<i32, 5>::new()), SpinNotify::new(), SpinNotify::new()) // actual size + 1
            );

            let prod_buf = buf.clone() ;
            let p1_hndl = thread::spawn(move || {
                assert_eq!(prod_buf.put(1), Ok(()));
                assert_eq!(prod_buf.put(2), Ok(()));
            });


            let prod2_buf = buf.clone() ;
            let p2_hndl = thread::spawn(move || {
                assert_eq!(prod2_buf.put(3), Ok(()));
                assert_eq!(prod2_buf.put(4), Ok(()));
            });


            let mut n = 0;
            let mut sum = 0;
            while n < 4 {
                sum += buf.get_blocking();
                n += 1;
            }
            assert_eq!(sum, 10);

            p1_hndl.join().unwrap();
            p2_hndl.join().unwrap();

        });
    }

    #[test]
    fn mpsc_loom_threaded_freed() {
        use loom::sync::Arc;
        use loom::thread;

        let mut builder = loom::model::Builder::new();
        builder.max_permutations = Some(5000);
        builder.preemption_bound = Some(50);

        builder.check(|| {
            let buf = Arc::new(
                BlockingRb::
                    new(RbMpsc::new(ArrStore::<i32, 5>::new()), SpinNotify::new(), SpinNotify::new()) // actual size + 1
            );

            let _ = buf.put(1);
            let _ = buf.put(2);

            let prod_buf = buf.clone() ;
            let p1_hndl = thread::spawn(move || {
                prod_buf.put_blocking(3);
                prod_buf.put_blocking(4);
            });


            let prod2_buf = buf.clone() ;
            let p2_hndl = thread::spawn(move || {
                prod2_buf.put_blocking(5);
                prod2_buf.put_blocking(6);
            });


            let mut n = 0;
            let mut sum = 0;
            while n < 6 {
                sum += buf.get_blocking();
                n += 1;
            }
            assert_eq!(sum, 21);

            p1_hndl.join().unwrap();
            p2_hndl.join().unwrap();

        });
    }
}
