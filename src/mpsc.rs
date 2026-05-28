use crate::store::Store;
use crate::BufError;
use crate::lsync::atomic::{AtomicUsize, Ordering};
use crate::lsync::hint;
use crate::sbcore::SharedRbCoreSc;

pub struct RbMpsc<T: Store> {
    core: SharedRbCoreSc<T>,
    claiming_idx: AtomicUsize,
}

impl<T: Store> RbMpsc<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        RbMpsc {
            core: SharedRbCoreSc::<T>::new(s),
            claiming_idx: AtomicUsize::new(0),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        RbMpsc {
            core: SharedRbCoreSc::<T>::new(s),
            claiming_idx: AtomicUsize::new(0),
        }
    }

    fn commit_write(&self, expected: usize, new: usize) {
        while self.write_idx.compare_exchange_weak(expected, new, Ordering::AcqRel, Ordering::Acquire).is_err() {
            // spin look hint
            hint::spin_loop();
        }
    }

    pub fn put(&self, t: T::Item) -> Option<BufError> {
        let bound = self.bound();

        let mut claiming;
        loop {
            let red_idx = self.read_index();
            claiming = self.claiming_idx.load(Ordering::Relaxed);

            if (claiming + 1) % bound == red_idx {
                return Some(BufError::BufferFull);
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
        None
    }
}

impl<T: Store> core::ops::Deref for RbMpsc<T> {
    type Target = SharedRbCoreSc<T>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

#[cfg(test)]
#[cfg(loom)]
mod tests {
    use super::*;
    use crate::store::ArrStore;

    #[test]
    fn mpsc_loom_threaded() {
        use loom::sync::Arc;
        use loom::thread;

        let mut builder = loom::model::Builder::new();
        builder.max_permutations = Some(1000);
        builder.preemption_bound = Some(10);

        builder.check(|| {
            let buf = Arc::new(RbMpsc::new(ArrStore::<i32, 5>::new())); // actual size + 1

            let prod_buf = buf.clone() ;
            let p1_hndl = thread::spawn(move || {
                assert_eq!(prod_buf.put(1), None);
                assert_eq!(prod_buf.put(2), None);
            });


            let prod2_buf = buf.clone() ;
            let p2_hndl = thread::spawn(move || {
                assert_eq!(prod2_buf.put(3), None);
                assert_eq!(prod2_buf.put(4), None);
            });


            let mut n = 0;
            let mut sum = 0;
            while n < 4 {
                if let Ok(item) = buf.get() {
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

    #[test]
    fn mpsc_loom_threaded_freed() {
        use loom::sync::Arc;
        use loom::thread;

        let mut builder = loom::model::Builder::new();
        builder.max_permutations = Some(5000);
        builder.preemption_bound = Some(50);

        builder.check(|| {
            let buf = Arc::new(RbMpsc::new(ArrStore::<i32, 3>::new())); // actual size + 1

            buf.put(1);
            buf.put(2);

            let prod_buf = buf.clone() ;
            let p1_hndl = thread::spawn(move || {
                while let Some(BufError::BufferFull) = prod_buf.put(3) {
                    thread::yield_now();
                }
                while let Some(BufError::BufferFull) = prod_buf.put(4) {
                    thread::yield_now();
                }
            });


            let prod2_buf = buf.clone() ;
            let p2_hndl = thread::spawn(move || {
                while let Some(BufError::BufferFull) = prod2_buf.put(5) {
                    thread::yield_now();
                }
                while let Some(BufError::BufferFull) = prod2_buf.put(6) {
                    thread::yield_now();
                }
            });


            let mut n = 0;
            let mut sum = 0;
            while n < 6 {
                if let Ok(item) = buf.get() {
                    n += 1;
                    sum += item;
                } else {
                    thread::yield_now();
                }
            }
            assert_eq!(sum, 21);

            p1_hndl.join().unwrap();
            p2_hndl.join().unwrap();

        });
    }
}
