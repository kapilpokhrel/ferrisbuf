use crate::store::Store;
use crate::lsync::atomic::{AtomicUsize, Ordering};

pub struct SharedRbCore<T: Store> {
    store: T,
    pub write_idx: AtomicUsize,
    pub read_idx: AtomicUsize,
}

impl<T: Store> SharedRbCore<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        SharedRbCore {
            store: s,
            write_idx: AtomicUsize::new(0),
            read_idx: AtomicUsize::new(0),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        SharedRbCore {
            store: s,
            write_idx: AtomicUsize::new(0),
            read_idx: AtomicUsize::new(0),
        }
    }

    pub fn capacity(&self) -> usize {
        // actual capacity is N - 1, keeping one sentinel slot
        self.store.capacity() - 1
    }

    pub fn bound(&self) -> usize {
        self.store.capacity()
    }

    pub fn read_index(&self) -> usize {
        self.read_idx.load(Ordering::Acquire)
    }

    pub fn read_index_relaxed(&self) -> usize {
        self.read_idx.load(Ordering::Relaxed)
    }

    pub fn write_index(&self) -> usize {
        self.write_idx.load(Ordering::Acquire)
    }

    pub fn write_index_relaxed(&self) -> usize {
        self.write_idx.load(Ordering::Relaxed)
    }
}

impl<T: Store> Drop for SharedRbCore<T> {
    fn drop(&mut self) {
        let mut idx = self.read_index();
        let write_idx = self.write_index();
        let bound = self.bound();
        while idx != write_idx {
            unsafe { self.drop_slot(idx) };
            idx = (idx + 1) % bound;
        }
    }
}

impl<T: Store> core::ops::Deref for SharedRbCore<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}
