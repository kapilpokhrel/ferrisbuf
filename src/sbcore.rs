use crate::store::Store;
use crate::lsync::atomic::{AtomicUsize, Ordering};
use crate::BufError;
use crate::cache_padded::CachePadded;

pub struct SharedRbCore<T: Store> {
    store: T,
    pub write_idx: CachePadded<AtomicUsize>,
    pub read_idx: CachePadded<AtomicUsize>,
}

impl<T: Store> SharedRbCore<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        SharedRbCore {
            store: s,
            write_idx: CachePadded::new(AtomicUsize::new(0)),
            read_idx: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        SharedRbCore {
            store: s,
            write_idx: CachePadded::new(AtomicUsize::new(0)),
            read_idx: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        // actual capacity is N - 1, keeping one sentinel slot
        self.store.capacity() - 1
    }

    #[inline]
    pub fn bound(&self) -> usize {
        self.store.capacity()
    }

    #[inline]
    pub fn read_index(&self) -> usize {
        self.read_idx.load(Ordering::Acquire)
    }

    #[inline]
    pub fn read_index_relaxed(&self) -> usize {
        self.read_idx.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn write_index(&self) -> usize {
        self.write_idx.load(Ordering::Acquire)
    }

    #[inline]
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

pub struct SharedRbCoreSc<T: Store> {
    core: SharedRbCore<T>
}

impl<T: Store> SharedRbCoreSc<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        Self {
            core: SharedRbCore::new(s),
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        Self {
            core: SharedRbCore::new(s),
        }
    }

    #[inline]
    fn advance_read_index(&self, count: usize) {
        let next = (self.read_index() + count) % self.bound();
        self.read_idx.store(next, Ordering::Release);
    }

    pub fn get(&self) -> Result<T::Item, BufError> {
        let read_idx = self.read_index_relaxed();
        let write_idx = self.write_index();
        if read_idx == write_idx {
            return Err(BufError::BufferEmpty);
        }
        let t = unsafe { self.read_slot(read_idx) };
        self.advance_read_index(1);
        Ok(t)
    }

    /// pass all the readable items from buffer to f
    /// update read index at once
    pub fn drain_with(&self, mut f: impl FnMut(T::Item)) -> usize {
        let read_idx = self.read_index_relaxed();
        let write_idx = self.write_index();
        let bound = self.bound();
        let filled = (write_idx + bound - read_idx) % bound;

        for i in 0..filled {
            let t = unsafe { self.read_slot((read_idx + i) % bound) };
            f(t);
        }
        if filled > 0 {
            self.advance_read_index(filled);
        }
        filled
    }
}

impl<T: Store> core::ops::Deref for SharedRbCoreSc<T> {
    type Target = SharedRbCore<T>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}
