use crate::lsync::UnsafeCell;
use core::ops::Range;
use crate::store::Store;
use crate::lsync::atomic::{AtomicUsize, Ordering};
use crate::BufError;
use crate::cache_padded::CachePadded;

pub struct SharedRbCore<T: Store> {
    store: T,
    pub(crate) write_idx: CachePadded<AtomicUsize>,
    pub(crate) read_idx: CachePadded<AtomicUsize>,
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
    pub(crate) const fn new(s: T) -> Self {
        SharedRbCore {
            store: s,
            write_idx: CachePadded::new(AtomicUsize::new(0)),
            read_idx: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    #[inline]
    pub(crate) fn capacity(&self) -> usize {
        // actual capacity is N - 1, keeping one sentinel slot
        self.store.capacity() - 1
    }

    #[inline]
    pub(crate) fn bound(&self) -> usize {
        self.store.capacity()
    }

    #[inline]
    pub(crate) fn read_index(&self) -> usize {
        self.read_idx.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn read_index_relaxed(&self) -> usize {
        self.read_idx.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn write_index(&self) -> usize {
        self.write_idx.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn write_index_relaxed(&self) -> usize {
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

struct PairdRange {
    r1: Range<usize>,
    r2: Range<usize>
}

impl PairdRange {
    const fn default() -> Self {
        Self {
            r1: 0..0,
            r2: 0..0
        }
    }

    #[inline]
    fn set(&mut self, r1: Range<usize>, r2: Range<usize>) {
        self.r1 = r1;
        self.r2 = r2;
    }

    #[inline]
    fn len(&self) -> usize {
        self.r1.len() + self.r2.len()
    }


    #[inline]
    fn get_next_index(&mut self) -> Option<usize> {
        if !self.r1.is_empty() {
            self.r1.next()
        } else if !self.r2.is_empty() {
           self.r2.next()
        } else {
            None
        }
    }
}

pub struct SharedRbCoreSc<T: Store> {
    core: SharedRbCore<T>,
    get_cached_range: UnsafeCell<PairdRange>
}

unsafe impl<T: Store> Send for SharedRbCoreSc<T>
where
    T::Item: Send
{}
unsafe impl<T: Store> Sync for SharedRbCoreSc<T>
where
    T::Item: Send
{}

impl<T: Store> SharedRbCoreSc<T> {
    #[cfg(loom)]
    pub fn new(s: T) -> Self {
        Self {
            core: SharedRbCore::new(s),
            get_cached_range: UnsafeCell::new(PairdRange::default())
        }
    }

    #[cfg(not(loom))]
    pub const fn new(s: T) -> Self {
        Self {
            core: SharedRbCore::new(s),
            get_cached_range: UnsafeCell::new(PairdRange::default())
        }
    }

    #[inline]
    fn advance_read_index(&self, count: usize) {
        let next = (self.read_index() + count) % self.bound();
        self.read_idx.store(next, Ordering::Release);
    }

    pub fn get(&self) -> Result<T::Item, BufError> {
        #[cfg(not(loom))]
        let cr_mut_ptr = self.get_cached_range.get();
        #[cfg(not(loom))]
        let cached_range = unsafe { &mut *cr_mut_ptr };

        #[cfg(loom)]
        let cr_mut_ptr = self.get_cached_range.get_mut();
        #[cfg(loom)]
        let cached_range: &mut PairdRange = unsafe { &mut cr_mut_ptr.deref() };

        let read_idx = match cached_range.get_next_index() {
            Some(idx) => idx,
            None => {
                let read_idx = self.read_index_relaxed();
                let write_idx = self.write_index();

                if read_idx < write_idx {
                    cached_range.set(read_idx..write_idx, 0..0);
                } else if read_idx > write_idx {
                    cached_range.set(read_idx..self.bound(), 0..write_idx);
                };
                cached_range.get_next_index().ok_or(BufError::BufferEmpty)?
            }
        };
        let t = unsafe { self.read_slot(read_idx) };
        self.advance_read_index(1);
        Ok(t)
    }

    /// pass all the readable items from buffer to f
    /// update read index at once
    pub fn drain_with(&self, mut f: impl FnMut(T::Item)) -> usize {
        let mut filled_range = PairdRange::default();
        let read_idx = self.read_index_relaxed();
        let write_idx = self.write_index();

        // calculated the entire filled range at once
        if read_idx < write_idx {
            filled_range.set(read_idx..write_idx, 0..0);
        } else if read_idx > write_idx {
            filled_range.set(read_idx..self.bound(), 0..write_idx);
        };

        let filled = filled_range.len();

        while let Some(idx) = filled_range.get_next_index() {
            let t = unsafe { self.read_slot(idx) };
            f(t);
        }
        self.advance_read_index(filled);

        #[cfg(not(loom))]
        let cr_mut_ptr = self.get_cached_range.get();
        #[cfg(not(loom))]
        let cached_range = unsafe { &mut *cr_mut_ptr };

        #[cfg(loom)]
        let cr_mut_ptr = self.get_cached_range.get_mut();
        #[cfg(loom)]
        let cached_range: &mut PairdRange = unsafe { &mut cr_mut_ptr.deref() };

        // replace the current cache with exhusted cache
        cached_range.set(filled_range.r1, filled_range.r2);
        filled
    }
}

impl<T: Store> core::ops::Deref for SharedRbCoreSc<T> {
    type Target = SharedRbCore<T>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}
