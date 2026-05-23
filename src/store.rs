use core::{mem::MaybeUninit, ops::Range, slice};

pub trait Store {
    type Item: Sized;

    fn as_mut_ptr(&self) -> *mut MaybeUninit<Self::Item>;
    fn capacity(&self) -> usize;

    /// # Safety
    /// The caller must ensure the returned slice is the only mutable alias to the store buffer.
    #[allow(clippy::mut_from_ref)]
    unsafe fn mut_buffer_slice(&self) -> &mut [MaybeUninit<Self::Item>] {
        unsafe { slice::from_raw_parts_mut(self.as_mut_ptr(), self.capacity()) }
    }

    /// # Safety
    /// The caller must ensure the returned slice is the only mutable alias to the store buffer.
    #[allow(clippy::mut_from_ref)]
    unsafe fn mut_buffer_slice_range(&self, r: Range<usize>) -> &mut [MaybeUninit<Self::Item>] {
        unsafe { slice::from_raw_parts_mut(self.as_mut_ptr().add(r.start), r.len()) }
    }
}

pub struct StaticArrStore<T, const N: usize> {
    _data_slice: [MaybeUninit<T>; N],
}

impl<T, const N: usize> Store for StaticArrStore<T, N> {
    type Item = T;
    fn as_mut_ptr(&self) -> *mut MaybeUninit<Self::Item> {
        self._data_slice.as_ptr() as *mut MaybeUninit<Self::Item>
    }

    fn capacity(&self) -> usize {
        N
    }
}

#[allow(clippy::new_without_default)]
impl<T, const N: usize> StaticArrStore<T, N> {
    pub const fn new() -> Self {
        Self {
            _data_slice: [const { MaybeUninit::<T>::uninit() }; N],
        }
    }
}

//impl<T, const N: usize> StaticArrStore<T, N> {
//    #[allow(clippy::new_without_default)]
//    pub fn new() -> Self {
//        let _data_slice = unsafe { MaybeUninit::<[MaybeUninit<T>; N]>::uninit().assume_init() };
//        Self { _data_slice }
//    }
//}

#[cfg(feature="alloc")]
extern crate alloc;

#[cfg(feature="alloc")]
use alloc::vec::Vec;

#[cfg(feature="alloc")]
pub struct VecStore<T> {
    _data_slice: Vec<MaybeUninit<T>>,
    capacity: usize,
}

#[cfg(feature="alloc")]
impl<T> Store for VecStore<T> {
    type Item = T;
    fn as_mut_ptr(&self) -> *mut MaybeUninit<Self::Item> {
        self._data_slice.as_ptr() as *mut MaybeUninit<Self::Item>
    }

    fn capacity(&self) -> usize {
        self.capacity
    }
}

#[cfg(feature="alloc")]
impl<T> VecStore<T> {
    pub fn new(n: usize) -> Self {
        let mut _data_slice = Vec::with_capacity(n);
        for _ in 0..n {
            _data_slice.push(MaybeUninit::uninit());
        }
        Self {
            _data_slice,
            capacity: n,
        }
    }
}
