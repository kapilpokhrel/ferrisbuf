use core::mem::MaybeUninit;
#[cfg(not(loom))]
use core::{ops::Range, slice};

#[repr(transparent)]
pub(crate) struct Slot<T> {
    inner: crate::lsync::UnsafeCell<MaybeUninit<T>>,
}

unsafe impl<T: Send> Send for Slot<T> {}
unsafe impl<T: Send> Sync for Slot<T> {}

/// A ring buffer slot
/// Wraps `loom::cell::UnsafeCell` under loom so the model checker can track concurrent accesses;
/// uses `core::cell::UnsafeCell` otherwise.
impl<T> Slot<T> {
    // Need seperate fn for not loom because loom's UnsafeCell is not const fn
    #[cfg(not(loom))]
    pub(crate) const fn uninit() -> Self {
        Slot { inner: core::cell::UnsafeCell::new(MaybeUninit::uninit()) }
    }

    #[cfg(loom)]
    pub(crate) fn uninit() -> Self {
        Slot { inner: loom::cell::UnsafeCell::new(MaybeUninit::uninit()) }
    }

    /// # Safety
    /// slot must be initialzed
    pub(crate) fn write(&self, val: T) {
        #[cfg(not(loom))]
        unsafe { (*self.inner.get()).write(val) };
        #[cfg(loom)]
        self.inner.with_mut(|p| unsafe { (*p).write(val) });
    }

    /// # Safety
    /// slot must be initialzed
    pub(crate) unsafe fn read(&self) -> T {
        #[cfg(not(loom))]
        unsafe { (*self.inner.get()).assume_init_read() }
        #[cfg(loom)]
        self.inner.with_mut(|p| unsafe { (*p).assume_init_read() })
    }

    /// # Safety
    /// slot must be initialzed
    pub(crate) unsafe fn drop_in_place(&self) {
        #[cfg(not(loom))]
        unsafe { (*self.inner.get()).assume_init_drop() };
        #[cfg(loom)]
        self.inner.with_mut(|p| unsafe { (*p).assume_init_drop() });
    }
}

pub trait Store {
    type Item: Sized;

    /// usable capacity of the ring buffer
    fn capacity(&self) -> usize;
    fn write_slot(&self, index: usize, value: Self::Item);
    /// # Safety
    /// slot at the given index must be initialized.
    unsafe fn read_slot(&self, index: usize) -> Self::Item;
    /// # Safety
    /// slot at the given index must be initialized.
    unsafe fn drop_slot(&self, index: usize);

    // if we ever need it to work with slices
    #[cfg(not(loom))]
    fn as_uninit_ptr(&self) -> *mut MaybeUninit<Self::Item>;

    /// just here if we ever need it
    /// # Safety
    /// range must be a within the store's capacity.
    #[cfg(not(loom))]
    #[allow(clippy::mut_from_ref)]
    unsafe fn slice_range(&self, r: &Range<usize>) -> &mut [MaybeUninit<Self::Item>] {
        unsafe { slice::from_raw_parts_mut(self.as_uninit_ptr().add(r.start), r.len()) }
    }
}

/// ArrStore is the fixed size (compile time size) array
/// useful in no heap environment
pub struct ArrStore<T, const N: usize> {
    slots: [Slot<T>; N],
}

impl<T, const N: usize> Store for ArrStore<T, N> {
    type Item = T;

    fn capacity(&self) -> usize {
        N
    }

    fn write_slot(&self, index: usize, value: T) {
        self.slots[index].write(value);
    }

    unsafe fn read_slot(&self, index: usize) -> T {
        unsafe { self.slots[index].read() }
    }

    unsafe fn drop_slot(&self, index: usize) {
        unsafe { self.slots[index].drop_in_place() }
    }

    #[cfg(not(loom))]
    fn as_uninit_ptr(&self) -> *mut MaybeUninit<T> {
        // [Slot<T>; N] has the same layout as [MaybeUninit<T>; N]
        // and this cast is valid.
        self.slots.as_ptr() as *mut MaybeUninit<T>

    }
}

#[allow(clippy::new_without_default)]
#[cfg(not(loom))]
impl<T, const N: usize> ArrStore<T, N> {
    /// N should be actual capacity + 1
    /// 1 extra slot is used as sentinal slot for internal index calc
    pub const fn new() -> Self {
        Self { slots: [const { Slot::uninit() }; N] }
    }
}

#[allow(clippy::new_without_default)]
#[cfg(loom)]
impl<T, const N: usize> ArrStore<T, N> {
    /// N should be actual capacity + 1
    /// 1 extra slot is used as sentinal slot for internal index calc
    pub fn new() -> Self {
        Self { slots: core::array::from_fn(|_| Slot::uninit()) }
    }
}

#[cfg(feature = "alloc")]
use alloc::vec::Vec;

#[cfg(feature = "alloc")]
/// VecStore accepts runtime size
pub struct VecStore<T> {
    slots: Vec<Slot<T>>,
}

#[cfg(feature = "alloc")]
impl<T> Store for VecStore<T> {
    type Item = T;

    fn capacity(&self) -> usize {
        self.slots.len()
    }

    fn write_slot(&self, index: usize, value: T) {
        self.slots[index].write(value);
    }

    unsafe fn read_slot(&self, index: usize) -> T {
        unsafe { self.slots[index].read() }
    }

    unsafe fn drop_slot(&self, index: usize) {
        unsafe { self.slots[index].drop_in_place() }
    }

    #[cfg(not(loom))]
    fn as_uninit_ptr(&self) -> *mut MaybeUninit<T> {
        // [Slot<T>; N] has the same layout as [MaybeUninit<T>; N]
        // and this cast is valid.
        self.slots.as_ptr() as *mut MaybeUninit<T>

    }
}

#[cfg(feature = "alloc")]
impl<T> VecStore<T> {
    /// N should be actual capacity + 1
    /// 1 extra slot is used as sentinal slot for internal index calc
    pub fn new(n: usize) -> Self {
        Self { slots: (0..n).map(|_| Slot::uninit()).collect() }
    }
}
