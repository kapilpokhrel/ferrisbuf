#[cfg(loom)]
pub(crate) use loom::sync::atomic;
#[cfg(loom)]
pub(crate) use loom::cell::{UnsafeCell, Cell};
#[cfg(loom)]
pub(crate) use loom::hint;

#[cfg(not(loom))]
pub(crate) use core::sync::atomic;
#[cfg(not(loom))]
pub(crate) use core::cell::{UnsafeCell, Cell};
#[cfg(not(loom))]
pub(crate) use core::hint;
