#![cfg_attr(not(test), no_std)]
pub mod store;
pub mod local;
pub mod spsc;
pub mod mpsc;
pub mod notify;
pub mod blocking;
pub mod sbcore;
mod lsync;
mod rb;
mod cache_padded;

use core::fmt::Debug;

#[derive(Debug, PartialEq)]
pub enum BufError {
    BufferFull,
    BufferEmpty,
}
