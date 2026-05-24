#![cfg_attr(not(test), no_std)]
pub mod store;
pub mod local;
pub mod spsc;
mod lsync;

use core::fmt::Debug;

#[derive(Debug, PartialEq)]
pub enum BufError {
    BufferFull,
    BufferEmpty,
}
