#![no_std]

use core::{fmt::{Debug, Display, Error, Formatter}, mem::MaybeUninit};

#[derive(Debug, PartialEq)]
pub enum BufError {
    BufferFull,
    BufferEmpty
}

pub struct BufferCore<T, const N: usize> {
    store: [MaybeUninit<T>; N],
    write_idx: usize,
    read_idx: usize,
}

impl<T, const N: usize> BufferCore<T, N> {
    pub fn new() -> Self {
        BufferCore {
            store: [const {MaybeUninit::uninit()}; N],
            write_idx: 0,
            read_idx: 0,
        }
    }

    pub fn advance_write_index(&mut self) {
        self.write_idx = (self.write_idx + 1) % N;
    }

    pub fn advance_read_index(&mut self) {
        self.read_idx = (self.read_idx + 1) % N;
    }

    pub fn put(&mut self, t: T) -> Option<BufError> {
        match (self.write_idx + 1) % N == self.read_idx {
            true => Some(BufError::BufferFull),
            false => {
                self.store[self.write_idx].write(t);
                self.advance_write_index();
                None
            }
        }
    }

    pub fn get(&mut self) -> Result<T, BufError> {
        match self.read_idx == self.write_idx {
            true => Err(BufError::BufferEmpty),
            false => {
                let t = unsafe { self.store[self.read_idx].assume_init_read() };
                unsafe { self.store[self.read_idx].assume_init_drop() }
                self.advance_read_index();
                Ok(t)
            }
        }
    }
}

impl<T, const N: usize> Default for BufferCore<T, N> {
    fn default() -> Self {
        BufferCore {
            store: [const {MaybeUninit::uninit()}; N],
            write_idx: 0,
            read_idx: 0,
        }
    }
}

impl<T, const N: usize> Debug for BufferCore<T, N> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        f.write_fmt(
            format_args!(
                "Core of size {N} with write index at {} and read index at {}",
                self.write_idx,
                self.read_idx
            )
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_put() {
        let mut buf = BufferCore::<i32, 3>::default(); // actual size + 1
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
        assert_eq!(buf.put(5), None);
        assert_eq!(buf.put(10), None);
        assert_eq!(buf.put(15), Some(BufError::BufferFull));
        assert_eq!(buf.put(20), Some(BufError::BufferFull));

        assert_eq!(buf.get(), Ok(5));
        assert_eq!(buf.get(), Ok(10));
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
    }
}
