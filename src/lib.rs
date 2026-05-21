#![no_std]

use core::{fmt::{Debug, Error, Formatter}, mem::MaybeUninit, slice};
use core::marker::PhantomData;
extern crate alloc;

use alloc::boxed::Box;

#[derive(Debug, PartialEq)]
pub enum BufError {
    BufferFull,
    BufferEmpty
}

pub struct BufferCore<T> {
    store: *mut MaybeUninit<T>,
    write_idx: usize,
    read_idx: usize,
    capacity: usize,
}

impl<T> BufferCore<T> {
    pub fn advance_write_index(&mut self) {
        self.write_idx = (self.write_idx + 1) % self.capacity;
    }

    pub fn advance_read_index(&mut self) {
        self.read_idx = (self.read_idx + 1) % self.capacity;
    }

    pub fn put(&mut self, t: T) -> Option<BufError> {
        match (self.write_idx + 1) % self.capacity == self.read_idx {
            true => Some(BufError::BufferFull),
            false => {
                unsafe { slice::from_raw_parts_mut(self.store, self.capacity)[self.write_idx].write(t); }
                self.advance_write_index();
                None
            }
        }
    }

    pub fn get(&mut self) -> Result<T, BufError> {
        match self.read_idx == self.write_idx {
            true => Err(BufError::BufferEmpty),
            false => {
                let t = unsafe {
                    let store_slice = slice::from_raw_parts_mut(self.store, self.capacity);
                    let t = store_slice[self.read_idx].assume_init_read();
                    store_slice[self.read_idx].assume_init_drop();
                    t
                };
                self.advance_read_index();
                Ok(t)
            }
        }
    }
}

impl<T> Drop for BufferCore<T> {
    fn drop(&mut self) {
        if !self.store.is_null() {
            let _ = unsafe { Box::from_raw(self.store) };
        }
    }
}

impl<T> Debug for BufferCore<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        f.write_fmt(
            format_args!(
                "Core of size {} with write index at {} and read index at {}",
                self.capacity,
                self.write_idx,
                self.read_idx
            )
        )?;
        Ok(())
    }
}

pub struct StaticArrStore<T, const N: usize> {
    _data: PhantomData<[T; N]>
}

impl<T, const N: usize> StaticArrStore<T, N> {
    pub fn new_buffer() -> BufferCore<T> {
        let arr = unsafe {MaybeUninit::<[MaybeUninit<T>; N]>::uninit().assume_init()};
        let ptr = Box::into_raw(Box::new(arr)) as *mut MaybeUninit<T>;
        BufferCore { store: ptr, write_idx: 0, read_idx: 0, capacity: N }

    }
}


#[cfg(feature="alloc")]
use alloc::vec::Vec;

#[cfg(feature="alloc")]
pub struct VecStore<T> {
    _data: PhantomData<Vec<T>>
}

#[cfg(feature="alloc")]
impl<T> VecStore<T> {
    pub fn new_buffer_with_capacity(n: usize) -> BufferCore<T> {
        extern crate alloc;
        use alloc::vec::Vec;
        let mut vec: Vec<MaybeUninit<T>> = Vec::with_capacity(n);
        for _ in 0..n {
            vec.push(MaybeUninit::uninit());
        }

        let ptr = Box::into_raw(vec.into_boxed_slice()) as *mut MaybeUninit<T>;
        BufferCore { store: ptr, write_idx: 0, read_idx: 0, capacity: n }
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_static_get_put() {
        let mut buf:BufferCore<i32> = StaticArrStore::<i32, 3>::new_buffer(); // actual size + 1
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
        assert_eq!(buf.put(5), None);
        assert_eq!(buf.put(10), None);
        assert_eq!(buf.put(15), Some(BufError::BufferFull));
        assert_eq!(buf.put(20), Some(BufError::BufferFull));

        assert_eq!(buf.get(), Ok(5));
        assert_eq!(buf.get(), Ok(10));
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
    }

    #[test]
    fn test_vec_get_put() {
        let mut buf:BufferCore<i32> = VecStore::<i32>::new_buffer_with_capacity(3); // actual size + 1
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
