#![no_std]
pub mod store;

use core::fmt::Debug;
use store::Store;

#[derive(Debug, PartialEq)]
pub enum BufError {
    BufferFull,
    BufferEmpty,
}

pub struct BufferCore<T: Store> {
    store: T,
    write_idx: usize,
    read_idx: usize,
}

impl<T: Store> BufferCore<T> {
    pub fn new(s: T) -> Self {
        BufferCore {
            store: s,
            write_idx: 0,
            read_idx: 0,
        }
    }

    pub fn capacity(&self) -> usize {
        self.store.capacity()
    }

    pub fn advance_write_index(&mut self) {
        self.write_idx = (self.write_idx + 1) % self.capacity();
    }

    pub fn advance_read_index(&mut self) {
        self.read_idx = (self.read_idx + 1) % self.capacity();
    }

    pub fn put(&mut self, t: T::Item) -> Option<BufError> {
        match (self.write_idx + 1) % self.capacity() == self.read_idx {
            true => Some(BufError::BufferFull),
            false => {
                let buf_slice = unsafe { self.store.mut_buffer_slice() };
                buf_slice[self.write_idx].write(t);
                self.advance_write_index();
                None
            }
        }
    }

    pub fn get(&mut self) -> Result<T::Item, BufError> {
        match self.read_idx == self.write_idx {
            true => Err(BufError::BufferEmpty),
            false => {
                let t = unsafe {
                    let buf_slice =  self.store.mut_buffer_slice();
                    let t = buf_slice[self.read_idx].assume_init_read();
                    buf_slice[self.read_idx].assume_init_drop();
                    t
                };
                self.advance_read_index();
                Ok(t)
            }
        }
    }
}

impl<T: Store> Drop for BufferCore<T> {
    // #todo
    // I think this is kinda inefficient to call mut_buffer_slice() everytime
    fn drop(&mut self) {
        while self.read_idx != self.write_idx {
            unsafe {
                let buf_slice = self.store.mut_buffer_slice();
                buf_slice[self.read_idx].assume_init_drop();
            }
            self.advance_read_index();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use store::{StaticArrStore, VecStore};

    #[test]
    fn test_static_get_put() {
        let mut buf = BufferCore::new(StaticArrStore::<i32, 3>::new()); // actual size + 1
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
        let mut buf = BufferCore::new(VecStore::<i32>::new(3)); // actual size + 1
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
