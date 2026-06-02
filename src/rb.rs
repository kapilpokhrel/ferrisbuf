use crate::{BufError, store::Store};

pub trait RingBuffer<T: Store> {
    fn capacity(&self) -> usize;
    fn get(&self) -> Result<T::Item, BufError>;
    fn put(&self, item: T::Item) -> Result<(), BufError>;
}
