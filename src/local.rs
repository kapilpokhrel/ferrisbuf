use crate::rb::RingBuffer;
use crate::store::Store;
use crate::BufError;
use crate::lsync::Cell;

pub struct RbLocal<T: Store> {
    store: T,
    write_idx: Cell<usize>,
    read_idx: Cell<usize>,
}

impl<T: Store> RbLocal<T> {
    pub fn new(s: T) -> Self {
        RbLocal { store: s, write_idx: Cell::new(0), read_idx: Cell::new(0) }
    }

    #[inline]
    fn read_index(&self) -> usize {
        self.read_idx.get()
    }

    #[inline]
    fn write_index(&self) -> usize {
        self.write_idx.get()
    }

    #[inline]
    pub(crate) fn bound(&self) -> usize {
        self.store.capacity()
    }

    #[inline]
    fn advance_write_index(&self) {
        self.write_idx.set((self.write_index() + 1) % self.bound());
    }

    #[inline]
    fn advance_read_index(&self) {
        self.read_idx.set((self.read_index() + 1) % self.bound());
    }

}

impl<T: Store> Drop for RbLocal<T> {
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

impl<T: Store> RingBuffer<T> for RbLocal<T> {
    fn capacity(&self) -> usize {
        self.store.capacity() - 1
    }

    fn put(&self, t: T::Item) -> Result<(), BufError> {
        if (self.write_index() + 1) % self.bound() == self.read_index() {
            return Err(BufError::BufferFull);
        }
        self.store.write_slot(self.write_index(), t);
        self.advance_write_index();
        Ok(())
    }

    fn get(&self) -> Result<T::Item, BufError> {
        if self.read_index() == self.write_index() {
            return Err(BufError::BufferEmpty);
        }
        let t = unsafe { self.store.read_slot(self.read_index()) };
        self.advance_read_index();
        Ok(t)
    }
}


impl<T: Store> core::ops::Deref for RbLocal<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use super::*;
    use crate::store::ArrStore;
    use crate::store::VecStore;

    #[test]
    fn static_get_put() {
        let buf = RbLocal::new(ArrStore::<i32, 3>::new()); // actual size + 1
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));

        assert_eq!(buf.put(5), Ok(()));
        assert_eq!(buf.put(10), Ok(()));
        assert_eq!(buf.put(15), Err(BufError::BufferFull));
        assert_eq!(buf.put(20), Err(BufError::BufferFull));

        assert_eq!(buf.get(), Ok(5));
        assert_eq!(buf.get(), Ok(10));
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
    }

    #[test]
    fn vec_get_put() {
        let buf = RbLocal::new(VecStore::<i32>::new(3)); // actual size + 1
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));

        assert_eq!(buf.put(5), Ok(()));
        assert_eq!(buf.put(10), Ok(()));
        assert_eq!(buf.put(15), Err(BufError::BufferFull));
        assert_eq!(buf.put(20), Err(BufError::BufferFull));

        assert_eq!(buf.get(), Ok(5));
        assert_eq!(buf.get(), Ok(10));
        assert_eq!(buf.get(), Err(BufError::BufferEmpty));
    }
}
