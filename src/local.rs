use crate::store::Store;
use crate::BufError;

pub struct RbLocal<T: Store> {
    store: T,
    write_idx: usize,
    read_idx: usize,
}

impl<T: Store> RbLocal<T> {
    pub fn new(s: T) -> Self {
        RbLocal { store: s, write_idx: 0, read_idx: 0 }
    }

    fn read_index(&self) -> usize {
        self.read_idx
    }

    fn write_index(&self) -> usize {
        self.write_idx
    }

    pub fn capacity(&self) -> usize {
        self.store.capacity() - 1
    }

    pub fn bound(&self) -> usize {
        self.store.capacity()
    }

    fn advance_write_index(&mut self) {
        self.write_idx = (self.write_idx + 1) % self.bound();
    }

    fn advance_read_index(&mut self) {
        self.read_idx = (self.read_idx + 1) % self.bound();
    }

    pub fn put(&mut self, t: T::Item) -> Option<BufError> {
        if (self.write_idx + 1) % self.bound() == self.read_idx {
            return Some(BufError::BufferFull);
        }
        self.store.write_slot(self.write_idx, t);
        self.advance_write_index();
        None
    }

    pub fn get(&mut self) -> Result<T::Item, BufError> {
        if self.read_idx == self.write_idx {
            return Err(BufError::BufferEmpty);
        }
        let t = unsafe { self.store.read_slot(self.read_idx) };
        self.advance_read_index();
        Ok(t)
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

impl<T: Store> core::ops::Deref for RbLocal<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(loom))]
    use super::*;
    #[cfg(not(loom))]
    use crate::store::StaticArrStore;
    #[cfg(not(loom))]
    use crate::store::VecStore;

    #[test]
    #[cfg(not(loom))]
    fn static_get_put() {
        let mut buf = RbLocal::new(StaticArrStore::<i32, 3>::new()); // actual size + 1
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
    #[cfg(not(loom))]
    fn vec_get_put() {
        let mut buf = RbLocal::new(VecStore::<i32>::new(3)); // actual size + 1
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
