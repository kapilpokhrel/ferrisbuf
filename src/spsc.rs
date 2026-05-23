use crate::store::Store;
use crate::BufError;
use core::{mem::MaybeUninit };
use core::sync::atomic::{AtomicUsize, Ordering};

pub struct RbSpsc<T: Store> {
    store: T,
    write_idx: AtomicUsize,
    read_idx: AtomicUsize,
}

impl<T: Store> RbSpsc<T> {
    pub const fn new(s: T) -> Self {
        RbSpsc {
            store: s,
            write_idx: AtomicUsize::new(0),
            read_idx: AtomicUsize::new(0),
        }
    }

    pub fn split<'a>(&'a self) -> (Producer<'a, T>, Consumer<'a, T>) {
        (
            Producer{rb: self},
            Consumer{rb: self},
        )
    }

    pub fn capacity(&self) -> usize {
        // actual capacity is N - 1, N is store capacity
        // actual capacity is used when seperating filled and free slice
        self.store.capacity() - 1
    }

    pub fn advance_write_index(&self, count: usize) {
        // we use store capacity to calculate index
        let mut write_index = self.write_index();
        write_index = (write_index + count) & self.store.capacity();
        self.write_idx.store(write_index, Ordering::Release);
    }

    pub fn advance_read_index(&self, count: usize) {
        // we use store capacity to calculate index
        let mut read_index = self.read_index();
        read_index = (read_index + count) & self.store.capacity();
        self.read_idx.store(read_index, Ordering::Release);
    }

    pub fn read_index(&self) -> usize {
        self.read_idx.load(Ordering::Acquire)
    }

    pub fn write_index(&self) -> usize {
        self.write_idx.load(Ordering::Acquire)
    }

    /// # Safety
    /// todo!()
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn get_free_slice(&self) -> (&mut [MaybeUninit<T::Item>], &mut [MaybeUninit<T::Item>]) {
        unsafe {(
            self.store.mut_buffer_slice_range(self.write_index()..self.capacity()),
            self.store.mut_buffer_slice_range(0..self.read_index()),
        )}
    }

    /// # Safety
    /// todo!()
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn get_filled_slice(&self) -> (&mut [MaybeUninit<T::Item>], &mut [MaybeUninit<T::Item>]) {
        let read_index = self.read_index();
        let write_index = self.write_index();
        if write_index < read_index {
            unsafe {(
                self.store.mut_buffer_slice_range(read_index..self.capacity()),
                self.store.mut_buffer_slice_range(0..write_index)
            )}
        } else {
            unsafe {(
                self.store.mut_buffer_slice_range(read_index..write_index),
                self.store.mut_buffer_slice_range(0..0),
            )}
        }
    }
}

impl<T: Store> Drop for RbSpsc<T> {
    fn drop(&mut self) {
        let filled_buffer_slices = unsafe { self.get_filled_slice() };
        for slot in filled_buffer_slices.0.iter_mut().chain(filled_buffer_slices.1) {
            unsafe { slot.assume_init_drop() }
        }
    }
}

fn first_free_mut<'a, T>((a, b): (&'a mut [T], &'a mut [T])) -> Option<&'a mut T> {
    a.first_mut().or_else(|| b.first_mut())
}

pub struct Producer<'a, T: Store> {
    rb: &'a RbSpsc<T>
}

impl<'a, T: Store> Producer<'a, T> {
    pub fn put(&self, t: T::Item) -> Option<BufError> {
        let free_slices = unsafe { self.rb.get_free_slice() };
        if let Some(slot) = first_free_mut(free_slices) {
            slot.write(t);
            self.rb.advance_write_index(1);
            None
        } else {
            Some(BufError::BufferFull)
        }
    }
}

pub struct Consumer<'a, T: Store> {
    rb: &'a RbSpsc<T>
}

impl<'a, T: Store> Consumer<'a, T> {
    pub fn get(&self) -> Result<T::Item, BufError> {
        let filled_slices = unsafe { self.rb.get_filled_slice() };
        if let Some(slot) = first_free_mut(filled_slices) {
            let t = unsafe { slot.assume_init_read() };
            unsafe {slot.assume_init_drop()};
            self.rb.advance_read_index(1);
            Ok(t)
        } else {
            Err(BufError::BufferEmpty)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::StaticArrStore;


    #[test]
    fn spsc_static_store() {
        let buf = RbSpsc::new(StaticArrStore::<i32, 3>::new()); // actual size + 1
        let (producer, consumer) = buf.split();

        assert_eq!(consumer.get(), Err(BufError::BufferEmpty));
        assert_eq!(producer.put(5), None);
        assert_eq!(producer.put(10), None);
        assert_eq!(producer.put(15), Some(BufError::BufferFull));
        assert_eq!(producer.put(20), Some(BufError::BufferFull));

        assert_eq!(consumer.get(), Ok(5));
        assert_eq!(consumer.get(), Ok(10));
        assert_eq!(consumer.get(), Err(BufError::BufferEmpty));
    }

    #[test]
    fn test_spsc_threaded() {
        use std::thread;
        use std::time::Duration;

        let buf = RbSpsc::new(StaticArrStore::<i32, 3>::new());
        let (producer, consumer) = buf.split();

        thread::scope(|s| {
            let _producer_handle = s.spawn(move || {
                assert_eq!(producer.put(5), None);
                assert_eq!(producer.put(10), None);
                assert_eq!(producer.put(15), Some(BufError::BufferFull));
            });

            let _consumer_handle = s.spawn(move || {
                thread::sleep(Duration::from_millis(100));
                assert_eq!(consumer.get(), Ok(5));
                assert_eq!(consumer.get(), Ok(10));
                assert_eq!(consumer.get(), Err(BufError::BufferEmpty));
            });
        });
    }

    static STATIC_RB: RbSpsc<StaticArrStore<i32, 3>> = RbSpsc::new(StaticArrStore::<i32, 3>::new());

    #[test]
    fn test_spsc_static() {
        let (producer, consumer) = STATIC_RB.split();

        assert_eq!(producer.put(5), None);
        assert_eq!(producer.put(10), None);
        assert_eq!(producer.put(15), Some(BufError::BufferFull));

        assert_eq!(consumer.get(), Ok(5));
        assert_eq!(consumer.get(), Ok(10));
        assert_eq!(consumer.get(), Err(BufError::BufferEmpty));
    }
}
