use core::marker::PhantomData;

use crate::rb::RingBuffer;
use crate::store::Store;
use crate::notify::Notify;

pub struct BlockingRb<T: Store, R: RingBuffer<T>, N>{
    rb: R,
    not_full: N,
    not_empty: N,
    _store: PhantomData<T>,
}

impl<T: Store, R: RingBuffer<T>, N: Notify> core::ops::Deref for BlockingRb<T,R,N> {
    type Target = R;

    fn deref(&self) -> &Self::Target {
        &self.rb
    }
}

impl<T: Store, R: RingBuffer<T>, N: Notify> BlockingRb<T,R,N> {
    pub const fn new(rb: R, not_full_notify: N, not_empty_notify: N) -> Self {
       Self {
           rb,
           not_full: not_full_notify,
           not_empty: not_empty_notify,
           _store: PhantomData::<T>
       }
    }

    pub fn get_blocking(&self) -> T::Item {
        loop {
            if let Ok(item) = self.get() {
                self.not_full.notify();
                // Ideally, it is expected to break the wait of all other threads waiting on not_full
                return item;
            }
            self.not_empty.wait();
            // Ideally, it should block here until notifed by other so that we don't consume cpu cycles on loop
        }
        // loop is still needed because a not_empty notification doesn't mean all threads can get the value
    }
    pub fn put_blocking(&self, t: T::Item)
    where T::Item: Clone {
        loop {
            if self.put(t.clone()).is_none() {
                self.not_empty.notify();
                return;
            }
            self.not_full.wait();
        }
    }
}
