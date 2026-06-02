# FerrisBuf

A lightweight, lock-free ring buffer for Rust with `no_std` support.

## Features

- `no_std` compatible, with optional `alloc` support
- Lock-free **SPSC** (single-producer, single-consumer) and **MPSC** (multi-producer, single-consumer)
- Single-consumer cached index reads to reduce atomic load overhead
- Cache-padded indices to eliminate false sharing
- Optional blocking `put`/`get` via a user-provided `Notify` trait — works with spin-wait, OS futex, or any RTOS primitive
- Verified with [loom](https://github.com/tokio-rs/loom) for core concurrency paths

## Usage

### SPSC

```rust
use ferrisbuf::spsc::RbSpsc;
use ferrisbuf::store::ArrStore;
use ferrisbuf::BufError;

// ArrStore::<T, N> — N is the backing array size; usable capacity is N - 1
let buf = RbSpsc::new(ArrStore::<i32, 4>::new()); // capacity = 3

assert_eq!(buf.put(1), Ok(()));
assert_eq!(buf.put(2), Ok(()));
assert_eq!(buf.put(3), Ok(()));
assert_eq!(buf.put(4), Err(BufError::BufferFull));

assert_eq!(buf.get(), Ok(1));
assert_eq!(buf.get(), Ok(2));
```

Bulk operations:

```rust
buf.put_many(0..10);        // fills until full, returns count written

buf.drain_with(|item| {     // reads all available items in one pass
    println!("{item}");
});
```

Static allocation (no heap):

```rust
use ferrisbuf::spsc::RbSpsc;
use ferrisbuf::store::ArrStore;

static RB: RbSpsc<ArrStore<i32, 8>> = RbSpsc::new(ArrStore::new());
```

### MPSC

Multiple threads can call `put` concurrently; only one thread may call `get`.

```rust
use std::sync::Arc;
use std::thread;
use ferrisbuf::mpsc::RbMpsc;
use ferrisbuf::store::ArrStore;

let buf = Arc::new(RbMpsc::new(ArrStore::<i32, 5>::new())); // capacity = 4

let b1 = buf.clone();
let producer1 = thread::spawn(move || {
    b1.put(1).unwrap();
    b1.put(2).unwrap();
});

let b2 = buf.clone();
let producer2 = thread::spawn(move || {
    b2.put(3).unwrap();
    b2.put(4).unwrap();
});

producer1.join().unwrap();
producer2.join().unwrap();

let sum = (0..4).map(|_| buf.get().unwrap()).sum::<i32>();
assert_eq!(sum, 1 + 2 + 3 + 4);
```

### Blocking put/get

Wrap any ring buffer in `BlockingRb` and supply two `Notify` instances — one for
"not empty" (wakes the consumer) and one for "not full" (wakes producers).

`SpinNotify` (built-in, works everywhere) busy-waits. Implement `Notify` yourself
for OS sleep, an RTOS semaphore, or any other mechanism.

```rust
use std::sync::Arc;
use std::thread;
use ferrisbuf::blocking::BlockingRb;
use ferrisbuf::notify::SpinNotify;
use ferrisbuf::mpsc::RbMpsc;
use ferrisbuf::store::ArrStore;

let buf = Arc::new(BlockingRb::new(
    RbMpsc::new(ArrStore::<i32, 5>::new()),
    SpinNotify::new(), // not_empty notifier
    SpinNotify::new(), // not_full notifier
));

let producer_buf = buf.clone();
let producer = thread::spawn(move || {
    producer_buf.put_blocking(10);
    producer_buf.put_blocking(20);
});

let consumer_buf = buf.clone();
let consumer = thread::spawn(move || {
    let a = consumer_buf.get_blocking();
    let b = consumer_buf.get_blocking();
    assert_eq!(a + b, 30);
});

producer.join().unwrap();
consumer.join().unwrap();
```

Custom notifier for an RTOS or platform-specific primitive:

```rust
use ferrisbuf::notify::Notify;

struct MyRtosNotify { /* semaphore handle, etc. */ }

impl Notify for MyRtosNotify {
    fn wait(&self) {
        // block on semaphore / event flag
    }
    fn notify(&self) {
        // signal semaphore / event flag
    }
}
```

## Running Tests

Unit tests:
```sh
cargo test
```

Loom model-checking (verifies concurrent correctness):
```sh
RUSTFLAGS="--cfg loom" cargo test
```
