use crate::lsync::hint;

pub trait Notify: Sync {
    /// producer or consumer will call wait in its loop
    /// and ideally wait should block without consuming any cycles until not notified by other
    /// see implementation of BlockingRb for example
    ///
    fn wait(&self);

    /// notify will stop the blocking wait of this notify
    fn notify(&self);
}

pub struct SpinNotify;

impl Notify for SpinNotify {
    /// only hints cpu;
    /// not ideal because it will cause a spin loop
    #[inline]
    fn wait(&self) {
        hint::spin_loop();
    }

    /// there is no blocking wait so no need to do anything to break that
    #[inline]
    fn notify(&self) {}
}

#[allow(clippy::new_without_default)]
impl SpinNotify {
    pub const fn new() -> Self {
        Self{}
    }
}
