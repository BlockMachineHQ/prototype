//! Sample hot lock sites without registering/emitting metrics under the window
//! lock. Decode publishes accumulated samples at its normal reporting cadence.

use std::{
    ops::{Deref, DerefMut},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

#[derive(Default)]
pub(super) struct LockProfile {
    calls: AtomicU64,
    samples: AtomicU64,
    wait_ns: AtomicU64,
    hold_ns: AtomicU64,
    max_wait_ns: AtomicU64,
    max_hold_ns: AtomicU64,
}

pub(super) struct ProfiledGuard<'a, T> {
    guard: Option<MutexGuard<'a, T>>,
    sample: Option<(&'a LockProfile, Instant, u64)>,
}

impl LockProfile {
    pub(super) fn lock<'a, T>(&'a self, mutex: &'a Mutex<T>, every: u64) -> ProfiledGuard<'a, T> {
        let start = self
            .calls
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(every)
            .then(Instant::now);
        let guard = mutex.lock().unwrap();
        let sample = start.map(|start| {
            let acquired = Instant::now();
            (
                self,
                acquired,
                acquired.duration_since(start).as_nanos() as u64,
            )
        });
        ProfiledGuard {
            guard: Some(guard),
            sample,
        }
    }

    pub(super) fn emit(&self, operation: &'static str) {
        use crate::metrics::*;
        ::metrics::counter!(WINDOW_LOCK_SAMPLES, "operation" => operation)
            .increment(self.samples.swap(0, Ordering::Relaxed));
        ::metrics::counter!(WINDOW_LOCK_WAIT_NS, "operation" => operation)
            .increment(self.wait_ns.swap(0, Ordering::Relaxed));
        ::metrics::counter!(WINDOW_LOCK_HOLD_NS, "operation" => operation)
            .increment(self.hold_ns.swap(0, Ordering::Relaxed));
        ::metrics::gauge!(WINDOW_LOCK_MAX_WAIT_NS, "operation" => operation)
            .set(self.max_wait_ns.swap(0, Ordering::Relaxed) as f64);
        ::metrics::gauge!(WINDOW_LOCK_MAX_HOLD_NS, "operation" => operation)
            .set(self.max_hold_ns.swap(0, Ordering::Relaxed) as f64);
    }
}

impl<T> Deref for ProfiledGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.guard.as_deref().unwrap()
    }
}

impl<T> DerefMut for ProfiledGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.guard.as_deref_mut().unwrap()
    }
}

impl<T> Drop for ProfiledGuard<'_, T> {
    fn drop(&mut self) {
        let timing = self
            .sample
            .map(|(profile, acquired, wait)| (profile, wait, acquired.elapsed().as_nanos() as u64));
        drop(self.guard.take());
        if let Some((profile, wait, hold)) = timing {
            profile.wait_ns.fetch_add(wait, Ordering::Relaxed);
            profile.hold_ns.fetch_add(hold, Ordering::Relaxed);
            profile.max_wait_ns.fetch_max(wait, Ordering::Relaxed);
            profile.max_hold_ns.fetch_max(hold, Ordering::Relaxed);
            profile.samples.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[derive(Default)]
pub(super) struct WindowLockProfiles {
    pub planning: LockProfile,
    pub admission: LockProfile,
    pub insertion: LockProfile,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampled_guard_unlocks_on_early_return_and_records_only_selected_acquisitions() {
        fn update(profile: &LockProfile, value: &Mutex<u64>) -> u64 {
            let mut guard = profile.lock(value, 64);
            *guard += 1;
            *guard
        }
        let value = Mutex::new(0);
        let profile = LockProfile::default();
        for expected in 1..=129 {
            assert_eq!(update(&profile, &value), expected);
            assert_eq!(*value.try_lock().unwrap(), expected);
        }
        assert_eq!(profile.samples.load(Ordering::Relaxed), 3);
        assert!(
            profile.hold_ns.load(Ordering::Relaxed) >= profile.max_hold_ns.load(Ordering::Relaxed)
        );
        assert!(
            profile.wait_ns.load(Ordering::Relaxed) >= profile.max_wait_ns.load(Ordering::Relaxed)
        );
    }
}
