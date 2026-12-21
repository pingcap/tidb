// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `time.Now()`'s monotonic reading for code that only measures
//! durations. [`Instant`] reads the generic timer's counter on aarch64
//! (about 1 ns) where `std::time::Instant::now` costs about 20 ns on macOS;
//! one Get reads the clock several times. It is a type of its own, so it
//! never mixes with std's. TiDB installs its goroutine runtime's clock
//! ([`set_nanotime_source`]), so `tidb_goruntime::time` is the same clock.

use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::time::Duration;

/// A monotonic instant in [`crate::proc::nanotime`] nanoseconds, with
/// `std::time::Instant`'s API.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(u64);

impl Instant {
    /// The current instant.
    #[must_use]
    #[inline]
    pub fn now() -> Self {
        Self(nanotime())
    }

    /// The time since this instant (zero if the clock reads earlier).
    #[must_use]
    #[inline]
    pub fn elapsed(&self) -> Duration {
        Self::now().saturating_duration_since(*self)
    }

    /// The time from `earlier` to this instant (zero if `earlier` is later,
    /// as std's saturates).
    #[must_use]
    #[inline]
    pub fn duration_since(&self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }

    /// See [`Self::duration_since`].
    #[must_use]
    #[inline]
    pub fn saturating_duration_since(&self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }

    /// The time from `earlier` to this instant, `None` if `earlier` is later.
    #[must_use]
    #[inline]
    pub fn checked_duration_since(&self, earlier: Self) -> Option<Duration> {
        self.0.checked_sub(earlier.0).map(Duration::from_nanos)
    }

    /// This instant moved forward by `duration`, `None` on overflow.
    #[must_use]
    #[inline]
    pub fn checked_add(&self, duration: Duration) -> Option<Self> {
        u64::try_from(duration.as_nanos()).ok().and_then(|nanos| self.0.checked_add(nanos)).map(Self)
    }

    /// This instant moved back by `duration`, `None` before the clock's zero.
    #[must_use]
    #[inline]
    pub fn checked_sub(&self, duration: Duration) -> Option<Self> {
        u64::try_from(duration.as_nanos()).ok().and_then(|nanos| self.0.checked_sub(nanos)).map(Self)
    }
}

impl Add<Duration> for Instant {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        self.checked_add(duration).expect("overflow when adding duration to instant")
    }
}

impl AddAssign<Duration> for Instant {
    fn add_assign(&mut self, duration: Duration) {
        *self = *self + duration;
    }
}

impl Sub<Duration> for Instant {
    type Output = Self;

    fn sub(self, duration: Duration) -> Self {
        self.checked_sub(duration).expect("overflow when subtracting duration from instant")
    }
}

impl SubAssign<Duration> for Instant {
    fn sub_assign(&mut self, duration: Duration) {
        *self = *self - duration;
    }
}

impl Sub<Instant> for Instant {
    type Output = Duration;

    fn sub(self, earlier: Self) -> Duration {
        self.duration_since(earlier)
    }
}

/// Non-zero epoch bias (10 years in nanoseconds) added to [`nanotime`] so
/// `Instant::now() - duration` never underflows during early process or VM
/// startup (off aarch64 `Instant::elapsed` starts at 0, and freshly booted
/// aarch64 VMs can have small `CNTVCT_EL0`), while preserving >280 years of
/// signed `i64` and >570 years of `u64` headroom.
const NANOTIME_EPOCH_BIAS: u64 = 10 * 365 * 86_400 * 1_000_000_000;

/// Go `nanotime`: monotonic nanoseconds. On aarch64 the generic timer's
/// virtual counter, scaled by its frequency; elsewhere std's clock.
#[cfg(target_arch = "aarch64")]
#[allow(unsafe_code)]
pub fn nanotime() -> u64 {
    static SCALE: std::sync::OnceLock<u128> = std::sync::OnceLock::new();
    let scale = *SCALE.get_or_init(|| {
        let frequency: u64;
        // SAFETY: CNTFRQ_EL0 is readable at EL0 on every aarch64 OS we run on.
        unsafe { std::arch::asm!("mrs {}, cntfrq_el0", out(reg) frequency, options(nomem, nostack)) };
        assert!(frequency != 0, "the generic timer reports no frequency");
        (1_000_000_000u128 << 32) / u128::from(frequency)
    });
    let ticks: u64;
    // SAFETY: CNTVCT_EL0 is readable at EL0 (macOS and Linux enable it).
    unsafe { std::arch::asm!("mrs {}, cntvct_el0", out(reg) ticks, options(nomem, nostack)) };
    NANOTIME_EPOCH_BIAS
        .saturating_add(u64::try_from((u128::from(ticks) * scale) >> 32).unwrap_or(u64::MAX))
}

/// The clock off aarch64: the embedder's ([`set_nanotime_source`]) or
/// std's, fixed by the first read so that no two readings come from
/// different clocks.
#[cfg(not(target_arch = "aarch64"))]
static CLOCK: std::sync::OnceLock<fn() -> u64> = std::sync::OnceLock::new();

/// Installs the embedding process's `nanotime` as this clock, so the client
/// and its embedder read one clock (TiDB's goroutine runtime reads the
/// time-stamp counter where the kernel keeps time by it: 17 ns a read where
/// std's `clock_gettime` takes 31). It must return [`nanotime`]'s units:
/// monotonic nanoseconds well above zero. Refused (`false`) once the clock
/// has been read; on aarch64 the clock is the generic timer, which the
/// embedder reads too, and the source is not needed.
pub fn set_nanotime_source(source: fn() -> u64) -> bool {
    #[cfg(not(target_arch = "aarch64"))]
    {
        CLOCK.set(source).is_ok()
    }
    #[cfg(target_arch = "aarch64")]
    {
        let _ = source;
        false
    }
}

/// Go `nanotime` off aarch64: [`set_nanotime_source`]'s clock, else std's.
#[cfg(not(target_arch = "aarch64"))]
#[inline]
pub fn nanotime() -> u64 {
    (CLOCK.get_or_init(|| std_nanotime as fn() -> u64))()
}

#[cfg(not(target_arch = "aarch64"))]
fn std_nanotime() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    NANOTIME_EPOCH_BIAS.saturating_add(
        u64::try_from(START.get_or_init(std::time::Instant::now).elapsed().as_nanos())
            .unwrap_or(u64::MAX),
    )
}

#[cfg(test)]
mod tests {
    use super::Instant;
    use std::time::Duration;

    /// A clock source offered after the clock has been read is refused:
    /// two readings never come from different clocks.
    #[test]
    fn a_clock_source_installed_after_a_read_is_refused() {
        let before = super::nanotime();
        assert!(!super::set_nanotime_source(|| 1));
        assert!(super::nanotime() >= before);
    }

    /// The fast clock is monotonic and runs at std's rate.
    #[test]
    fn measures_durations_like_std() {
        let (fast, std) = (Instant::now(), std::time::Instant::now());
        std::thread::sleep(Duration::from_millis(20));
        let (fast, std) = (fast.elapsed(), std.elapsed());
        assert!(fast >= Duration::from_millis(20), "{fast:?}");
        let drift = fast.abs_diff(std);
        assert!(drift < Duration::from_millis(2), "fast {fast:?} std {std:?}");
        let later = Instant::now();
        assert!(later >= Instant::now() - Duration::from_secs(1));
        assert_eq!(later - (later + Duration::from_millis(5)), Duration::ZERO);
        assert_eq!((later + Duration::from_millis(5)) - later, Duration::from_millis(5));
    }

    #[test]
    fn subtracting_duration_near_startup_never_underflows() {
        // Go's monotonic clock is signed, so `now - d` is always earlier;
        // an unbiased counter starts at 0 (off aarch64, at process start;
        // on aarch64, at boot) and `now - d` panicked for any `d` longer than
        // that. Five years outlasts every uptime the clock starts from.
        let five_years = Duration::from_secs(5 * 365 * 86_400);
        let now = Instant::now();
        let earlier = now - five_years;
        assert!(earlier < now);
        assert_eq!(now - earlier, five_years);
    }
}
