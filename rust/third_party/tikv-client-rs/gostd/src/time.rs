// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `time`: the monotonic clock, `Duration.String` and `ParseDuration`.
//! [`Instant`] is `time.Now()`'s monotonic reading for code that only
//! measures durations. It reads the generic timer's counter on aarch64
//! (about 1 ns) where `std::time::Instant::now` costs about 20 ns on macOS;
//! a statement and its RPCs read the clock dozens of times. It is a type of
//! its own, so it never mixes with std's.

use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

/// Go `time.Unix()` of `time`: seconds since 1970, negative before it.
#[must_use]
pub fn unix(time: SystemTime) -> i64 {
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(since) => i64::try_from(since.as_secs()).unwrap_or(i64::MAX),
        Err(before) => -i64::try_from(before.duration().as_secs()).unwrap_or(i64::MAX),
    }
}

/// Go `time.Now().Unix()`.
#[must_use]
pub fn unix_now() -> i64 {
    unix(SystemTime::now())
}

/// A monotonic instant in [`nanotime`] nanoseconds, with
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
/// aarch64 VMs can have small `CNTVCT_EL0`), and `nanotime()` never returns 0.
const NANOTIME_EPOCH_BIAS: u64 = 10 * 365 * 86_400 * 1_000_000_000;

/// Go `nanotime`: a monotonic clock in nanoseconds, cheap enough to read on
/// every goroutine resume. On aarch64 it reads the generic timer's virtual
/// counter directly (~1 ns): `Instant::now` on macOS goes through
/// `clock_gettime_nsec_np` (~22 ns) and `mach_absolute_time` serializes the
/// pipeline first (`isb`, ~30 ns), which scheduler accounting does not need.
#[cfg(target_arch = "aarch64")]
pub fn nanotime() -> u64 {
    // Nanoseconds per tick as 32.32 fixed point: a multiply, not a 128-bit
    // division (a library call) per read.
    static SCALE: OnceLock<u128> = OnceLock::new();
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

/// Go `nanotime` on x86-64 Linux: the time-stamp counter read directly
/// (`rdtsc`), where the kernel itself keeps time by it, scaled by a rate
/// measured against [`std::time::Instant`] once: 17 ns a read on a 2-vCPU
/// KVM guest, where `Instant::now` (the vDSO's `clock_gettime`, on every
/// resume, spawn and spin check) took 31. The kernel's own choice is the
/// test: it runs on the `tsc` clocksource only when the counter is
/// invariant and in step across CPUs, which a monotonic clock read on any
/// worker needs. Elsewhere (another clocksource, no invariant TSC, `rdtsc`
/// disabled for the process, `TIDB_GOROUTINE_NO_TSC` set) it is
/// `Instant`-based. The rate is measured once, so a guest live-migrated to
/// a host of another TSC rate without TSC scaling would drift; the kernel
/// leaves the `tsc` clocksource there too.
#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
pub fn nanotime() -> u64 {
    match tsc::clock() {
        Some(clock) => clock.now(),
        None => instant_nanotime(),
    }
}

#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
mod tsc {
    use std::sync::OnceLock;

    /// TSC ticks to nanoseconds: `base_ns + (tsc - base_tsc) * scale >> 32`.
    pub(super) struct Clock {
        base_tsc: u64,
        base_ns: u64,
        /// Nanoseconds per tick as 32.32 fixed point.
        scale: u128,
    }

    impl Clock {
        pub(super) fn now(&self) -> u64 {
            let ticks = read().saturating_sub(self.base_tsc);
            self.base_ns
                .saturating_add(u64::try_from((u128::from(ticks) * self.scale) >> 32).unwrap_or(u64::MAX))
        }
    }

    fn read() -> u64 {
        // SAFETY: `rdtsc` exists on every x86-64 CPU; `trusted` checked it
        // is enabled for this process (`PR_GET_TSC`) before any read.
        unsafe { std::arch::x86_64::_rdtsc() }
    }

    /// The kernel keeps time by an invariant, synchronized TSC.
    fn trusted() -> bool {
        if std::env::var_os("TIDB_GOROUTINE_NO_TSC").is_some() {
            return false;
        }
        let clocksource = std::fs::read_to_string("/sys/devices/system/clocksource/clocksource0/current_clocksource");
        if clocksource.as_deref().map(str::trim).ok() != Some("tsc") {
            return false;
        }
        let Ok(cpuinfo) = std::fs::read_to_string("/proc/cpuinfo") else { return false };
        let flags = cpuinfo.lines().find(|line| line.starts_with("flags")).unwrap_or_default();
        let has = |flag: &str| flags.split_whitespace().any(|word| word == flag);
        if !(has("constant_tsc") && has("nonstop_tsc")) {
            return false;
        }
        // A process (a sandbox's seccomp profile, `prctl(PR_SET_TSC)`) may
        // make `rdtsc` fault instead.
        let mut state: libc::c_int = 0;
        // SAFETY: PR_GET_TSC writes one int through the pointer given.
        let got = unsafe { libc::prctl(libc::PR_GET_TSC, std::ptr::from_mut(&mut state)) };
        got == 0 && state == libc::PR_TSC_ENABLE
    }

    /// One TSC reading paired with an `Instant` one: the `Instant` read is
    /// bracketed by two TSC reads and the pair is kept only when they are
    /// close (the thread was not preempted in between), at their midpoint.
    fn pair() -> Option<(u64, u64)> {
        // ~2 us at 2 GHz; an undisturbed bracket is a few hundred ticks.
        const TIGHT: u64 = 4_000;
        (0..64).find_map(|_| {
            let before = read();
            let nanos = super::instant_nanotime();
            let after = read();
            (after >= before && after - before <= TIGHT).then(|| (before + (after - before) / 2, nanos))
        })
    }

    /// The calibrated clock, or `None` where the TSC is not trusted or no
    /// clean calibration was had. The rate is measured over ~2 ms against
    /// `Instant` (one time, at the first read) between two bracketed pairs
    /// ([`pair`]), so a preemption anywhere in the window does not skew it;
    /// its error is a few parts in 10^5. The clock starts where the `Instant`
    /// one stands, so the switch keeps it monotonic.
    pub(super) fn clock() -> Option<&'static Clock> {
        static CLOCK: OnceLock<Option<Clock>> = OnceLock::new();
        CLOCK
            .get_or_init(|| {
                if !trusted() {
                    return None;
                }
                let (tsc0, ns0) = pair()?;
                while super::instant_nanotime().saturating_sub(ns0) < 2_000_000 {
                    std::hint::spin_loop();
                }
                let (tsc1, ns1) = pair()?;
                let (ticks, nanos) = (tsc1.checked_sub(tsc0)?, ns1.checked_sub(ns0)?);
                // 100 MHz to 10 GHz, or the readings are not to be trusted.
                if ticks < nanos / 10 || ticks > nanos.saturating_mul(10) {
                    return None;
                }
                let scale = (u128::from(nanos) << 32) / u128::from(ticks);
                // Anchored at a fresh `Instant` read, past every value the
                // fallback returned before the switch.
                let (base_tsc, base_ns) = pair()?;
                Some(Clock { base_tsc, base_ns, scale })
            })
            .as_ref()
    }
}

/// Go `nanotime` ([`std::time::Instant`]-based off aarch64 and x86-64 Linux).
#[cfg(not(any(target_arch = "aarch64", all(target_arch = "x86_64", target_os = "linux"))))]
pub fn nanotime() -> u64 {
    instant_nanotime()
}

/// [`nanotime`] from [`std::time::Instant`].
#[cfg(not(target_arch = "aarch64"))]
#[cold]
#[inline(never)]
fn instant_nanotime() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    NANOTIME_EPOCH_BIAS.saturating_add(
        u64::try_from(START.get_or_init(std::time::Instant::now).elapsed().as_nanos())
            .unwrap_or(u64::MAX),
    )
}

/// Go `time.Duration.String()`: renders `d` nanoseconds the way Go does
/// (`"0s"`, `"1.5s"`, `"1m30s"`, `"1h1m1s"`, sub-second `ns`/`µs`/`ms`).
#[must_use]
pub fn format_go_duration(d: i64) -> String {
    format_duration_into(d, &mut [0; 32]).to_owned()
}

fn format_duration_into(d: i64, buffer: &mut [u8; 32]) -> &str {
    if d == 0 {
        return "0s";
    }
    // Go writes the fractional digits from the end of the buffer so it can
    // skip trailing zeroes. Thirty-two bytes hold even i64::MIN.
    let mut start = buffer.len();
    let magnitude = d.unsigned_abs();
    if magnitude < 1_000_000_000 {
        let (unit, precision) = if magnitude < 1_000 {
            ("ns", 0)
        } else if magnitude < 1_000_000 {
            ("µs", 3)
        } else {
            ("ms", 6)
        };
        start -= unit.len();
        buffer[start..].copy_from_slice(unit.as_bytes());
        let integer = prepend_fraction(buffer, &mut start, magnitude, precision);
        prepend_integer(buffer, &mut start, integer);
    } else {
        prepend_byte(buffer, &mut start, b's');
        let seconds = prepend_fraction(buffer, &mut start, magnitude, 9);
        prepend_integer(buffer, &mut start, seconds % 60);
        let minutes = seconds / 60;
        if minutes != 0 {
            prepend_byte(buffer, &mut start, b'm');
            prepend_integer(buffer, &mut start, minutes % 60);
            let hours = minutes / 60;
            if hours != 0 {
                prepend_byte(buffer, &mut start, b'h');
                prepend_integer(buffer, &mut start, hours);
            }
        }
    }
    if d < 0 {
        prepend_byte(buffer, &mut start, b'-');
    }
    std::str::from_utf8(&buffer[start..]).expect("duration digits and units are UTF-8")
}

fn prepend_byte(buffer: &mut [u8; 32], start: &mut usize, byte: u8) {
    *start -= 1;
    buffer[*start] = byte;
}

fn prepend_integer(buffer: &mut [u8; 32], start: &mut usize, mut value: u64) {
    loop {
        prepend_byte(buffer, start, b'0' + (value % 10) as u8);
        value /= 10;
        if value == 0 {
            break;
        }
    }
}

fn prepend_fraction(
    buffer: &mut [u8; 32],
    start: &mut usize,
    mut value: u64,
    precision: usize,
) -> u64 {
    let end = *start;
    for _ in 0..precision {
        let digit = (value % 10) as u8;
        if digit != 0 || *start != end {
            prepend_byte(buffer, start, b'0' + digit);
        }
        value /= 10;
    }
    if *start != end {
        prepend_byte(buffer, start, b'.');
    }
    value
}

/// Appends [`format_go_duration`] of `d` without allocating.
pub fn append_go_duration(output: &mut String, d: i64) {
    output.push_str(format_duration_into(d, &mut [0; 32]));
}

/// Go `time.ParseDuration`, in nanoseconds.
///
/// # Errors
/// Go's message for the text.
pub fn parse_duration(original: &str) -> Result<i64, String> {
    const LIMIT: u64 = 1 << 63;
    let invalid = || format!("time: invalid duration {}", quote(original.as_bytes()));
    let mut s = original.as_bytes();
    let mut total: u64 = 0;
    let mut negative = false;
    if let Some(&c) = s.first() {
        if c == b'-' || c == b'+' {
            negative = c == b'-';
            s = &s[1..];
        }
    }
    if s == b"0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(invalid());
    }
    while !s.is_empty() {
        let mut fraction: u64 = 0;
        let mut scale: f64 = 1.0;
        if !(s[0] == b'.' || s[0].is_ascii_digit()) {
            return Err(invalid());
        }
        // Consume [0-9]*.
        let before = s.len();
        let (mut value, rest) = leading_int(s).ok_or_else(invalid)?;
        s = rest;
        let pre = before != s.len();
        // Consume (\.[0-9]*)?.
        let mut post = false;
        if s.first() == Some(&b'.') {
            s = &s[1..];
            let before = s.len();
            let (f, sc, rest) = leading_fraction(s);
            fraction = f;
            scale = sc;
            s = rest;
            post = before != s.len();
        }
        if !pre && !post {
            return Err(invalid());
        }
        // Consume the unit.
        let mut i = 0;
        while i < s.len() {
            let c = s[i];
            if c == b'.' || c.is_ascii_digit() {
                break;
            }
            i += 1;
        }
        if i == 0 {
            return Err(format!(
                "time: missing unit in duration {}",
                quote(original.as_bytes())
            ));
        }
        let unit_text = &s[..i];
        s = &s[i..];
        let unit: u64 = match unit_text {
            b"ns" => 1,
            b"us" => 1_000,
            // U+00B5 micro sign and U+03BC Greek mu.
            [0xc2, 0xb5, b's'] | [0xce, 0xbc, b's'] => 1_000,
            b"ms" => 1_000_000,
            b"s" => 1_000_000_000,
            b"m" => 60 * 1_000_000_000,
            b"h" => 3_600 * 1_000_000_000,
            _ => {
                return Err(format!(
                    "time: unknown unit {} in duration {}",
                    quote(unit_text),
                    quote(original.as_bytes())
                ))
            }
        };
        if value > LIMIT / unit {
            return Err(invalid());
        }
        value *= unit;
        if fraction > 0 {
            // float64 is needed to be nanosecond accurate for fractions of hours.
            value = value.wrapping_add((fraction as f64 * (unit as f64 / scale)) as u64);
            if value > LIMIT {
                return Err(invalid());
            }
        }
        total = total.wrapping_add(value);
        if total > LIMIT {
            return Err(invalid());
        }
    }
    if negative {
        return Ok((total as i64).wrapping_neg());
    }
    if total > LIMIT - 1 {
        return Err(invalid());
    }
    Ok(total as i64)
}

/// Go `leadingInt`; `None` reports overflow.
fn leading_int(s: &[u8]) -> Option<(u64, &[u8])> {
    let mut i = 0;
    let mut x: u64 = 0;
    while i < s.len() {
        let c = s[i];
        if !c.is_ascii_digit() {
            break;
        }
        if x > (1 << 63) / 10 {
            return None;
        }
        x = x * 10 + u64::from(c - b'0');
        if x > 1 << 63 {
            return None;
        }
        i += 1;
    }
    Some((x, &s[i..]))
}

/// Go `leadingFraction`: overflowing digits are consumed but ignored.
fn leading_fraction(s: &[u8]) -> (u64, f64, &[u8]) {
    let mut i = 0;
    let mut x: u64 = 0;
    let mut scale = 1.0;
    let mut overflow = false;
    while i < s.len() {
        let c = s[i];
        if !c.is_ascii_digit() {
            break;
        }
        i += 1;
        if overflow {
            continue;
        }
        if x > ((1u64 << 63) - 1) / 10 {
            overflow = true;
            continue;
        }
        let y = x * 10 + u64::from(c - b'0');
        if y > 1 << 63 {
            overflow = true;
            continue;
        }
        x = y;
        scale *= 10.0;
    }
    (x, scale, &s[i..])
}

/// Go's `quote` of package time: control characters and every byte beyond
/// ASCII are written in hexadecimal.
fn quote(text: &[u8]) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for &byte in text {
        match byte {
            b'"' | b'\\' => out.extend(['\\', char::from(byte)]),
            b' '..=0x7f => out.push(char::from(byte)),
            _ => out.push_str(&format!("\\x{byte:02x}")),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::Instant;
    use std::time::Duration;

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

    /// Go's own answers.
    #[test]
    fn parse_duration_as_go() {
        for (text, answer) in [
            ("0", Ok(0)),
            ("1.5h", Ok(5_400_000_000_000)),
            ("-1m2.5s", Ok(-62_500_000_000)),
            ("+3us", Ok(3_000)),
            ("1\u{b5}s", Ok(1_000)),
            ("1\u{3bc}s", Ok(1_000)),
            (".5s", Ok(500_000_000)),
            ("1.s", Ok(1_000_000_000)),
            ("", Err(r#"time: invalid duration """#)),
            ("-", Err(r#"time: invalid duration "-""#)),
            (".", Err(r#"time: invalid duration ".""#)),
            ("3", Err(r#"time: missing unit in duration "3""#)),
            ("1d", Err(r#"time: unknown unit "d" in duration "1d""#)),
            ("1\u{b5}z", Err(r#"time: unknown unit "\xc2\xb5z" in duration "1\xc2\xb5z""#)),
            ("x\"\\\u{1}\u{7f}", Err("time: invalid duration \"x\\\"\\\\\\x01\u{7f}\"")),
            ("9223372036854775807ns", Ok(i64::MAX)),
            ("9223372036854775808ns", Err(r#"time: invalid duration "9223372036854775808ns""#)),
            ("-9223372036854775808ns", Ok(i64::MIN)),
            ("9223372036.9s", Err(r#"time: invalid duration "9223372036.9s""#)),
            ("5000000h5000000h5000000h5000000h", Err(r#"time: invalid duration "5000000h5000000h5000000h5000000h""#)),
            ("1e3s", Err(r#"time: unknown unit "e" in duration "1e3s""#)),
        ] {
            assert_eq!(super::parse_duration(text), answer.map_err(str::to_owned), "{text:?}");
        }
    }
}
