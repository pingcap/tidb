// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::proto::kvrpcpb::Ruv2;
use crate::proto::resource_manager::Consumption;

/// Go `uatomic.Float64`: an `f64` updated by compare-and-swap.
#[derive(Default)]
struct AtomicF64(AtomicU64);

impl AtomicF64 {
    fn new(value: f64) -> Self {
        Self(AtomicU64::new(value.to_bits()))
    }

    fn load(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::Acquire))
    }

    /// Go `Float64.Add`.
    fn add(&self, delta: f64) {
        let mut current = self.0.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(current) + delta).to_bits();
            match self.0.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }
}

impl fmt::Debug for AtomicF64 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.load().fmt(formatter)
    }
}

/// Concurrent resource-unit details accumulated by TiKV responses: Go
/// `RUDetails`, whose counters are `uatomic.Float64` / `uatomic.Duration`
/// (a fresh value per statement, so no lock is set up for each).
#[derive(Debug, Default)]
pub struct RuDetails {
    read_ru: AtomicF64,
    write_ru: AtomicF64,
    /// Go `uatomic.Duration`, in nanoseconds.
    ru_wait_duration: AtomicU64,
    tiflash_ru: AtomicF64,
    /// The TiKV coprocessor response bytes TiDB has not drained yet.
    coprocessor_response_bytes: AtomicU64,
}

fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl RuDetails {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_with(read_ru: f64, write_ru: f64, wait_duration: Duration) -> Self {
        Self {
            read_ru: AtomicF64::new(read_ru),
            write_ru: AtomicF64::new(write_ru),
            ru_wait_duration: AtomicU64::new(duration_nanos(wait_duration)),
            ..Self::default()
        }
    }

    pub fn cloned(&self) -> Self {
        Self {
            read_ru: AtomicF64::new(self.read_ru()),
            write_ru: AtomicF64::new(self.write_ru()),
            ru_wait_duration: AtomicU64::new(duration_nanos(self.ru_wait_duration())),
            tiflash_ru: AtomicF64::new(self.tiflash_ru()),
            coprocessor_response_bytes: AtomicU64::new(self.coprocessor_response_bytes.load(Ordering::Acquire)),
        }
    }

    pub fn merge(&self, other: &Self) {
        self.read_ru.add(other.read_ru());
        self.write_ru.add(other.write_ru());
        self.add_wait_duration(other.ru_wait_duration());
        self.tiflash_ru.add(other.tiflash_ru());
        self.coprocessor_response_bytes
            .fetch_add(other.coprocessor_response_bytes.load(Ordering::Acquire), Ordering::AcqRel);
    }

    fn add_wait_duration(&self, duration: Duration) {
        self.ru_wait_duration
            .fetch_add(duration_nanos(duration), Ordering::AcqRel);
    }

    /// Source `RUDetails.RRU`.
    pub fn read_ru(&self) -> f64 {
        self.read_ru.load()
    }

    /// Source `RUDetails.WRU`.
    pub fn write_ru(&self) -> f64 {
        self.write_ru.load()
    }

    /// Source `RUDetails.RUWaitDuration`.
    pub fn ru_wait_duration(&self) -> Duration {
        Duration::from_nanos(self.ru_wait_duration.load(Ordering::Acquire))
    }

    pub fn tiflash_ru(&self) -> f64 {
        self.tiflash_ru.load()
    }

    /// Source `RUDetails.Update`: accumulate resource-controller consumption
    /// and the time spent waiting for resource tokens.
    pub fn update(&self, consumption: &Consumption, wait_duration: Duration) {
        self.read_ru.add(consumption.r_r_u);
        self.write_ru.add(consumption.w_r_u);
        self.add_wait_duration(wait_duration);
    }

    pub fn update_tiflash(&self, consumption: &Consumption) {
        self.read_ru.add(consumption.r_r_u);
        self.write_ru.add(consumption.w_r_u);
        self.tiflash_ru.add(consumption.r_r_u + consumption.w_r_u);
    }

    /// Go `AddRUV2`: accumulates the RU v2 field TiDB needs.
    pub fn add_ru_v2(&self, delta: Option<&Ruv2>) {
        let bytes = delta.map_or(0, |delta| delta.coprocessor_response_bytes);
        if bytes != 0 {
            self.coprocessor_response_bytes.fetch_add(bytes, Ordering::AcqRel);
        }
    }

    /// Go `DrainRUV2`: returns the accumulated RU v2 field and clears it.
    pub fn drain_ru_v2(&self) -> Option<Ruv2> {
        // An empty counter is read without writing its cache line.
        if self.coprocessor_response_bytes.load(Ordering::Acquire) == 0 {
            return None;
        }
        let bytes = self.coprocessor_response_bytes.swap(0, Ordering::AcqRel);
        (bytes != 0).then(|| Ruv2 {
            coprocessor_response_bytes: bytes,
            ..Default::default()
        })
    }
}

impl fmt::Display for RuDetails {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "RRU:{}, WRU:{}, WaitDuration:{}",
            go_fixed_float(self.read_ru()),
            go_fixed_float(self.write_ru()),
            crate::util::format_duration(self.ru_wait_duration())
        )
    }
}

fn go_fixed_float(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "+Inf".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        format!("{value:.6}")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{mpsc, Arc};
    use std::time::Duration as StdDuration;

    use super::*;

    #[test]
    fn source_resource_consumption_updates_accumulate() {
        let details = RuDetails::new();
        details.update(
            &Consumption {
                r_r_u: 1.5,
                w_r_u: 2.25,
                ..Default::default()
            },
            Duration::from_millis(3),
        );
        details.update(
            &Consumption {
                r_r_u: 0.5,
                w_r_u: 0.75,
                ..Default::default()
            },
            Duration::from_millis(5),
        );
        assert_eq!(details.read_ru(), 2.0);
        assert_eq!(details.write_ru(), 3.0);
        assert_eq!(details.ru_wait_duration(), Duration::from_millis(8));
    }

    #[test]
    fn source_clone_merge_tiflash_and_string_contract() {
        let details = RuDetails::new_with(1.0, 2.0, Duration::from_millis(3));
        details.update_tiflash(&Consumption {
            r_r_u: 3.0,
            w_r_u: 4.0,
            ..Default::default()
        });
        details.add_ru_v2(Some(&Ruv2 {
            coprocessor_response_bytes: 1,
            ..Default::default()
        }));
        let cloned = details.cloned();
        assert_eq!(cloned.read_ru(), 4.0);
        assert_eq!(cloned.write_ru(), 6.0);
        assert_eq!(cloned.tiflash_ru(), 7.0);
        assert_eq!(cloned.drain_ru_v2().unwrap().coprocessor_response_bytes, 1);
        assert_eq!(details.drain_ru_v2().unwrap().coprocessor_response_bytes, 1);
        assert_eq!(
            details.to_string(),
            "RRU:4.000000, WRU:6.000000, WaitDuration:3ms"
        );

        let merged = RuDetails::new();
        merged.merge(&details);
        assert_eq!(merged.read_ru(), 4.0);
        assert_eq!(merged.write_ru(), 6.0);
        assert_eq!(merged.tiflash_ru(), 7.0);
    }

    #[test]
    fn source_uncovered_self_merge_matches_atomic_go_implementation() {
        let details = Arc::new(RuDetails::new_with(1.0, 2.0, Duration::from_millis(3)));
        details.add_ru_v2(Some(&Ruv2 {
            coprocessor_response_bytes: 7,
            ..Default::default()
        }));
        let worker = details.clone();
        let (send, receive) = mpsc::channel();
        std::thread::spawn(move || {
            worker.merge(&worker);
            send.send((
                worker.read_ru(),
                worker.write_ru(),
                worker.ru_wait_duration(),
                worker.drain_ru_v2().unwrap().coprocessor_response_bytes,
            ))
            .unwrap();
        });
        assert_eq!(
            receive.recv_timeout(StdDuration::from_secs(2)).unwrap(),
            (2.0, 4.0, Duration::from_millis(6), 14)
        );
    }

    #[test]
    fn source_uncovered_string_uses_go_special_float_spellings() {
        let details = RuDetails::new_with(f64::INFINITY, f64::NEG_INFINITY, Duration::ZERO);
        assert_eq!(details.to_string(), "RRU:+Inf, WRU:-Inf, WaitDuration:0s");
        let nan = RuDetails::new_with(f64::NAN, 0.0, Duration::ZERO);
        assert_eq!(nan.to_string(), "RRU:NaN, WRU:0.000000, WaitDuration:0s");
    }
}
