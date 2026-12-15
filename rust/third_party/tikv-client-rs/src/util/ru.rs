// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::proto::kvrpcpb::{ExecutorInputs, Ruv2};
use crate::util::sync::Mutex;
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
    tikv_ru_v2: AtomicF64,
    /// Whether [`Self::raw_ru_v2`] may hold a value: an empty one is read
    /// without taking its lock.
    has_raw_ru_v2: AtomicBool,
    raw_ru_v2: Mutex<Option<Ruv2>>,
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

    fn raw_ru_v2_cloned(&self) -> Option<Ruv2> {
        if !self.has_raw_ru_v2.load(Ordering::Acquire) {
            return None;
        }
        self.raw_ru_v2.lock().unwrap().clone()
    }

    pub fn cloned(&self) -> Self {
        let raw = self.raw_ru_v2_cloned();
        Self {
            read_ru: AtomicF64::new(self.read_ru()),
            write_ru: AtomicF64::new(self.write_ru()),
            ru_wait_duration: AtomicU64::new(duration_nanos(self.ru_wait_duration())),
            tiflash_ru: AtomicF64::new(self.tiflash_ru()),
            tikv_ru_v2: AtomicF64::new(self.tikv_ru_v2()),
            has_raw_ru_v2: AtomicBool::new(raw.is_some()),
            raw_ru_v2: Mutex::new(raw),
        }
    }

    pub fn merge(&self, other: &Self) {
        let raw = other.raw_ru_v2_cloned();
        self.read_ru.add(other.read_ru());
        self.write_ru.add(other.write_ru());
        self.add_wait_duration(other.ru_wait_duration());
        self.tiflash_ru.add(other.tiflash_ru());
        self.tikv_ru_v2.add(other.tikv_ru_v2());
        self.add_ru_v2(raw.as_ref());
    }

    fn add_wait_duration(&self, duration: Duration) {
        self.ru_wait_duration
            .fetch_add(duration_nanos(duration), Ordering::AcqRel);
    }

    pub fn tikv_ru_v2(&self) -> f64 {
        self.tikv_ru_v2.load()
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

    pub fn add_tikv_ru_v2(&self, delta: f64) {
        if delta != 0.0 {
            self.tikv_ru_v2.add(delta);
        }
    }

    pub fn add_ru_v2(&self, delta: Option<&Ruv2>) {
        let Some(delta) = delta else {
            return;
        };
        let mut raw = self.raw_ru_v2.lock().unwrap();
        match raw.as_mut() {
            Some(current) => merge_ru_v2(current, delta),
            None => *raw = Some(delta.clone()),
        }
        self.has_raw_ru_v2.store(true, Ordering::Release);
    }

    pub fn drain_ru_v2(&self) -> Option<Ruv2> {
        if !self.has_raw_ru_v2.load(Ordering::Acquire) {
            return None;
        }
        self.raw_ru_v2.lock().unwrap().take()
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

fn merge_ru_v2(dst: &mut Ruv2, src: &Ruv2) {
    dst.kv_engine_cache_miss = dst
        .kv_engine_cache_miss
        .wrapping_add(src.kv_engine_cache_miss);
    dst.coprocessor_executor_iterations = dst
        .coprocessor_executor_iterations
        .wrapping_add(src.coprocessor_executor_iterations);
    dst.coprocessor_response_bytes = dst
        .coprocessor_response_bytes
        .wrapping_add(src.coprocessor_response_bytes);
    dst.raftstore_store_write_trigger_wb_bytes = dst
        .raftstore_store_write_trigger_wb_bytes
        .wrapping_add(src.raftstore_store_write_trigger_wb_bytes);
    dst.storage_processed_keys_batch_get = dst
        .storage_processed_keys_batch_get
        .wrapping_add(src.storage_processed_keys_batch_get);
    dst.storage_processed_keys_get = dst
        .storage_processed_keys_get
        .wrapping_add(src.storage_processed_keys_get);
    dst.read_rpc_count = dst.read_rpc_count.wrapping_add(src.read_rpc_count);
    dst.write_rpc_count = dst.write_rpc_count.wrapping_add(src.write_rpc_count);
    if let Some(src) = &src.executor_inputs {
        let dst = dst
            .executor_inputs
            .get_or_insert_with(ExecutorInputs::default);
        dst.tikv_coprocessor_executor_work_total_batch_index_scan = dst
            .tikv_coprocessor_executor_work_total_batch_index_scan
            .wrapping_add(src.tikv_coprocessor_executor_work_total_batch_index_scan);
        dst.tikv_coprocessor_executor_work_total_batch_table_scan = dst
            .tikv_coprocessor_executor_work_total_batch_table_scan
            .wrapping_add(src.tikv_coprocessor_executor_work_total_batch_table_scan);
        dst.tikv_coprocessor_executor_work_total_batch_selection = dst
            .tikv_coprocessor_executor_work_total_batch_selection
            .wrapping_add(src.tikv_coprocessor_executor_work_total_batch_selection);
        dst.tikv_coprocessor_executor_work_total_batch_top_n = dst
            .tikv_coprocessor_executor_work_total_batch_top_n
            .wrapping_add(src.tikv_coprocessor_executor_work_total_batch_top_n);
        dst.tikv_coprocessor_executor_work_total_batch_limit = dst
            .tikv_coprocessor_executor_work_total_batch_limit
            .wrapping_add(src.tikv_coprocessor_executor_work_total_batch_limit);
        dst.tikv_coprocessor_executor_work_total_batch_simple_aggr = dst
            .tikv_coprocessor_executor_work_total_batch_simple_aggr
            .wrapping_add(src.tikv_coprocessor_executor_work_total_batch_simple_aggr);
        dst.tikv_coprocessor_executor_work_total_batch_fast_hash_aggr = dst
            .tikv_coprocessor_executor_work_total_batch_fast_hash_aggr
            .wrapping_add(src.tikv_coprocessor_executor_work_total_batch_fast_hash_aggr);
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
        details.add_tikv_ru_v2(5.0);
        details.add_ru_v2(Some(&Ruv2 {
            read_rpc_count: 1,
            ..Default::default()
        }));
        let cloned = details.cloned();
        assert_eq!(cloned.read_ru(), 4.0);
        assert_eq!(cloned.write_ru(), 6.0);
        assert_eq!(cloned.tiflash_ru(), 7.0);
        assert_eq!(cloned.tikv_ru_v2(), 5.0);
        assert_eq!(cloned.drain_ru_v2().unwrap().read_rpc_count, 1);
        assert_eq!(details.drain_ru_v2().unwrap().read_rpc_count, 1);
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
        details.add_tikv_ru_v2(5.0);
        details.add_ru_v2(Some(&Ruv2 {
            read_rpc_count: 7,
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
                worker.tikv_ru_v2(),
                worker.drain_ru_v2().unwrap().read_rpc_count,
            ))
            .unwrap();
        });
        assert_eq!(
            receive.recv_timeout(StdDuration::from_secs(2)).unwrap(),
            (2.0, 4.0, Duration::from_millis(6), 10.0, 14)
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
