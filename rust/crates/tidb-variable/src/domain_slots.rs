// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `variable`'s function slots that the domain fills in
//! `initDomainSysVars`: variables whose `SetGlobal` needs the domain call
//! through them, and a slot nobody filled is Go's noop.

use std::sync::{Arc, Weak};
use std::sync::atomic::Ordering::SeqCst;
use tidb_goruntime::sync::{Mutex, MutexGuard, RwLock};
use std::time::Duration;

use crate::error::VarError;

/// Go `variable.SetPDClientDynamicOption`'s function type: the variable's
/// name and its validated value.
pub type PdClientDynamicOption = Arc<dyn Fn(&str, &str) -> Result<(), VarError> + Send + Sync>;

/// Go `variable.SetLowResolutionTSOUpdateInterval`'s function type.
pub type LowResolutionTsoUpdateInterval = Arc<dyn Fn(Duration) -> Result<(), VarError> + Send + Sync>;

static SET_PD_CLIENT_DYNAMIC_OPTION: RwLock<Option<PdClientDynamicOption>> = RwLock::new(None);
/// Every open keyspace has a statistics cache of its own, and the quota is
/// the process's: it holds for each of them.
static STATS_CACHES: Mutex<StatsCaches> = Mutex::new(StatsCaches(Vec::new()));

struct StatsCaches(Vec<Box<dyn StatsCacheSlot>>);

/// Go `variable.SetStatsCacheCapacity`'s function, for one cache.
trait StatsCacheSlot: Send + Sync {
    fn is_open(&self) -> bool;
    fn set_capacity(&self, capacity: i64);
}

struct Slot<T> {
    cache: Weak<T>,
    set_capacity: fn(&T, i64),
}

impl<T: Send + Sync> StatsCacheSlot for Slot<T> {
    fn is_open(&self) -> bool {
        self.cache.strong_count() > 0
    }

    fn set_capacity(&self, capacity: i64) {
        if let Some(cache) = self.cache.upgrade() {
            (self.set_capacity)(&cache, capacity);
        }
    }
}

impl StatsCaches {
    /// The list grows only when more caches are open than ever before: those
    /// of closed keyspaces make room first.
    fn add(&mut self, slot: Box<dyn StatsCacheSlot>) {
        if self.0.len() == self.0.capacity() {
            self.forget_closed();
        }
        self.0.push(slot);
    }

    fn forget_closed(&mut self) {
        self.0.retain(|slot| slot.is_open());
    }

    fn set_capacity(&mut self, capacity: i64) {
        self.forget_closed();
        for slot in &self.0 {
            slot.set_capacity(capacity);
        }
    }
}

/// Go `variable.SetStatsCacheCapacity.Store(&do.setStatsCacheCapacity)`: one
/// more cache, which takes the quota of now: it may have changed since the
/// cache was made.
pub fn add_stats_cache<T: Send + Sync + 'static>(cache: &Arc<T>, set_capacity: fn(&T, i64)) {
    let mut caches = lock_stats_caches();
    set_capacity(cache, tidb_vardef::STATS_CACHE_MEM_QUOTA.load(SeqCst));
    caches.add(Box::new(Slot { cache: Arc::downgrade(cache), set_capacity }));
}

/// Go `(*SetStatsCacheCapacity.Load())(v)`: every cache takes the quota of
/// now.
pub fn stats_cache_capacity() {
    lock_stats_caches().set_capacity(tidb_vardef::STATS_CACHE_MEM_QUOTA.load(SeqCst));
}

fn lock_stats_caches() -> MutexGuard<'static, StatsCaches> {
    STATS_CACHES.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

static SET_LOW_RESOLUTION_TSO_UPDATE_INTERVAL: RwLock<Option<LowResolutionTsoUpdateInterval>> =
    RwLock::new(None);

/// Go `variable.SetPDClientDynamicOption.Store(&do.setPDClientDynamicOption)`.
pub fn set_pd_client_dynamic_option(option: PdClientDynamicOption) {
    *SET_PD_CLIENT_DYNAMIC_OPTION
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(option);
}

/// Go `(*SetPDClientDynamicOption.Load())(name, val)`.
///
/// # Errors
///
/// The domain's refusal.
pub fn pd_client_dynamic_option(name: &str, value: &str) -> Result<(), VarError> {
    let option = SET_PD_CLIENT_DYNAMIC_OPTION
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    option.map_or(Ok(()), |option| option(name, value))
}

/// Go `variable.SetLowResolutionTSOUpdateInterval = do.setLowResolutionTSOUpdateInterval`.
pub fn set_low_resolution_tso_update_interval_func(set: LowResolutionTsoUpdateInterval) {
    *SET_LOW_RESOLUTION_TSO_UPDATE_INTERVAL
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(set);
}

/// Go `if SetLowResolutionTSOUpdateInterval != nil { return SetLowResolutionTSOUpdateInterval(interval) }`.
///
/// # Errors
///
/// The domain's refusal.
pub fn low_resolution_tso_update_interval(interval: Duration) -> Result<(), VarError> {
    let set = SET_LOW_RESOLUTION_TSO_UPDATE_INTERVAL
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    set.map_or(Ok(()), |set| set(interval))
}

/// Go's `EnableDDL` / `DisableDDL` and `EnableStatsOwner` /
/// `DisableStatsOwner` function pairs as one: turns the ownership on or off.
pub type OwnerSwitch = Arc<dyn Fn(bool) -> Result<(), VarError> + Send + Sync>;

static SWITCH_DDL: RwLock<Option<OwnerSwitch>> = RwLock::new(None);
static SWITCH_STATS: RwLock<Option<OwnerSwitch>> = RwLock::new(None);

/// Go `variable.EnableDDL = d.EnableDDL` and `variable.DisableDDL = d.DisableDDL`.
pub fn set_ddl_switch(switch: OwnerSwitch) {
    *SWITCH_DDL.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(switch);
}

/// Go `variable.EnableStatsOwner = do.enableStatsOwner` and
/// `variable.DisableStatsOwner = do.disableStatsOwner`.
pub fn set_stats_owner_switch(switch: OwnerSwitch) {
    *SWITCH_STATS.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(switch);
}

/// Go `switchDDL`: turns DDL on or off in this instance.
///
/// # Errors
///
/// The DDL's refusal.
pub fn switch_ddl(on: bool) -> Result<(), VarError> {
    let switch = SWITCH_DDL.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
    switch.map_or(Ok(()), |switch| switch(on))
}

/// Go `switchStats`: turns the statistics owner on or off in this instance.
///
/// # Errors
///
/// The domain's refusal.
pub fn switch_stats(on: bool) -> Result<(), VarError> {
    let switch = SWITCH_STATS.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
    switch.map_or(Ok(()), |switch| switch(on))
}

static EXTERNAL_TIMESTAMP: RwLock<Option<Arc<dyn crate::vars::ExternalTimestampProvider>>> = RwLock::new(None);

/// Go `variable.SetExternalTimestamp = do.setExternalTimestamp` and
/// `variable.GetExternalTimestamp = do.getExternalTimestamp`
/// (`domain_sysvars.go`).
pub fn set_external_timestamp_funcs(provider: Arc<dyn crate::vars::ExternalTimestampProvider>) {
    *EXTERNAL_TIMESTAMP
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(provider);
}

fn external_timestamp() -> Option<Arc<dyn crate::vars::ExternalTimestampProvider>> {
    EXTERNAL_TIMESTAMP
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// Go `variable.SetExternalTimestamp(ctx, ts)`; no domain filled it: noop.
///
/// # Errors
///
/// The storage refused the timestamp.
pub fn set_external_timestamp(ts: u64) -> Result<(), VarError> {
    external_timestamp().map_or(Ok(()), |provider| provider.set(ts).map_err(VarError::unknown))
}

/// Go `variable.GetExternalTimestamp(ctx)`; no domain filled it: Go's
/// `DefTiDBExternalTS`.
///
/// # Errors
///
/// The storage could not answer.
pub fn get_external_timestamp() -> Result<u64, VarError> {
    external_timestamp().map_or(Ok(0), |provider| provider.get().map_err(VarError::unknown))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keyspaces open and close while the quota stays: what they registered
    /// goes too, and no open one gets its capacity again.
    #[test]
    fn closed_keyspaces_leave_no_statistics_cache_behind() {
        type Cache = std::sync::Mutex<Vec<i64>>;
        let slot = |cache: &Arc<Cache>| {
            let set_capacity: fn(&Cache, i64) = |cache, capacity| cache.lock().unwrap().push(capacity);
            Box::new(Slot { cache: Arc::downgrade(cache), set_capacity })
        };
        let mut caches = StatsCaches(Vec::new());
        let open: Vec<Arc<Cache>> = (0..3).map(|_| Arc::default()).collect();
        for cache in &open {
            caches.add(slot(cache));
        }
        for _ in 0..1000 {
            caches.add(slot(&Arc::default()));
        }
        assert!(caches.0.capacity() <= 8, "{} slots", caches.0.capacity());
        assert!(open.iter().all(|cache| cache.lock().unwrap().is_empty()));
        caches.set_capacity(7);
        assert_eq!(caches.0.len(), 3);
        assert!(open.iter().all(|cache| *cache.lock().unwrap() == [7]));
    }
}
