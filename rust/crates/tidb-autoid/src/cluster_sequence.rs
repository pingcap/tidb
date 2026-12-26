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

//! The cluster tier's home for one sequence's stored counter: Go's meta fields
//! `SequenceValue` and `SequenceCycle`, read and written in a transaction of
//! the reservation's OWN.
//!
//! This is [`crate::cluster_auto_id`]'s shape applied to sequences: Go puts a
//! sequence's counter in meta and reserves from it inside `kv.RunInNewTxn`
//! (`autoid.alloc4Sequence`), so two TiDB nodes hand out disjoint batches of
//! the same ladder only because a reservation is one committed meta write.
//! The allocation rules -- which value comes next, when the ladder wraps --
//! stay in [`crate::sequence`]; what changes here is only WHERE the
//! number lives.
//!
//! Go reads and writes the counter through `AutoIDAccessor`s:
//!
//! * `acc.SequenceValue().Get()` / `.Inc(delta)` -- the batch end;
//! * `acc.SequenceCycle().Get()` / `.Put(round)` -- how many times `CYCLE`
//!   wrapped (the round picks the congruence offset after a wrap).
//!
//! A missing field reads as zero (`TxStructure.HGetInt64`). Go advances with
//! an atomic `Inc`; this tier computes the absolute end from its read snapshot
//! and commits it as one optimistic mutation, losing prewrite races to a
//! re-read -- which is what keeps two nodes' ranges disjoint.

use tidb_model::table::SequenceInfo;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::sequence::{
    calc_sequence_batch_size, get_offset, SequenceCounter, SequenceError,
};
use tidb_tablecodec::table_key::encode_meta_key;
use tidb_kv::kv_storage::Storage;
use tidb_log::{Field, Value};
use tidb_meta::key;
use tidb_metrics::meta::{observe_operation, AUTOID_OPERATION_DURATION, GLOBAL_AUTO_ID, TABLE_AUTO_ID_ALLOC, TABLE_AUTO_ID_REBASE};

use crate::autoid_errors::ERR_AUTOINC_READ_FAILED;
use crate::counter_txn::run_counter_txn;

/// One sequence's shared counter over the cluster meta keys.
pub struct ClusterSequenceCounter {
    opener: Arc<dyn Storage>,
    db_id: i64,
    table_id: i64,
    /// Go's `SEV:<tableID>` field under the database hash key: the batch end.
    value_key: Vec<u8>,
    /// Go's `SEC:<tableID>` field under the same hash key; written only when
    /// the sequence cycles.
    cycle_key: Vec<u8>,
    timeout: Duration,
}

impl std::fmt::Debug for ClusterSequenceCounter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClusterSequenceCounter")
            .field("value_key", &self.value_key)
            .finish_non_exhaustive()
    }
}

impl ClusterSequenceCounter {
    /// The counter for sequence `table_id` stored in database `db_id`.
    #[must_use]
    pub fn new(
        opener: Arc<dyn Storage>,
        db_id: i64,
        table_id: i64,
        timeout: Duration,
    ) -> Self {
        ClusterSequenceCounter {
            opener,
            db_id,
            table_id,
            value_key: encode_meta_key(&key::db_key(db_id), &key::sequence_key(table_id)),
            cycle_key: encode_meta_key(
                &key::db_key(db_id),
                &key::sequence_cycle_key(table_id),
            ),
            timeout,
        }
    }

    /// As a [`SequenceCounter`] a catalog entry can be given.
    #[must_use]
    pub fn shared(self) -> Arc<dyn SequenceCounter> {
        Arc::new(self)
    }
}

/// Go `ErrAutoincReadFailed` of `CalcSequenceBatchSize`.
fn run_out() -> tidb_terror::MysqlError {
    tidb_terror::MysqlError::from_terror(&ERR_AUTOINC_READ_FAILED)
}

impl SequenceCounter for ClusterSequenceCounter {
    fn next_global_auto_id(&self) -> Result<i64, SequenceError> {
        let start_time = Instant::now();
        let stored = run_counter_txn(&*self.opener, self.timeout, None, |txn| txn.get_counter(&self.value_key));
        observe_operation(&AUTOID_OPERATION_DURATION, GLOBAL_AUTO_ID, &stored, start_time);
        Ok(stored?.wrapping_add(1))
    }

    /// Go `alloc4Sequence`.
    fn alloc_seq_cache(&self, info: &SequenceInfo) -> Result<(i64, i64, i64), SequenceError> {
        let cache_size = if info.cache { info.cache_value } else { 1 };
        let start_time = Instant::now();
        let result = run_counter_txn(&*self.opener, self.timeout, None, |txn| {
            // The real offset is the wrapped-to bound once `CYCLE` has
            // wrapped at least once.
            let mut round = if info.cycle { txn.get_counter(&self.cycle_key)? } else { 0 };
            let mut offset = get_offset(info, round);
            let mut new_base = txn.get_counter(&self.value_key)?;
            let batch = |base, offset| {
                calc_sequence_batch_size(base, cache_size, info.increment, offset, info.min_value, info.max_value)
            };
            let step = match batch(new_base, offset) {
                Some(step) => step,
                None if !info.cycle => return Err(run_out()),
                None => {
                    // Go resets the counter one step OUTSIDE the wrapped-to
                    // bound, PUTs it together with the bumped round, then
                    // recomputes -- all inside this one reservation.
                    (new_base, offset) = if info.increment > 0 {
                        (info.min_value.wrapping_sub(1), info.min_value)
                    } else {
                        (info.max_value.wrapping_add(1), info.max_value)
                    };
                    round += 1;
                    txn.set_counter(&self.cycle_key, round)?;
                    batch(new_base, offset).ok_or_else(run_out)?
                }
            };
            let delta = if info.increment > 0 { step } else { -step };
            // Go `HInc`: `base += step` in int64, which wraps.
            let new_end = new_base.wrapping_add(delta);
            txn.set_counter(&self.value_key, new_end)?;
            Ok((new_base, new_end, round))
        });
        observe_operation(&AUTOID_OPERATION_DURATION, TABLE_AUTO_ID_ALLOC, &result, start_time);
        let (new_base, new_end, round) = result.map_err(|error| {
            if error.equal(&ERR_AUTOINC_READ_FAILED) {
                SequenceError::RunOut
            } else {
                SequenceError::Store(error)
            }
        })?;
        tidb_logutil::bg_logger().debug(
            "alloc sequence value",
            &[
                Field::new(" from value", Value::U64(new_base as u64)),
                Field::new("to value", Value::U64(new_end as u64)),
                Field::new("table ID", Value::I64(self.table_id)),
                Field::new("database ID", Value::I64(self.db_id)),
            ],
        );
        Ok((new_base, new_end, round))
    }

    /// Go `rebase4Sequence`.
    fn rebase_seq(&self, info: &SequenceInfo, required: i64) -> Result<(i64, bool), SequenceError> {
        let start_time = Instant::now();
        let already_satisfied = run_counter_txn(&*self.opener, self.timeout, None, |txn| {
            let current_end = txn.get_counter(&self.value_key)?;
            let satisfied = if info.increment > 0 { current_end >= required } else { current_end <= required };
            if !satisfied {
                txn.set_counter(&self.value_key, required)?;
            }
            Ok(satisfied)
        });
        observe_operation(&AUTOID_OPERATION_DURATION, TABLE_AUTO_ID_REBASE, &already_satisfied, start_time);
        Ok(if already_satisfied? { (0, true) } else { (required, false) })
    }
}
