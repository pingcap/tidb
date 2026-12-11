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

//! Go `pkg/util/execdetails/tiflash_execution_units.go`: raw TiFlash MPP
//! evidence for statement RU, kept apart from EXPLAIN's summaries.

use std::collections::HashSet;

use tidb_proto::tipb::executor_execution_summary::DetailInfo;
use tidb_proto::tipb::TiFlashHashTableSizeKind;
use tidb_proto::ExecutorExecutionSummary;

use crate::runtime_stats::{get_plan_id_from_execution_summary, RuntimeStatsColl};

/// Go `TiFlashUnitFields`: presence in received summaries, not task
/// coverage.
pub type TiFlashUnitFields = u8;

/// Go `TiFlashUnitRows`.
pub const TIFLASH_UNIT_ROWS: TiFlashUnitFields = 1 << 0;
/// Go `TiFlashUnitHash`.
pub const TIFLASH_UNIT_HASH: TiFlashUnitFields = 1 << 1;
/// Go `TiFlashUnitScan`.
pub const TIFLASH_UNIT_SCAN: TiFlashUnitFields = 1 << 2;
/// Go `TiFlashUnitNetwork`.
pub const TIFLASH_UNIT_NETWORK: TiFlashUnitFields = 1 << 3;
/// Go `TiFlashUnitJoin`.
pub const TIFLASH_UNIT_JOIN: TiFlashUnitFields = 1 << 4;

/// Go `TiFlashExecutionUnits`: raw MPP evidence. Missing evidence is
/// best-effort zero; present invalid evidence is not. Streamed summaries may
/// already combine tasks, so `observed` never proves coverage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TiFlashExecutionUnits {
    /// Go `TiFlashExecutionUnits.Rows`.
    pub rows: u64,
    /// Go `TiFlashExecutionUnits.JoinedRows`.
    pub joined_rows: u64,
    /// Go `TiFlashExecutionUnits.HashDistinctEntries`.
    pub hash_distinct_entries: u64,
    /// Go `TiFlashExecutionUnits.HashBuildRows`.
    pub hash_build_rows: u64,
    /// Go `TiFlashExecutionUnits.UserReadBytes`.
    pub user_read_bytes: u64,
    /// Go `TiFlashExecutionUnits.InnerZoneSendBytes`.
    pub inner_zone_send_bytes: u64,
    /// Go `TiFlashExecutionUnits.InterZoneSendBytes`.
    pub inter_zone_send_bytes: u64,
    /// Go `TiFlashExecutionUnits.Observed`.
    pub observed: TiFlashUnitFields,
    /// Go `TiFlashExecutionUnits.Missing`.
    pub missing: TiFlashUnitFields,
    /// Go `TiFlashExecutionUnits.Invalid`.
    pub invalid: bool,
}

/// Go `tiFlashExecutionUnits`.
fn tiflash_execution_units(summary: &ExecutorExecutionSummary) -> TiFlashExecutionUnits {
    let mut units = TiFlashExecutionUnits::default();
    if let Some(rows) = summary.num_produced_rows {
        units.rows = rows;
        units.observed |= TIFLASH_UNIT_ROWS;
    }
    if let Some(joined_rows) = summary
        .tiflash_join_stats
        .as_ref()
        .and_then(|stats| stats.joined_rows)
    {
        units.joined_rows = joined_rows;
        units.observed |= TIFLASH_UNIT_JOIN;
    }
    if let Some(stats) = &summary.tiflash_hash_table_stats {
        if let Some(size) = stats.size {
            // Go `GetSizeKind` switch: an unknown kind is neither case (the
            // prost getter would map it to the default).
            match TiFlashHashTableSizeKind::try_from(stats.size_kind.unwrap_or_default()) {
                Ok(TiFlashHashTableSizeKind::TiflashHashTableSizeKindDistinctKeyCount) => {
                    units.hash_distinct_entries = size;
                    units.observed |= TIFLASH_UNIT_HASH;
                }
                Ok(TiFlashHashTableSizeKind::TiflashHashTableSizeKindBuildRowCount) => {
                    units.hash_build_rows = size;
                    units.observed |= TIFLASH_UNIT_HASH;
                }
                Err(_) => {}
            }
        }
    }
    // Go reads `GetTiflashScanContext` first, then `GetColumnarScanContext`:
    // one oneof. Columnar `user_read_bytes` is the producer's returned-block
    // byte count, not physical storage I/O; its separate
    // `mvcc_input_bytes` is not added.
    let user_read_bytes = match &summary.detail_info {
        Some(DetailInfo::TiflashScanContext(scan)) => scan.user_read_bytes,
        Some(DetailInfo::ColumnarScanContext(scan)) => scan.user_read_bytes,
        None => None,
    };
    if let Some(user_read_bytes) = user_read_bytes {
        units.user_read_bytes = user_read_bytes;
        units.observed |= TIFLASH_UNIT_SCAN;
    }
    if let Some(network) = &summary.tiflash_network_summary {
        units.inner_zone_send_bytes = network.inner_zone_send_bytes.unwrap_or_default();
        units.inter_zone_send_bytes = network.inter_zone_send_bytes.unwrap_or_default();
        if network.inner_zone_send_bytes.is_some() && network.inter_zone_send_bytes.is_some() {
            units.observed |= TIFLASH_UNIT_NETWORK;
        }
    }
    units.missing = (TIFLASH_UNIT_ROWS
        | TIFLASH_UNIT_HASH
        | TIFLASH_UNIT_SCAN
        | TIFLASH_UNIT_NETWORK
        | TIFLASH_UNIT_JOIN)
        & !units.observed;
    units
}

impl TiFlashExecutionUnits {
    /// Go `TiFlashExecutionUnits.merge`.
    fn merge(&mut self, other: &TiFlashExecutionUnits) {
        self.observed |= other.observed;
        self.missing |= other.missing;
        self.invalid = self.invalid || other.invalid;
        let mut invalid = false;
        let mut add = |dst: &mut u64, n: u64| match dst.checked_add(n) {
            Some(sum) => *dst = sum,
            None => invalid = true,
        };
        add(&mut self.rows, other.rows);
        add(&mut self.joined_rows, other.joined_rows);
        add(&mut self.hash_distinct_entries, other.hash_distinct_entries);
        add(&mut self.hash_build_rows, other.hash_build_rows);
        add(&mut self.user_read_bytes, other.user_read_bytes);
        add(&mut self.inner_zone_send_bytes, other.inner_zone_send_bytes);
        add(&mut self.inter_zone_send_bytes, other.inter_zone_send_bytes);
        // The plan walker uses signed row counts: validate before any
        // conversion.
        self.invalid = self.invalid || invalid || self.rows > i64::MAX.unsigned_abs();
    }
}

impl RuntimeStatsColl {
    /// Go `RuntimeStatsColl.RecordTiFlashExecutionSummaries`: one consumed
    /// MPP response or one direct task report. Callers own response/task
    /// deduplication and the reporting route; ids outside this gather cannot
    /// contribute work to another plan.
    pub fn record_tiflash_execution_summaries(
        &self,
        plan_ids: &[i64],
        summaries: &[ExecutorExecutionSummary],
    ) {
        if summaries.is_empty() {
            return;
        }
        let mut inner = self.lock_inner();
        let mut seen = HashSet::with_capacity(summaries.len());
        for summary in summaries {
            let Some(id) = get_plan_id_from_execution_summary(summary) else {
                continue;
            };
            if id <= 0 || !plan_ids.contains(&id) {
                continue;
            }
            let units = inner.tiflash_execution_units.entry(id).or_default();
            if seen.insert(id) {
                units.merge(&tiflash_execution_units(summary));
            } else {
                units.invalid = true;
            }
        }
    }

    /// Go `RuntimeStatsColl.GetTiFlashExecutionUnits`: an immutable value
    /// snapshot. Missing summaries stay distinct from an observed zero,
    /// though both contribute zero units.
    #[must_use]
    pub fn get_tiflash_execution_units(&self, plan_id: i64) -> Option<TiFlashExecutionUnits> {
        self.lock_inner()
            .tiflash_execution_units
            .get(&plan_id)
            .copied()
    }
}

#[cfg(test)]
#[path = "tiflash_execution_units_test.rs"]
mod tests;
