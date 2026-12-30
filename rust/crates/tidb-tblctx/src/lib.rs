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

//! Go `pkg/table/tblctx`: what the table layer reads from the statement that
//! writes or reads through it. The executor's statement context implements
//! it, and [`StaticMutateContext`] does where no session drives the table
//! (Go's `exprstatic`-backed contexts); the table layer never sees the
//! session or the executor.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_datatype::ConversionFlags;

mod static_mutate;
pub mod temporary_table;

pub use static_mutate::{resolve_statement_clock, ImportSessionVars, StaticMutateContext};

/// Go `tblctx.RowEncodingConfig`: how a write encodes its row values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowEncodingConfig {
    /// Go `IsRowLevelChecksumEnabled`: append the row's checksum.
    pub is_row_level_checksum_enabled: bool,
    /// Go `RowEncoder.Enable`: the version 2 row format
    /// (`tidb_row_format_version = 2`), else the version 1 layout.
    pub row_format_v2: bool,
}

impl Default for RowEncodingConfig {
    fn default() -> Self {
        Self {
            is_row_level_checksum_enabled: false,
            row_format_v2: true,
        }
    }
}

/// Go `table.MutateContext` together with its expression context
/// (`GetExprCtx`), which is the supertrait.
pub trait MutateContext: tidb_exprctx::Columns + Send + Sync {
    /// The implementation, for the layer that built it to read back.
    fn as_any(&self) -> &dyn std::any::Any;

    /// Go `ctx.Value(autoid.AllocatorRuntimeStatsCtxKey)`: the write
    /// executor's allocator stats, which a row's auto-ID allocation and
    /// rebase report into.
    fn allocator_runtime_stats(&self) -> Option<std::sync::Arc<tidb_autoid::AllocatorRuntimeStats>>;

    /// The auto-ID call a row write makes under this context: the
    /// statement's kill scope (Go `ctx`) and its allocator stats.
    fn auto_id_call(&self) -> tidb_autoid::AutoIdCall {
        let call = tidb_autoid::AutoIdCall::statement(&self.statement_memory());
        match self.allocator_runtime_stats() {
            Some(stats) => call.with_allocator_stats(stats),
            None => call,
        }
    }

    /// Go `TypeCtx().Flags()` for a statement that writes rows.
    fn write_conversion_flags(&self) -> ConversionFlags;
    /// Go `MutateContext.EnableMutationChecker`
    /// (`@@tidb_enable_mutation_checker`): `AddRecord` / `UpdateRecord`
    /// check the mutations they staged (`CheckDataConsistency`).
    fn enable_mutation_checker(&self) -> bool;
    /// Whether the statement runs under a strict SQL mode.
    fn strict(&self) -> bool;
    /// Go `ErrCtx` under `IGNORE`.
    fn ignore_err(&self) -> bool;
    /// Go `collate.NewCollationEnabled()` as the statement saw it.
    fn new_collation_enabled(&self) -> bool;

    /// Go `GetStatisticsSupport().UpdatePhysicalTableDelta`.
    fn update_physical_table_delta(&self, physical_table_id: i64, delta: i64, count: i64);

    /// Go `GetMutateBuffers`: the transaction's staged writes.
    fn get_mutate_buffers(&self) -> &tidb_kv::staged_writes::StagedWrites;

    /// A shared handle to [`Self::staged_writes`].
    fn staged_writes_handle(&self) -> std::sync::Arc<tidb_kv::staged_writes::StagedWrites>;

    /// Whether the statement runs in a pessimistic transaction.
    fn pessimistic_transaction(&self) -> bool;

    /// Whether the pessimistic transaction defers its constraint check to prewrite.
    fn pessimistic_check_in_prewrite(&self) -> bool;

    /// Whether the statement runs in an optimistic transaction.
    fn optimistic_transaction(&self) -> bool;

    /// Whether a write maintains indices it does not touch (inside a transaction, or under a foreign-key cascade).
    fn writes_untouched_indices(&self) -> bool;

    /// Go `GetRowEncodingConfig`.
    fn get_row_encoding_config(&self) -> RowEncodingConfig;

    /// Go `GetRowIDShardGenerator`: the shard a batch of row ids takes.
    fn get_row_id_shard_generator(&self, count: u64) -> u64;
    /// Go `GetReservedRowIDAlloc`: the statement's reserved row ids.
    fn get_reserved_row_id_alloc(&self) -> Option<&tidb_hack::go_plain::GoPlain<tidb_stmtctx::ReservedRowIdAlloc>>;

    /// Go `GetTemporaryTableSupport().GetTemporaryTableSizeLimit`.
    fn get_temporary_table_size_limit(&self) -> i64;

    /// Go `GetTemporaryTableSupport().AddTemporaryTableToTxn`: `None` when
    /// the context has no session transaction (Go's `ok == false`).
    fn add_temporary_table_to_txn(
        &self,
        _table: &tidb_model::TableInfo,
    ) -> Option<temporary_table::TemporaryTableHandler> {
        None
    }

    /// Go `SessionVars.GetTemporaryTable`: the session transaction's entry for
    /// a temporary table; `None` for a context with no session transaction.
    fn get_temporary_table(
        &self,
        _table: &tidb_model::TableInfo,
    ) -> Option<std::sync::Arc<temporary_table::TempTable>> {
        None
    }

    /// Go `MutateContext.AlternativeAllocators`: a GLOBAL temporary table
    /// allocates from its transaction's independent allocator; any other
    /// table (and a context outside a transaction) from its own.
    fn alternative_allocators(&self, table: &tidb_model::TableInfo) -> Option<tidb_autoid::AutoIdAllocator> {
        if table.temp_table_type != tidb_model::TempTableType::GLOBAL {
            return None;
        }
        self.get_temporary_table(table)?.get_auto_id_allocator().cloned()
    }

    /// Go `GetCachedTableSupport().AddCachedTableHandleToTxn`: the
    /// transaction records the cached table it writes, the first handle per
    /// table kept. Nothing for a context with no session transaction.
    fn add_cached_table_handle_to_txn(
        &self,
        _table_id: i64,
        _handle: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    ) {
    }

    /// The statement's memory and disk quota.
    fn statement_memory(&self) -> tidb_variable::mem_quota::StatementMemory;

    /// The snapshot read options a read of `avg_row_bytes`-byte rows takes.
    fn snapshot_read_options(&self, avg_row_bytes: f64) -> tidb_kv::SnapshotReadOptions;

    /// Go's reorganization type flags.
    fn reorg_type_flags_with_sql_mode(&self) -> ConversionFlags;

    /// Takes the statement's warnings recorded so far.
    fn take_warnings(&self) -> Vec<tidb_context::SqlWarn>;

    /// Go `AppendWarning` / `AppendNote` at `level`.
    fn append_leveled(&self, level: tidb_context::WarningLevel, code: u16, message: &str);

    /// Go's SELECT type flags.
    fn query_default_conversion_flags(&self) -> ConversionFlags;
    /// Go's default-arm type flags (SHOW, ANALYZE).
    fn show_default_conversion_flags(&self) -> ConversionFlags;
    /// Go `DistSQLContext.MaxKeysRead`'s statement budget.
    fn keys_read(&self) -> &tidb_kv::keys_read::KeysReadBudget;
    /// Go's reorganization context derived from this statement.
    fn for_reorg(&self) -> std::sync::Arc<dyn MutateContext>;
    /// This context with the new-collation switch set to `enabled`.
    fn with_new_collation_enabled(&self, enabled: bool) -> std::sync::Arc<dyn MutateContext>;
    /// An owned handle to this context.
    fn to_shared(&self) -> std::sync::Arc<dyn MutateContext>;

    /// Go `AppendWarning`.
    fn append_warning_parts(&self, code: u16, message: &str) {
        self.append_warning(code, message);
    }

    /// The session time zone the statement evaluates in.
    fn session_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.time_zone()
    }

    /// Go `SessionVars.Location()`: the zone a query's row decoders read
    /// stored `TIMESTAMP` values in.
    fn location(&self) -> tidb_datatype::SessionTimeZone {
        self.session_zone()
    }
}
