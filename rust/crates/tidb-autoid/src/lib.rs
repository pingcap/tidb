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

//! The AUTO_INCREMENT / `_tidb_rowid` counter: Go `pkg/meta/autoid`'s
//! `Allocator` reduced to the one thing a table needs from it, an id source
//! that lives OUTSIDE transaction semantics.
//!
//! Inside: [`AutoIdStore`], WHERE the counter lives; [`AutoIdAllocator`],
//! Go's `allocator.base`/`allocator.end` cache over one of those; and
//! [`AutoIdError`], carrying Go `autoid.ErrAutoincReadFailed` alongside the
//! store failures a shared counter can have and a process-local one cannot.
//!
//! # Why the counter has a HOME rather than being a field
//!
//! Go does not keep this counter in `TableInfo`. It lives in a meta key of
//! its own -- `pkg/meta/meta.go`'s `autoTableIDKey` (`TID:<id>`), bumped with
//! `HInc` -- and `pkg/meta/autoid/autoid.go`'s `Allocator` hands ids out of a
//! range it RESERVED there in a transaction of its OWN, so an id is burned
//! the moment it is issued and is never returned by a rollback.
//!
//! That is one mechanism serving two tiers, and it is why this module has a
//! trait where it used to have an `AtomicU64`. A table that owns every row it
//! will ever serve can keep its counter in memory; a table on shared cluster
//! storage cannot, because a counter that starts at zero on each node
//! re-issues ids that already exist, and a peer `tidb-server` allocates from
//! the same range at the same time. Making the home pluggable rather than
//! special-casing the cluster tier is what lets the allocation RULES below --
//! which ids are issued, which explicit value rebases, when the domain is
//! exhausted -- exist once and be the same rules on both.
//!
//! The callers that drive the allocator -- `TableCommon::adjust_auto_increment_datum`,
//! `rebase_auto_increment`, `truncate` -- stay with the table in
//! `tidb-table` (Go `pkg/table/tables`), above this package.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

#[cfg(test)]
mod scripted_store;

pub mod cluster_sequence;
pub mod sequence;
pub mod shard_id_format;
pub mod autoid_errors;
pub mod service_rpc;
pub mod cluster_auto_id;
mod counter_txn;
pub mod auto_id_client;

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};

/// Go `SystemSchemaIDFlag`: the highest id bit marks a memory (system)
/// schema or table.
pub const SYSTEM_SCHEMA_ID_FLAG: i64 = 1 << 62;

/// Go `IsMemSchemaID`.
#[must_use]
pub const fn is_mem_schema_id(schema_id: i64) -> bool {
    schema_id & SYSTEM_SCHEMA_ID_FLAG != 0
}

/// Go `autoid.GetStep()`'s `defaultStep`: how many ids an allocator reserves
/// from a shared store at once.
///
pub const DEFAULT_AUTO_ID_STEP: u64 = 30000;

/// Go `defaultStep`, which tests move with [`set_step`].
static STEP: AtomicU64 = AtomicU64::new(DEFAULT_AUTO_ID_STEP);

/// Go `GetStep`.
#[must_use]
pub fn get_step() -> u64 {
    STEP.load(Ordering::SeqCst)
}

/// Go `SetStep` ("only used by tests").
pub fn set_step(step: u64) {
    STEP.store(step, Ordering::SeqCst);
}

/// Go `SeekToFirstAutoIDUnSigned`: the first id of a batch allocated
/// after `base`, on the `increment` / `offset` grid.
#[must_use]
pub fn seek_to_first_auto_id_unsigned(base: u64, increment: u64, offset: u64) -> u64 {
    let nr = base.wrapping_add(increment).wrapping_sub(offset) / increment;
    nr.wrapping_mul(increment).wrapping_add(offset)
}

/// Go `minStep`.
const MIN_AUTO_ID_STEP: u64 = 30000;
const MAX_AUTO_ID_STEP: u64 = 2_000_000;
const DEFAULT_CONSUME_TIME: Duration = Duration::from_secs(10);

/// Go `autoid.NextStep`: resize the next reservation by how quickly the
/// current one was consumed, bounded by `minStep` and `maxStep`.
#[must_use]
pub fn next_step(current_step: u64, consume_duration: Duration) -> u64 {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDCustomize").is_some_and(|val| val.bool()) {
        return 3;
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange").is_some_and(|val| val.bool()) {
        return get_step();
    }
    let consume_rate = DEFAULT_CONSUME_TIME.as_secs_f64() / consume_duration.as_secs_f64();
    ((current_step as f64 * consume_rate) as u64).clamp(MIN_AUTO_ID_STEP, MAX_AUTO_ID_STEP)
}

/// Where an allocator's counter really lives.
///
/// One implementation per storage tier, both holding Go's stored value: the
/// id last reserved by ANYONE, as a raw 64-bit pattern. Ids are handed out
/// above it, so that value is also the high-water mark a rebase raises.
pub trait AutoIdStore: fmt::Debug + Send + Sync {
    /// Go `alloc4Signed`'s inner transaction: `idAcc.Get()` then
    /// `idAcc.Inc(step)`, run in a transaction that is NOT the row's.
    ///
    /// Returns `(base, end)`: `base` is the stored value before the bump, and
    /// the ids in `(base, end]` now belong to this allocator alone. `end` is
    /// clamped to the end of the domain, so it equals `base` when there was
    /// no room left; the caller reads that as exhaustion rather than the
    /// store having to know what the column's limit means.
    ///
    /// `unsigned` is the column's domain, which decides how the stored
    /// pattern is compared and how much room is left above it.
    fn reserve(&self, step: u64, unsigned: bool) -> Result<(u64, u64), AutoIdStoreError>;

    /// Go `Allocator.NextGlobalAutoID`: the first id beyond every range that
    /// has already been reserved from this counter.
    fn next_global(&self) -> Result<u64, AutoIdStoreError>;

    /// Reserve enough space for a concrete source `Allocator.Alloc` request.
    ///
    /// Go reads the shared base and computes the batch span in the same
    /// transaction. Implementations that can do so should override this
    /// method. The default safely reserves the maximum possible span; it may
    /// leave a larger cache window but cannot overlap another allocator.
    fn reserve_batch(
        &self,
        minimum_step: u64,
        n: u64,
        increment: u64,
        _offset: u64,
        unsigned: bool,
        _stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(u64, u64), AutoIdStoreError> {
        self.reserve(minimum_step.max(n.saturating_mul(increment)), unsigned)
    }

    /// Go `rebase4Signed`/`rebase4Unsigned` with `allocIDs == false`: raise
    /// the stored value to `required` if it is not already past it, so the
    /// next id ANY node allocates exceeds `required`.
    ///
    /// Never lowers, which is what makes an explicit id below the counter a
    /// no-op on every tier.
    ///
    /// `stats` are Go's `AllocatorRuntimeStats` from the allocation's
    /// context, which the store's transaction reports into.
    fn rebase(
        &self,
        required: u64,
        unsigned: bool,
        stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(), AutoIdStoreError>;

    /// Go `rebase4Signed`/`rebase4Unsigned` with `allocIDs == true`
    /// (`pkg/meta/autoid/autoid.go:348`, `:408`): raise the stored value past
    /// `required` AND RESERVE the next `step` ids above it, atomically -- one
    /// transaction does both, reading the stored counter first so ids already
    /// handed out are never covered twice.
    ///
    /// This is the arm every DML write takes (an explicit auto-increment id,
    /// an assigned `_tidb_rowid`, an UPDATE writing the auto column), because
    /// a monotonic run of such writes must cost the store at most one
    /// transaction per reserved window rather than one per row. Returns the
    /// `(base, end)` the allocator caches: `end >= base + step`, clamped to
    /// the domain's end.
    ///
    /// The default delegates to [`Self::rebase`] plus [`Self::reserve`], which
    /// keeps the observable range but drops the atomicity between the two;
    /// implementations over shared storage SHOULD override it with a single
    /// read-modify-write of the counter key.
    fn rebase_alloc(
        &self,
        required: u64,
        step: u64,
        unsigned: bool,
        stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(u64, u64), AutoIdStoreError> {
        self.rebase(required, unsigned, stats)?;
        self.reserve(step, unsigned)
    }

    /// Go `Allocator.Rebase` with `allocIDs == true`: replace the stored
    /// counter even when that moves it down. `FORCE AUTO_INCREMENT` needs one
    /// atomic store operation; spelling it as reset followed by rebase would
    /// let another allocator reserve an overlapping range between the two.
    fn force_rebase(&self, required: u64, unsigned: bool) -> Result<(), AutoIdStoreError>;

    /// Starts the counter over, so the next id is 1 again.
    ///
    /// Go reaches this by REPLACING the table -- TRUNCATE builds a new table
    /// id, whose counter has simply never been written -- so unlike
    /// [`rebase`](AutoIdStore::rebase) it also moves down.
    fn reset(&self) -> Result<(), AutoIdStoreError>;
}

/// A counter home that could not be read or written.
///
/// Distinct from exhaustion on purpose: a store that is unreachable has not
/// said the column is full. It carries the error Go returns as it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AutoIdStoreError {
    error: tidb_terror::MysqlError,
    rpc_retry_limit: bool,
}

impl AutoIdStoreError {
    /// Go `errors.New(message)`.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        tidb_terror::MysqlError::unknown(message).into()
    }

    /// Go `rpcRetryLimitError`: the AutoID service stayed out of reach for as
    /// long as a request retries.
    pub(crate) fn rpc_retry_limit(error: tidb_terror::MysqlError) -> Self {
        Self { error, rpc_retry_limit: true }
    }

    /// Go `autoid.IsRPCRetryLimitError`.
    #[must_use]
    pub fn is_rpc_retry_limit_error(&self) -> bool {
        self.rpc_retry_limit
    }
}

impl From<tidb_terror::MysqlError> for AutoIdStoreError {
    fn from(error: tidb_terror::MysqlError) -> Self {
        Self { error, rpc_retry_limit: false }
    }
}

impl From<AutoIdStoreError> for tidb_terror::MysqlError {
    fn from(error: AutoIdStoreError) -> Self {
        error.error
    }
}

/// Go `err.Error()`.
impl fmt::Display for AutoIdStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.error.error_string())
    }
}

/// Why a row got no auto id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AutoIdError {
    /// Go `autoid.ErrAutoincReadFailed` (1467): the column's domain is full.
    Exhausted,
    /// Go `types.ErrOverflow` (1690) raised by `setDatumAutoIDAndCast`: the
    /// allocated id does not fit the COLUMN, which is narrower than the
    /// 64-bit domain the allocator counts in. Distinct from
    /// [`Exhausted`](AutoIdError::Exhausted): ids remain, this column just
    /// cannot hold them.
    OutOfRange {
        /// The refused id, printed in the column's own domain.
        value: String,
        /// The column type's name, as Go `types.TypeStr` prints it.
        type_name: String,
    },
    /// The counter's home could not be reached.
    Store(AutoIdStoreError),
}

/// The in-process counter home: an atomic cell, reserved one id at a time.
///
/// Holding the cell behind an `Arc` is what reproduces Go's burn-on-rollback
/// here: a transaction stages a COPY of the catalog, and the copied tables
/// allocate from the very cell the committed ones do, so dropping the staged
/// copy on ROLLBACK discards the rows while keeping the burn. As a plain
/// field, "returned on rollback" would be the normal path and every failure
/// site would need its own fixup.
#[derive(Clone, Debug, Default)]
pub struct LocalAutoIdStore {
    /// The id last handed out, as its 64-bit pattern.
    last: Arc<AtomicU64>,
}

impl LocalAutoIdStore {
    /// A counter that has never been written, so the first id is 1.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl AutoIdStore for LocalAutoIdStore {
    fn reserve(&self, step: u64, unsigned: bool) -> Result<(u64, u64), AutoIdStoreError> {
        let mut base = self.last.load(Ordering::SeqCst);
        loop {
            let end = advance(base, step, unsigned);
            match self
                .last
                .compare_exchange_weak(base, end, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return Ok((base, end)),
                Err(observed) => base = observed,
            }
        }
    }

    fn next_global(&self) -> Result<u64, AutoIdStoreError> {
        Ok(self.last.load(Ordering::SeqCst).wrapping_add(1))
    }

    fn reserve_batch(
        &self,
        minimum_step: u64,
        n: u64,
        increment: u64,
        offset: u64,
        unsigned: bool,
        _stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(u64, u64), AutoIdStoreError> {
        let mut base = self.last.load(Ordering::SeqCst);
        loop {
            let needed = calc_needed_batch_size(base, n, increment, offset, unsigned);
            // Go returns `ErrAutoincReadFailed` without calling `Inc`.
            if headroom(base, unsigned) < u128::from(needed) {
                return Ok((base, base));
            }
            let end = advance(base, minimum_step.max(needed), unsigned);
            match self
                .last
                .compare_exchange_weak(base, end, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return Ok((base, end)),
                Err(observed) => base = observed,
            }
        }
    }

    fn rebase(
        &self,
        required: u64,
        unsigned: bool,
        _stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(), AutoIdStoreError> {
        let mut last = self.last.load(Ordering::SeqCst);
        while exceeds(required, last, unsigned) {
            match self.last.compare_exchange_weak(
                last,
                required,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Ok(()),
                Err(observed) => last = observed,
            }
        }
        Ok(())
    }

    /// Go `rebase4Signed`'s `allocIDs == true` txn, atomically:
    /// `newBase = max(currentEnd, requiredBase)`,
    /// `newEnd = min(domain_end - step, newBase) + step`.
    fn rebase_alloc(
        &self,
        required: u64,
        step: u64,
        unsigned: bool,
        _stats: Option<&AllocatorRuntimeStats>,
    ) -> Result<(u64, u64), AutoIdStoreError> {
        let mut last = self.last.load(Ordering::SeqCst);
        loop {
            let base = if exceeds(required, last, unsigned) {
                required
            } else {
                last
            };
            // `advance` clamps exactly where Go's
            // `min(math.MaxInt64-step, newBase) + step` lands: the domain's end.
            let end = advance(base, step, unsigned);
            match self
                .last
                .compare_exchange_weak(last, end, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return Ok((base, end)),
                Err(observed) => last = observed,
            }
        }
    }

    fn force_rebase(&self, required: u64, _unsigned: bool) -> Result<(), AutoIdStoreError> {
        self.last.store(required, Ordering::SeqCst);
        Ok(())
    }

    fn reset(&self) -> Result<(), AutoIdStoreError> {
        self.last.store(0, Ordering::SeqCst);
        Ok(())
    }
}

/// How many ids remain above `last` in the column's domain.
#[must_use]
pub const fn headroom(last: u64, unsigned: bool) -> u128 {
    if unsigned {
        (u64::MAX as u128) - (last as u128)
    } else {
        // Read in the signed domain, where `last` is at most `i64::MAX` and
        // may in principle be negative.
        ((i64::MAX as i128) - (last as i64 as i128)) as u128
    }
}

/// Go `table.getIncrementAndOffset`: resolves `@@auto_increment_increment`
/// and `@@auto_increment_offset` into the pair the allocator seeks with.
///
/// MySQL's documented oddity, which TiDB follows verbatim -- "when the value
/// of auto_increment_offset is greater than that of auto_increment_increment,
/// the value of auto_increment_offset is ignored" -- is the whole of it.
/// Captured from TiDB: `increment = 2, offset = 7` hands out `1, 3, 5`, NOT
/// `7, 9, 11`, so the offset really is replaced by 1 rather than reduced
/// modulo the increment. `increment = 6, offset = 6` is not greater, so it
/// stands and yields `6, 12, 18`.
#[must_use]
pub const fn get_increment_and_offset(increment: u64, offset: u64) -> (u64, u64) {
    if offset > increment {
        (increment, 1)
    } else {
        (increment, offset)
    }
}

/// Go `SeekToFirstAutoIDSigned` / `SeekToFirstAutoIDUnSigned`: the first id
/// at or after `base + 1` that lies on the `offset + k * increment`
/// progression.
///
/// ```text
/// nr := (base + increment - offset) / increment
/// nr = nr*increment + offset
/// ```
///
/// Go's integer division truncates toward zero and so does Rust's, which is
/// what makes a base BELOW the offset land on the offset itself rather than
/// one step under it. The id is computed in the column's own domain, so an
/// unsigned progression past `i64::MAX` stays on its grid.
///
/// Note this is the ONLY place the step arithmetic lives, and it runs BEFORE
/// the column-width cast in `TableCommon::check_auto_increment_fits`. Captured
/// from TiDB: a `TINYINT AUTO_INCREMENT` under `increment = 100` hands out
/// `1`, then `101`, and then fails with `[types:1690]constant 201 overflows
/// tinyint` -- the stepped candidate is produced first and the column bound
/// judges it, so a wider step reaches the column's ceiling in fewer rows
/// rather than being clamped onto it.
#[must_use]
pub fn seek_to_first(base: u64, increment: u64, offset: u64, unsigned: bool) -> u64 {
    if unsigned {
        let nr = base
            .wrapping_add(increment)
            .wrapping_sub(offset)
            .wrapping_div(increment);
        nr.wrapping_mul(increment).wrapping_add(offset)
    } else {
        let (base, increment, offset) = (base as i64, increment as i64, offset as i64);
        let nr = base.wrapping_add(increment).wrapping_sub(offset) / increment;
        nr.wrapping_mul(increment).wrapping_add(offset) as u64
    }
}

/// Go `autoid.CalcNeededBatchSize`: the distance from `base` to the final id
/// of an `n`-value batch on the increment/offset progression.
#[must_use]
pub fn calc_needed_batch_size(
    base: u64,
    n: u64,
    increment: u64,
    offset: u64,
    unsigned: bool,
) -> u64 {
    if n == 0 {
        return 0;
    }
    if increment == 1 {
        return n;
    }
    let first = seek_to_first(base, increment, offset, unsigned);
    first
        .wrapping_sub(base)
        .wrapping_add((n - 1).wrapping_mul(increment))
}

/// True when `value` ranks after `other` in the column's domain.
#[must_use]
pub const fn exceeds(value: u64, other: u64, unsigned: bool) -> bool {
    if unsigned {
        value > other
    } else {
        (value as i64) > (other as i64)
    }
}

/// Go's `tmpStep := min(math.MaxInt64-newBase, nextStep)`: `base` moved up by
/// `step`, never past the end of the domain.
#[must_use]
pub fn advance(base: u64, step: u64, unsigned: bool) -> u64 {
    let taken = u128::from(step).min(headroom(base, unsigned));
    // `taken` is bounded by the room left, so this cannot leave the domain.
    base.wrapping_add(taken as u64)
}

/// Go `autoid.Allocator`: the cached range `(base, end]` over a counter that
/// lives in an [`AutoIdStore`].
///
/// The cache holds Go's `allocator.base` -- the id LAST handed out, not the
/// next one -- as a raw 64-bit PATTERN, with the column's signedness deciding
/// how that pattern is read. Both choices come straight from Go and each one
/// removes a whole class of edge case:
///
/// * Last-allocated is the representation `Rebase` is written against
///   (`rebase4Signed`: `if requiredBase <= alloc.base { return }`), so
///   rebasing to an explicit id is a plain maximum with no `+ 1` to overflow
///   at `i64::MAX`.
/// * The pattern plus `unsigned` is Go's `isUnsigned` split
///   (`rebase4Unsigned`/`alloc4Unsigned` read the same field as `uint64`), so
///   a `BIGINT UNSIGNED` id above `i64::MAX` keeps its own domain end to end
///   instead of turning negative and being ignored by the rebase.
///
/// Cloning shares the cache AND the store, so the staged catalog copy a
/// transaction allocates from is the same allocator the committed table has.
#[derive(Clone, Debug)]
pub struct CachedAutoIdAllocator {
    state: Arc<CachedAutoIdState>,
    /// Initial reservation size. The default enables Go's dynamic `NextStep`;
    /// any explicitly different value remains a fixed custom step.
    initial_step: u64,
    dynamic_step: bool,
    /// Go `allocator.isUnsigned`: which domain the patterns are read in.
    pub unsigned: bool,
}

#[derive(Debug)]
struct CachedAutoIdState {
    /// The reserved range `(base, end]` and its reservation history.
    cache: Mutex<AutoIdRange>,
    /// The counter backing all ranges. An unused local allocator does not
    /// allocate its counter, and its clones still initialize one together.
    store: std::sync::OnceLock<Arc<dyn AutoIdStore>>,
}

/// AutoID request lifetime, sharing the SQL killer and transport cancellation.
#[derive(Clone)]
pub struct AutoIdCall {
    rpc: tidb_gocontext::Context,
    /// Go `cancel` of `rpc`, which the statement killer trips.
    cancel: Option<tidb_gocontext::CancelFunc>,
    killer: Option<Arc<tidb_sqlkiller::SqlKiller>>,
    /// Go `ctx.Value(AllocatorRuntimeStatsCtxKey)`.
    allocator_stats: Option<Arc<AllocatorRuntimeStats>>,
}
impl AutoIdCall {
    /// Go context.Background for service reads without a caller deadline.
    pub fn background() -> Self {
        Self {
            rpc: tidb_gocontext::Context::background(),
            cancel: None,
            killer: None,
            allocator_stats: None,
        }
    }
    /// Bounded internal operation (Go singlePointWriteOperationTimeout).
    pub fn with_timeout(timeout: Duration) -> Self {
        let (rpc, cancel) = tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), timeout);
        Self {
            rpc,
            cancel: Some(cancel),
            killer: None,
            allocator_stats: None,
        }
    }
    /// Explicit cancellation used by callers that already own a transport scope.
    pub fn new(timeout: Duration, parent: &tidb_gocontext::Context) -> Self {
        let (rpc, cancel) = tidb_gocontext::Context::with_timeout(parent, timeout);
        Self {
            rpc,
            cancel: Some(cancel),
            killer: None,
            allocator_stats: None,
        }
    }
    /// SQL allocation follows the statement killer; DML has no SELECT deadline.
    pub fn statement(memory: &tidb_variable::mem_quota::StatementMemory) -> Self {
        let (rpc, cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        Self {
            rpc,
            cancel: Some(cancel),
            killer: Some(memory.sql_killer().clone()),
            allocator_stats: None,
        }
    }

    /// Go `context.WithValue(ctx, AllocatorRuntimeStatsCtxKey, stats)`: the
    /// allocator's own transactions report into `stats`.
    #[must_use]
    pub fn with_allocator_stats(mut self, stats: Arc<AllocatorRuntimeStats>) -> Self {
        self.allocator_stats = Some(stats);
        self
    }

    /// Go `getAllocatorStatsFromCtx`'s stats.
    #[must_use]
    pub fn allocator_stats(&self) -> Option<&AllocatorRuntimeStats> {
        self.allocator_stats.as_deref()
    }
    /// Poll the shared SQL kill signal before transport admission and retry waits.
    pub fn cancellation(&self) -> &tidb_gocontext::Context {
        if self.killer.as_ref().is_some_and(|k| {
            k.get_kill_signal() != tidb_sqlkiller::KillSignal::UnspecifiedKillSignal
        }) {
            if let Some(cancel) = &self.cancel {
                cancel.cancel();
            }
        }
        &self.rpc
    }

    /// Whether a statement killer can end this call.
    #[must_use]
    pub fn watches_killer(&self) -> bool {
        self.killer.is_some()
    }

    /// Go `cancel()` of the call's context.
    pub fn cancel(&self) {
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
        }
    }
}
impl std::ops::Deref for AutoIdCall {
    type Target = tidb_gocontext::Context;
    fn deref(&self) -> &Self::Target {
        &self.rpc
    }
}

/// Go `AllocatorRuntimeStats`: what one statement's auto-ID allocations did
/// in the allocator's own transactions -- the reservations and rebases that
/// reached the store, their snapshot reads and their commits.
#[derive(Default)]
pub struct AllocatorRuntimeStats {
    /// Go `*txnsnapshot.SnapshotRuntimeStats`.
    snapshot: Arc<tikv_client::SnapshotRuntimeStats>,
    /// Go `*execdetails.RuntimeStatsWithCommit`, created by the first commit.
    commit: tidb_goruntime::sync::Mutex<Option<Box<tidb_execdetails::runtime_stats::RuntimeStatsWithCommit>>>,
    alloc_count: std::sync::atomic::AtomicUsize,
    rebase_count: std::sync::atomic::AtomicUsize,
}

impl AllocatorRuntimeStats {
    /// Go `allocatorStats.allocCount++`.
    pub(crate) fn record_alloc(&self) {
        self.alloc_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Go `allocatorStats.rebaseCount++`.
    pub(crate) fn record_rebase(&self) {
        self.rebase_count.fetch_add(1, Ordering::Relaxed);
    }

    /// The stats a transaction's snapshot collects into
    /// (`txn.SetOption(kv.CollectRuntimeStats, allocatorStats.SnapshotRuntimeStats)`).
    pub(crate) fn snapshot_handle(&self) -> tidb_kv::SnapshotRuntimeStatsHandle {
        tidb_kv::SnapshotRuntimeStatsHandle(Arc::clone(&self.snapshot))
    }

    /// Go `AllocatorRuntimeStats.Clone`.
    #[must_use]
    pub fn clone_stats(&self) -> Self {
        Self {
            snapshot: Arc::new((*self.snapshot).clone()),
            commit: tidb_goruntime::sync::Mutex::new(
                self.commit
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
            ),
            alloc_count: std::sync::atomic::AtomicUsize::new(self.alloc_count.load(Ordering::Relaxed)),
            rebase_count: std::sync::atomic::AtomicUsize::new(self.rebase_count.load(Ordering::Relaxed)),
        }
    }

    /// Go `AllocatorRuntimeStats.Merge`: the snapshot and commit stats; the
    /// counts are not merged.
    pub fn merge(&self, other: &Self) {
        use tidb_execdetails::runtime_stats::RuntimeStats as _;
        self.snapshot.merge(&other.snapshot);
        let theirs = other
            .commit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(theirs) = theirs {
            let mut mine = self
                .commit
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match mine.as_mut() {
                Some(mine) => mine.merge(&*theirs),
                None => *mine = Some(theirs),
            }
        }
    }

    /// Go `mergeCommitDetail`.
    pub(crate) fn merge_commit_detail(&self, detail: Option<&tikv_client::util::CommitDetails>) {
        let Some(detail) = detail else {
            return;
        };
        self.commit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(Default::default)
            .merge_commit_details(Some(detail));
    }
}

/// Go `AllocatorRuntimeStats.String`.
impl fmt::Display for AllocatorRuntimeStats {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        use tidb_execdetails::runtime_stats::RuntimeStats as _;
        let alloc_count = self.alloc_count.load(Ordering::Relaxed);
        let rebase_count = self.rebase_count.load(Ordering::Relaxed);
        if alloc_count == 0 && rebase_count == 0 {
            return Ok(());
        }
        let mut parts = Vec::new();
        if alloc_count > 0 {
            parts.push(format!("alloc_cnt: {alloc_count}"));
        }
        if rebase_count > 0 {
            parts.push(format!("rebase_cnt: {rebase_count}"));
        }
        let snapshot = self.snapshot.to_string();
        if !snapshot.is_empty() {
            parts.push(snapshot);
        }
        if let Some(commit) = self
            .commit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            let commit = commit.string();
            if !commit.is_empty() {
                parts.push(commit);
            }
        }
        write!(formatter, "auto_id_allocator: {{{}}}", parts.join(", "))
    }
}

/// Table-bound single-point authority. The process owns discovery and transport.
pub trait AutoIdService: fmt::Debug + Send + Sync {
    /// Go Alloc, including n=0 for the authoritative next-ID query.
    fn alloc(
        &self,
        call: &AutoIdCall,
        n: u64,
        increment: u64,
        offset: u64,
    ) -> Result<(u64, u64), AutoIdStoreError>;
    /// Go Rebase/ForceRebase; the service never reserves a local window.
    fn rebase(&self, call: &AutoIdCall, base: u64, force: bool) -> Result<(), AutoIdStoreError>;
    /// Last completed service allocation or rebase.
    fn base(&self) -> u64;
}

/// Go `inMemoryAllocator` (`pkg/meta/autoid/memid.go`), a temporary table's
/// allocator. It lives with the table's rows: in the session for a local
/// temporary table, in the transaction for a global one. It reserves no
/// window and hands out exactly the ids asked for, so `NextGlobalAutoID` is
/// the last id plus one.
#[derive(Debug, Default)]
struct InMemoryAutoId {
    /// Go `inMemoryAllocator.base`: the id last handed out, as a pattern.
    base: Mutex<u64>,
}

impl InMemoryAutoId {
    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, u64> {
        self.base.lock().expect("in-memory auto id poisoned")
    }

    /// Go `alloc4Signed` / `alloc4Unsigned`.
    fn alloc(
        &self,
        n: u64,
        increment: u64,
        offset: u64,
        unsigned: bool,
    ) -> Result<(u64, u64), AutoIdError> {
        if n == 0 {
            return Ok((0, 0));
        }
        let mut base = self.lock();
        let offset_base = offset.wrapping_sub(1);
        if exceeds(offset_base, *base, unsigned) {
            *base = offset_base;
        }
        let needed = calc_needed_batch_size(*base, n, increment, offset, unsigned);
        if headroom(*base, unsigned) <= u128::from(needed) {
            return Err(AutoIdError::Exhausted);
        }
        let minimum = *base;
        *base = base.wrapping_add(needed);
        Ok((minimum, *base))
    }

    /// Go `inMemoryAllocator.Rebase`, which never reserves.
    fn rebase(&self, required: u64, unsigned: bool) {
        let mut base = self.lock();
        if exceeds(required, *base, unsigned) {
            *base = required;
        }
    }

    /// Go `inMemoryAllocator.ForceRebase`.
    fn force_rebase(&self, required: u64) {
        *self.lock() = required;
    }

    fn next(&self) -> u64 {
        self.lock().wrapping_add(1)
    }
}

#[derive(Clone, Debug)]
enum AllocatorBackend {
    Cached(CachedAutoIdAllocator),
    Service(Arc<dyn AutoIdService>),
    InMemory(Arc<InMemoryAutoId>),
}

/// Go `autoid.Allocator`: a table's ID allocator, over a cached meta
/// counter, the autoid service or memory.
#[derive(Clone, Debug)]
pub struct AutoIdAllocator {
    backend: AllocatorBackend,
    /// Whether the column is unsigned.
    pub unsigned: bool,
}
impl AutoIdAllocator {
    /// An in-memory allocator.
    pub fn new() -> Self {
        Self {
            backend: AllocatorBackend::Cached(CachedAutoIdAllocator::new()),
            unsigned: false,
        }
    }
    /// An allocator caching `step` IDs at a time from `store`.
    pub fn over(store: Arc<dyn AutoIdStore>, step: u64) -> Self {
        Self {
            backend: AllocatorBackend::Cached(CachedAutoIdAllocator::over(store, step)),
            unsigned: false,
        }
    }
    /// An allocator over the autoid service (Go `AutoIDAllocService`).
    pub fn service(service: Arc<dyn AutoIdService>) -> Self {
        Self {
            backend: AllocatorBackend::Service(service),
            unsigned: false,
        }
    }
    /// Go `NewAllocatorFromTempTblInfo`: a temporary table's allocator,
    /// rebased past `auto_inc_id - 1` when the table was created with
    /// `AUTO_INCREMENT = auto_inc_id` above 1.
    pub fn temporary(unsigned: bool, auto_inc_id: i64) -> Self {
        let memory = InMemoryAutoId::default();
        if auto_inc_id > 1 {
            memory.rebase((auto_inc_id - 1) as u64, unsigned);
        }
        Self {
            backend: AllocatorBackend::InMemory(Arc::new(memory)),
            unsigned,
        }
    }
    /// Whether the column is unsigned.
    pub fn set_unsigned(&mut self, unsigned: bool) {
        self.unsigned = unsigned;
        if let AllocatorBackend::Cached(c) = &mut self.backend {
            c.set_unsigned(unsigned);
        }
    }
    /// Whether `other` allocates from the same cache.
    pub fn shares_cache_with(&self, other: &Self) -> bool {
        match (&self.backend, &other.backend) {
            (AllocatorBackend::Cached(a), AllocatorBackend::Cached(b)) => a.shares_cache_with(b),
            (AllocatorBackend::Service(a), AllocatorBackend::Service(b)) => Arc::ptr_eq(a, b),
            (AllocatorBackend::InMemory(a), AllocatorBackend::InMemory(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
    /// The allocator with cache step `step`.
    pub fn with_step(&self, step: u64) -> Self {
        match &self.backend {
            AllocatorBackend::Cached(c) => Self {
                backend: AllocatorBackend::Cached(c.with_step(step)),
                unsigned: self.unsigned,
            },
            AllocatorBackend::Service(_) | AllocatorBackend::InMemory(_) => self.clone(),
        }
    }
    /// Whether every ID comes from one point (the service or a step of 1).
    pub fn is_single_point(&self) -> bool {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.is_single_point(),
            AllocatorBackend::Service(_) => true,
            AllocatorBackend::InMemory(_) => false,
        }
    }
    /// Go `Allocator.Alloc(ctx, 1, increment, offset)`: the next ID.
    pub fn alloc(&self, increment: u64, offset: u64) -> Result<u64, AutoIdError> {
        self.alloc_batch(1, increment, offset).map(|(_, max)| max)
    }
    fn alloc_batch(&self, n: u64, increment: u64, offset: u64) -> Result<(u64, u64), AutoIdError> {
        self.alloc_batch_in(
            &AutoIdCall::with_timeout(Duration::from_secs(30)),
            n,
            increment,
            offset,
        )
    }
    /// [`Self::alloc`] under `call`'s context.
    pub fn alloc_in(
        &self,
        call: &AutoIdCall,
        increment: u64,
        offset: u64,
    ) -> Result<u64, AutoIdError> {
        self.alloc_batch_in(call, 1, increment, offset)
            .map(|(_, max)| max)
    }
    /// Go `Allocator.Alloc(ctx, n, increment, offset)`: `n` ids as the
    /// batch `(base, max]`.
    pub fn alloc_batch_in(
        &self,
        call: &AutoIdCall,
        n: u64,
        increment: u64,
        offset: u64,
    ) -> Result<(u64, u64), AutoIdError> {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.alloc_batch(call.allocator_stats(), n, increment, offset),
            AllocatorBackend::Service(s) => s
                .alloc(call, n, increment, offset)
                .map_err(AutoIdError::Store),
            AllocatorBackend::InMemory(m) => m.alloc(n, increment, offset, self.unsigned),
        }
    }
    /// The next ID the allocator would hand out.
    pub fn next(&self) -> u64 {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.next(),
            AllocatorBackend::Service(s) => s.base().wrapping_add(1),
            AllocatorBackend::InMemory(m) => m.next(),
        }
    }
    /// One past the last ID this allocator handed out.
    pub fn allocated_next(&self) -> u64 {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.allocated_next(),
            AllocatorBackend::Service(s) => s.base().wrapping_add(1),
            AllocatorBackend::InMemory(m) => m.next(),
        }
    }
    /// Go `NextGlobalAutoID`, which `SHOW CREATE TABLE` prints: the first id
    /// beyond every range reserved from the shared counter.
    pub fn next_global_auto_id(&self) -> Result<u64, AutoIdStoreError> {
        self.next_global()
    }

    /// Go `getAutoIncrementID`: `alloc.Base() + 1`, or 0 while this allocator
    /// has drawn nothing (`infoschema_reader.go:289-313`), which
    /// `information_schema.TABLES` and `SHOW TABLE STATUS` print.
    pub fn status_next(&self) -> u64 {
        let next = self.allocated_next();
        if next == 1 {
            0
        } else {
            next
        }
    }
    /// Go `NextGlobalAutoID`: the first ID beyond every reserved range.
    pub fn next_global(&self) -> Result<u64, AutoIdStoreError> {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.next_global(),
            AllocatorBackend::Service(s) => s
                .alloc(&AutoIdCall::background(), 0, 1, 1)
                .map(|(_, max)| max.wrapping_add(1)),
            AllocatorBackend::InMemory(m) => Ok(m.next()),
        }
    }
    /// Reserves one ID from the shared counter.
    pub fn advance_global_one(&self) -> Result<u64, AutoIdError> {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.advance_global_one(),
            AllocatorBackend::Service(_) | AllocatorBackend::InMemory(_) => self.alloc(1, 1),
        }
    }
    /// Go `Rebase(ctx, value, true)`: rebases, reserving from the counter.
    pub fn rebase_allocating(&self, value: u64) -> Result<(), AutoIdStoreError> {
        self.rebase_allocating_in(&AutoIdCall::with_timeout(Duration::from_secs(30)), value)
    }
    /// [`Self::rebase_allocating`] under `call`'s context.
    pub fn rebase_allocating_in(
        &self,
        call: &AutoIdCall,
        value: u64,
    ) -> Result<(), AutoIdStoreError> {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.rebase_allocating(call.allocator_stats(), value),
            AllocatorBackend::Service(s) => s.rebase(call, value, false),
            AllocatorBackend::InMemory(m) => {
                m.rebase(value, self.unsigned);
                Ok(())
            }
        }
    }
    /// Go `Rebase(ctx, value, false)`: the next ID is past `value`.
    pub fn rebase(&self, value: u64) -> Result<(), AutoIdStoreError> {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.rebase(value),
            AllocatorBackend::Service(s) => s.rebase(
                &AutoIdCall::with_timeout(Duration::from_secs(30)),
                value,
                false,
            ),
            AllocatorBackend::InMemory(m) => {
                m.rebase(value, self.unsigned);
                Ok(())
            }
        }
    }
    /// Rebases so the next ID is `next`.
    pub fn rebase_to_next(&self, next: u64) -> Result<(), AutoIdStoreError> {
        let base = if self.unsigned {
            next.checked_sub(1)
        } else {
            (next as i64).checked_sub(1).map(|v| v as u64)
        };
        match base {
            Some(base) => self.rebase(base),
            None => Ok(()),
        }
    }
    fn checked_force_rebase_base(&self, next: u64) -> Result<u64, AutoIdError> {
        if next == 0 {
            return Err(AutoIdError::Exhausted);
        }
        if self.unsigned {
            Ok(next - 1)
        } else {
            (next as i64)
                .checked_sub(1)
                .map(|v| v as u64)
                .ok_or(AutoIdError::Exhausted)
        }
    }
    /// Go `onRebaseAutoID`'s preparation: without FORCE the requested next id
    /// is raised to `NextGlobalAutoID` (`adjustNewBaseToNextGlobalID`).
    pub fn prepare_rebase_to_next(
        &self,
        next: u64,
        force: bool,
    ) -> Result<PreparedAutoIdRebase, AutoIdError> {
        let adjusted = if force {
            self.checked_force_rebase_base(next)?;
            next
        } else {
            let global = self.next_global().map_err(AutoIdError::Store)?;
            if exceeds(global, next, self.unsigned) {
                global
            } else {
                next
            }
        };
        Ok(PreparedAutoIdRebase {
            allocator: self.clone(),
            requested: next,
            next: adjusted,
            force,
        })
    }
    /// Go `ForceRebase`: the next ID is `next`, even below the current one.
    pub fn force_rebase_to_next(&self, next: u64) -> Result<(), AutoIdError> {
        let base = self.checked_force_rebase_base(next)?;
        match &self.backend {
            AllocatorBackend::Cached(c) => c.force_rebase_to_next(next),
            AllocatorBackend::Service(s) => s
                .rebase(
                    &AutoIdCall::with_timeout(Duration::from_secs(30)),
                    base,
                    true,
                )
                .map_err(AutoIdError::Store),
            AllocatorBackend::InMemory(m) => {
                m.force_rebase(base);
                Ok(())
            }
        }
    }
    /// Drops the cached range, so the next ID reads the counter.
    pub fn forget_reservation(&self) {
        if let AllocatorBackend::Cached(c) = &self.backend {
            c.forget_reservation();
        }
    }
    /// Resets the counter to zero.
    pub fn reset(&self) -> Result<(), AutoIdStoreError> {
        match &self.backend {
            AllocatorBackend::Cached(c) => c.reset(),
            AllocatorBackend::Service(s) => {
                s.rebase(&AutoIdCall::with_timeout(Duration::from_secs(30)), 0, true)
            }
            AllocatorBackend::InMemory(m) => {
                m.force_rebase(0);
                Ok(())
            }
        }
    }
}

/// A validated DDL rebase that retains the live allocator without changing it.
/// The statement owner executes it only after all ALTER actions are prepared.
#[derive(Debug)]
pub struct PreparedAutoIdRebase {
    allocator: AutoIdAllocator,
    requested: u64,
    next: u64,
    force: bool,
}

impl PreparedAutoIdRebase {
    /// The next id the statement asked for.
    pub const fn requested(&self) -> u64 {
        self.requested
    }

    /// The next id the rebase establishes: the request, raised to
    /// `NextGlobalAutoID` without FORCE.
    pub const fn next(&self) -> u64 {
        self.next
    }

    /// Go `onRebaseAutoID`'s own `adjustNewBaseToNextGlobalID`, run when the
    /// job executes rather than when the statement admitted it: without FORCE
    /// the base rises to the CURRENT `NextGlobalAutoID`, which an earlier
    /// sub-job of the same multi-schema change may have moved. Returns the
    /// `(requested, used)` pair Go words its job warning with when it moved.
    pub fn readjust_to_current_global(&mut self) -> Result<Option<(u64, u64)>, AutoIdError> {
        if self.force {
            return Ok(None);
        }
        let global = self.allocator.next_global().map_err(AutoIdError::Store)?;
        if !exceeds(global, self.next, self.allocator.unsigned) {
            return Ok(None);
        }
        let requested = self.next;
        self.next = global;
        Ok(Some((requested, global)))
    }

    /// Go `onRebaseAutoID` then the schema reload: the shared counter moves
    /// (`Rebase(newBase-1, false)` or `ForceRebase`), and `filterAllocators`
    /// drops the table's allocator of that type, so the next draw starts a
    /// fresh reservation at the default step.
    pub fn execute(self) -> Result<(), AutoIdError> {
        if self.force {
            self.allocator.force_rebase_to_next(self.next)?;
        } else {
            self.allocator
                .rebase_to_next(self.next)
                .map_err(AutoIdError::Store)?;
        }
        self.allocator.forget_reservation();
        Ok(())
    }
}

/// Go `allocator.base` and `allocator.end`.
#[derive(Clone, Copy, Debug)]
struct AutoIdRange {
    /// The id last handed out from this cache.
    base: u64,
    /// The highest id this cache may hand out.
    end: u64,
    /// Go `allocator.step`, updated after each dynamic reservation.
    step: u64,
    /// Go `allocator.lastAllocTime`.
    last_reserve_at: Instant,
}

impl CachedAutoIdAllocator {
    /// A fresh in-process allocator, whose first id is 1.
    pub fn new() -> Self {
        Self::with_store(std::sync::OnceLock::new(), get_step())
    }

    /// An allocator over `store`, reserving `step` ids at a time.
    pub fn over(store: Arc<dyn AutoIdStore>, step: u64) -> Self {
        Self::with_store(std::sync::OnceLock::from(store), step)
    }

    fn with_store(store: std::sync::OnceLock<Arc<dyn AutoIdStore>>, step: u64) -> Self {
        let step = step.max(1);
        Self {
            state: Arc::new(CachedAutoIdState {
                // An empty range, so the first allocation reserves.
                cache: Mutex::new(AutoIdRange {
                    base: 0,
                    end: 0,
                    step,
                    last_reserve_at: Instant::now(),
                }),
                store,
            }),
            initial_step: step,
            // Go `customStep` is false for an allocator on `GetStep()`.
            dynamic_step: step == get_step(),
            unsigned: false,
        }
    }

    fn store(&self) -> &Arc<dyn AutoIdStore> {
        self.state.store.get_or_init(|| Arc::new(LocalAutoIdStore::new()))
    }

    /// Whether `other` is a clone of this allocator rather than a second one
    /// over the same store: same cache, so the same reserved range.
    pub fn shares_cache_with(&self, other: &CachedAutoIdAllocator) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    /// Builds a fresh local range over the same global counter.
    ///
    /// A schema change to `AUTO_ID_CACHE` rebuilds Go's table allocator. The
    /// global high-water mark remains, while the old table object's unused
    /// local range is abandoned.
    pub fn with_step(&self, step: u64) -> Self {
        let mut allocator = Self::over(self.store().clone(), step);
        allocator.unsigned = self.unsigned;
        allocator
    }

    /// Whether this allocator uses Go's single-point `AUTO_ID_CACHE=1` mode.
    pub fn is_single_point(&self) -> bool {
        self.initial_step == 1
    }

    /// Go `allocator.isUnsigned`, set from the AUTO_INCREMENT column's type.
    pub fn set_unsigned(&mut self, unsigned: bool) {
        self.unsigned = unsigned;
    }

    /// Consumes and returns the next id, as its 64-bit pattern.
    ///
    /// Go's `alloc4Signed`/`alloc4Unsigned` both refuse before the counter can
    /// wrap -- `if math.MaxInt64-alloc.base <= n1 { return ErrAutoincReadFailed }`
    /// with `n1 == 1` for a one-row insert -- so the last id an allocator ever
    /// hands out is one BELOW the type's maximum. Captured from TiDB: on a
    /// `BIGINT` at `9223372036854775806` and on a `BIGINT UNSIGNED` at
    /// `18446744073709551614`, the next insert fails with
    /// `[autoid:1467]`. Saturating instead would silently re-issue an id that
    /// already exists.
    ///
    /// The domain is checked BEFORE the store is asked for a range and again
    /// after, which is Go's pair of guards (the local
    /// `math.MaxInt64-alloc.base <= n1` and the in-transaction `tmpStep < n1`)
    /// and is what keeps a refused allocation from burning the last id: Go
    /// returns from inside the reservation without ever calling `Inc`.
    ///
    /// The second guard lets a fresh range end at the type's maximum, so after
    /// `ALTER TABLE ... AUTO_INCREMENT = 9223372036854775807` an insert gets
    /// `9223372036854775807`.
    /// `increment` and `offset` are `@@auto_increment_increment` and
    /// `@@auto_increment_offset` as the caller already resolved them (see
    /// [`get_increment_and_offset`]); the default `1, 1` reduces the seek to
    /// `base + 1`, so the stepped and the ordinary case are the same code.
    pub fn alloc(&self, increment: u64, offset: u64) -> Result<u64, AutoIdError> {
        self.alloc_batch(None, 1, increment, offset)
            .map(|(_, maximum)| maximum)
    }

    /// Go `Allocator.Alloc`: reserve `n` ids and return the half-open batch
    /// description `(base, maximum]` used by the caller to enumerate them.
    /// `stats` are the allocation context's `AllocatorRuntimeStats`.
    fn alloc_batch(
        &self,
        stats: Option<&AllocatorRuntimeStats>,
        n: u64,
        increment: u64,
        offset: u64,
    ) -> Result<(u64, u64), AutoIdError> {
        if n == 0 {
            return Ok((0, 0));
        }
        let mut cache = self.state.cache.lock().expect("auto id cache poisoned");
        // Go `alloc4Signed`/`alloc4Unsigned` first rebases to `offset - 1`
        // when the offset lies beyond the current base. The table caller
        // normally supplies an offset no greater than the increment, but the
        // allocator contract itself permits the full validated offset range:
        // `(base=21, increment=1, offset=30)` must allocate 30, not 22.
        let offset_base = offset.saturating_sub(1);
        if exceeds(offset_base, cache.base, self.unsigned) {
            let mut base = offset_base;
            if exceeds(offset_base, cache.end, self.unsigned) {
                // Go `alloc4Signed`'s offset arm rebases with allocIDs=true,
                // reserving a window in the same transaction.
                if let Some(stats) = stats {
                    stats.record_rebase();
                }
                // The store's counter may stand above `offset_base`, and the
                // window starts there.
                let end;
                (base, end) = self
                    .store()
                    .rebase_alloc(offset_base, cache.step, self.unsigned, stats)
                    .map_err(AutoIdError::Store)?;
                cache.end = end;
            }
            cache.base = base;
        }
        let mut needed = calc_needed_batch_size(cache.base, n, increment, offset, self.unsigned);
        if headroom(cache.base, self.unsigned) <= u128::from(needed) {
            return Err(AutoIdError::Exhausted);
        }
        let mut maximum = cache.base.wrapping_add(needed);
        if exceeds(maximum, cache.end, self.unsigned) {
            // The cached range cannot answer the seek: reserve the next one
            // from the store, which is also where a peer node's allocations
            // become visible. Go re-seeks from the NEW base rather than
            // carrying the old target across (`alloc4Signed`: "CalcNeededBatchSize
            // calculates the total batch size needed on global base"), because
            // the store may have moved the counter further than this node knew.
            let mut next_reservation = cache.step;
            // Go `alloc4Signed` keeps the first reservation at the initial step
            // (`alloc.end > 0`); `alloc4Unsigned` has no such condition.
            if self.dynamic_step && (self.unsigned || cache.end as i64 > 0) {
                next_reservation = next_step(cache.step, cache.last_reserve_at.elapsed());
            }
            if let Some(stats) = stats {
                stats.record_alloc();
            }
            let (base, end) = self
                .store()
                .reserve_batch(next_reservation, n, increment, offset, self.unsigned, stats)
                .map_err(AutoIdError::Store)?;
            // The shared store may have advanced since this allocator last
            // observed it. Go recomputes the batch from that new base rather
            // than carrying the old distance across.
            needed = calc_needed_batch_size(base, n, increment, offset, self.unsigned);
            if headroom(base, self.unsigned) < u128::from(needed) {
                return Err(AutoIdError::Exhausted);
            }
            maximum = base.wrapping_add(needed);
            if exceeds(maximum, end, self.unsigned) {
                return Err(AutoIdError::Exhausted);
            }
            *cache = AutoIdRange {
                base,
                end,
                step: if self.dynamic_step {
                    next_reservation.max(needed)
                } else {
                    cache.step
                },
                last_reserve_at: Instant::now(),
            };
        }
        let base = cache.base;
        cache.base = maximum;
        Ok((base, maximum))
    }

    /// The id the next allocation will return, as a pattern. Meaningful only
    /// while ids remain, which is what `SHOW TABLE STATUS` reports.
    /// The id the next allocation will return, as a pattern. Meaningful only
    /// while ids remain, which is what `SHOW TABLE STATUS` reports.
    ///
    /// go's `tbl.AutoIncID` — what SHOW CREATE/SHOW TABLE STATUS read — is
    /// the STORED counter, i.e. the reserved range's EXCLUSIVE end (the next
    /// id past the batch reservation), not this node's in-cache cursor: after
    /// `AUTO_INCREMENT = 100` plus one insert the oracle reports 30100 (the
    /// 30000-wide reservation), not 101 (oracle-captured on g-view). The
    /// cached range keeps `end` INCLUSIVE, hence the +1.
    pub fn next(&self) -> u64 {
        self.state.cache
            .lock()
            .expect("auto id cache poisoned")
            .end
            .wrapping_add(1)
    }

    /// The id the next SINGLE draw hands out -- the cached range's base plus
    /// one -- which is what `SHOW TABLE STATUS` reports as `Auto_increment`.
    /// go separates this from `SHOW CREATE`'s value: the CREATE side reads
    /// the reserved window's end ([`Self::next`]), the STATUS side reads the
    /// draw cursor (oracle g-view sr: after `AUTO_INCREMENT = 100` and one
    /// drawn id, SHOW CREATE reads 30100 while SHOW TABLE STATUS reads 101;
    /// oracle m20 ai1: the explicit-100 cache-only rebase makes STATUS read
    /// 103). A table whose allocator never drew reports base(0)+1 == 1 -- go
    /// renders that shape as 0, which nothing pins.
    pub fn allocated_next(&self) -> u64 {
        self.state.cache
            .lock()
            .expect("auto id cache poisoned")
            .base
            .wrapping_add(1)
    }

    /// The next id beyond all ranges reserved in the shared store.
    pub fn next_global(&self) -> Result<u64, AutoIdStoreError> {
        self.store().next_global()
    }

    /// Advances the shared counter by one for a DDL validation and discards
    /// this node's old reservation. Go performs this directly through the
    /// meta accessor before changing AUTO_RANDOM bits; the next table object
    /// therefore starts above the new shared high-water mark.
    pub fn advance_global_one(&self) -> Result<u64, AutoIdError> {
        let (base, end) = self
            .store()
            .reserve(1, self.unsigned)
            .map_err(AutoIdError::Store)?;
        if end == base {
            return Err(AutoIdError::Exhausted);
        }
        *self.state.cache.lock().expect("auto id cache poisoned") = AutoIdRange {
            base: end,
            end: 0,
            step: self.initial_step,
            last_reserve_at: Instant::now(),
        };
        Ok(end)
    }

    /// Go `Allocator.Rebase` with `allocIDs == true`: the arm every DML write
    /// path takes (`pkg/executor/insert_common.go:897`, `:993` for an explicit
    /// auto-increment id, `table.go`'s `adjustImplicitRowID` for an assigned
    /// `_tidb_rowid`). A value above this cache's end crosses to the store ONCE
    /// and comes back owning a FRESH RESERVED WINDOW of `step` ids above it
    /// (`rebase4Signed`: `newEnd = min(MaxInt64-step, newBase) + alloc.step`).
    /// That reservation is why a bulk load of rows whose ids climb pays the
    /// store once per window instead of once per row: the next `step` values
    /// sit inside `(base, end]` and settle in the cache alone.
    ///
    /// A value inside the reserved range is settled in the cache alone, and a
    /// value the counter is already past is ignored, both as before.
    pub fn rebase_allocating(
        &self,
        stats: Option<&AllocatorRuntimeStats>,
        value: u64,
    ) -> Result<(), AutoIdStoreError> {
        let mut cache = self.state.cache.lock().expect("auto id cache poisoned");
        if !exceeds(value, cache.base, self.unsigned) {
            return Ok(());
        }
        if exceeds(value, cache.end, self.unsigned) {
            // Go commits BOTH movements in one transaction: the counter passes
            // `value` and this allocator alone owns what lies above it. Setting
            // base from the STORED read (not `value`) is load-bearing -- if a
            // peer's reservation moved the counter past `value` meanwhile, the
            // ids up to that mark are already somebody else's.
            if let Some(stats) = stats {
                stats.record_rebase();
            }
            let (base, end) = self.store().rebase_alloc(value, cache.step, self.unsigned, stats)?;
            cache.end = end;
            cache.base = base;
        } else {
            // Satisfied by the current reservation: cache-only, no store txn
            // (`rebase4Signed`: "Satisfied by alloc.end, need to update alloc.base").
            cache.base = value;
        }
        Ok(())
    }

    /// Go `Allocator.Rebase`: moves the counter so the next id exceeds
    /// `value`. A value the counter is already past is ignored, which is why
    /// an explicit id SMALLER than the counter -- and an `ALTER TABLE ...
    /// AUTO_INCREMENT=` that names a smaller number -- changes nothing.
    ///
    /// A value inside the range this allocator already reserved is settled in
    /// the cache alone: those ids are nobody else's to issue, so raising the
    /// shared counter would say nothing new and would cost a transaction. Go
    /// makes the same cut (`rebase4Signed`: "satisfied by alloc.end, need to
    /// update alloc.base" and nothing more).
    pub fn rebase(&self, value: u64) -> Result<(), AutoIdStoreError> {
        let mut cache = self.state.cache.lock().expect("auto id cache poisoned");
        if !exceeds(value, cache.base, self.unsigned) {
            return Ok(());
        }
        if exceeds(value, cache.end, self.unsigned) {
            self.store().rebase(value, self.unsigned, None)?;
            cache.end = value;
        }
        cache.base = value;
        Ok(())
    }

    /// Go's `AUTO_INCREMENT = n` table option: the counter moves so the NEXT
    /// id is `n`, which is a rebase to its predecessor. `n` at the bottom of
    /// the domain has no predecessor and leaves the counter alone.
    pub fn rebase_to_next(&self, next: u64) -> Result<(), AutoIdStoreError> {
        let last = if self.unsigned {
            next.checked_sub(1)
        } else {
            (next as i64).checked_sub(1).map(|value| value as u64)
        };
        match last {
            Some(last) => self.rebase(last),
            None => Ok(()),
        }
    }

    fn checked_force_rebase_base(&self, next: u64) -> Result<u64, AutoIdError> {
        if next == 0 {
            return Err(AutoIdError::Exhausted);
        }
        if self.unsigned {
            Ok(next - 1)
        } else {
            (next as i64)
                .checked_sub(1)
                .map(|base| base as u64)
                .ok_or(AutoIdError::Exhausted)
        }
    }

    /// Go `ALTER TABLE ... FORCE AUTO_INCREMENT = n`: discard any local
    /// reservation and replace the global base so the next allocation is
    /// exactly `n`, even when that moves the counter backwards.
    pub fn force_rebase_to_next(&self, next: u64) -> Result<(), AutoIdError> {
        let base = self.checked_force_rebase_base(next)?;
        let mut cache = self.state.cache.lock().expect("auto id cache poisoned");
        self.store()
            .force_rebase(base, self.unsigned)
            .map_err(AutoIdError::Store)?;
        *cache = AutoIdRange {
            base,
            // An empty reservation is deliberately encoded with end == 0,
            // even when `base` is nonzero: the next allocation must take the
            // normal initial-size reservation from the forced global base,
            // not adapt a fresh cache as though it had just consumed a range.
            end: 0,
            step: self.initial_step,
            last_reserve_at: Instant::now(),
        };
        Ok(())
    }

    /// Drops any range this allocator still holds, so the next allocation
    /// reserves afresh from the stored counter.
    ///
    /// Go reaches the same state by rebuilding the table's allocators when a
    /// new `InfoSchema` is built: a counter that some other writer moved --
    /// `ALTER TABLE ... AUTO_INCREMENT` is the one that moves it out from
    /// under a live node -- must be re-read, or this node keeps handing out
    /// the ids it reserved before the change and the statement looks like it
    /// did nothing. The ids in the abandoned range are skipped, which is the
    /// same hole Go leaves.
    pub fn forget_reservation(&self) {
        let mut cache = self.state.cache.lock().expect("auto id cache poisoned");
        *cache = AutoIdRange {
            base: 0,
            end: 0,
            step: self.initial_step,
            last_reserve_at: Instant::now(),
        };
    }

    /// Starts the counter over, so the next id is 1 again.
    ///
    /// Go reaches this by replacing the table (TRUNCATE builds a new table id
    /// with a fresh allocator), so unlike `rebase` it also moves DOWN.
    pub fn reset(&self) -> Result<(), AutoIdStoreError> {
        let mut cache = self.state.cache.lock().expect("auto id cache poisoned");
        self.store().reset()?;
        *cache = AutoIdRange {
            base: 0,
            end: 0,
            step: self.initial_step,
            last_reserve_at: Instant::now(),
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use tidb_goruntime::sync::Barrier;

    fn allocator(unsigned: bool) -> (Arc<LocalAutoIdStore>, CachedAutoIdAllocator) {
        let store = Arc::new(LocalAutoIdStore::new());
        let mut allocator = CachedAutoIdAllocator::over(store.clone(), DEFAULT_AUTO_ID_STEP);
        allocator.set_unsigned(unsigned);
        (store, allocator)
    }

    fn allocator_over(store: &Arc<LocalAutoIdStore>, unsigned: bool) -> CachedAutoIdAllocator {
        let mut allocator = CachedAutoIdAllocator::over(store.clone(), DEFAULT_AUTO_ID_STEP);
        allocator.set_unsigned(unsigned);
        allocator
    }

    fn global_next(store: &LocalAutoIdStore) -> u64 {
        store.last.load(Ordering::SeqCst).wrapping_add(1)
    }

    fn cache_end(allocator: &CachedAutoIdAllocator) -> u64 {
        allocator.state.cache.lock().expect("auto id cache").end
    }

    /// Source: `pkg/meta/autoid/autoid_test.go::TestNextStep`.
    #[test]
    fn test_next_step() {
        assert_eq!(next_step(2_000_000, Duration::from_nanos(1)), 2_000_000);
        assert_eq!(next_step(678_910, Duration::from_secs(10)), 678_910);
        assert_eq!(next_step(50_000, Duration::from_secs(600)), 30_000);
    }

    /// Go `NextStep`'s `mockAutoIDCustomize` (`TestAllocComputationIssue`'s
    /// step of 3) and `mockAutoIDChange` (`GetStep()`, the fixed step
    /// `TestSignedAutoid` and `TestUnsignedAutoid` count with).
    #[test]
    fn next_step_failpoints() {
        {
            let _customize = tidb_failpoint::enable_for_test(
                "github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDCustomize",
                "return(true)",
            );
            assert_eq!(next_step(2_000_000, Duration::from_nanos(1)), 3);
        }
        let _change =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", "return(true)");
        assert_eq!(next_step(2_000_000, Duration::from_nanos(1)), DEFAULT_AUTO_ID_STEP);
    }

    #[test]
    fn changing_cache_step_keeps_the_global_counter_and_discards_the_old_range() {
        let store = Arc::new(LocalAutoIdStore::new());
        let allocator = CachedAutoIdAllocator::over(store.clone(), DEFAULT_AUTO_ID_STEP);
        assert_eq!(allocator.alloc(1, 1), Ok(1));
        assert_eq!(allocator.next_global(), Ok(DEFAULT_AUTO_ID_STEP + 1));

        let allocator = allocator.with_step(100);
        assert_eq!(allocator.alloc(1, 1), Ok(DEFAULT_AUTO_ID_STEP + 1));
        assert_eq!(allocator.next_global(), Ok(DEFAULT_AUTO_ID_STEP + 101));
    }

    #[test]
    fn local_allocator_clones_share_the_counter_before_its_first_use() {
        let allocator = CachedAutoIdAllocator::new();
        let clone = allocator.clone();
        let separate = CachedAutoIdAllocator::new();
        assert!(allocator.shares_cache_with(&clone));
        assert!(!allocator.shares_cache_with(&separate));

        assert_eq!(clone.alloc(1, 1), Ok(1));
        assert_eq!(allocator.alloc(1, 1), Ok(2));
        assert_eq!(separate.alloc(1, 1), Ok(1));

        let replaced = clone.with_step(100);
        assert!(!allocator.shares_cache_with(&replaced));
        assert_eq!(replaced.alloc(1, 1), Ok(DEFAULT_AUTO_ID_STEP + 1));
        assert_eq!(allocator.next_global(), Ok(DEFAULT_AUTO_ID_STEP + 101));
    }

    /// Complete allocator-value translation of
    /// `pkg/meta/autoid/autoid_test.go::TestSignedAutoid`.
    #[test]
    fn test_signed_autoid() {
        let _change =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", "return(true)");
        let (store, mut alloc) = allocator(false);
        assert_eq!(global_next(&store), 1);
        assert_eq!(alloc.alloc(1, 1), Ok(1));
        assert_eq!(alloc.alloc(1, 1), Ok(2));
        assert_eq!(global_next(&store), DEFAULT_AUTO_ID_STEP + 1);

        alloc.rebase(1).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(3));
        alloc.rebase(3).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(4));
        alloc.rebase(10).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(11));
        alloc.rebase(3010).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(3011));

        alloc = allocator_over(&store, false);
        assert_eq!(alloc.alloc(1, 1), Ok(DEFAULT_AUTO_ID_STEP + 1));

        let (_, table_two) = allocator(false);
        table_two.rebase(1).unwrap();
        assert_eq!(table_two.alloc(1, 1), Ok(2));

        let (table_three_store, first_table_three) = allocator(false);
        first_table_three.rebase(3210).unwrap();
        let table_three = allocator_over(&table_three_store, false);
        table_three.rebase(3000).unwrap();
        assert_eq!(table_three.alloc(1, 1), Ok(3211));
        table_three.rebase(6543).unwrap();
        assert_eq!(table_three.alloc(1, 1), Ok(6544));
        table_three.rebase(i64::MAX as u64 - 1).unwrap();
        assert_eq!(table_three.alloc(1, 1), Err(AutoIdError::Exhausted));
        table_three.rebase(i64::MAX as u64).unwrap();

        let (batch_store, batch) = allocator(false);
        assert_eq!(global_next(&batch_store), 1);
        assert_eq!(batch.alloc_batch(None, 1, 1, 1), Ok((0, 1)));
        assert_eq!(batch.alloc_batch(None, 2, 1, 1), Ok((1, 3)));
        assert_eq!(batch.alloc_batch(None, 100, 1, 1), Ok((3, 103)));
        batch.rebase(1000).unwrap();
        assert_eq!(batch.alloc_batch(None, 3, 1, 1), Ok((1000, 1003)));
        let last_reserved_end = cache_end(&batch);
        batch.rebase(last_reserved_end - 2).unwrap();
        let (minimum, maximum) = batch.alloc_batch(None, 5, 1, 1).unwrap();
        assert_eq!(maximum - minimum, 5);
        assert!(minimum + 1 > last_reserved_end);

        let (_, stepped) = allocator(false);
        assert_eq!(stepped.alloc_batch(None, 1, 2, 100), Ok((99, 100)));
        assert_eq!(stepped.alloc_batch(None, 2, 2, 100), Ok((100, 104)));
        assert_eq!(calc_needed_batch_size(100, 2, 2, 100, false), 4);
        assert_eq!(stepped.alloc_batch(None, 3, 5, 100), Ok((104, 115)));
        assert_eq!(calc_needed_batch_size(104, 3, 5, 100, false), 11);
        assert_eq!(seek_to_first(104, 5, 100, false), 105);
        assert_eq!(stepped.alloc_batch(None, 2, 15, 100), Ok((115, 145)));
        assert_eq!(calc_needed_batch_size(115, 2, 15, 100, false), 30);
        assert_eq!(seek_to_first(115, 15, 100, false), 130);
        assert_eq!(stepped.alloc_batch(None, 2, 15, 200), Ok((199, 215)));
        assert_eq!(calc_needed_batch_size(199, 2, 15, 200, false), 16);
        assert_eq!(seek_to_first(199, 15, 200, false), 200);
    }

    /// Complete allocator-value translation of
    /// `pkg/meta/autoid/autoid_test.go::TestUnsignedAutoid`.
    #[test]
    fn test_unsigned_autoid() {
        let _change =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", "return(true)");
        let (store, mut alloc) = allocator(true);
        assert_eq!(global_next(&store), 1);
        assert_eq!(alloc.alloc(1, 1), Ok(1));
        assert_eq!(alloc.alloc(1, 1), Ok(2));
        assert_eq!(global_next(&store), DEFAULT_AUTO_ID_STEP + 1);

        alloc.rebase(1).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(3));
        alloc.rebase(3).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(4));
        alloc.rebase(10).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(11));
        alloc.rebase(3010).unwrap();
        assert_eq!(alloc.alloc(1, 1), Ok(3011));

        alloc = allocator_over(&store, true);
        assert_eq!(alloc.alloc(1, 1), Ok(DEFAULT_AUTO_ID_STEP + 1));

        let (_, table_two) = allocator(true);
        table_two.rebase(1).unwrap();
        assert_eq!(table_two.alloc(1, 1), Ok(2));

        let (table_three_store, first_table_three) = allocator(true);
        first_table_three.rebase(3210).unwrap();
        let table_three = allocator_over(&table_three_store, true);
        table_three.rebase(3000).unwrap();
        assert_eq!(table_three.alloc(1, 1), Ok(3211));
        table_three.rebase(6543).unwrap();
        assert_eq!(table_three.alloc(1, 1), Ok(6544));
        table_three.rebase(u64::MAX - 1).unwrap();
        assert_eq!(table_three.alloc(1, 1), Err(AutoIdError::Exhausted));
        table_three.rebase(u64::MAX).unwrap();

        let (batch_store, batch) = allocator(true);
        assert_eq!(global_next(&batch_store), 1);
        assert_eq!(batch.alloc_batch(None, 2, 1, 1), Ok((0, 2)));
        batch.rebase(500).unwrap();
        assert_eq!(batch.alloc_batch(None, 2, 1, 1), Ok((500, 502)));
        let last_reserved_end = cache_end(&batch);
        batch.rebase(last_reserved_end - 2).unwrap();
        let (minimum, maximum) = batch.alloc_batch(None, 5, 1, 1).unwrap();
        assert_eq!(maximum - minimum, 5);
        assert!(minimum + 1 > last_reserved_end);

        let (_, stepped) = allocator(true);
        let offset = u64::MAX - 100;
        assert_eq!(
            stepped.alloc_batch(None, 2, 2, offset),
            Ok((u64::MAX - 101, u64::MAX - 98))
        );
        assert_eq!(
            calc_needed_batch_size(u64::MAX - 101, 2, 2, offset, true),
            3
        );
        assert_eq!(seek_to_first(u64::MAX - 101, 2, offset, true), offset);
    }

    /// Source: `pkg/meta/autoid/autoid_test.go::TestConcurrentAlloc`.
    #[test]
    fn test_concurrent_alloc() {
        let store = Arc::new(LocalAutoIdStore::new());
        let seen = Arc::new(Mutex::new(HashSet::new()));
        let start = Arc::new(Barrier::new(11));
        let mut workers = Vec::new();

        for worker in 0_u64..10 {
            let allocator = CachedAutoIdAllocator::over(store.clone(), 100);
            let seen = seen.clone();
            let start = start.clone();
            workers.push(std::thread::spawn(move || {
                start.wait();
                for iteration in 0_u64..105 {
                    let id = allocator.alloc(1, 1).unwrap();
                    assert!(seen.lock().unwrap().insert(id), "duplicate id {id}");

                    // The Go test chooses 0..99 randomly. A deterministic
                    // permutation keeps every batch size in play without
                    // making a parity test probabilistic.
                    let n = (worker * 37 + iteration * 17) % 100;
                    let (minimum, maximum) = allocator.alloc_batch(None, n, 1, 1).unwrap();
                    let mut seen = seen.lock().unwrap();
                    for id in minimum + 1..=maximum {
                        assert!(seen.insert(id), "duplicate id {id}");
                    }
                }
            }));
        }
        start.wait();
        for worker in workers {
            worker.join().unwrap();
        }
    }

    #[derive(Debug)]
    struct FailingStore;

    /// Wraps [`LocalAutoIdStore`] and counts how often the shared home was
    /// asked to move the counter.
    #[derive(Debug, Default)]
    struct CountingStore {
        inner: LocalAutoIdStore,
        crossings: std::sync::atomic::AtomicUsize,
    }

    impl AutoIdStore for CountingStore {
        fn reserve(&self, step: u64, unsigned: bool) -> Result<(u64, u64), AutoIdStoreError> {
            self.inner.reserve(step, unsigned)
        }

        fn next_global(&self) -> Result<u64, AutoIdStoreError> {
            self.inner.next_global()
        }

        fn rebase(
            &self,
            required: u64,
            unsigned: bool,
            stats: Option<&AllocatorRuntimeStats>,
        ) -> Result<(), AutoIdStoreError> {
            self.crossings
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.rebase(required, unsigned, stats)
        }

        fn rebase_alloc(
            &self,
            required: u64,
            step: u64,
            unsigned: bool,
            stats: Option<&AllocatorRuntimeStats>,
        ) -> Result<(u64, u64), AutoIdStoreError> {
            self.crossings
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.rebase_alloc(required, step, unsigned, stats)
        }

        fn force_rebase(&self, required: u64, unsigned: bool) -> Result<(), AutoIdStoreError> {
            self.inner.force_rebase(required, unsigned)
        }

        fn reset(&self) -> Result<(), AutoIdStoreError> {
            self.inner.reset()
        }
    }

    /// Source: Go `lazyAdjustAutoIncrementDatum` rebasing per row
    /// (`pkg/executor/insert_common.go:897`) through `Rebase(..., allocIDs
    /// =true)`, whose store arm RESERVES a whole window (`autoid.go:408`,
    /// `newEnd = min(MaxInt64-step, newBase) + step`). A monotonic run of
    /// explicit ids therefore crosses to the shared home once per reserved
    /// window, NOT once per row: measured before this fix, every row paid one
    /// meta-key transaction and a 80-statement x 1000-row bulk insert ran ~23x
    /// slower than Go.
    #[test]
    fn an_ascending_run_of_explicit_ids_crosses_the_store_once_per_window() {
        let store = Arc::new(CountingStore::default());
        let mut allocator = CachedAutoIdAllocator::over(store.clone(), 10);
        allocator.set_unsigned(false);
        for id in 1..=35_u64 {
            allocator.rebase_allocating(None, id).unwrap();
        }
        // Windows crossed at 1..=10, 11..=20, 21..=30, 31..=40.
        assert_eq!(store.crossings.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    /// The allocating rebase leaves the counter ABOVE the explicit value: the
    /// next id comes from this node's own window, and a peer reading the home
    /// (`next_global`) sees the reserved end -- Go's post-txn
    /// `alloc.base, alloc.end = newBase, newEnd`.
    #[test]
    fn an_allocating_rebase_returns_owning_the_window_above_the_value() {
        let store = Arc::new(CountingStore::default());
        let mut allocator = CachedAutoIdAllocator::over(store.clone(), 10);
        allocator.set_unsigned(false);
        allocator.rebase_allocating(None, 100).unwrap();
        // Window = (100, 110]; the next allocation is 101, still local.
        assert_eq!(allocator.alloc(1, 1), Ok(101));
        assert_eq!(store.crossings.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(allocator.next_global(), Ok(111));
        // Values INSIDE the window settle in the cache alone.
        allocator.rebase_allocating(None, 105).unwrap();
        assert_eq!(store.crossings.load(std::sync::atomic::Ordering::SeqCst), 1);
        // A value PAST the end owns the next window, from one more crossing.
        allocator.rebase_allocating(None, 118).unwrap();
        assert_eq!(store.crossings.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(allocator.next_global(), Ok(129));
    }

    /// The DDL arm keeps Go's `allocIDs == false` semantics (`ddl/table.go:698`,
    /// ALTER TABLE ... AUTO_INCREMENT=n): the counter lands exactly on the
    /// requested base and NOTHING is reserved beyond it.
    #[test]
    fn a_plain_rebase_still_reserves_nothing() {
        let store = Arc::new(CountingStore::default());
        let mut allocator = CachedAutoIdAllocator::over(store.clone(), 10);
        allocator.set_unsigned(false);
        allocator.rebase(500).unwrap();
        assert_eq!(store.crossings.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(allocator.next_global(), Ok(501));
    }

    impl AutoIdStore for FailingStore {
        fn reserve(&self, _step: u64, _unsigned: bool) -> Result<(u64, u64), AutoIdStoreError> {
            Err(AutoIdStoreError::new("injected"))
        }

        fn next_global(&self) -> Result<u64, AutoIdStoreError> {
            Err(AutoIdStoreError::new("injected"))
        }

        fn rebase(
            &self,
            _required: u64,
            _unsigned: bool,
            _stats: Option<&AllocatorRuntimeStats>,
        ) -> Result<(), AutoIdStoreError> {
            Err(AutoIdStoreError::new("injected"))
        }

        fn force_rebase(&self, _required: u64, _unsigned: bool) -> Result<(), AutoIdStoreError> {
            Err(AutoIdStoreError::new("injected"))
        }

        fn reset(&self) -> Result<(), AutoIdStoreError> {
            Err(AutoIdStoreError::new("injected"))
        }
    }

    /// Source: `pkg/meta/autoid/autoid_test.go::TestRollbackAlloc`.
    #[test]
    fn test_rollback_alloc() {
        let allocator = CachedAutoIdAllocator::over(Arc::new(FailingStore), 1);
        assert_eq!(
            allocator.alloc(1, 1),
            Err(AutoIdError::Store(AutoIdStoreError::new("injected")))
        );
        {
            let cache = allocator.state.cache.lock().unwrap();
            assert_eq!((cache.base, cache.end), (0, 0));
        }

        assert_eq!(
            allocator.rebase(100),
            Err(AutoIdStoreError::new("injected"))
        );
        let cache = allocator.state.cache.lock().unwrap();
        assert_eq!((cache.base, cache.end), (0, 0));
    }

    #[test]
    fn force_rebase_discards_the_reserved_range() {
        let (store, allocator) = allocator(false);
        assert_eq!(allocator.alloc(1, 1), Ok(1));
        assert_eq!(allocator.alloc(1, 1), Ok(2));
        // The dynamic allocator has already reserved a range past 2. FORCE
        // must replace both that cache and the shared home, or a later insert
        // would keep handing out the stale reserved ids instead of 2.
        allocator.force_rebase_to_next(2).unwrap();
        assert_eq!(allocator.alloc(1, 1), Ok(2));
        assert_eq!(store.last.load(Ordering::SeqCst), DEFAULT_AUTO_ID_STEP + 1);
        assert_eq!(
            allocator.force_rebase_to_next(0),
            Err(AutoIdError::Exhausted)
        );
    }

    #[test]
    fn prepared_rebase_retains_the_live_allocator() {
        let (store, cached) = allocator(false);
        let allocator = AutoIdAllocator {
            backend: AllocatorBackend::Cached(cached),
            unsigned: false,
        };
        let rebase = allocator.prepare_rebase_to_next(2, false).unwrap();
        assert_eq!(global_next(&store), 1, "preparation does not reserve IDs");
        // Interleave another holder's allocations while the DDL is prepared.
        let writer = allocator.clone();
        assert_eq!(writer.alloc(1, 1), Ok(1));
        assert_eq!(writer.alloc(1, 1), Ok(2));
        rebase.execute().unwrap();
        // Go's schema reload drops the allocator: the next draw reserves past
        // the range the writer held.
        let next = DEFAULT_AUTO_ID_STEP + 1;
        assert_eq!(writer.alloc(1, 1), Ok(next));
        assert_eq!(allocator.alloc(1, 1), Ok(next + 1));

        let force = allocator.prepare_rebase_to_next(2, true).unwrap();
        assert_eq!(writer.alloc(1, 1), Ok(next + 2), "FORCE is deferred too");
        force.execute().unwrap();
        assert_eq!(writer.alloc(1, 1), Ok(2), "execution keeps FORCE semantics");
    }

    #[test]
    fn prepared_rebase_preserves_store_errors_and_validates_without_writes() {
        let allocator = AutoIdAllocator::over(Arc::new(FailingStore), 1);
        let injected = AutoIdError::Store(AutoIdStoreError::new("injected"));
        // Without FORCE, Go reads `NextGlobalAutoID` before rebasing.
        assert_eq!(
            allocator.prepare_rebase_to_next(100, false).unwrap_err(),
            injected
        );
        let rebase = allocator.prepare_rebase_to_next(100, true).unwrap();
        assert_eq!(rebase.execute(), Err(injected));
        assert!(matches!(
            allocator.prepare_rebase_to_next(0, true),
            Err(AutoIdError::Exhausted)
        ));
        assert!(matches!(
            allocator.prepare_rebase_to_next(i64::MIN as u64, true),
            Err(AutoIdError::Exhausted)
        ));
        let AllocatorBackend::Cached(cached) = &allocator.backend else {
            panic!("cached allocator")
        };
        let cache = cached.state.cache.lock().unwrap();
        assert_eq!((cache.base, cache.end), (0, 0));
    }

    /// Source: `pkg/meta/autoid/autoid_test.go::TestIssue40584`.
    #[test]
    fn test_issue40584() {
        let allocator = Arc::new(CachedAutoIdAllocator::new());
        let start = Arc::new(Barrier::new(3));

        let allocating = {
            let allocator = allocator.clone();
            let start = start.clone();
            std::thread::spawn(move || {
                start.wait();
                for _ in 0..20_000 {
                    allocator.alloc(1, 1).unwrap();
                }
            })
        };
        let reading = {
            let allocator = allocator.clone();
            let start = start.clone();
            std::thread::spawn(move || {
                start.wait();
                for _ in 0..20_000 {
                    let _ = allocator.allocated_next();
                }
            })
        };

        start.wait();
        allocating.join().unwrap();
        reading.join().unwrap();
        assert_eq!(allocator.allocated_next(), 20_001);
    }

    /// Allocation cases from Go TestInMemoryAlloc over an uncached local counter.
    ///
    #[test]
    fn test_in_memory_alloc() {
        fn alloc_many(
            allocator: &CachedAutoIdAllocator,
            count: u64,
            increment: u64,
            offset: u64,
        ) -> Result<u64, AutoIdError> {
            allocator
                .alloc_batch(None, count, increment, offset)
                .map(|(_, maximum)| maximum)
        }

        let allocator = CachedAutoIdAllocator::over(Arc::new(LocalAutoIdStore::new()), 1);
        assert_eq!(allocator.next(), 1);
        assert_eq!(alloc_many(&allocator, 1, 1, 1), Ok(1));
        assert_eq!(allocator.next(), 2);
        assert_eq!(alloc_many(&allocator, 1, 1, 1), Ok(2));
        assert_eq!(alloc_many(&allocator, 10, 1, 1), Ok(12));
        assert_eq!(alloc_many(&allocator, 1, 10, 1), Ok(21));
        assert_eq!(alloc_many(&allocator, 1, 1, 30), Ok(30));

        allocator.rebase(40).unwrap();
        assert_eq!(alloc_many(&allocator, 1, 1, 1), Ok(41));
        assert_eq!(allocator.next(), 42);
        allocator.rebase(10).unwrap();
        assert_eq!(alloc_many(&allocator, 1, 1, 1), Ok(42));

        allocator.rebase(i64::MAX as u64 - 2).unwrap();
        assert_eq!(alloc_many(&allocator, 1, 1, 1), Ok(i64::MAX as u64 - 1));
        assert_eq!(alloc_many(&allocator, 1, 1, 1), Err(AutoIdError::Exhausted));

        let mut unsigned = CachedAutoIdAllocator::over(Arc::new(LocalAutoIdStore::new()), 1);
        unsigned.set_unsigned(true);
        let near_unsigned_max = u64::MAX - 2;
        unsigned.rebase(near_unsigned_max).unwrap();
        assert_eq!(unsigned.next(), near_unsigned_max + 1);
        assert_eq!(alloc_many(&unsigned, 1, 1, 1), Ok(near_unsigned_max + 1));
        assert_eq!(alloc_many(&unsigned, 1, 1, 1), Err(AutoIdError::Exhausted));

        let initial_base = CachedAutoIdAllocator::over(Arc::new(LocalAutoIdStore::new()), 1);
        initial_base.rebase_to_next(100).unwrap();
        assert_eq!(initial_base.next(), 100);
        assert_eq!(alloc_many(&initial_base, 1, 1, 1), Ok(100));
    }
    /// Go `alloc4Signed` and `alloc4Unsigned` compare the room left with the
    /// batch before `Inc`: the type's maximum is handed out, and a batch that
    /// does not fit leaves the counter where it is.
    #[test]
    fn the_last_id_is_handed_out_and_a_refused_batch_burns_nothing() {
        for (unsigned, maximum) in [(false, i64::MAX as u64), (true, u64::MAX)] {
            let store = Arc::new(LocalAutoIdStore::new());
            store.last.store(maximum - 3, Ordering::SeqCst);

            let refused = allocator_over(&store, unsigned);
            assert_eq!(refused.alloc_batch(None, 4, 1, 1).map(|(_, last)| last), Err(AutoIdError::Exhausted));
            assert_eq!(store.last.load(Ordering::SeqCst), maximum - 3);

            let last = allocator_over(&store, unsigned);
            assert_eq!(last.alloc_batch(None, 3, 1, 1).map(|(_, last)| last), Ok(maximum));
        }
    }

    /// Go `alloc4Unsigned` grows the step at its first reservation,
    /// `alloc4Signed` only once it holds a range (`alloc.end > 0`).
    #[test]
    fn the_first_unsigned_reservation_uses_the_grown_step() {
        let (store, signed) = allocator(false);
        signed.alloc(1, 1).unwrap();
        assert_eq!(store.last.load(Ordering::SeqCst), DEFAULT_AUTO_ID_STEP);
        let (store, unsigned) = allocator(true);
        unsigned.alloc(1, 1).unwrap();
        assert_eq!(store.last.load(Ordering::SeqCst), 2_000_000);
    }
}
