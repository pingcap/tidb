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

//! `pkg/executor/internal/exec`: the [`Executor`] trait and the [`ExecutorMeta`]
//! shared base state.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod adaptive_limit_controller;
pub mod fast_bytes_map;
pub mod index_usage_reporter;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_expr::schema::Schema;

use tidb_driver_error::ExecError;

/// Go `exec.Executor`: a pull-based operator in the execution tree.
///
/// Callers drive it with `open()`, repeated `next(&mut chunk)` (an empty result
/// chunk signals EOF, as in Go), then `close()`.
///
/// Go's `RuntimeStats` is applied by physical-plan construction when the
/// statement has an enabled runtime-stat source. The remaining observability/
/// control methods (`HandleSQLKillerSignal`,
/// `RegisterSQLAndPlanInExecForTopProfiling`, `Detach`) and the
/// `context.Context` argument are still outside this trait. Physical-plan
/// construction applies Go's before/after SQL-killer behavior at each built
/// operator boundary and converts Open/Next/Close panics to executor errors.
pub trait Executor: Send {
    /// Go `Open`: prepare the operator (and, by convention, its children).
    fn open(&mut self) -> Result<(), ExecError>;

    /// Go `Next`: produce the next batch of rows into `req` (which is reset
    /// first). An empty `req` on return means the operator is exhausted.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError>;

    /// Go `Close`: release resources.
    fn close(&mut self) -> Result<(), ExecError>;

    /// Go's embedded `BaseExecutor`: the schema, result types and chunk
    /// sizes the methods below answer with. A wrapper with no Go executor of
    /// its own hands out the one of the executor it wraps.
    fn base(&self) -> &ExecutorMeta;

    /// Go `Schema`: the operator's output schema.
    fn schema(&self) -> &Schema {
        self.base().schema()
    }

    /// Go `RetFieldTypes`: the output column types.
    fn ret_field_types(&self) -> &[FieldType] {
        self.base().ret_field_types()
    }

    /// Go `InitCap`: the initial per-chunk row capacity.
    fn init_cap(&self) -> usize {
        self.base().init_cap()
    }

    /// Go `MaxChunkSize`: the maximum per-chunk row count.
    fn max_chunk_size(&self) -> usize {
        self.base().max_chunk_size()
    }

    /// Go `NewChunk`: allocate a result chunk sized for this operator's output.
    fn new_chunk(&self) -> Chunk {
        self.base().new_chunk()
    }

    /// Go `exec.NewFirstChunk(e)`: `chunk.New(e.RetFieldTypes(), e.InitCap(),
    /// e.MaxChunkSize())`, never from the executor's `AllocPool`.
    fn new_first_chunk(&self) -> Chunk {
        Chunk::new(self.ret_field_types(), self.init_cap(), self.max_chunk_size())
    }

    /// Go `e.plans[0].ID()` of a coprocessor reader: the scan plan whose cop
    /// tasks and rows its index usage report reads from the statement's
    /// `RuntimeStatsColl`. `None` for any other operator.
    fn index_usage_plan_id(&self) -> Option<i64> {
        self.transparent_child_ref()?.index_usage_plan_id()
    }

    /// Go `UnionScanExec.open`'s `reader.(type)` switch: this operator as
    /// the reader a union scan reads the transaction's buffer beside, seen
    /// through the wrappers the builder puts around it (and a
    /// `SelectionExec`, which Go looks through). `None` for any other
    /// operator.
    fn union_scan_reader(&mut self) -> Option<&mut dyn std::any::Any> {
        self.transparent_child()?.union_scan_reader()
    }

    /// Go `executorBuilder.attachAdaptiveLimitController`'s type switches:
    /// this operator as an adaptive LIMIT candidate (`IndexLookUpJoin`,
    /// `IndexLookUpExecutor`, `IndexReaderExecutor`, `TableReaderExecutor`),
    /// seen through the wrappers the builder puts around it, and through a
    /// `ProjectionExec` (Go `skipAdaptiveLimitProjections`). `None` for any
    /// other operator: a Selection or a blocking operator stops the budget.
    fn adaptive_limit_node(&mut self) -> Option<&mut dyn std::any::Any> {
        self.transparent_child()?.adaptive_limit_node()
    }

    /// Go `aggExecutorTreeInputEmpty` (`pkg/executor/join/hash_join_v1.go`):
    /// whether this already-executed operator tree is an aggregation that saw
    /// NO input row, and therefore owes its single output row entirely to the
    /// aggregates' default values.
    ///
    /// Only `tidb_executor::apply::NestedLoopApplyExec` asks, and only of its outer child --
    /// see the rule quoted there. Go's walk recurses through a SINGLE-child
    /// operator, stops at a join (`false`) and needs every branch of a union
    /// to be empty; the default here is Go's leaf answer, so an operator that
    /// is not an aggregation and does not forward reports `false`.
    fn agg_tree_input_empty(&self) -> bool {
        self.transparent_child_ref().is_some_and(|child| child.agg_tree_input_empty())
    }

    /// Go `Executor.FoundRows`: a completed query total, or `None` to use
    /// returned-row counting. The result set asks only after a successful
    /// EOF. Go's `BaseExecutorV2` answers `(0, false)`; a wrapper with no Go
    /// executor of its own answers as the executor it wraps.
    fn found_rows(&self) -> Option<u64> {
        self.transparent_child_ref().and_then(|child| child.found_rows())
    }

    /// Go `Executor.Detach` with `executor.Detach`'s walk of its children:
    /// whether this executor and every child of it can keep running after
    /// the session context moves on to another statement. Go's detached copy
    /// carries static contexts; an executor here owns its statement state
    /// already, so a detachable tree is handed over as it is. The default is
    /// Go's `BaseExecutorV2.Detach`: `false`.
    fn detach(&mut self) -> bool {
        self.transparent_child().is_some_and(|child| child.detach())
    }

    /// The executor this operator wraps without changing its rows, schema
    /// or order, where Go has no executor of its own (statement-kill checks,
    /// runtime-stats registration, index-usage reporting): every optional
    /// hook above then answers as that executor does, so a wrapper cannot
    /// hide a capability by forgetting to forward it. `None` (the default)
    /// for a real operator.
    fn transparent_child(&mut self) -> Option<&mut dyn Executor> {
        None
    }

    /// [`Self::transparent_child`] for the hooks that read `&self`.
    fn transparent_child_ref(&self) -> Option<&dyn Executor> {
        None
    }

    /// Go `PointGetExecutor.Recreated`: this kept executor (with the
    /// executors it wraps) initialised again for its cached plan's next
    /// execution, each taking its part of `recreate`. `false` (the default:
    /// Go reuses no other executor) leaves it unusable, and the caller builds
    /// a new tree.
    fn recreated(&mut self, _recreate: &mut Recreate<'_>) -> bool {
        false
    }

    /// Go `PsStmt.PointGet.Executor = exec`: this closed executor (with the
    /// executors it wraps) kept for its cached plan's next execution, which
    /// [`Self::recreated`] initialises again. It lets go of what its
    /// statement lent it (the transaction's store, the statement's context,
    /// memory and stats), which Go's collector would reclaim, so a kept tree
    /// holds no statement alive. `false` (the default) when it cannot be
    /// kept: the caller drops it.
    fn kept_for_reuse(&mut self) -> bool {
        false
    }
}

/// What [`Executor::recreated`] initialises a kept executor tree with: one
/// part per layer, which that layer takes (a part left over, or one a layer
/// misses, means the tree is not the one the builder keeps).
pub struct Recreate<'a> {
    /// Go `Recreated`'s `buildIndexUsageReporter`, for
    /// [`index_usage_reporter::PointIndexUsageExec`].
    pub index_usage: Option<index_usage_reporter::PointIndexUsageRecreate>,
    /// The parts of the builder's own executors, a type the builder defines.
    pub builder: &'a mut dyn std::any::Any,
}


/// A row counter owned by one executor and observed by its statement.
/// Moving the executor to a worker does not move or invalidate the observer.
/// Counts carry no data-publication ordering; chunk/worker handoffs do that.
#[derive(Clone, Debug, Default)]
pub struct RowCount(Arc<AtomicU64>);

impl RowCount {
    /// Read the current count without synchronizing executor data.
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Replace the count from its single owning executor.
    pub fn set(&self, rows: u64) {
        self.0.store(rows, Ordering::Relaxed);
    }
}

/// Go `exec.executorMeta`: the schema/id/children/result-type base state shared
/// by every operator (Go embeds it via `BaseExecutorV2`).
///
/// The chunk-sizing fields (`init_cap`, `max_chunk_size`) and the
/// `AllocPool` come from Go's `executorChunkAllocator`; runtime stats attach
/// at the physical-builder boundary, while killer and RU-tracking helpers
/// remain deferred.
#[derive(Clone)]
pub struct ExecutorMeta {
    schema: Arc<Schema>,
    /// Shared with the plan whose schema it was derived from (no copy per
    /// execution of a cached plan).
    ret_field_types: Arc<[FieldType]>,
    id: i64,
    init_cap: usize,
    max_chunk_size: usize,
    /// Go `executorChunkAllocator.AllocPool`: the session's reusable chunk
    /// allocator when the executor was built, else plain `chunk.New` (Go's
    /// `NewEmptyAllocator`).
    alloc_pool: Option<Arc<dyn tidb_chunk::alloc::Allocator>>,
}

impl std::fmt::Debug for ExecutorMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutorMeta")
            .field("schema", &self.schema)
            .field("ret_field_types", &self.ret_field_types)
            .field("id", &self.id)
            .field("init_cap", &self.init_cap)
            .field("max_chunk_size", &self.max_chunk_size)
            .field("alloc_pool", &self.alloc_pool.is_some())
            .finish()
    }
}

impl ExecutorMeta {
    /// Go `newExecutorMeta` (+ the chunk-allocator sizing): derives the result
    /// field types from the schema's columns.
    ///
    /// # Panics
    /// If a schema column lacks a result type -- Go dereferences `RetType`
    /// unconditionally, so a nil there is already a bug at this point.
    #[must_use]
    pub fn new(schema: Schema, id: i64, init_cap: usize, max_chunk_size: usize) -> Self {
        Self::new_shared(Arc::new(schema), id, init_cap, max_chunk_size)
    }

    /// [`Self::new`] over a schema shared with its plan.
    pub fn new_shared(schema: Arc<Schema>, id: i64, init_cap: usize, max_chunk_size: usize) -> Self {
        let ret_field_types: Arc<[FieldType]> = schema
            .columns
            .iter()
            .map(|c| {
                FieldType::clone(
                    c.ret_type
                        .as_deref()
                        .expect("executor schema column must have a result type"),
                )
            })
            .collect();
        ExecutorMeta {
            schema,
            ret_field_types,
            id,
            init_cap,
            max_chunk_size,
            alloc_pool: None,
        }
    }

    /// [`Self::new_shared`] with `schema`'s result types already derived
    /// (a plan keeps them beside its schema).
    #[must_use]
    pub fn new_with_types(
        schema: Arc<Schema>,
        ret_field_types: Arc<[FieldType]>,
        id: i64,
        init_cap: usize,
        max_chunk_size: usize,
    ) -> Self {
        debug_assert_eq!(schema.columns.len(), ret_field_types.len());
        ExecutorMeta { schema, ret_field_types, id, init_cap, max_chunk_size, alloc_pool: None }
    }

    /// Go `newExecutorChunkAllocator`'s `AllocPool: vars.GetChunkAllocator()`.
    #[must_use]
    pub fn with_alloc_pool(mut self, alloc_pool: Option<Arc<dyn tidb_chunk::alloc::Allocator>>) -> Self {
        self.alloc_pool = alloc_pool;
        self
    }

    /// Go `Recreated`'s new `BaseExecutor` over the statement's allocator.
    pub fn set_alloc_pool(&mut self, alloc_pool: Option<Arc<dyn tidb_chunk::alloc::Allocator>>) {
        self.alloc_pool = alloc_pool;
    }

    /// Go `AllocPool`, for a writer that sizes its own child chunk
    /// (`newDMLChildChunk`).
    #[must_use]
    pub fn alloc_pool(&self) -> Option<&Arc<dyn tidb_chunk::alloc::Allocator>> {
        self.alloc_pool.as_ref()
    }

    /// Go `Schema`.
    #[must_use]
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Go `RetFieldTypes`.
    #[must_use]
    pub fn ret_field_types(&self) -> &[FieldType] {
        &self.ret_field_types
    }

    /// The same types as a handle, for a worker that outlives a borrow.
    #[must_use]
    pub fn ret_field_types_shared(&self) -> &Arc<[FieldType]> {
        &self.ret_field_types
    }

    /// Go `ID`.
    #[must_use]
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Go `InitCap`.
    #[must_use]
    pub fn init_cap(&self) -> usize {
        if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/internal/exec/initCap") {
            return value.int() as usize;
        }
        self.init_cap
    }

    /// Go `MaxChunkSize`.
    #[must_use]
    pub fn max_chunk_size(&self) -> usize {
        if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/internal/exec/maxChunkSize") {
            return value.int() as usize;
        }
        self.max_chunk_size
    }

    /// Go `NewChunk`: a result chunk for this operator's output types.
    #[must_use]
    pub fn new_chunk(&self) -> Chunk {
        self.new_chunk_with_capacity(&self.ret_field_types, self.init_cap(), self.max_chunk_size())
    }

    /// Go `exec.NewFirstChunk` over this executor: `chunk.New` with its own
    /// types and sizes, never from the `AllocPool`.
    #[must_use]
    pub fn new_first_chunk(&self) -> Chunk {
        Chunk::new(&self.ret_field_types, self.init_cap(), self.max_chunk_size())
    }

    /// Go `NewChunkWithCapacity`: `AllocPool.Alloc(fields, capacity,
    /// maxChunkSize)`.
    #[must_use]
    pub fn new_chunk_with_capacity(&self, fields: &[FieldType], capacity: usize, max_chunk_size: usize) -> Chunk {
        new_chunk_with_alloc_pool(self.alloc_pool.as_ref(), fields, capacity, max_chunk_size)
    }
}

/// Go `exec.NewFirstChunk(e)`: `chunk.New(e.RetFieldTypes(), e.InitCap(),
/// e.MaxChunkSize())`, never from the executor's `AllocPool` (unlike
/// `NewChunk` / `TryNewCacheChunk`).
#[must_use]
pub fn new_first_chunk(e: &dyn Executor) -> Chunk {
    e.new_first_chunk()
}

/// Go `AllocPool.Alloc(fields, capacity, maxChunkSize)`, an absent pool being
/// Go's `emptyAllocator` (`chunk.New`).
#[must_use]
pub fn new_chunk_with_alloc_pool(
    alloc_pool: Option<&Arc<dyn tidb_chunk::alloc::Allocator>>,
    fields: &[FieldType],
    capacity: usize,
    max_chunk_size: usize,
) -> Chunk {
    match alloc_pool {
        Some(pool) => pool.alloc(fields, capacity, max_chunk_size).into_pooled_chunk(),
        None => Chunk::new(fields, capacity, max_chunk_size),
    }
}

#[cfg(test)]
mod chunk_allocator_failpoint_tests {
    use super::*;

    /// Go `initCap` / `maxChunkSize`: the failpoint's value replaces the
    /// executor's chunk sizing.
    #[test]
    fn chunk_size_failpoints_override_the_executor_sizes() {
        let meta = ExecutorMeta::new(Schema::default(), 1, 32, 1024);
        assert_eq!((meta.init_cap(), meta.max_chunk_size()), (32, 1024));
        let _init_cap = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/internal/exec/initCap", "return(2)");
        let _max_chunk_size =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/internal/exec/maxChunkSize", "return(4)");
        assert_eq!((meta.init_cap(), meta.max_chunk_size()), (2, 4));
        assert_eq!(meta.new_first_chunk().capacity(), 2);
    }
}
