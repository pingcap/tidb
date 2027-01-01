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

//! Memory tracking, OOM actions, resource pools, and global arbitration.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod memory_errors;
mod action;
mod arbitrator;
mod arbitrator_utils;
mod heap_profile;
mod mem_state_recorder;
mod pool;
mod process;
mod tracker;
mod kill_stop;
pub use kill_stop::KillStop;

mod global_analyze;
pub mod gctuner;
pub use global_analyze::{
    get_mem_quota_analyze, set_mem_quota_analyze, GlobalPanicOnExceed,
    GLOBAL_ANALYZE_MEMORY_TRACKER, GLOBAL_PANIC_ANALYZE_MEMORY_EXCEED, GLOBAL_PANIC_MEMORY_EXCEED,
    GLOBAL_PANIC_STORAGE_EXCEED, LABEL_FOR_ANALYZE_MEMORY, LABEL_FOR_GLOBAL_MEMORY,
};
pub use action::{
    mem_exceed_error, ActionOnExceed, ActionWithPriority, ArcAction, BaseOomAction, LogHook, LogOnExceed,
    PanicOnExceed,
    DEF_CURSOR_FETCH_SPILL_PRIORITY, DEF_LOG_PRIORITY, DEF_PANIC_PRIORITY, DEF_RATE_LIMIT_PRIORITY,
    DEF_SPILL_PRIORITY,
};
pub use arbitrator::{
    cancel_channel, ArbitrateHelper, ArbitrateResult, ArbitrationContext, ArbitrationPriority,
    ArbitratorStopReason, ArbitratorWorkMode, CancelChannel, CancelHandle, ConcurrentBudget,
    ExecMetricsCounter, LastRisk, MemArbitrator, MemArbitratorActions, MemPoolQuotaUsage, MemStats,
    NumByPattern, NumByPriority, PairSuccessFail, PoolAllocProfile as ArbitratorPoolAllocProfile,
    RecordMemState, RootPoolEntry, RootPoolWrap, RuntimeMemStateV1, SoftLimitMode,
    TrackedConcurrentBudget, ARBITRATION_WAIT_AVERSE, DEF_AWAIT_FREE_POOL_ALLOC_ALIGN_SIZE,
    DEF_AWAIT_FREE_POOL_SHARD_NUM, DEF_POOL_QUOTA_SHARDS, DEF_POOL_STATUS_SHARDS,
    DEF_TASK_TICK_DUR, ERR_ARBITRATE_FAIL, MAX_ARBITRATOR_MODE,
};
pub use arbitrator_utils::{hash_even_num, DigestIdBuilder, INVALID_DIGEST_ID};
#[cfg(any(test, feature = "intest"))]
pub use mem_state_recorder::NoRecorder;
pub use mem_state_recorder::{
    parse_soft_limit_text, parse_work_mode_text, runtime_mem_state_recorder_file_path,
    RuntimeMemStateRecorder,
};
pub use pool::{
    Budget, OutOfCapacityActionArgs, PoolActions, PoolCallbackCtx, PoolError, ResourcePool,
    ResourcePoolState, DEF_MAX_LIMIT, DEF_MAX_UNUSED_BLOCKS, DEF_POOL_ALLOC_ALIGN_SIZE,
};
pub use process::{host_memory_total, QUERY_FORCE_DISK};
pub use process::{
    allocator_live_heap_sample, apply_process_memory_setting, force_read_mem_stats,
    get_mem_total_ignore_err, handle_global_mem_arbitrator_runtime, init_memory_hook, install_process_arbitrator, mem_total, mem_used,
    override_mem_total, parse_server_memory_limit, read_mem_stats, using_global_mem_arbitration,
    validate_process_memory_setting, ProcessArbitratorRegistration, SERVER_MEMORY_LIMIT,
    get_global_mem_arbitrator_soft_limit_text, get_global_mem_arbitrator_work_mode_text,
    server_memory_limit_origin_text,
    SERVER_MEMORY_LIMIT_SESS_MIN_SIZE,
};
pub use tracker::{
    bytes_to_string, format_bytes, Tracker, DEF_MEM_QUOTA_QUERY,
    LABEL_FOR_CHUNK_DATA_IN_DISK_BY_CHUNKS, LABEL_FOR_CHUNK_DATA_IN_DISK_BY_ROWS,
    LABEL_FOR_INDEX_JOIN_INNER_WORKER, LABEL_FOR_INDEX_WORKER,
    LABEL_FOR_APPLY_CACHE, LABEL_FOR_CHUNK_LIST, LABEL_FOR_CTE_STORAGE, LABEL_FOR_CURSOR_FETCH, LABEL_FOR_INNER_LIST, LABEL_FOR_INNER_TABLE, LABEL_FOR_OUTER_LIST, LABEL_FOR_OUTER_TABLE,
    LABEL_FOR_GLOBAL_ANALYZE_MEMORY, LABEL_FOR_GLOBAL_SIMPLE_LRU_CACHE, LABEL_FOR_GLOBAL_STORAGE,
    LABEL_FOR_BUILD_SIDE_RESULT, LABEL_FOR_MEM_DB, LABEL_FOR_ROW_CONTAINER, LABEL_FOR_SESSION, LABEL_FOR_SQL_TEXT,
    ENABLE_GC_AWARE_MEMORY_TRACK, MEM_USAGE_TOP1_TRACKER, TRACK_MEM_WHEN_EXCEEDS,
};

#[cfg(test)]
pub(crate) mod arbitrator_test_hooks {
    //! Go `mockWinupCB` (gated by `intest.InTest` in the source).
    use tidb_goruntime::sync::Mutex;

    type WindupCb = Box<dyn Fn(&super::arbitrator::RootPoolEntry) + Send>;
    pub(crate) static MOCK_WINDUP_CB: Mutex<Option<WindupCb>> = Mutex::new(None);

    pub(crate) fn fire_windup_cb(e: &super::arbitrator::RootPoolEntry) {
        if let Some(cb) = MOCK_WINDUP_CB.lock().unwrap().as_ref() {
            cb(e);
        }
    }
}
