// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go copIterator ownership: one statement-scoped lite reader, otherwise
//! independently progressing raw responses. Row decoding belongs to the caller.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::{Condvar, Mutex};

use tidb_kv::rpc::{
    go_max_procs, wait_with_call};

use tidb_kv::QueryResponseError;
use tidb_kv::QueryResultSubset;
use tidb_kv::ResponseRuntimeStats;

/// What `copIterator.Next` does with a response it received, and the counts
/// its workers keep for it.
pub trait ReadState: Send + Sync {
    /// Charges `keys_read`, the keys the response read, and proves GC has not
    /// passed the read's timestamp.
    fn deliver(&self, keys_read: u64) -> Result<(), DeliverError>;
    /// Go `GetStoreBatchInfo`: the batched tasks their store answered, and
    /// those that fell back to their own requests.
    fn store_batch_info(&self) -> (u64, u64);
    /// Go `copIteratorRuntimeStats.stats`.
    fn take_unconsumed_stats(&self) -> Vec<Box<ResponseRuntimeStats>>;
}

/// Why a received response does not reach the reader.
pub enum DeliverError {
    /// Go `ErrMaxKeysReadExceeded`, which comes with the response so that the
    /// reader still merges its runtime stats.
    MaxKeysRead(QueryResponseError),
    /// `CheckVisibility`'s error.
    Visibility(QueryResponseError),
}

pub trait CopTaskSource: tidb_kv::Response {

    /// The next response if one is already there (a batched child's, or the
    /// end after draining): `next` without a wait on the network.
    fn try_next_ready(
        &mut self,
    ) -> Option<Result<Option<QueryResultSubset>, QueryResponseError>> {
        None
    }
    /// Go `len(copIterator.tasks)`.
    fn task_count(&self) -> usize;
    /// Whether any task still has a response to deliver.
    fn has_remaining_work(&self) -> bool;
    /// The context every task's RPC runs under.
    fn call(&self) -> tidb_gocontext::Context;
    /// The cancel scope `call` derives from, which closing the iterator
    /// cancels (Go `copIterator.Close`'s `cancel`).
    fn cancel_scope(&self) -> Arc<tidb_kv::CancelHandle>;
    /// Go `copIterator.vars`, which holds the statement's kill signal.
    fn variables(&self) -> Option<Arc<tikv_client::Variables>>;
    /// Switches the source to the task worker (Go `copIteratorWorker`)
    /// instead of the inline lite worker.
    fn use_task_worker(&mut self);
    /// Go `copIterator.memTracker` (the request's `MemTracker`).
    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        None
    }
    /// What `checkRespOOM` charged for the responses `next` returned
    /// since the last call, which the consumer releases as it takes them.
    fn take_response_charge(&mut self) -> i64 {
        0
    }
    /// Go `copResponse.keysRead` of the last response `next` returned.
    fn take_response_keys(&mut self) -> u64 {
        0
    }
    /// What the source's workers share with the iterator over them.
    fn read_state(&self) -> Option<Arc<dyn ReadState>> {
        None
    }
}

pub(crate) trait CopWorkerSource: CopTaskSource + Sized {
    fn keep_order(&self) -> bool;
    /// Go `kv.Request.RequestSource`.
    fn request_source(&self) -> &tidb_kv::RequestSource;
    fn concurrency(&self) -> usize;
    fn into_tasks(self) -> Vec<Self>;
    fn task(&self) -> &crate::region_task::RegionTaskEnvelope;
    fn use_row_hints(&self) -> bool;
    fn start_worker(&mut self);
}

pub(crate) type ConcurrentStart<R> =
    fn(R, bool, Option<Arc<RateLimitAction>>) -> Box<dyn ConcurrentRead + Send>;

/// The responses of a read's workers, each with the keys it read.
pub(crate) trait ConcurrentRead {
    fn next(&mut self) -> Result<Option<(QueryResultSubset, u64)>, QueryResponseError>;
    fn close(&mut self);
    fn limiter_wait_stats(&self) -> tidb_kv::LimiterWaitStats;
}

/// Go `rateLimitAction`: an OOM action on the session tracker that, while
/// enabled, answers an exceeded quota by destroying one send token -- the
/// next task the consumer retires does not return its token -- and hands
/// over to its fallback once fewer than two tokens remain.
pub struct RateLimitAction {
    base: tidb_memory::BaseOomAction,
    enabled: AtomicBool,
    total_token_num: usize,
    cond: Mutex<RateLimitCond>,
}

struct RateLimitCond {
    exceeded: bool,
    remaining_token_num: usize,
    /// Go `cond.once`: one action per exceeded round.
    acted: bool,
    /// Go `cond.triggerCountForTest`.
    trigger_count_for_test: usize,
}

impl RateLimitAction {
    /// Go `newRateLimitAction`.
    pub(crate) fn new(total_token_num: usize) -> Self {
        Self {
            base: tidb_memory::BaseOomAction::default(),
            enabled: AtomicBool::new(false),
            total_token_num,
            cond: Mutex::new(RateLimitCond {
                exceeded: false,
                remaining_token_num: total_token_num,
                acted: false,
                trigger_count_for_test: 0,
            }),
        }
    }

    fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }

    fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Go `destroyTokenIfNeeded` after a task finished: whether the task's
    /// token is destroyed instead of returned.
    pub(crate) fn destroy_token_if_needed(&self) -> bool {
        if !self.is_enabled() {
            return false;
        }
        let mut cond = self.cond.lock().unwrap_or_else(|p| p.into_inner());
        if !cond.exceeded {
            return false;
        }
        cond.remaining_token_num -= 1;
        cond.exceeded = false;
        cond.acted = false;
        true
    }

    /// Go `rateLimitAction.close`.
    pub(crate) fn close(&self) {
        if !self.is_enabled() {
            return;
        }
        self.set_enabled(false);
        self.cond.lock().unwrap_or_else(|p| p.into_inner()).exceeded = false;
        self.base.set_finished();
    }
}

impl tidb_memory::ActionOnExceed for RateLimitAction {
    fn action(&self, tracker: &Arc<tidb_memory::Tracker>) {
        if !self.is_enabled() {
            self.base.trigger_fall_back_action(tracker);
            return;
        }
        let mut cond = self.cond.lock().unwrap_or_else(|p| p.into_inner());
        if cond.acted {
            return;
        }
        cond.acted = true;
        if cond.remaining_token_num < 2 {
            self.set_enabled(false);
            tidb_logutil::bg_logger().info(
                "memory exceeds quota, rateLimitAction delegate to fallback action",
                &[tidb_log::Field::new("total token count", tidb_log::Value::U64(self.total_token_num as u64))],
            );
            drop(cond);
            self.base.trigger_fall_back_action(tracker);
            return;
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/testRateLimitActionMockConsumeAndAssert")
            .is_some_and(|val| val.bool())
            && cond.trigger_count_for_test + cond.remaining_token_num != self.total_token_num
        {
            panic!("triggerCount + remainingTokenNum not equal to totalTokenNum");
        }
        tidb_logutil::bg_logger().info(
            "memory exceeds quota, destroy one token now.",
            &[
                tidb_log::Field::new("consumed", tidb_log::Value::I64(tracker.bytes_consumed())),
                tidb_log::Field::new("quota", tidb_log::Value::I64(tracker.get_bytes_limit())),
                tidb_log::Field::new("total token count", tidb_log::Value::U64(self.total_token_num as u64)),
                tidb_log::Field::new("remaining token count", tidb_log::Value::U64(cond.remaining_token_num as u64)),
            ],
        );
        cond.exceeded = true;
        cond.trigger_count_for_test += 1;
    }

    fn set_fallback(&self, action: Option<tidb_memory::ArcAction>) {
        self.base.set_fallback(action);
    }

    fn get_fallback(&self) -> Option<tidb_memory::ArcAction> {
        self.base.get_fallback()
    }

    fn get_priority(&self) -> i64 {
        tidb_memory::DEF_RATE_LIMIT_PRIORITY
    }

    fn set_finished(&self) {
        self.base.set_finished();
    }

    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

enum Driver<R> {
    Inline(R),
    Concurrent(Box<dyn ConcurrentRead + Send>),
    /// Go `copErrorResponse`: the tasks could not be built.
    Failed(QueryResponseError),
    Closed,
}

/// Raw coprocessor iterator. A single-task read may borrow its statement's
/// lite slot; continuations and other readers run independently of consumption.
pub struct CopIterator<R: tidb_kv::Response> {
    driver: Driver<R>,
    start: Option<ConcurrentStart<R>>,
    lite: Option<Arc<AtomicBool>>,
    limiter_wait: tidb_kv::LimiterWaitStats,
    info: Option<tidb_kv::CopInfo>,
    state: Option<Arc<dyn ReadState>>,
    /// The runtime stats of a response that came with the read's error.
    failed_stats: Option<Box<ResponseRuntimeStats>>,
    /// Go `copIterator.actionOnExceed`.
    action_on_exceed: Option<Arc<RateLimitAction>>,
    /// Go `copIterator.memTracker`.
    mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    /// Go `len(copIterator.tasks)` at open.
    task_count: usize,
}

impl<R: tidb_kv::Response> CopIterator<R> {
    pub(crate) fn new(
        mut source: R,
        start: Option<ConcurrentStart<R>>,
        token: Option<Arc<AtomicBool>>,
        session_mem_tracker: (Option<Arc<tidb_memory::Tracker>>, bool),
    ) -> Self
    where
        R: CopWorkerSource,
    {
        let info = source.cop_info();
        let state = source.read_state();
        let mem_tracker = source.mem_tracker();
        let task_count = source.task_count();
        // Go `copClient.Send`: the `rateLimitAction` starts with as many
        // tokens as `sendRate` holds.
        let action_on_exceed = info.map(|info| {
            let tokens = send_rate_capacity(
                source.keep_order(),
                source.request_source(),
                info.concurrency + info.extra_concurrency,
            );
            let action = Arc::new(RateLimitAction::new(tokens));
            let (tracker, enabled) = &session_mem_tracker;
            if let (Some(tracker), true) = (tracker, *enabled) {
                tracker.fallback_old_and_set_new_action(Arc::clone(&action) as tidb_memory::ArcAction);
            }
            action.set_enabled(*enabled);
            action
        });
        if start.is_some() {
            source.use_task_worker();
        }
        // Explicitly injected workerless sources exercise the same task state
        // machine without transferring their thread-local fixture ownership.
        let lite = if start.is_some() && source.task_count() == 1 {
            token.filter(|token| {
                token
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            })
        } else {
            None
        };
        let driver = match start {
            Some(start) if lite.is_none() => {
                Driver::Concurrent(start(source, false, action_on_exceed.clone()))
            }
            _ => Driver::Inline(source),
        };
        Self {
            driver,
            start,
            lite,
            limiter_wait: tidb_kv::LimiterWaitStats::default(),
            info,
            state,
            failed_stats: None,
            action_on_exceed,
            mem_tracker,
            task_count,
        }
    }

    /// Go `copErrorResponse`: a read whose tasks could not be built, which
    /// its first `next` reports.
    pub(crate) fn failed(error: QueryResponseError) -> Self {
        Self {
            driver: Driver::Failed(error),
            start: None,
            lite: None,
            limiter_wait: tidb_kv::LimiterWaitStats::default(),
            info: None,
            state: None,
            failed_stats: None,
            action_on_exceed: None,
            mem_tracker: None,
            task_count: 0,
        }
    }
}

/// Go `liteWorkerFallbackHook`.
static LITE_WORKER_FALLBACK_HOOK: std::sync::RwLock<Option<Arc<dyn Fn() + Send + Sync>>> = std::sync::RwLock::new(None);

/// Go `SetLiteWorkerFallbackHookForTest`: installs a hook invoked when the
/// lite worker falls back to the concurrent worker (`None` removes it).
/// Production code should not rely on this hook.
pub fn set_lite_worker_fallback_hook_for_test(hook: Option<Arc<dyn Fn() + Send + Sync>>) {
    *LITE_WORKER_FALLBACK_HOOK.write().unwrap_or_else(std::sync::PoisonError::into_inner) = hook;
}

/// Go `triggerLiteWorkerFallbackHook`.
fn trigger_lite_worker_fallback_hook() {
    let hook = LITE_WORKER_FALLBACK_HOOK.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
    if let Some(hook) = hook {
        hook();
    }
}

impl<R: tidb_kv::Response> CopIterator<R> {
    fn release_lite(&mut self) {
        if let Some(token) = self.lite.take() {
            token.store(false, Ordering::Release);
        }
    }

    fn close_inner(&mut self) {
        self.release_lite();
        if let Some(action) = &self.action_on_exceed {
            action.close();
        }
        match std::mem::replace(&mut self.driver, Driver::Closed) {
            Driver::Inline(mut source) => {
                let _ = source.close();
                self.limiter_wait.merge(source.limiter_wait_stats());
            }
            Driver::Concurrent(mut source) => {
                source.close();
                self.limiter_wait.merge(source.limiter_wait_stats());
            }
            Driver::Failed(_) | Driver::Closed => {}
        }
    }
}

impl<R: CopTaskSource> CopIterator<R> {
    /// The end of Go `copIterator.Next`: keys are charged on delivery, so
    /// responses fetched ahead but never consumed (e.g. by a LIMIT) do not
    /// count.
    fn deliver(
        &mut self,
        received: Result<Option<(QueryResultSubset, u64)>, QueryResponseError>,
    ) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        let Some((response, keys_read)) = received? else {
            return Ok(None);
        };
        match self.state.as_ref().map_or(Ok(()), |state| state.deliver(keys_read)) {
            Ok(()) => Ok(Some(response)),
            Err(DeliverError::MaxKeysRead(error)) => {
                self.failed_stats = response.runtime;
                Err(error)
            }
            Err(DeliverError::Visibility(error)) => Err(error),
        }
    }

    fn next_response(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        let result = match &mut self.driver {
            Driver::Inline(source) => {
                let result = recover(|| source.next());
                // Go `memTrackerConsumeResp` as the lite worker's response
                // is taken.
                let charge = source.take_response_charge();
                if let Some(tracker) = &self.mem_tracker {
                    let _ = tracker.consume(-charge);
                }
                let keys_read = source.take_response_keys();
                self.deliver(result.map(|response| response.map(|response| (response, keys_read))))
            }
            Driver::Concurrent(source) => {
                let result = source.next();
                let result = self.deliver(result);
                if result.is_err() {
                    self.close_inner();
                }
                return result;
            }
            Driver::Failed(error) => return Err(error.clone()),
            Driver::Closed => return Ok(None),
        };
        // Go releases TryCopLiteWorker after the first response, including
        // errors. A retained iterator must never release a later owner's slot.
        self.release_lite();
        // Go's lite worker returns no token: `destroyTokenIfNeeded(func(){})`.
        if let (Ok(Some(_)), Some(action)) = (&result, &self.action_on_exceed) {
            action.destroy_token_if_needed();
        }
        if matches!(&result, Ok(Some(_))) {
            if let (Some(start), Driver::Inline(source)) = (self.start, &self.driver) {
                if source.has_remaining_work() {
                    let Driver::Inline(source) =
                        std::mem::replace(&mut self.driver, Driver::Closed)
                    else {
                        unreachable!()
                    };
                    // Go `liteCopIteratorWorker.runWorkerConcurrently`.
                    trigger_lite_worker_fallback_hook();
                    self.driver = Driver::Concurrent(start(source, true, self.action_on_exceed.clone()));
                }
            }
        } else if !matches!(&result, Err(QueryResponseError::Pending)) {
            self.close_inner();
        }
        result
    }
}

impl<R: CopTaskSource> tidb_kv::Response for CopIterator<R> {
    /// Go `copIterator.Next`.
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        // wait unit at least 5 copResponse received.
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/testRateLimitActionMockWaitMax")
            .is_some_and(|val| val.bool())
            // we only need to trigger oom at least once.
            && self.task_count > 9
        {
            if let Some(tracker) = &self.mem_tracker {
                while tracker.max_consumed() < 5 * super::MOCK_RESPONSE_SIZE_FOR_TEST {
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
                }
            }
        }
        let result = self.next_response();
        // Go's deferred `ticase-4170`: the iterator returns no response.
        if !matches!(&result, Ok(Some(_)) | Err(QueryResponseError::Pending))
            && tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/ticase-4170").is_some_and(|val| val.bool())
        {
            if let Some(tracker) = &self.mem_tracker {
                let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
                let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
            }
        }
        result
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        self.close_inner();
        Ok(())
    }

    fn cop_info(&self) -> Option<tidb_kv::CopInfo> {
        self.info.map(|mut info| {
            if let Some(state) = &self.state {
                (info.store_batched_num, info.store_batched_fallback_num) = state.store_batch_info();
            }
            info
        })
    }

    fn limiter_wait_stats(&self) -> tidb_kv::LimiterWaitStats {
        let mut stats = self.limiter_wait;
        match &self.driver {
            Driver::Inline(source) => stats.merge(source.limiter_wait_stats()),
            Driver::Concurrent(source) => stats.merge(source.limiter_wait_stats()),
            Driver::Failed(_) | Driver::Closed => {}
        }
        stats
    }

    fn take_failed_response_stats(&mut self) -> Option<Box<ResponseRuntimeStats>> {
        self.failed_stats.take()
    }

    fn collect_unconsumed_cop_runtime_stats(&mut self) -> Vec<Box<ResponseRuntimeStats>> {
        self.state.as_ref().map(|state| state.take_unconsumed_stats()).unwrap_or_default()
    }
}


impl<R: tidb_kv::Response> Drop for CopIterator<R> {
    fn drop(&mut self) {
        self.close_inner();
    }
}

/// A response, with the keys it read, or an error.
type Received = Result<(QueryResultSubset, u64), QueryResponseError>;

/// What a worker received, with the response's `checkRespOOM` charge.
type Row = (Received, i64);

/// What a source just answered, as its worker sends it.
fn received<R: CopTaskSource>(source: &mut R, answer: Result<QueryResultSubset, QueryResponseError>) -> Row {
    let keys_read = source.take_response_keys();
    (answer.map(|response| (response, keys_read)), source.take_response_charge())
}

enum Event {
    Row(Row),
    Finished,
}

struct Task<R> {
    source: Option<R>,
    rows: VecDeque<Row>,
    in_flight: usize,
    finished: bool,
    response_capacity: usize,
    lane: usize,
}

struct State<R> {
    tasks: Vec<Task<R>>,
    ready: VecDeque<(usize, Event)>,
    next_task: usize,
    waiting: [Option<usize>; 2],
    current: usize,
    retired: usize,
    /// The send tokens `rateLimitAction` destroyed: never returned, so the
    /// send window shrinks by each.
    destroyed: usize,
    live_workers: usize,
    limiter_wait: tidb_kv::LimiterWaitStats,
}

/// Go's task sender, per-task ordered channels and unordered rendezvous.
/// Workers own transport state; this lock never covers RPCs or recovery.
struct WorkerGroup<R> {
    state: Mutex<State<R>>,
    ready: tokio::sync::Notify,
    available: [tokio::sync::Notify; 2],
    spaces: Vec<tokio::sync::Notify>,
    joined: Condvar,
    call: tidb_gocontext::Context,
    cancel_scope: Arc<tidb_kv::CancelHandle>,
    /// Go `copIterator.vars`.
    variables: Option<Arc<tikv_client::Variables>>,
    ordered: bool,
    window: usize,
    closed: AtomicBool,
    /// Go `copIterator.actionOnExceed`, consulted as each task retires.
    action_on_exceed: Option<Arc<RateLimitAction>>,
    /// Go `copIteratorWorker.memTracker` (the request's).
    mem_tracker: Option<Arc<tidb_memory::Tracker>>,
}

struct WorkerExit<R> {
    group: Arc<WorkerGroup<R>>,
    exited: bool,
    failpoint_evaluated: bool,
}

impl<R> WorkerExit<R> {
    fn new(group: Arc<WorkerGroup<R>>) -> Self {
        Self {
            group,
            exited: false,
            failpoint_evaluated: false,
        }
    }

    fn eval_exit_failpoint() -> bool {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/ticase-4169")
            .is_some_and(|val| val.bool())
    }

    fn consume_exit_failpoint(group: &WorkerGroup<R>) {
        if let Some(tracker) = &group.mem_tracker {
            let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
            let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
        }
    }
}

impl<R> Drop for WorkerExit<R> {
    /// Go `copIteratorWorker.run`'s defer.
    fn drop(&mut self) {
        if self.exited {
            return;
        }
        if !self.failpoint_evaluated && Self::eval_exit_failpoint() {
            Self::consume_exit_failpoint(&self.group);
        }
        let mut state = self.group.state.lock().unwrap_or_else(|p| p.into_inner());
        state.live_workers -= 1;
        drop(state);
        self.group.joined.notify_all();
    }
}

enum TaskFinishAction<R> {
    Next(usize, R),
    Wait,
    Exit,
}

impl<R: CopTaskSource + Send + 'static> WorkerGroup<R> {
    /// Go's sequential sender fills one normal/small-task channel slot and
    /// wakes a receiver in that lane. A full target slot blocks later tasks.
    fn admit_tasks(&self, state: &mut State<R>) {
        let previous_next = state.next_task;
        while state.next_task < state.tasks.len()
            && state.next_task < (state.retired + self.window).saturating_sub(state.destroyed)
        {
            let index = state.next_task;
            let lane = state.tasks[index].lane;
            if state.waiting[lane].is_some() {
                break;
            }
            state.waiting[lane] = Some(index);
            state.next_task += 1;
            self.available[lane].notify_one();
        }
        if previous_next < state.tasks.len() && state.next_task == state.tasks.len() {
            // Go closes both task channels after its final send. Idle
            // receivers must see EOF even if no more task is assigned to them.
            for available in &self.available {
                available.notify_waiters();
            }
        }
    }

    fn next_task(&self, lane: usize) -> Option<(usize, R)> {
        loop {
            // notify_waiters does not retain a permit: subscribe before
            // observing the send window, just like a channel receive.
            let available = self.available[lane].notified();
            tokio::pin!(available);
            available.as_mut().enable();
            let (task, exhausted) = {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                if self.closed.load(Ordering::Acquire) {
                    return None;
                }
                self.admit_tasks(&mut state);
                let task = state.waiting[lane]
                    .take()
                    .map(|index| (index, state.tasks[index].source.take().unwrap()));
                // Receiving frees exactly this lane's slot. Refill it now
                // rather than waking every worker to elect another sender.
                self.admit_tasks(&mut state);
                (task, state.next_task == state.tasks.len())
            };
            if task.is_some() {
                return task;
            }
            if exhausted {
                return None;
            }
            tidb_goruntime::proc::block_on(available);
        }
    }

    fn wait_unordered_drain(&self, index: usize) -> bool {
        loop {
            let notified = self.spaces[index].notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                if self.closed.load(Ordering::Acquire) {
                    return false;
                }
                if state.tasks[index].in_flight == 0 {
                    return true;
                }
            }
            tidb_goruntime::proc::block_on(notified);
        }
    }

    /// Go `sendToRespCh` on an ordered task's own buffered channel.
    fn send_ordered(&self, index: usize, row: Row) -> bool {
        let mut row = Some(row);
        loop {
            let space = self.spaces[index].notified();
            let published = {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                if self.closed.load(Ordering::Acquire) {
                    drop(state);
                    if let Some((_, charge)) = row.take() {
                        if charge != 0 {
                            self.release_response(charge);
                        }
                    }
                    return false;
                }
                if state.tasks[index].rows.len() < state.tasks[index].response_capacity {
                    state.tasks[index].rows.push_back(row.take().unwrap());
                    Some(index == state.current)
                } else {
                    None
                }
            };
            if let Some(wake_reader) = published {
                if wake_reader {
                    self.ready.notify_one();
                }
                return true;
            }
            // The task builder owns Go's paging/non-paging channel size.
            // This worker holds one additional response while sending.
            tidb_goruntime::proc::block_on(space);
        }
    }

    /// Go's unbuffered `!KeepOrder` `it.respCh <- resp` for a task with more
    /// pages: publishes the responses one RPC brought (a store batch) under
    /// one lock, then waits for the consumer to drain them before the task's
    /// next RPC. A task's last responses go with [`Self::finish_task_and_next`].
    fn send_unordered(&self, index: usize, rows: &mut Vec<Row>) -> bool {
        let wake_reader = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(Ordering::Acquire) {
                drop(state);
                self.release_rows(rows);
                return false;
            }
            let was_empty = state.ready.is_empty();
            state.tasks[index].in_flight = rows.len();
            state.ready.extend(rows.drain(..).map(|row| (index, Event::Row(row))));
            was_empty
        };
        if wake_reader {
            self.ready.notify_one();
        }
        self.wait_unordered_drain(index)
    }

    /// The charges of responses no consumer will take.
    fn release_rows(&self, rows: &mut Vec<Row>) {
        let charge: i64 = rows.drain(..).map(|(_, charge)| charge).sum();
        if charge != 0 {
            self.release_response(charge);
        }
    }

    /// Publishes an unordered task's `last` responses and its completion,
    /// merges limiter wait stats, and either claims the next ready task in
    /// `lane` or marks this worker exited — all under one `state` lock — so
    /// the reader wakes once for them, and `live_workers` reaches zero before
    /// it wakes on the final task and `close()` avoids a `Condvar::wait` hop.
    ///
    /// The worker does not wait for the reader to take them: no page of the
    /// task follows, and Go's bound on tasks sent ahead of the reader, the
    /// send tokens, is the window [`Self::retire_task`] advances.
    fn finish_task_and_next(
        &self,
        index: usize,
        lane: usize,
        limiter_wait: tidb_kv::LimiterWaitStats,
        last: &mut Vec<Row>,
        exit: &mut WorkerExit<R>,
    ) -> TaskFinishAction<R> {
        let mut wake_reader = false;
        let mut notify_joined = false;
        let mut run_failpoint_after_unlock = false;
        let action = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.limiter_wait.merge(limiter_wait);
            let closed = self.closed.load(Ordering::Acquire);
            if !closed && self.ordered {
                state.tasks[index].finished = true;
                wake_reader = index == state.current;
            } else if !closed {
                wake_reader = state.ready.is_empty();
                state.ready.extend(last.drain(..).map(|row| (index, Event::Row(row))));
                state.ready.push_back((index, Event::Finished));
            }
            let should_exit = if closed {
                true
            } else {
                self.admit_tasks(&mut state);
                if let Some(next_index) = state.waiting[lane].take() {
                    let next_source = state.tasks[next_index].source.take().unwrap();
                    self.admit_tasks(&mut state);
                    return {
                        drop(state);
                        if wake_reader {
                            self.ready.notify_one();
                        }
                        TaskFinishAction::Next(next_index, next_source)
                    };
                }
                state.next_task == state.tasks.len()
            };
            if should_exit {
                exit.failpoint_evaluated = true;
                if WorkerExit::<R>::eval_exit_failpoint() {
                    // Defer mem_tracker consumption and live_workers decrement
                    // until after releasing `state` so we never hold the state
                    // lock across failpoint/mem_tracker actions.
                    run_failpoint_after_unlock = true;
                } else {
                    state.live_workers -= 1;
                    exit.exited = true;
                    notify_joined = state.live_workers == 0;
                }
                TaskFinishAction::Exit
            } else {
                TaskFinishAction::Wait
            }
        };
        // A closed reader takes nothing.
        self.release_rows(last);
        if run_failpoint_after_unlock {
            WorkerExit::consume_exit_failpoint(self);
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.live_workers -= 1;
            exit.exited = true;
            notify_joined = state.live_workers == 0;
        }
        if notify_joined {
            self.joined.notify_all();
        }
        if wake_reader {
            self.ready.notify_one();
        }
        action
    }

    /// Go `Next` on a finished task: its token returns to `sendRate` unless
    /// `rateLimitAction.destroyTokenIfNeeded` destroys it.
    fn retire_task(&self, state: &mut State<R>) {
        state.retired += 1;
        if self
            .action_on_exceed
            .as_ref()
            .is_some_and(|action| action.destroy_token_if_needed())
        {
            state.destroyed += 1;
        }
    }

    /// Go `copIterator.recvFromRespCh`'s `memTrackerConsumeResp`: a taken
    /// response leaves the request's tracker.
    fn release_response(&self, charge: i64) {
        if let Some(tracker) = &self.mem_tracker {
            let _ = tracker.consume(-charge);
        }
    }

    fn receive(&self) -> Option<Result<Option<(QueryResultSubset, u64)>, QueryResponseError>> {
        loop {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(Ordering::Acquire) {
                return Some(Ok(None));
            }
            if self.ordered {
                let index = state.current;
                if index == state.tasks.len() {
                    return Some(Ok(None));
                }
                if let Some((row, charge)) = state.tasks[index].rows.pop_front() {
                    drop(state);
                    self.release_response(charge);
                    self.spaces[index].notify_one();
                    return Some(row.map(Some));
                }
                if !state.tasks[index].finished {
                    return None;
                }
                state.current += 1;
                self.retire_task(&mut state);
                self.admit_tasks(&mut state);
                drop(state);
                continue;
            }
            let Some((index, event)) = state.ready.pop_front() else {
                return (state.retired == state.tasks.len()).then_some(Ok(None));
            };
            match event {
                Event::Row((row, charge)) => {
                    // Its worker waits for the last of a page's responses.
                    let in_flight = &mut state.tasks[index].in_flight;
                    let drained = *in_flight == 1;
                    *in_flight = in_flight.saturating_sub(1);
                    drop(state);
                    self.release_response(charge);
                    if drained {
                        self.spaces[index].notify_one();
                    }
                    return Some(row.map(Some));
                }
                Event::Finished => {
                    self.retire_task(&mut state);
                    self.admit_tasks(&mut state);
                }
            }
        }
    }

    fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancel_scope.cancel();
        for available in &self.available {
            available.notify_waiters();
        }
        for space in &self.spaces {
            space.notify_one();
        }
        let (pending, unconsumed_charge, need_wait) = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            let mut unconsumed: i64 = 0;
            for (_, event) in state.ready.drain(..) {
                if let Event::Row((_, charge)) = event {
                    unconsumed += charge;
                }
            }
            let pending = state
                .tasks
                .iter_mut()
                .filter_map(|task| {
                    task.in_flight = 0;
                    for (_, charge) in task.rows.drain(..) {
                        unconsumed += charge;
                    }
                    task.source.take()
                })
                .collect::<Vec<_>>();
            (pending, unconsumed, state.live_workers != 0)
        };
        if unconsumed_charge != 0 {
            self.release_response(unconsumed_charge);
        }
        drop(pending);
        if need_wait {
            blocking(|| {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                while state.live_workers != 0 {
                    state = self.joined.wait(state).unwrap_or_else(|p| p.into_inner());
                }
            });
        }
        self.ready.notify_one();
    }
}

/// Go `copIteratorWorker.run`, on a goroutine of its own.
fn run_worker<R: CopWorkerSource + Send + 'static>(mut exit: WorkerExit<R>, lane: usize) {
    let group = Arc::clone(&exit.group);
    let mut current = group.next_task(lane);
    let mut ready_batch: Vec<Row> = Vec::new();
    while let Some((index, mut source)) = current {
        source.start_worker();
        while !group.closed.load(Ordering::Acquire) {
            match recover(|| source.next()) {
                Ok(Some(row)) if !group.ordered => {
                    // The responses the same RPC already brought (a store
                    // batch) go out under one lock and one wakeup.
                    ready_batch.push(received(&mut source, Ok(row)));
                    let mut task_done = false;
                    while ready_batch.len() < 8 && !task_done {
                        let mut ready = true;
                        let more = recover(|| source.try_next_ready().unwrap_or_else(|| {
                            ready = false;
                            Ok(None)
                        }));
                        if !ready {
                            break;
                        }
                        task_done = !matches!(more, Ok(Some(_)));
                        if let Some(more) = more.transpose() {
                            ready_batch.push(received(&mut source, more));
                        }
                    }
                    if task_done || !group.send_unordered(index, &mut ready_batch) {
                        break;
                    }
                }
                Ok(Some(row)) => {
                    let row = received(&mut source, Ok(row));
                    if !group.send_ordered(index, row) {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    let row = received(&mut source, Err(error));
                    if group.ordered {
                        group.send_ordered(index, row);
                    } else {
                        ready_batch.push(row);
                    }
                    break;
                }
            }
        }
        // Drop this task's pending handles before publishing its finish.
        // It does not cancel the shared query or another worker's task.
        let limiter_wait = source.limiter_wait_stats();
        drop(source);
        current = match group.finish_task_and_next(index, lane, limiter_wait, &mut ready_batch, &mut exit) {
            TaskFinishAction::Next(next_index, next_source) => Some((next_index, next_source)),
            TaskFinishAction::Wait => group.next_task(lane),
            TaskFinishAction::Exit => return,
        };
    }
}

struct ConcurrentResponse<R: CopTaskSource + Send + 'static> {
    group: Arc<WorkerGroup<R>>,
}

impl<R: CopTaskSource + Send + 'static> ConcurrentRead for ConcurrentResponse<R> {
    fn next(&mut self) -> Result<Option<(QueryResultSubset, u64)>, QueryResponseError> {
        let result = (|| loop {
            if let Some(result) = self.group.receive() {
                return result;
            }
            // This reader has one consumer. Notify retains a permit if a
            // producer publishes between the queue check and this wait;
            // actual rows and task completions remain in the response queues.
            wait_with_call(self.group.ready.notified(), &self.group.call)
                .map_err(|error| completion_error(error, self.group.variables.as_deref()))?;
        })();
        if !matches!(&result, Ok(Some(_))) {
            self.group.close();
        }
        result
    }

    fn close(&mut self) {
        self.group.close();
    }

    fn limiter_wait_stats(&self) -> tidb_kv::LimiterWaitStats {
        self.group
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .limiter_wait
    }
}


impl<R: CopTaskSource + Send + 'static> Drop for ConcurrentResponse<R> {
    fn drop(&mut self) {
        self.group.close();
    }
}

/// Go `copClient.Send`'s `sendRate` capacity: `concurrency +
/// smallTaskConcurrency` tokens, twice that under keep-order except for
/// internal TTL scans (Go 7e6543dfffb), which paginate in key order with a
/// small LIMIT and must not leave unconsumed next-region tasks on TiKV.
fn send_rate_capacity(keep_order: bool, request_source: &tidb_kv::RequestSource, concurrency: usize) -> usize {
    let internal_ttl = request_source.internal && request_source.source_type == tidb_kv::INTERNAL_TXN_TTL;
    if keep_order && !internal_ttl {
        2 * concurrency
    } else {
        concurrency
    }
}

/// A coprocessor worker goroutine's stack: reserved address space, committed
/// as touched.
const COP_WORKER_STACK_BYTES: usize = 1024 * 1024;

pub(crate) fn start_concurrent<R: CopWorkerSource + Send + 'static>(
    source: R,
    lite_fallback: bool,
    action_on_exceed: Option<Arc<RateLimitAction>>,
) -> Box<dyn ConcurrentRead + Send> {
    let call = source.call();
    let cancel_scope = source.cancel_scope();
    let variables = source.variables();
    let limiter_wait = source.limiter_wait_stats();
    let ordered = source.keep_order();
    let request_source = source.request_source().clone();
    let requested_concurrency = source.concurrency();
    let mem_tracker = source.mem_tracker();
    let use_row_hints = source.use_row_hints() && !lite_fallback;
    let tasks = source.into_tasks();
    let small_count = if use_row_hints {
        tasks
            .iter()
            .filter(|source| source.task().is_small())
            .count()
    } else {
        0
    };
    // Go `smallTaskConcurrency(tasks, c.store.numcpu)` with `numcpu =
    // runtime.GOMAXPROCS(0)` (`pkg/store/copr/store.go:109`).
    let mut small_workers =
        crate::region_task::RegionTaskEnvelope::small_concurrency(small_count, go_max_procs());
    if ordered {
        small_workers = small_workers.min(20);
    }
    // Go liteWorker.runWorkerConcurrently starts one normal worker even
    // when region rebuilding has split its original task into many tasks.
    let normal_workers = if lite_fallback {
        1
    } else {
        requested_concurrency.min(tasks.len() - small_count).max(1)
    };
    let workers = normal_workers + small_workers;
    let group = Arc::new(WorkerGroup {
        spaces: (0..tasks.len())
            .map(|_| tokio::sync::Notify::new())
            .collect(),
        state: Mutex::new(State {
            tasks: tasks
                .into_iter()
                .map(|source| {
                    let task = source.task();
                    Task {
                        response_capacity: task.response_channel_capacity,
                        lane: usize::from(small_workers > 0 && task.is_small()),
                        source: Some(source),
                        rows: VecDeque::new(),
                        in_flight: 0,
                        finished: false,
                    }
                })
                .collect(),
            ready: VecDeque::new(),
            next_task: 0,
            waiting: [None; 2],
            current: 0,
            retired: 0,
            destroyed: 0,
            live_workers: workers,
            limiter_wait,
        }),
        ready: tokio::sync::Notify::new(),
        available: std::array::from_fn(|_| tokio::sync::Notify::new()),
        joined: Condvar::new(),
        call,
        cancel_scope,
        variables,
        ordered,
        window: send_rate_capacity(ordered, &request_source, workers),
        closed: AtomicBool::new(false),
        action_on_exceed,
        mem_tracker: mem_tracker.clone(),
    });
    for index in 0..workers {
        let exit = WorkerExit::new(Arc::clone(&group));
        let lane = usize::from(index >= normal_workers);
        // The worker carries the statement's profiler labels, as Go's does.
        let worker = tidb_cpuprofile::labels::inherit(move || run_worker(exit, lane));
        tidb_goruntime::proc::go_detached(COP_WORKER_STACK_BYTES, worker).expect("start a coprocessor worker goroutine");
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/ticase-4171").is_some_and(|val| val.bool()) {
        if let Some(tracker) = &mem_tracker {
            let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
            let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
        }
    }
    Box::new(ConcurrentResponse { group })
}

/// A wait on other threads: a tokio worker is handed back meanwhile.
pub(super) fn blocking<T>(work: impl FnOnce() -> T) -> T {
    // A goroutine's worker is a current-thread runtime whatever runtime the
    // goroutine has entered: no worker to hand back.
    if tidb_goruntime::proc::is_goroutine() {
        return work();
    }
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

pub(super) fn completion_error(
    error: tidb_gocontext::CtxError,
    variables: Option<&tikv_client::Variables>,
) -> QueryResponseError {
    match error {
        tidb_gocontext::CtxError::Canceled => crate::cop_client::cancelled_error(variables),
        tidb_gocontext::CtxError::DeadlineExceeded => {
            super::native_transport::NativeCopError::max_execution_time().into()
        }
    }
}

fn recover(
    next: impl FnOnce() -> Result<Option<QueryResultSubset>, QueryResponseError>,
) -> Result<Option<QueryResultSubset>, QueryResponseError> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(next)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("non-string panic payload");
        tidb_logutil::bg_logger().warn(
            "copIteratorWork meet panic",
            &[
                super::log_fields::text("r", message),
                super::log_fields::text(
                    "stack trace",
                    std::backtrace::Backtrace::force_capture().to_string(),
                ),
            ],
        );
        // Go `util.GetRecoverError(r)`: `errors.Errorf("%v", r)`.
        Err(QueryResponseError::Source(message.to_owned()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fallback that counts its actions.
    #[derive(Default)]
    struct CountingFallback {
        base: tidb_memory::BaseOomAction,
        acted: std::sync::atomic::AtomicUsize,
    }

    impl tidb_memory::ActionOnExceed for CountingFallback {
        fn action(&self, _: &Arc<tidb_memory::Tracker>) {
            self.acted.fetch_add(1, Ordering::SeqCst);
        }
        fn set_fallback(&self, action: Option<tidb_memory::ArcAction>) {
            self.base.set_fallback(action);
        }
        fn get_fallback(&self) -> Option<tidb_memory::ArcAction> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            0
        }
        fn set_finished(&self) {
            self.base.set_finished();
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    /// What the workers of [`PagedTasks`] did, and what their reader took.
    #[derive(Default)]
    struct Progress {
        pulled: std::sync::atomic::AtomicUsize,
        taken: std::sync::atomic::AtomicUsize,
        most_ahead: std::sync::atomic::AtomicUsize,
        finished: std::sync::atomic::AtomicUsize,
    }

    /// Tasks of so many pages each, over no store.
    struct PagedTasks {
        pages: Vec<usize>,
        concurrency: usize,
        progress: Arc<Progress>,
        task: crate::region_task::RegionTaskEnvelope,
        source: tidb_kv::RequestSource,
        worker: bool,
    }

    impl PagedTasks {
        fn start(pages: &[usize], concurrency: usize) -> (Box<dyn ConcurrentRead + Send>, Arc<Progress>) {
            let progress = Arc::new(Progress::default());
            let tasks = Self {
                pages: pages.to_vec(),
                concurrency,
                progress: Arc::clone(&progress),
                task: Default::default(),
                source: Default::default(),
                worker: false,
            };
            (start_concurrent(tasks, false, None), progress)
        }
    }

    impl Drop for PagedTasks {
        fn drop(&mut self) {
            if self.worker {
                self.progress.finished.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    impl tidb_kv::Response for PagedTasks {
        fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
            if self.pages[0] == 0 {
                return Ok(None);
            }
            self.pages[0] -= 1;
            let pulled = self.progress.pulled.fetch_add(1, Ordering::SeqCst) + 1;
            let ahead = pulled - self.progress.taken.load(Ordering::SeqCst).min(pulled);
            self.progress.most_ahead.fetch_max(ahead, Ordering::SeqCst);
            Ok(Some(QueryResultSubset::default()))
        }
        fn close(&mut self) -> Result<(), QueryResponseError> {
            Ok(())
        }
    }

    impl CopTaskSource for PagedTasks {
        fn try_next_ready(&mut self) -> Option<Result<Option<QueryResultSubset>, QueryResponseError>> {
            (self.pages[0] == 0).then_some(Ok(None))
        }
        fn task_count(&self) -> usize {
            self.pages.len()
        }
        fn has_remaining_work(&self) -> bool {
            self.pages.iter().any(|pages| *pages != 0)
        }
        fn call(&self) -> tidb_gocontext::Context {
            tidb_gocontext::Context::background()
        }
        fn cancel_scope(&self) -> Arc<tidb_kv::CancelHandle> {
            Arc::default()
        }
        fn variables(&self) -> Option<Arc<tikv_client::Variables>> {
            None
        }
        fn use_task_worker(&mut self) {}
    }

    impl CopWorkerSource for PagedTasks {
        fn keep_order(&self) -> bool {
            false
        }
        fn request_source(&self) -> &tidb_kv::RequestSource {
            &self.source
        }
        fn concurrency(&self) -> usize {
            self.concurrency
        }
        fn into_tasks(self) -> Vec<Self> {
            self.pages
                .iter()
                .map(|pages| Self {
                    pages: vec![*pages],
                    concurrency: self.concurrency,
                    progress: Arc::clone(&self.progress),
                    task: self.task.clone(),
                    source: self.source.clone(),
                    worker: false,
                })
                .collect()
        }
        fn task(&self) -> &crate::region_task::RegionTaskEnvelope {
            &self.task
        }
        fn use_row_hints(&self) -> bool {
            false
        }
        fn start_worker(&mut self) {
            self.worker = true;
        }
    }

    fn wait_for(count: &std::sync::atomic::AtomicUsize, want: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while count.load(Ordering::SeqCst) != want {
            assert!(std::time::Instant::now() < deadline, "{} of {want}", count.load(Ordering::SeqCst));
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    fn drain(mut response: Box<dyn ConcurrentRead + Send>, progress: &Progress) -> usize {
        while response.next().unwrap().is_some() {
            progress.taken.fetch_add(1, Ordering::SeqCst);
        }
        progress.taken.load(Ordering::SeqCst)
    }

    /// A worker leaves a task's last response to the reader and is done with
    /// the task; the send tokens still bound the tasks ahead of the reader.
    #[test]
    fn a_worker_does_not_wait_for_the_reader_of_a_last_response() {
        let (response, progress) = PagedTasks::start(&[1; 6], 2);
        // Nothing reads yet.
        wait_for(&progress.finished, 2);
        assert_eq!(drain(response, &progress), 6);
        assert_eq!(progress.finished.load(Ordering::SeqCst), 6);
        assert!(progress.most_ahead.load(Ordering::SeqCst) <= 2);
    }

    /// Go's unbuffered `respCh`: a task's next page is not requested before
    /// the reader took the last one.
    #[test]
    fn a_page_waits_for_the_reader_of_the_one_before() {
        let (response, progress) = PagedTasks::start(&[5], 1);
        assert_eq!(drain(response, &progress), 5);
        assert_eq!(progress.finished.load(Ordering::SeqCst), 1);
        assert!(progress.most_ahead.load(Ordering::SeqCst) <= 2, "one taken but not yet counted, one new");
    }

    /// Go `rateLimitAction`: each exceeded round marks one token for
    /// destruction at the next retired task (acting once per round); with
    /// fewer than two tokens left it disables itself and hands the round to
    /// its fallback, as it does whenever it is disabled.
    #[test]
    fn send_rate_capacity_keeps_2x_prefetch_except_internal_ttl() {
        // Go `TestBuildCopIteratorWithRowCountHint` 7e6543dfffb cases (concurrency 1).
        let source = |internal: bool, source_type: &str| tidb_kv::RequestSource {
            internal,
            source_type: source_type.to_string().into(),
            ..tidb_kv::RequestSource::default()
        };
        for (name, request_source, want) in [
            ("external-keep-order", source(false, ""), 2),
            ("internal-non-ttl-keep-order", source(true, tidb_kv::INTERNAL_TXN_STATS), 2),
            ("internal-ttl-keep-order", source(true, tidb_kv::INTERNAL_TXN_TTL), 1),
            ("external-ttl-type-keep-order", source(false, tidb_kv::INTERNAL_TXN_TTL), 2),
        ] {
            assert_eq!(send_rate_capacity(true, &request_source, 1), want, "{name}");
        }
        assert_eq!(send_rate_capacity(false, &source(false, ""), 3), 3);
    }

    #[test]
    fn rate_limit_action_destroys_one_token_per_exceeded_round() {
        use tidb_memory::ActionOnExceed as _;
        let tracker = tidb_memory::Tracker::new(1, 1);
        let fallback = Arc::new(CountingFallback::default());
        let action = RateLimitAction::new(3);
        action.set_fallback(Some(Arc::clone(&fallback) as tidb_memory::ArcAction));
        action.set_enabled(true);
        assert!(!action.destroy_token_if_needed(), "no round is exceeded yet");
        action.action(&tracker);
        action.action(&tracker);
        assert!(action.destroy_token_if_needed());
        assert!(!action.destroy_token_if_needed(), "one token per round");
        action.action(&tracker);
        assert!(action.destroy_token_if_needed());
        assert_eq!(fallback.acted.load(Ordering::SeqCst), 0);
        // One token left: the round goes to the fallback.
        action.action(&tracker);
        assert_eq!(fallback.acted.load(Ordering::SeqCst), 1);
        assert!(!action.destroy_token_if_needed());
        action.action(&tracker);
        assert_eq!(fallback.acted.load(Ordering::SeqCst), 2, "a disabled action falls back");
    }
}
