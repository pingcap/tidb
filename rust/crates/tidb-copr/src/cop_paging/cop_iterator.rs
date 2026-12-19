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
use std::task::{Wake, Waker};

use tidb_kv::rpc::{
    go_max_procs, query_worker_runtime, wait_with_call};

use tidb_kv::Response;
use tidb_kv::QueryResponseError;
use tidb_kv::QueryResultSubset;

/// The boxed future [`CopTaskSource::next_async`] returns.
pub type CopNextFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<Option<QueryResultSubset>, QueryResponseError>>
            + Send
            + 'a,
    >,
>;

/// The task source a [`CopIterator`] drives: Go `copIterator`'s tasks and the
/// worker that sends them, as one response stream.
pub trait CopTaskSource: tidb_kv::Response {
    /// The next response, blocking on the network when none is buffered.
    fn try_next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError>;
    /// Non-blocking check for an already-buffered response (e.g. batched child
    /// responses or EOF after draining) so async workers avoid boxing and
    /// polling a future when no network I/O is needed.
    fn try_next_ready(
        &mut self,
    ) -> Option<Result<Option<QueryResultSubset>, QueryResponseError>> {
        None
    }
    /// The next response as a future, for the async workers.
    fn next_async(&mut self) -> CopNextFuture<'_> {
        Box::pin(std::future::ready(self.try_next()))
    }
    /// Whether `set_waker` is used by this source (async-native sources return
    /// `false` so workers skip allocating a `TaskWake` per task).
    fn needs_waker(&self) -> bool {
        true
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
    /// Switches the source to the task worker (Go `copIteratorWorker`)
    /// instead of the inline lite worker.
    fn use_task_worker(&mut self);
    /// The waker an async worker parks on until a response arrives.
    fn set_waker(&mut self, waker: Waker);
    /// Go `copIterator.memTracker` (the request's `MemTracker`).
    fn mem_tracker(&self) -> Option<Arc<tidb_memory::Tracker>> {
        None
    }
    /// What `checkRespOOM` charged for the responses `try_next` returned
    /// since the last call, which the consumer releases as it takes them.
    fn take_response_charge(&mut self) -> i64 {
        0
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
    fn(R, bool, Option<Arc<RateLimitAction>>) -> Box<dyn tidb_kv::Response + Send>;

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
    Concurrent(Box<dyn tidb_kv::Response + Send>),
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
    /// Go `copIterator.storeBatchedNum` / `storeBatchedFallbackNum`, read at
    /// close (`GetStoreBatchInfo`).
    store_batch: Option<Arc<tidb_kv::StoreBatchCounts>>,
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
        let store_batch = source.store_batch_counts();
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
            store_batch,
            action_on_exceed,
            mem_tracker,
            task_count,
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
                let _ = source.close();
                self.limiter_wait.merge(source.limiter_wait_stats());
            }
            Driver::Closed => {}
        }
    }
}

impl<R: CopTaskSource> CopIterator<R> {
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
                result
            }
            Driver::Concurrent(source) => return source.next(),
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
            if let Some(counts) = &self.store_batch {
                info.store_batched_num = counts.batched.load(Ordering::Relaxed);
                info.store_batched_fallback_num = counts.fallback.load(Ordering::Relaxed);
            }
            info
        })
    }

    fn limiter_wait_stats(&self) -> tidb_kv::LimiterWaitStats {
        let mut stats = self.limiter_wait;
        match &self.driver {
            Driver::Inline(source) => stats.merge(source.limiter_wait_stats()),
            Driver::Concurrent(source) => stats.merge(source.limiter_wait_stats()),
            Driver::Closed => {}
        }
        stats
    }
}


impl<R: tidb_kv::Response> Drop for CopIterator<R> {
    fn drop(&mut self) {
        self.close_inner();
    }
}

/// A response or error, with the response's `checkRespOOM` charge.
type Row = (Result<QueryResultSubset, QueryResponseError>, i64);

enum Event {
    Row(Row),
    Finished,
}

/// Go's scheduler keeps an idle P briefly runnable before parking it. A
/// coprocessor continuation can complete in that interval; polling here keeps
/// the response on the query worker instead of paying a cross-runtime wakeup.
/// The bound is deliberately small so a slow RPC still parks promptly.
const CONTINUATION_SPIN_ROUNDS: u32 = 2048;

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
    worker_wakes: Vec<Arc<tokio::sync::Notify>>,
    joined: Condvar,
    call: tidb_gocontext::Context,
    cancel_scope: Arc<tidb_kv::CancelHandle>,
    ordered: bool,
    window: usize,
    closed: AtomicBool,
    /// Go `copIterator.actionOnExceed`, consulted as each task retires.
    action_on_exceed: Option<Arc<RateLimitAction>>,
    /// Go `copIteratorWorker.memTracker` (the request's).
    mem_tracker: Option<Arc<tidb_memory::Tracker>>,
}

struct TaskWake(Arc<tokio::sync::Notify>);

impl Wake for TaskWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify_one();
    }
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

    async fn next_task(&self, lane: usize) -> Option<(usize, R)> {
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
            available.await;
        }
    }

    async fn wait_unordered_drain(&self, index: usize) -> bool {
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
            notified.await;
        }
    }

    async fn send_row(&self, index: usize, row: Row) -> bool {
        if !self.ordered {
            return self.send_unordered(index, row).await;
        }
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
            space.await;
        }
    }

    async fn send_unordered(&self, index: usize, row: Row) -> bool {
        if !self.wait_unordered_drain(index).await {
            if row.1 != 0 {
                self.release_response(row.1);
            }
            return false;
        }
        let wake_reader = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(Ordering::Acquire) {
                drop(state);
                if row.1 != 0 {
                    self.release_response(row.1);
                }
                return false;
            }
            let was_empty = state.ready.is_empty();
            state.tasks[index].in_flight += 1;
            state.ready.push_back((index, Event::Row(row)));
            was_empty
        };
        if wake_reader {
            self.ready.notify_one();
        }
        // Match Go's unbuffered `!KeepOrder` `it.respCh <- resp`: wait until
        // the consumer drains this RPC's response before fetching the next page.
        self.wait_unordered_drain(index).await
    }

    async fn send_unordered_batch(&self, index: usize, rows: &mut Vec<Row>) -> bool {
        if rows.is_empty() {
            return !self.closed.load(Ordering::Acquire);
        }
        if !self.wait_unordered_drain(index).await {
            let total: i64 = rows.drain(..).map(|(_, charge)| charge).sum();
            if total != 0 {
                self.release_response(total);
            }
            return false;
        }
        let wake_reader = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(Ordering::Acquire) {
                drop(state);
                let total: i64 = rows.drain(..).map(|(_, charge)| charge).sum();
                if total != 0 {
                    self.release_response(total);
                }
                return false;
            }
            let was_empty = state.ready.is_empty();
            state.tasks[index].in_flight += rows.len();
            for item in rows.drain(..) {
                state.ready.push_back((index, Event::Row(item)));
            }
            was_empty
        };
        if wake_reader {
            self.ready.notify_one();
        }
        // Publish all already-received store-batched responses of this single
        // RPC under one lock, then wait for the consumer to drain the batch
        // before issuing the next paging RPC.
        self.wait_unordered_drain(index).await
    }

    async fn send_unordered_finished(&self, index: usize) {
        if !self.wait_unordered_drain(index).await {
            return;
        }
        let wake_reader = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(Ordering::Acquire) {
                return;
            }
            let was_empty = state.ready.is_empty();
            state.tasks[index].in_flight += 1;
            state.ready.push_back((index, Event::Finished));
            was_empty
        };
        if wake_reader {
            self.ready.notify_one();
        }
        let _ = self.wait_unordered_drain(index).await;
    }

    /// Publishes task completion, merges limiter wait stats, and either claims
    /// the next ready task in `lane` or marks this worker exited — all under
    /// one `state` lock — so `live_workers` reaches zero before the reader
    /// wakes on the final task and `close()` avoids a `Condvar::wait` hop.
    fn finish_task_and_next(
        &self,
        index: usize,
        lane: usize,
        limiter_wait: tidb_kv::LimiterWaitStats,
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

    fn receive(&self) -> Option<Result<Option<QueryResultSubset>, QueryResponseError>> {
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
                    state.tasks[index].in_flight = state.tasks[index].in_flight.saturating_sub(1);
                    let drained = state.tasks[index].in_flight == 0;
                    drop(state);
                    self.release_response(charge);
                    if drained {
                        self.spaces[index].notify_one();
                    }
                    return Some(row.map(Some));
                }
                Event::Finished => {
                    state.tasks[index].in_flight = state.tasks[index].in_flight.saturating_sub(1);
                    let drained = state.tasks[index].in_flight == 0;
                    self.retire_task(&mut state);
                    self.admit_tasks(&mut state);
                    drop(state);
                    if drained {
                        self.spaces[index].notify_one();
                    }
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
        for wake in &self.worker_wakes {
            wake.notify_one();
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

fn spin_pending<R: CopTaskSource>(
    source: &mut R,
) -> Result<Option<QueryResultSubset>, QueryResponseError> {
    let mut result = Err(QueryResponseError::Pending);
    for spin in 0..CONTINUATION_SPIN_ROUNDS {
        result = recover(|| source.try_next());
        if !matches!(result, Err(QueryResponseError::Pending)) {
            break;
        }
        if spin % 64 == 63 {
            std::thread::yield_now();
        } else {
            std::hint::spin_loop();
        }
    }
    result
}

struct CatchUnwindFuture<'a>(CopNextFuture<'a>);

impl std::future::Future for CatchUnwindFuture<'_> {
    type Output = Result<Option<QueryResultSubset>, QueryResponseError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.0.as_mut().poll(cx)
        })) {
            Ok(poll) => poll,
            Err(panic) => {
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string panic payload");
                std::task::Poll::Ready(Err(QueryResponseError::Source(message.to_owned())))
            }
        }
    }
}

async fn run_worker<R: CopWorkerSource + Send + 'static>(
    mut exit: WorkerExit<R>,
    wake: Arc<tokio::sync::Notify>,
    lane: usize,
) {
    let group = Arc::clone(&exit.group);
    let mut current = group.next_task(lane).await;
    let mut ready_batch: Vec<Row> = Vec::new();
    while let Some((index, mut source)) = current {
        source.start_worker();
        let needs_waker = source.needs_waker();
        if needs_waker {
            source.set_waker(Waker::from(Arc::new(TaskWake(Arc::clone(&wake)))));
        }
        loop {
            if group.closed.load(Ordering::Acquire) {
                break;
            }
            let ready = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                source.try_next_ready()
            })) {
                Ok(ready) => ready,
                Err(panic) => {
                    let message = panic
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| panic.downcast_ref::<&str>().copied())
                        .unwrap_or("non-string panic payload");
                    Some(Err(QueryResponseError::Source(message.to_owned())))
                }
            };
            let next = match ready {
                Some(result) => result,
                None => {
                    let completed = needs_waker.then(|| wake.notified());
                    match CatchUnwindFuture(source.next_async()).await {
                        Err(QueryResponseError::Pending) => match spin_pending(&mut source) {
                            Err(QueryResponseError::Pending) => {
                                if let Some(completed) = completed {
                                    completed.await;
                                }
                                continue;
                            }
                            other => other,
                        },
                        other => other,
                    }
                }
            };
            match next {
                Err(QueryResponseError::Pending) => continue,

                Ok(Some(row)) => {
                    if !group.ordered {
                        // Drain any remaining already-buffered sub-responses
                        // (e.g., store-batched responses from the same RPC)
                        // so they publish under a single mutex lock & wakeup.
                        ready_batch.clear();
                        ready_batch.push((Ok(row), source.take_response_charge()));
                        let mut task_done = false;
                        while ready_batch.len() < 8 {
                            let more = match std::panic::catch_unwind(
                                std::panic::AssertUnwindSafe(|| source.try_next_ready()),
                            ) {
                                Ok(more) => more,
                                Err(panic) => {
                                    let message = panic
                                        .downcast_ref::<String>()
                                        .map(String::as_str)
                                        .or_else(|| panic.downcast_ref::<&str>().copied())
                                        .unwrap_or("non-string panic payload");
                                    Some(Err(QueryResponseError::Source(message.to_owned())))
                                }
                            };
                            match more {
                                Some(Ok(Some(extra))) => {
                                    ready_batch.push((Ok(extra), source.take_response_charge()));
                                }
                                Some(Ok(None)) => {
                                    task_done = true;
                                    break;
                                }
                                Some(Err(QueryResponseError::Pending)) | None => break,
                                Some(Err(error)) => {
                                    ready_batch.push((Err(error), source.take_response_charge()));
                                    task_done = true;
                                    break;
                                }
                            }
                        }
                        if ready_batch.len() == 1 {
                            let only = ready_batch.pop().unwrap();
                            if !group.send_unordered(index, only).await {
                                break;
                            }
                        } else if !group.send_unordered_batch(index, &mut ready_batch).await {
                            break;
                        }
                        if task_done {
                            break;
                        }
                    } else if !group.send_row(index, (Ok(row), source.take_response_charge())).await {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    group.send_row(index, (Err(error), source.take_response_charge())).await;
                    break;
                }
            }
        }
        // Drop this task's pending handles before publishing its finish.
        // It does not cancel the shared query or another worker's task.
        let limiter_wait = source.limiter_wait_stats();
        drop(source);
        if !group.ordered && !group.closed.load(Ordering::Acquire) {
            group.send_unordered_finished(index).await;
        }
        match group.finish_task_and_next(index, lane, limiter_wait, &mut exit) {
            TaskFinishAction::Next(next_index, next_source) => {
                current = Some((next_index, next_source));
            }
            TaskFinishAction::Wait => {
                current = group.next_task(lane).await;
            }
            TaskFinishAction::Exit => return,
        }
    }
}

struct ConcurrentResponse<R: CopTaskSource + Send + 'static> {
    group: Arc<WorkerGroup<R>>,
}

impl<R: CopTaskSource + Send + 'static> tidb_kv::Response for ConcurrentResponse<R> {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        let result = (|| loop {
            if let Some(result) = self.group.receive() {
                return result;
            }
            // This reader has one consumer. Notify retains a permit if a
            // producer publishes between the queue check and this wait;
            // actual rows and task completions remain in the response queues.
            wait_with_call(self.group.ready.notified(), &self.group.call)
                .map_err(completion_error)?;
        })();
        if !matches!(&result, Ok(Some(_))) {
            self.group.close();
        }
        result
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        self.group.close();
        Ok(())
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

/// A coprocessor worker goroutine's stack: its future lives on the heap;
/// reserved address space, committed as touched.
const COP_WORKER_STACK_BYTES: usize = 1024 * 1024;

/// Starts one `copIteratorWorker`. Go's are goroutines: from a goroutine one
/// starts beside it (`proc::go`), entered into the query runtime as a task
/// of it would be, so its RPCs take the statement worker's transport and its
/// hand-offs with the consumer stay on that thread; elsewhere it is a task of
/// the query runtime.
fn spawn_cop_worker<F>(runtime: &tokio::runtime::Runtime, worker: F, inherit_labels: bool)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    if tidb_goruntime::proc::is_goroutine() {
        let handle = runtime.handle().clone();
        let worker = tidb_cpuprofile::labels::inherit_future(worker);
        drop(
            tidb_goruntime::proc::go(COP_WORKER_STACK_BYTES, move || tidb_goruntime::proc::block_on_in(&handle, worker))
                .expect("start a coprocessor worker goroutine"),
        );
    } else if inherit_labels {
        drop(runtime.spawn(tidb_cpuprofile::labels::inherit_future(worker)));
    } else {
        drop(runtime.spawn(worker));
    }
}

pub(crate) fn start_concurrent<R: CopWorkerSource + Send + 'static>(
    source: R,
    lite_fallback: bool,
    action_on_exceed: Option<Arc<RateLimitAction>>,
) -> Box<dyn tidb_kv::Response + Send> {
    let call = source.call();
    let cancel_scope = source.cancel_scope();
    let limiter_wait = source.limiter_wait_stats();
    let ordered = source.keep_order();
    let request_source = source.request_source().clone();
    let requested_concurrency = source.concurrency();
    let mem_tracker = source.mem_tracker();
    let use_row_hints = source.use_row_hints() && !lite_fallback;
    let tasks = source.into_tasks();
    // Go `copIteratorWorker`s are goroutines over every P; these workers run
    // on the core-sized query runtime, not the transport loop.
    let runtime = query_worker_runtime()
        .expect("runtime was initialized before installing the worker factory");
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
        worker_wakes: (0..workers)
            .map(|_| Arc::new(tokio::sync::Notify::new()))
            .collect(),
        joined: Condvar::new(),
        call,
        cancel_scope,
        ordered,
        window: send_rate_capacity(ordered, &request_source, workers),
        closed: AtomicBool::new(false),
        action_on_exceed,
        mem_tracker: mem_tracker.clone(),
    });
    let inherited_labels = tidb_cpuprofile::labels::goroutine_labels();
    for (index, wake) in group.worker_wakes.iter().enumerate() {
        // Go's `copIteratorWorker` goroutines inherit the statement's
        // profiler labels; when none are active, spawn `run_worker` directly
        // without an extra `Box::pin` + `PollFn` wrapper.
        let worker = run_worker(
            WorkerExit::new(Arc::clone(&group)),
            Arc::clone(wake),
            usize::from(index >= normal_workers),
        );
        spawn_cop_worker(runtime, worker, inherited_labels.is_some());
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/ticase-4171").is_some_and(|val| val.bool()) {
        if let Some(tracker) = &mem_tracker {
            let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
            let _ = tracker.consume(10 * super::MOCK_RESPONSE_SIZE_FOR_TEST);
        }
    }
    Box::new(ConcurrentResponse { group })
}

/// Only synchronous RPC/recovery work hands its scheduler worker back. The
/// ordinary async completion path neither parks a thread nor creates a job.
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

pub(super) fn completion_error(error: tidb_gocontext::CtxError) -> QueryResponseError {
    match error {
        tidb_gocontext::CtxError::Canceled => QueryResponseError::Cancelled,
        tidb_gocontext::CtxError::DeadlineExceeded => {
            QueryResponseError::Source(super::cop_config::QUERY_DEADLINE_EXCEEDED.to_owned())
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
        // Go `util.GetRecoverError(r)`: `errors.Errorf("%v", r)`.
        Err(QueryResponseError::Source(message.to_owned()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct PendingSource {
        polls: u32,
        ready_after: u32,
    }

    impl tidb_kv::Response for PendingSource {
        fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
            self.try_next()
        }

        fn close(&mut self) -> Result<(), QueryResponseError> {
            Ok(())
        }
    }


    impl CopTaskSource for PendingSource {
        fn try_next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
            self.polls += 1;
            if self.polls > self.ready_after {
                Ok(Some(QueryResultSubset::default()))
            } else {
                Err(QueryResponseError::Pending)
            }
        }

        fn task_count(&self) -> usize {
            1
        }

        fn has_remaining_work(&self) -> bool {
            true
        }

        fn call(&self) -> tidb_gocontext::Context {
            tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), Duration::from_secs(1)).0
        }

        fn cancel_scope(&self) -> Arc<tidb_kv::CancelHandle> {
            Arc::new(tidb_kv::CancelHandle::default())
        }

        fn use_task_worker(&mut self) {}

        fn set_waker(&mut self, _waker: Waker) {}
    }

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

    /// Go's `copIteratorWorker` goroutines: one a goroutine starts is a
    /// goroutine (on its caller's worker unless an idle worker took it), not
    /// a task on a query runtime thread.
    #[test]
    fn a_goroutines_cop_worker_is_a_goroutine() {
        let runtime = Arc::new(tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap());
        let query = Arc::clone(&runtime);
        let worker = tidb_goruntime::proc::spawn(256 * 1024, move || {
            let (sent, received) = tidb_goruntime::chan::bounded(1);
            spawn_cop_worker(
                &query,
                async move { sent.send((tidb_goruntime::proc::is_goroutine(), std::thread::current().name().map(str::to_owned))).unwrap() },
                false,
            );
            received.recv().unwrap()
        })
        .unwrap()
        .join()
        .unwrap();
        assert!(worker.0, "the cop worker ran off a goroutine, on {:?}", worker.1);
    }

    #[test]
    fn continuation_spin_consumes_a_ready_page_without_waiting() {
        let mut source = PendingSource {
            polls: 0,
            ready_after: 4,
        };
        assert!(matches!(
            spin_pending(&mut source),
            Ok(Some(QueryResultSubset { .. }))
        ));
        assert_eq!(source.polls, 5);
    }

    #[test]
    fn continuation_spin_has_a_bounded_pending_budget() {
        let mut source = PendingSource {
            polls: 0,
            ready_after: CONTINUATION_SPIN_ROUNDS + 1,
        };
        assert_eq!(spin_pending(&mut source), Err(QueryResponseError::Pending));
        assert_eq!(source.polls, CONTINUATION_SPIN_ROUNDS);
    }
}
