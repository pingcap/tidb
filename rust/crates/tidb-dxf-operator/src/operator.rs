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

use std::fmt;
use std::sync::Arc;

use tidb_resourcemanager_pool_workerpool::{Context as WorkerContext, PanicError, WorkerPool};
use tidb_resourcemanager_pool_workerpool::{TaskMayPanic, Worker};

use crate::{SimpleDataChannel, WithSink, WithSource};

/// Go's `%T`: the type under its package, which is the end of the crate's name.
pub(crate) fn display_type_name<T>() -> String {
    let name = std::any::type_name::<T>();
    let Some((path, type_name)) = name.rsplit_once("::") else { return name.to_owned() };
    let crate_name = path.split("::").next().unwrap_or(path);
    format!("{}.{type_name}", crate_name.rsplit('_').next().unwrap_or(crate_name))
}

/// Error returned by a Go `Operator` method: Go's `error`, which keeps the
/// error a worker or source returned so the pipeline's caller can match it.
#[derive(Clone, Debug)]
pub struct OperatorError(Arc<dyn std::error::Error + Send + Sync>);

#[derive(Debug)]
struct Message(String);

impl fmt::Display for Message {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for Message {}

impl OperatorError {
    /// Go `errors.New(message)`.
    pub fn new(message: impl Into<String>) -> Self {
        Self(Arc::new(Message(message.into())))
    }

    /// The error a worker or source returned.
    pub fn from_error(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self(Arc::new(error))
    }

    /// Go `context.Canceled`.
    pub fn canceled() -> Self {
        Self::new("context canceled")
    }

    /// The returned error itself.
    pub fn cause(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self.0.as_ref()
    }
}

impl fmt::Display for OperatorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

impl std::error::Error for OperatorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

impl From<PanicError> for OperatorError {
    fn from(error: PanicError) -> Self {
        Self::from_error(error)
    }
}

/// DXF adapter around the shared workerpool context.
pub struct Context {
    inner: Arc<WorkerContext<OperatorError>>,
}

impl Context {
    /// Go `workerpool.NewContext(context.Background())`.
    pub fn new() -> Self {
        Self {
            inner: WorkerContext::new(Option::None),
        }
    }

    /// Go `workerpool.NewContext(ctx)`: the context also ends when the parent
    /// `ctx` does (`parent_done` is its `Done()`).
    pub fn with_parent(parent_done: tidb_goruntime::chan::Receiver<()>) -> Self {
        Self {
            inner: WorkerContext::with_parent_receiver(parent_done),
        }
    }

    /// Go `ctx.Err()`: `context canceled` once this context or its parent
    /// ended.
    pub fn err(&self) -> Option<OperatorError> {
        self.inner.is_done().then(OperatorError::canceled)
    }

    /// Go `ctx.Done()`: this context's and its parent's done channels; the
    /// context has ended once either disconnects.
    pub fn done(&self) -> [tidb_goruntime::chan::Receiver<()>; 2] {
        [self.inner.cancelled(), self.inner.parent_done()]
    }

    /// Go `Context.OnError`.
    pub fn on_error(&self, error: OperatorError) {
        self.inner.on_error(error);
    }

    /// Go `Context.OperatorErr`.
    pub fn operator_err(&self) -> Option<OperatorError> {
        self.inner.operator_error()
    }

    /// Go `Context.Cancel`.
    pub fn cancel(&self) {
        self.inner.cancel();
    }

    #[cfg(test)]
    pub(crate) fn cancelled(&self) -> tidb_goruntime::chan::Receiver<()> {
        self.inner.cancelled()
    }
}

/// Go `Operator`.
pub trait Operator: Send + Sync {
    /// Go `Open`.
    fn open(&self) -> Result<(), OperatorError>;
    /// Go `Close`.
    fn close(&self) -> Result<(), OperatorError>;
    /// Go `String`.
    fn operator_string(&self) -> String;
    /// Native interface assertion used by Go `GetReaderAndWriter`.
    fn tunable(&self) -> Option<&dyn TunableOperator> {
        Option::None
    }
}

/// Go `TunableOperator`.
pub trait TunableOperator: Send + Sync {
    /// Go `TuneWorkerPoolSize`.
    fn tune_worker_pool_size(&self, worker_num: i32, wait: bool);
    /// Go `GetWorkerPoolSize`.
    fn get_worker_pool_size(&self) -> i32;
}

/// Go `AsyncOperator` backed by the shared workerpool package.
pub struct AsyncOperator<T, R>
where
    T: TaskMayPanic<OperatorError>,
    R: Send + 'static,
{
    context: Arc<Context>,
    pool: Arc<WorkerPool<T, R, OperatorError>>,
}

impl<T, R> AsyncOperator<T, R>
where
    T: TaskMayPanic<OperatorError>,
    R: Send + 'static,
{
    /// Go `NewAsyncOperator`.
    pub fn new(context: Arc<Context>, pool: Arc<WorkerPool<T, R, OperatorError>>) -> Self {
        Self { context, pool }
    }

    /// Go `NewAsyncOperatorWithTransform`.
    pub fn new_async_operator_with_transform(
        context: Arc<Context>,
        name: impl Into<String>,
        worker_num: i32,
        transform: impl Fn(T) -> R + Send + Sync + 'static,
    ) -> Self {
        let transform: Arc<dyn Fn(T) -> R + Send + Sync> = Arc::new(transform);
        let pool = WorkerPool::new(
            name.into(),
            tidb_resourcemanager_util::Component::DistTask,
            worker_num as isize,
            move || {
                Some(Box::new(TransformWorker {
                    transform: Arc::clone(&transform),
                }))
            },
            vec![],
        );
        Self::new(context, pool)
    }
}

impl<T, R> WithSource<T> for AsyncOperator<T, R>
where
    T: TaskMayPanic<OperatorError>,
    R: Send + 'static,
{
    fn set_source(&self, channel: SimpleDataChannel<T>) {
        self.pool.set_task_receiver(channel.channel());
    }
}

impl<T, R> WithSink<R> for AsyncOperator<T, R>
where
    T: TaskMayPanic<OperatorError>,
    R: Send + 'static,
{
    fn set_sink(&self, channel: SimpleDataChannel<R>) {
        self.pool.set_result_sender(channel.channel());
    }
}

impl<T, R> Operator for AsyncOperator<T, R>
where
    T: TaskMayPanic<OperatorError>,
    R: Send + 'static,
{
    fn open(&self) -> Result<(), OperatorError> {
        self.pool.start(Arc::clone(&self.context.inner));
        Ok(())
    }

    fn close(&self) -> Result<(), OperatorError> {
        self.pool.release();
        Ok(())
    }

    fn operator_string(&self) -> String {
        format!(
            "AsyncOp[{}, {}]",
            display_type_name::<T>(),
            display_type_name::<R>()
        )
    }

    fn tunable(&self) -> Option<&dyn TunableOperator> {
        Some(self)
    }
}

impl<T, R> TunableOperator for AsyncOperator<T, R>
where
    T: TaskMayPanic<OperatorError>,
    R: Send + 'static,
{
    fn tune_worker_pool_size(&self, worker_num: i32, wait: bool) {
        self.pool.tune(worker_num, wait);
    }

    fn get_worker_pool_size(&self) -> i32 {
        self.pool.cap()
    }
}

struct TransformWorker<T, R> {
    transform: Arc<dyn Fn(T) -> R + Send + Sync>,
}

impl<T, R> Worker<T, R, OperatorError> for TransformWorker<T, R>
where
    T: TaskMayPanic<OperatorError>,
    R: Send + 'static,
{
    fn handle_task(&mut self, task: T, send: &mut dyn FnMut(R)) -> Result<(), OperatorError> {
        send((self.transform)(task));
        Ok(())
    }

    fn close(&mut self) -> Result<(), OperatorError> {
        Ok(())
    }
}
