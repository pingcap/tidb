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

//! Go-style executor and worker panic recovery: a recovered panic becomes
//! its query error as Go's `processPanicAndLog` makes it with
//! `util.GetRecoverError` (`pkg/util/util.go`).

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};

use crate::ExecError;

/// Recovers one Go-style executor panic and turns it into its query error.
///
/// Go's `processPanicAndLog` calls `util.GetRecoverError`: string panic values
/// retain their text, while non-string values use a stable formatted fallback.
pub fn recover_executor_panic<T>(
    operation: impl FnOnce() -> Result<T, ExecError>,
) -> Result<T, ExecError> {
    recover_panic(operation, |error| error)
}

/// Go's deferred `if r := recover(); r != nil { err = util.GetRecoverError(r) }`
/// around `operation`, whose error type `to_error` makes from the panic's.
pub fn recover_panic<T, E>(
    operation: impl FnOnce() -> Result<T, E>,
    to_error: impl FnOnce(ExecError) -> E,
) -> Result<T, E> {
    catch_unwind(AssertUnwindSafe(operation)).unwrap_or_else(|payload| {
        tidb_traceevent::dump_flight_recorder_to_logger("GetRecoverError");
        Err(to_error(get_recover_error(payload.as_ref())))
    })
}

/// Go `util.GetRecoverError`: a panic value that is an `error` is that
/// error (`errors.Trace(err)`); any other is `errors.Errorf("%v", r)`.
pub fn get_recover_error(payload: &(dyn Any + Send)) -> ExecError {
    if let Some(error) = payload.downcast_ref::<tidb_terror::TerrorError>() {
        return ExecError::from(error.clone());
    }
    if let Some(error) = payload.downcast_ref::<ExecError>() {
        return error.clone();
    }
    if let Some(error) = payload.downcast_ref::<crate::MysqlError>() {
        return ExecError::Mysql(error.clone());
    }
    ExecError::internal(tidb_goruntime::recovered::sprint(payload))
}

/// Recovers a worker panic before it unwinds through the persistent executor
/// pool, where the receiver would otherwise report a misleading "dropped
/// result" error.
pub fn recover_worker_panic<T>(
    operation: impl FnOnce() -> Result<T, ExecError>,
) -> Result<T, ExecError> {
    recover_executor_panic(operation)
}

/// [`recover_worker_panic`] for a goroutine whose deferred function also
/// logs: `log` receives the panic value.
pub fn recover_and_log<T>(
    log: impl FnOnce(&(dyn Any + Send)),
    operation: impl FnOnce() -> Result<T, ExecError>,
) -> Result<T, ExecError> {
    catch_unwind(AssertUnwindSafe(operation)).unwrap_or_else(|payload| {
        log(payload.as_ref());
        tidb_traceevent::dump_flight_recorder_to_logger("GetRecoverError");
        Err(get_recover_error(payload.as_ref()))
    })
}

/// Go `util.ErrorGroupWithRecover`: goroutines whose first failure cancels the
/// group's context and is the group's result. A panic in one is logged and is
/// its error. The caller spawns [`ErrorGroupWithRecover::run`] and joins the
/// goroutines before [`ErrorGroupWithRecover::wait`].
pub struct ErrorGroupWithRecover<E> {
    cancel: tidb_gocontext::CancelFunc,
    first_error: std::sync::OnceLock<E>,
    to_error: fn(ExecError) -> E,
}

impl<E> ErrorGroupWithRecover<E> {
    /// Go `NewErrorGroupWithRecoverWithCtx`, with how a recovered panic
    /// becomes the group's error type.
    pub fn with_ctx(
        ctx: &tidb_gocontext::Context,
        to_error: fn(ExecError) -> E,
    ) -> (Self, tidb_gocontext::Context) {
        let (ctx, cancel) = tidb_gocontext::Context::with_cancel(ctx);
        (Self { cancel, first_error: std::sync::OnceLock::new(), to_error }, ctx)
    }

    /// The body of one of Go's `g.Go(fn)` goroutines.
    pub fn run(&self, f: impl FnOnce() -> Result<(), E>) {
        let result = catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|payload| {
            tidb_logutil::bg_logger().error("panic in the error group", &panic_fields("recover", payload.as_ref()));
            tidb_traceevent::dump_flight_recorder_to_logger("GetRecoverError");
            Err((self.to_error)(get_recover_error(payload.as_ref())))
        });
        if let Err(error) = result {
            // The error is kept before the others wake, as in Go's errgroup.
            let _ = self.first_error.set(error);
            self.cancel.cancel();
        }
    }

    /// Go `Wait`, once every goroutine is joined.
    pub fn wait(self) -> Result<(), E> {
        self.cancel.cancel();
        self.first_error.into_inner().map_or(Ok(()), Err)
    }
}

/// A recovered panic as a plain error, for the crates that keep Go's `error`.
#[must_use]
pub fn as_std_error(error: ExecError) -> Box<dyn std::error::Error + Send + Sync> {
    match error {
        ExecError::Internal(text) => text.into(),
        error => Box::new(crate::exec::to_mysql_error(error)),
    }
}

/// zap `zap.Any(name, r)` / `zap.Error(util.GetRecoverError(r))` and
/// `zap.Stack("stack")` of a recovered panic: an error value prints as the
/// error.
pub fn panic_fields(name: &'static str, payload: &(dyn Any + Send)) -> [tidb_log::Field; 2] {
    let text = match get_recover_error(payload) {
        ExecError::Internal(message) => message.into_owned(),
        error => crate::exec::to_mysql_error(error).error_string(),
    };
    [tidb_log::Field::new(name, tidb_log::Value::Str(text)), tidb_logutil::zap_stack()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_panic_is_recovered_without_poisoning_the_pool() {
        let recovered = tidb_goruntime::worker_pool::submit(|| {
            recover_worker_panic(|| -> Result<(), ExecError> {
                panic!("sort worker boom");
            })
        });
        assert!(matches!(
            recovered,
            Err(ExecError::Internal(message)) if message == "sort worker boom"
        ));

        // Go's recovered worker remains part of the goroutine pool.  A later
        // task must still run after the panic boundary has converted the
        // first task to an executor error.
        assert_eq!(tidb_goruntime::worker_pool::submit(|| 7_u8), 7);
    }

    /// Go `util.GetRecoverError`: an `error` panic value is that error, as
    /// `CTEExec.Close`'s mocked `panic(exeerrors.ErrMemoryExceedForQuery)`.
    #[test]
    fn an_error_panic_value_is_that_error() {
        let error = tidb_exeerrors::ERR_MEMORY_EXCEED_FOR_QUERY.clone();
        let recovered = recover_executor_panic(|| -> Result<(), ExecError> {
            std::panic::panic_any(error.clone());
        });
        let expected = ExecError::from(error);
        assert_eq!(format!("{:?}", recovered.unwrap_err()), format!("{expected:?}"));
    }
}
