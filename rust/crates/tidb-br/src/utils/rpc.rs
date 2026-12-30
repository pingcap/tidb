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

//! A gRPC call bounded by a context, which Go's clients take with every
//! call.

use std::sync::Arc;
use std::time::Duration;

use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_goruntime::proc::GoBlockOn as _;

use crate::errors::{self, Result};

/// Runs `rpc` until it answers or `ctx` is done.
///
/// # Errors
/// The RPC's status, or the context's error.
pub(crate) fn call<T>(
    runtime: &tokio::runtime::Runtime,
    ctx: &Context,
    rpc: impl std::future::Future<Output = std::result::Result<tonic::Response<T>, tonic::Status>>,
) -> Result<T> {
    let canceled = || Arc::new(ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled));
    if ctx.err().is_some() {
        return Err(canceled());
    }
    let done = ctx.done();
    let answer = runtime.go_block_on(async move {
        tokio::select! {
            answer = rpc => Some(answer),
            () = wait_done(done) => None,
        }
    });
    match answer {
        Some(answer) => answer.map(tonic::Response::into_inner).map_err(errors::grpc),
        None => Err(canceled()),
    }
}

/// Waits until a context's done channel is closed.
async fn wait_done(done: tidb_goruntime::chan::Receiver<()>) {
    while !matches!(done.try_recv(), Err(tidb_goruntime::chan::TryRecvError::Disconnected)) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
