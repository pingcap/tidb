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

//! Go `pkg/sessionctx`: the context a session hands every statement's
//! planner and executor -- Go's `StatementContext` together with the session
//! state (`SessionVars`) and the `sessionctx.Context` reads they make.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

/// Go `sessionctx.Initing`: the context-value key of a session running the
/// bootstrap or an upgrade (`runInBootstrapSession`, the starter bootstrap).
pub const INITING: &str = "initing";

pub mod statement_pushdown;
/// The session's advisory locks (`GET_LOCK` / `RELEASE_LOCK`) and the
/// services behind them.
pub mod advisory_lock_state;
pub mod explain_format;
#[cfg(test)]
mod explain_tests;
pub mod show_retrieval;
pub mod pushdown_blacklists;
pub mod select_lock;
pub mod telemetry_info;
mod stmt_context;
pub use stmt_context::*;

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
#[cfg(test)]
tidb_planner_init::link!();
