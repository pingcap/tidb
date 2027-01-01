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

//! Go `pkg/expression/exprstatic`: the *static* expression and evaluation
//! contexts, for code that evaluates outside a session (DDL, partition
//! metadata, `metabuild`).
//!
//! - `evalctx.go` → [`evalctx`]: [`EvalContext`] and [`EvalCtxOption`].
//! - `exprctx.go` → [`exprctx`]: [`ExprContext`] and [`ExprCtxOption`].
//!
//! Go's `MakeEvalContextStatic` and `MakeExprContextStatic` detach a cursor's
//! evaluation from its session; a statement here owns its context, so there is
//! nothing to convert (`TestMakeEvalContextStatic`, `TestMakeExprContextStatic`).
//! Go's `LoadSystemVars` (`loadSessionVarsInternal`,
//! `newSessionVarsWithSystemVariables`, `currentTimeFuncFromStringVal`;
//! `TestEvalCtxLoadSystemVars`, `TestExprCtxLoadSystemVars`) serves Lightning's
//! encoder, whose context here is `tidb_tblctx::StaticMutateContext`.
//!
//! # Adaptations
//!
//! - Go's `EvalContext` passes *itself* as the warning sink of its
//!   `types.Context` and `errctx.Context`, so replacing the handler through
//!   `Apply` is picked up by both. Here the two contexts are derived on
//!   access from the current handler, the same late binding without a
//!   self-referential struct, which makes Go's "typeCtx and errCtx should be
//!   reset because warn handler changed" step in `Apply` unnecessary.
//! - `CurrentTime` returns the instant only. Go returns a `time.Time` already
//!   converted `.In(ctx.Location())`; the conversion changes no instant, and
//!   the location is [`EvalContext::location`], so the pair carries the same
//!   information.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod evalctx;
pub mod exprctx;

pub use evalctx::{
    with_current_db, with_current_time, with_default_week_format_mode,
    with_div_precision_increment, with_enable_redact_log, with_err_level_map, with_location,
    with_max_allowed_packet, with_optional_property, with_param_list, with_sql_mode,
    with_type_flags, with_user_vars_reader, with_warn_handler, EvalContext, EvalCtxError,
    EvalCtxOption,
};
pub use exprctx::{
    ctx_with_handle_truncate_err_level, with_block_encryption_mode,
    with_charset, with_column_id_allocator, with_connection_id, with_default_collation_for_utf_8_mb_4,
    with_eval_ctx, with_group_concat_max_len, with_new_collation_enabled, with_noop_funcs_mode,
    with_plan_cache_tracker, with_rng, with_sys_date_is_now, with_windowing_use_high_precision,
    ExprContext, ExprCtxOption,
};
