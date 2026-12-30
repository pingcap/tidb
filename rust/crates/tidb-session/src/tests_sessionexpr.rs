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

//! Go `pkg/expression/sessionexpr/sessionctx_test.go` over the statement
//! context of a session, which is its `EvalContext` and `ExprContext`. The
//! optional properties and privilege checks are tested in `tidb-sessionexpr`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tidb_context::WarnErr;
use tidb_exprctx::Columns;

use crate::tests_support::scalar_text;
use crate::*;

/// Go `TestSessionEvalContextBasic`.
#[test]
fn test_session_eval_context_basic() {
    let mut session = Session::new();
    session.run("create database db1").unwrap();
    assert_eq!(session.statement_context(false).default_week_format(), 0);
    for sql in [
        "use db1",
        "set time_zone = '+11:00'",
        "set sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE'",
        "set default_week_format = 5",
        "set div_precision_increment = 7",
    ] {
        session.run(sql).unwrap();
    }
    let ctx = session.statement_context(false);
    let modes = ctx.date_modes();
    assert!(modes.no_zero_date && !modes.no_zero_in_date);
    assert_eq!(tidb_timeutil::zone_name(&ctx.time_zone()), "+11:00");
    assert_eq!(Columns::current_database(&ctx).as_deref(), Some("db1"));
    assert_eq!(ctx.default_week_format(), 5);
    assert_eq!(Columns::div_precision_increment(&ctx), 7);

    assert_eq!(ctx.warning_count(), 0);
    for (count, message) in ["err1", "err2", "err3"].into_iter().enumerate() {
        ctx.append_sql_warn(tidb_context::SqlWarn {
            level: tidb_context::WARN_LEVEL_WARNING.into(),
            err: WarnErr::Message(message.to_owned()),
        });
        assert_eq!(ctx.warning_count(), count + 1);
    }
    let messages = |warnings: Vec<tidb_context::SqlWarn>| -> Vec<String> {
        warnings.iter().map(|warning| warning.err.to_string()).collect()
    };
    assert_eq!(messages(ctx.take_warnings_since(1)), ["err2", "err3"]);
    assert_eq!(messages(ctx.take_warnings_since(0)), ["err1"]);
    assert_eq!(ctx.warning_count(), 0);
}

/// Go `TestSessionEvalContextCurrentTime`.
#[test]
fn test_session_eval_context_current_time() {
    let mut session = Session::new();
    session.run("set time_zone = '+00:00'").unwrap();

    // The stale TSO, once its provider is installed; it is called once.
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let stale_ms: u64 = 1_700_000_000_250;
    session.set_stale_timestamp_provider(Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        Ok(stale_ms << 18)
    }));
    let now = tidb_model::generated_expr::parse_expression("now(3)").unwrap();
    for _ in 0..2 {
        assert_eq!(session.calculate_as_of_ts_expr(&now).unwrap(), stale_ms << 18);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // The `timestamp` variable, in the statements that read nothing stale.
    session.run("set timestamp = 7654321.875").unwrap();
    for _ in 0..2 {
        assert_eq!(scalar_text(&mut session, "select now(6)").unwrap(), "1970-03-30 14:12:01.875000");
    }

    // The statement's own time, the same whenever it is read.
    session.run("set timestamp = 0").unwrap();
    let before = chrono::Utc::now().timestamp();
    let ctx = session.statement_context(false);
    let read = ctx.now().unwrap();
    assert!((before..=chrono::Utc::now().timestamp()).contains(&read.0));
    assert_eq!(ctx.now().unwrap(), read);
}

/// Go `TestSessionBuildContext`.
#[test]
fn test_session_build_context() {
    let mut session = Session::new();
    session.set_connection_id(123);
    for sql in [
        "set character_set_connection = 'gbk'",
        "set collation_connection = 'gbk_chinese_ci'",
        "set tidb_sysdate_is_now = 1",
        "set tidb_enable_noop_functions = 'WARN'",
    ] {
        session.run(sql).unwrap();
    }
    let ctx = session.statement_context(false);
    assert_eq!(Columns::connection_charset_info(&ctx), ("gbk", "gbk_chinese_ci"));
    assert!(ctx.sysdate_is_now());
    assert_eq!(ctx.noop_funcs_mode(), tidb_variable::set_hooks::NoopFuncsMode::Warn);
    assert_eq!(Columns::connection_id(&ctx), Some(123));

    ctx.start_prepared_range_tracking();
    assert!(ctx.use_plan_cache());
    ctx.set_skip_plan_cache("mockReason");
    assert!(!ctx.use_plan_cache());
}
