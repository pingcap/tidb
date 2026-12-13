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

//! Go `pkg/session/txnmanager_test.go` (0c2b8899464): the slow transaction
//! log's statement events keep their SQL raw and redact it when logged, with
//! the mode in force when the statement ran, within a per-transaction budget.

use crate::Session;

fn events(session: &Session) -> Vec<crate::txn_manager::TxnEvent> {
    session.node.as_ref().expect("a node session").txn_events_for_test().events().to_vec()
}

fn event_count(session: &Session) -> usize {
    events(session).len()
}

fn event_at(session: &Session, at: usize) -> crate::txn_manager::TxnEvent {
    events(session)[at].clone()
}

/// Go `TestSlowTxnEventRedactionIsLazy`.
#[test]
fn test_slow_txn_event_redaction_is_lazy() {
    let mut session = Session::new();
    session.run("begin").unwrap();
    let cases = [("OFF", "select 42"), ("ON", "select ?"), ("MARKER", "select ‹42›")];
    let mut recorded = Vec::new();
    for (mode, _) in cases {
        session.vars.set_enable_redact_log(mode.to_owned());
        let before = event_count(&session);
        session.run("select 42").unwrap();
        assert!(event_count(&session) > before);
        let event = event_at(&session, before);
        assert_eq!(event.event(), "select 42");
        recorded.push(event);
    }
    // Changing the session mode does not change how earlier events log.
    session.vars.set_enable_redact_log("OFF".to_owned());
    for (event, (_, logged)) in recorded.iter().zip(cases) {
        assert_eq!(event.logged_event(), logged);
    }
    session.run("commit").unwrap();
    assert!(events(&session).iter().all(|event| !event.event().contains("select 42")));
}

/// Go `TestSlowTxnEventRedactionBudget`.
#[test]
fn test_slow_txn_event_redaction_budget() {
    const BUDGET: usize = 64 * 1024;
    for mode in ["ON", "MARKER", "OFF"] {
        let mut session = Session::new();
        session.run("begin").unwrap();
        session.vars.set_enable_redact_log(mode.to_owned());
        let mut remaining = BUDGET;
        for i in 0..40 {
            // An oversized statement, two that exactly fill the budget, and
            // many smaller ones after it is spent.
            let size = match i {
                0 => BUDGET + 1,
                1 | 2 => BUDGET / 2,
                _ => BUDGET / 4,
            };
            let sql = format!("select '{i:02}{}'", "x".repeat(size - 11));
            assert_eq!(sql.len(), size);
            let before = event_count(&session);
            session.run(&sql).unwrap();
            let event = event_at(&session, before);
            if mode != "OFF" {
                let lazy = sql.len() <= remaining;
                assert_eq!(lazy, !event.redact_mode().is_empty(), "{mode} statement {i}");
                if lazy {
                    remaining -= sql.len();
                    assert_eq!(event.event(), sql, "{mode} statement {i}");
                }
            }
            // Eager and deferred events both use the statement's mode, and
            // MARKER output is not normalized twice.
            session.vars.set_enable_redact_log("OFF".to_owned());
            let mode_parser = match mode {
                "OFF" => tidb_parser::RedactMode::Disabled,
                "MARKER" => tidb_parser::RedactMode::Marker,
                _ => tidb_parser::RedactMode::Enabled,
            };
            assert!(event.logged_event() == tidb_parser::normalize(&sql, mode_parser), "{mode} statement {i}");
            session.vars.set_enable_redact_log(mode.to_owned());
        }
        session.run("commit").unwrap();

        // A new transaction gets a fresh budget.
        session.run("begin").unwrap();
        let before = event_count(&session);
        session.run("select 42").unwrap();
        assert_eq!(event_at(&session, before).event(), "select 42");
        session.run("rollback").unwrap();
    }
}

/// Go `OnTxnEnd`: an autocommit statement's transaction ends with its own
/// events, released afterwards.
#[test]
fn autocommit_statement_events_end_with_its_transaction() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("insert into t values (1)").unwrap();
    let names: Vec<String> = events(&session).iter().map(|event| event.event().to_owned()).collect();
    // The raw SQL is released at the transaction's end; the statement's own
    // end follows it.
    assert_eq!(names, ["stmt end"]);
}

/// Go `OnTxnEnd`: a transaction that took `tidb_slow_txn_log_threshold`
/// milliseconds or more is logged with its events, each statement's SQL
/// redacted with the mode it ran under; a faster one is not.
#[test]
fn slow_transaction_log_redacts_its_statements() {
    let dir = std::env::temp_dir().join(format!("tidb-session-slow-txn-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let log = dir.join("tidb.log").to_string_lossy().into_owned();
    let file = tidb_logutil::FileLogConfig { filename: log.clone(), max_size: 300, ..Default::default() };
    let config = tidb_logutil::new_log_config(
        "info",
        tidb_logutil::DEFAULT_LOG_FORMAT,
        &dir.join("slow.log").to_string_lossy(),
        &dir.join("general.log").to_string_lossy(),
        file,
        false,
    );
    tidb_logutil::init_logger(&config).unwrap();
    let read = || {
        let _ = tidb_logutil::sync();
        std::fs::read_to_string(&log).unwrap_or_default()
    };

    let mut session = Session::new();
    session.run("set tidb_slow_txn_log_threshold = 1000000").unwrap();
    session.run("begin").unwrap();
    session.run("select 'quick'").unwrap();
    session.run("commit").unwrap();
    assert!(!read().contains("slow transaction"));

    session.run("set tidb_slow_txn_log_threshold = 1").unwrap();
    session.run("begin").unwrap();
    session.vars.set_enable_redact_log("ON".to_owned());
    session.run("select 'secret'").unwrap();
    session.vars.set_enable_redact_log("MARKER".to_owned());
    session.run("select 'marked'").unwrap();
    session.vars.set_enable_redact_log("OFF".to_owned());
    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
    session.run("commit").unwrap();
    let text = read();
    // Go reads the threshold when a transaction ends, so the `set` that
    // lowered it to 1 ms is logged too when it took that long: the explicit
    // transaction is the one that ends last.
    let line = text.lines().filter(|line| line.contains("slow transaction")).last().expect("a slow transaction line");
    assert!(line.contains("select ?"), "{line}");
    let marked = tidb_parser::normalize("select 'marked'", tidb_parser::RedactMode::Marker);
    assert!(line.contains(&marked), "{marked}: {line}");
    assert!(!line.contains("secret"), "{line}");
    assert!(line.contains("enter txn") && line.contains("txn end"), "{line}");
}
