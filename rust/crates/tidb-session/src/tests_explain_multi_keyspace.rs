// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's tests of the finished statement's brief plan, kept out of upstream's
//! `tests_explain.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.4).

use crate::*;

/// A planless SET hides the last plan. Binary EXECUTE keeps its bytes.
#[test]
fn the_finished_statement_brief_plan_follows_the_published_plan() {
    let registry = process::ProcessRegistry::default();
    let mut session = Session::new();
    let guard = registry.register(
        41,
        "root".to_owned(),
        "127.0.0.1:4000".to_owned(),
        "test".to_owned(),
        None,
    );
    session.attach_process(41, guard);
    session.run("CREATE TABLE src (a BIGINT)").unwrap();
    session.run("INSERT INTO src VALUES (1), (2)").unwrap();

    session.run("SELECT * FROM src WHERE a > 0").unwrap();
    session.run("SET @lazy_brief = 1").unwrap();
    assert!(matches!(registry.plan_of(41), tidb_sessmgr::ProcessPlan::Explain));

    session.run("SELECT a FROM src WHERE a > 1").unwrap();
    let expected = session.process_plan_info.lock().unwrap().published.brief_binary_plan.get();
    assert!(!expected.is_empty());
    session.set_binary_prepared_execution(true);
    session.run("SELECT * FROM src").unwrap();
    session.set_binary_prepared_execution(false);
    let tidb_sessmgr::ProcessPlan::Plan { published: kept, .. } = registry.plan_of(41) else {
        panic!("the binary EXECUTE keeps the last valid plan");
    };
    assert_eq!(kept.brief_binary_plan.get(), expected);
    let info = tidb_sessmgr::processinfo::Manager::get_process_info(&registry, 41)
        .expect("registered process");
    assert_eq!(info.brief_binary_plan.get(), expected);
}
