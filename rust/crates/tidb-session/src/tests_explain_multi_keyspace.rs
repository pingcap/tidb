// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's tests of the finished statement's brief plan, kept out of upstream's
//! `tests_explain.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.4).

use crate::*;

/// The brief binary plan Go's `SetProcessInfo(..., mysql.ComSleep, ...)`
/// re-encodes when a statement ends is rendered when the process info is
/// first read, to the same bytes, and once. A planless statement that
/// replaces the plan drops the pending render without running it; a binary
/// EXECUTE that keeps the plan renders it exactly once.
#[test]
fn the_finished_statement_brief_plan_renders_on_first_read() {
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
    let pending = session
        .process_plan_info
        .lock()
        .unwrap()
        .finished_brief_plan_source
        .clone()
        .expect("the ended statement's encoding is pending");
    let finished = (pending.0)();
    assert!(!finished.is_empty());
    let info = tidb_sessmgr::processinfo::SessionManager::get_process_info(&registry, 41)
        .expect("registered process");
    assert_eq!(
        info.brief_binary_plan, finished,
        "the read renders the end-of-statement encoding"
    );
    {
        let cell = session.process_plan_info.lock().unwrap();
        assert!(cell.finished_brief_plan_source.is_none(), "rendered once");
        assert_eq!(cell.brief_binary_plan, finished);
    }

    // Swaps the ended statement's pending render for one that counts its
    // runs; returns the counter and the bytes the render produces.
    let count_pending_render = |session: &Session| {
        let mut cell = session.process_plan_info.lock().unwrap();
        let inner = cell
            .finished_brief_plan_source
            .take()
            .expect("the ended statement's encoding is pending");
        let expected = (inner.0)();
        let renders = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&renders);
        cell.finished_brief_plan_source =
            Some(tidb_stmtctx::BriefPlanSource(Arc::new(move || {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (inner.0)()
            })));
        (renders, expected)
    };
    let renders_of = |renders: &Arc<std::sync::atomic::AtomicUsize>| {
        renders.load(std::sync::atomic::Ordering::SeqCst)
    };

    // A successful SET publishes a plan that renders no rows: the unread
    // plan is unreachable, so its render (and the context and catalog
    // snapshot it holds) is dropped unrun.
    session.run("SELECT a FROM src WHERE a > 1").unwrap();
    let (renders, _) = count_pending_render(&session);
    session.run("SET @lazy_brief = 1").unwrap();
    {
        let cell = session.process_plan_info.lock().unwrap();
        assert!(cell.explain_marker);
        assert!(
            cell.previous_brief_plan_source.is_none(),
            "dropped with the plan"
        );
    }
    assert!(matches!(
        registry.plan_of(41),
        tidb_sessmgr::ProcessPlan::Explain
    ));
    tidb_sessmgr::processinfo::SessionManager::get_process_info(&registry, 41)
        .expect("registered process");
    assert_eq!(renders_of(&renders), 0, "never rendered");
    assert_eq!(Arc::strong_count(&renders), 1, "the render is released");

    // A binary EXECUTE's plan is nil, so it keeps the last valid plan, which
    // it renders once to keep; later reads reuse those bytes.
    session.run("SELECT a FROM src WHERE a > 1").unwrap();
    let (renders, expected) = count_pending_render(&session);
    session.set_binary_prepared_execution(true);
    session.run("SELECT * FROM src").unwrap();
    session.set_binary_prepared_execution(false);
    assert_eq!(renders_of(&renders), 1, "rendered to keep the plan");
    let tidb_sessmgr::ProcessPlan::Plan(kept) = registry.plan_of(41) else {
        panic!("the binary EXECUTE keeps the last valid plan");
    };
    assert_eq!(kept.brief_binary_plan, expected);
    let info = tidb_sessmgr::processinfo::SessionManager::get_process_info(&registry, 41)
        .expect("registered process");
    assert_eq!(info.brief_binary_plan, expected);
    assert_eq!(renders_of(&renders), 1, "exactly once");
}
