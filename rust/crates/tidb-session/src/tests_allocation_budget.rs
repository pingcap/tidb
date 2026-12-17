//! Allocation budgets: how many allocations a fixed statement makes on the
//! session's thread, checked against a ceiling so a change that adds
//! allocations to the statement path fails here instead of in a benchmark.
//! Go is the reference: these shapes are the ones the Go-vs-Rust allocation
//! comparison measures (point get, wide `SELECT *`, index lookup, range
//! count). Lower a budget when a change lowers the count.

use crate::*;

/// The statement's allocations on this thread, averaged over repeated runs
/// after warm-up (the first runs fill per-session and per-table caches).
///
/// With `ALLOC_PROFILE_DIR` set (and jemalloc run with
/// `_RJEM_MALLOC_CONF=prof:true,lg_prof_sample:0`), a heap profile is dumped
/// before and after the measured runs as `<label>.before.heap` /
/// `<label>.after.heap`, for per-site allocation counts.
fn allocations_per_statement(session: &mut Session, label: &str, sql: &str) -> u64 {
    for _ in 0..3 {
        session.run(sql).unwrap();
    }
    const RUNS: u64 = 20;
    let profile_dir = std::env::var_os("ALLOC_PROFILE_DIR").map(std::path::PathBuf::from);
    let dump = |suffix: &str| {
        if let Some(dir) = &profile_dir {
            tidb_allocator_stats::dump(&dir.join(format!("{label}.{suffix}.heap"))).unwrap();
        }
    };
    dump("before");
    let before = tidb_jemalloc::thread_allocations();
    for _ in 0..RUNS {
        session.run(sql).unwrap();
    }
    let count = (tidb_jemalloc::thread_allocations() - before) / RUNS;
    dump("after");
    count
}

#[test]
fn statements_stay_within_their_allocation_budgets() {
    let mut session = Session::new();
    session
        .run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))")
        .unwrap();
    let wide_columns = (1..=50).map(|i| format!("c{i} int")).collect::<Vec<_>>().join(", ");
    session.run(&format!("create table w (id int primary key, {wide_columns})")).unwrap();
    for id in 1..=20 {
        session
            .run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7))
            .unwrap();
    }
    session.run("insert into w (id, c1, c2) values (1, 1, 1), (2, 2, 2)").unwrap();

    // (statement, budget: allocations per statement on the session thread)
    let cases: [(&str, u64); 5] = [
        ("select c1 from t where id = 3", 360),
        ("select * from t where id = 3", 413),
        ("select c1 from t where c2 = 3", 1087),
        ("select count(*) from t where c2 between 1 and 4", 1734),
        ("select * from w where id = 1", 876),
    ];
    let mut report = String::new();
    let mut over = false;
    for (index, (sql, budget)) in cases.into_iter().enumerate() {
        let count = allocations_per_statement(&mut session, &format!("case{index}"), sql);
        over |= count > budget;
        report.push_str(&format!("{count:>6} (budget {budget}) {sql}\n"));
    }
    // The binary protocol's cached executions (sysbench's shapes).
    let prepared_cases: [(&str, tidb_param::PreparedValue, u64); 2] = [
        ("select c1 from t where id = ?", tidb_param::PreparedValue::SignedLongLong(3), 234),
        ("update t set c1 = c1 + 1 where id = ?", tidb_param::PreparedValue::SignedLongLong(4), 656),
    ];
    for (sql, value, budget) in prepared_cases {
        let prepared = session.prepare_stmt(sql).unwrap();
        let values = [value];
        let run = |session: &mut Session| {
            session.execute_prepared_stmt(&prepared, &values).unwrap();
        };
        for _ in 0..3 {
            run(&mut session);
        }
        const RUNS: u64 = 20;
        let before = tidb_jemalloc::thread_allocations();
        for _ in 0..RUNS {
            run(&mut session);
        }
        let count = (tidb_jemalloc::thread_allocations() - before) / RUNS;
        over |= count > budget;
        report.push_str(&format!("{count:>6} (budget {budget}) prepared: {sql}\n"));
    }
    eprintln!("{report}");
    assert!(!over, "a statement exceeds its allocation budget:\n{report}");
}
