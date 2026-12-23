//! Allocation budgets: how many allocations a fixed statement makes on the
//! session's thread, checked against a ceiling so a change that adds
//! allocations to the statement path fails here instead of in a benchmark.
//! Go is the reference: these shapes are the ones the Go-vs-Rust allocation
//! comparison measures (point get, wide `SELECT *`, index lookup, range
//! count). Lower a budget when a change lowers the count. Each statement
//! also has a byte budget: the bytes its allocations request, so a change
//! that copies more (a longer text, a cloned vector) fails too.

use crate::*;

/// The statement's allocations on this thread, averaged over repeated runs
/// after warm-up (the first runs fill per-session and per-table caches).
///
/// With `ALLOC_PROFILE_DIR` set (and jemalloc run with
/// `_RJEM_MALLOC_CONF=prof:true,lg_prof_sample:0`), a heap profile is dumped
/// before and after the measured runs as `<label>.before.heap` /
/// `<label>.after.heap`, for per-site allocation counts.
fn allocations_per_statement(session: &mut Session, label: &str, sql: &str) -> (u64, u64) {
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
    let measured = measure(RUNS, || session.run(sql).map(drop).unwrap());
    dump("after");
    measured
}

/// `(allocations, bytes)` per run of `run`, averaged over `runs`.
fn measure(runs: u64, mut run: impl FnMut()) -> (u64, u64) {
    let (count, bytes) = (tidb_jemalloc::thread_allocations(), tidb_jemalloc::thread_allocated_bytes());
    for _ in 0..runs {
        run();
    }
    (
        (tidb_jemalloc::thread_allocations() - count) / runs,
        (tidb_jemalloc::thread_allocated_bytes() - bytes) / runs,
    )
}

/// The deepest stack each statement shape uses on the session's thread, in
/// bytes: planning, execution, and the KV client's request path, which the
/// session polls on its own stack.
///
/// Go's frames are small (it passes pointers); a Rust frame holds every
/// by-value temporary of every branch inlined into it, and nothing else
/// measured that: with the allocation budgets green, one KV request walked
/// ~145 KB of stack (`KvRpcClient` dispatch 17 KB, the pessimistic lock
/// layers 11-31 KB each), which cost page faults on every new goroutine
/// stack, copies, and cache misses. A budget here fails when a change adds
/// a large value to a hot path's frames; `rust/scripts/stack-slot-audit.py`
/// then lists the frames' slots by function.
#[test]
fn statements_stay_within_their_stack_budgets() {
    // On a goroutine, as a connection runs its statements: the KV calls take
    // the synchronous client-go stack there.
    tidb_goruntime::go::spawn(statements_stay_within_their_stack_budgets_on_a_goroutine).join().unwrap();
}

fn statements_stay_within_their_stack_budgets_on_a_goroutine() {
    tidb_logutil::set_level("info").unwrap();
    let mut session = Session::new();
    session
        .run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))")
        .unwrap();
    for id in 1..=20 {
        session
            .run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7))
            .unwrap();
    }
    let mut report = String::new();
    let mut over = false;
    let mut check = |session: &mut Session, what: &str, budget: usize, run: &mut dyn FnMut(&mut Session)| {
        for _ in 0..3 {
            run(session);
        }
        // The shallowest of the runs: the statement's own frames, which every
        // run walks. A run can go deeper for a reason that is not the
        // statement's (16 copies of this test under CPU load: 1 run in 200
        // read up to 1,952 bytes more, a contended lock's slow path by its
        // size), and the deepest of five then failed a budget with less room
        // than that.
        let used = (0..5).map(|_| tidb_goruntime::proc::stack_used_by(|| run(session)).1).min().unwrap_or(0);
        over |= used > budget;
        report.push_str(&format!("{used:>8} B (budget {budget}) {what}\n"));
    };
    // (statement, budget in bytes)
    let cases: [(&str, usize); 6] = [
        ("select c1 from t where id = 3", stack_budgets()[0]),
        ("select c1 from t where c2 = 3", stack_budgets()[1]),
        ("select count(*) from t where c2 between 1 and 4", stack_budgets()[2]),
        ("update t set c1 = c1 + 1 where id = 4", stack_budgets()[3]),
        ("update t set c2 = c2 + 1 where id = 5", stack_budgets()[4]),
        ("insert into t values (100, 1, 1, 1, 1, 1) on duplicate key update c1 = c1 + 1", stack_budgets()[5]),
    ];
    for (sql, budget) in cases {
        check(&mut session, sql, budget, &mut |session| drop(session.run(sql).unwrap()));
    }
    // sysbench's write transaction: pessimistic locks, then two-phase commit.
    check(&mut session, "begin; update (index); update; delete; insert; commit", stack_budgets()[6], &mut |session| {
        for sql in [
            "begin",
            "update t set c2 = c2 + 1 where id = 6",
            "update t set c3 = c3 + 1 where id = 7",
            "delete from t where id = 8",
            "insert into t values (8, 8, 1, 8, 8, 8)",
            "commit",
        ] {
            session.run(sql).unwrap();
        }
    });
    // The binary protocol's cached executions.
    for (sql, budget) in [
        ("select c1 from t where id = ?", stack_budgets()[7]),
        ("update t set c1 = c1 + 1 where id = ?", stack_budgets()[8]),
    ] {
        let prepared = session.prepare_stmt(sql).unwrap();
        let values = [tidb_param::PreparedValue::SignedLongLong(3)];
        check(&mut session, &format!("prepared: {sql}"), budget, &mut |session| {
            session.execute_prepared_stmt(&prepared, &values).unwrap();
        });
    }
    eprintln!("{report}");
    assert!(!over, "a statement exceeds its stack budget:\n{report}");
}

/// The locks each statement shape takes on the session's thread
/// (`tidb_goruntime::lock_count`): mutex, read, write and try locks.
///
/// Go reaches the state its goroutine owns with no lock. Here interior
/// mutability behind `&self` is a lock, and one that nobody else wants
/// still costs two atomic writes; where the lock is shared by every session
/// (schema objects, registries, caches) the writes also move its cache line
/// between the cores. On the testbed the lock primitives took 4.8% of a
/// write transaction's CPU, spread over hundreds of sites none of which a
/// profile shows. A budget here fails when a change adds locks to a
/// statement; `lock_sites_of_a_statement` lists a statement's by source line.
#[test]
fn statements_stay_within_their_lock_budgets() {
    tidb_logutil::set_level("info").unwrap();
    let budgets = if tidb_config_kerneltype::is_next_gen() { NEXTGEN_LOCK_BUDGETS } else { LOCK_BUDGETS };
    let mut session = Session::new();
    session
        .run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))")
        .unwrap();
    for id in 1..=20 {
        session
            .run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7))
            .unwrap();
    }
    let mut report = String::new();
    let mut over = false;
    let mut check = |session: &mut Session, what: &str, budget: u64, run: &mut dyn FnMut(&mut Session)| {
        for _ in 0..3 {
            run(session);
        }
        const RUNS: u64 = 20;
        let before = tidb_goruntime::lock_count::thread_locks();
        for _ in 0..RUNS {
            run(session);
        }
        let used = (tidb_goruntime::lock_count::thread_locks() - before) / RUNS;
        over |= used > budget;
        report.push_str(&format!("{used:>8} locks (budget {budget}) {what}\n"));
    };
    let cases: [(&str, u64); 6] = [
        ("select c1 from t where id = 3", budgets[0]),
        ("select c1 from t where c2 = 3", budgets[1]),
        ("select count(*) from t where c2 between 1 and 4", budgets[2]),
        ("update t set c1 = c1 + 1 where id = 4", budgets[3]),
        ("update t set c2 = c2 + 1 where id = 5", budgets[4]),
        ("insert into t values (100, 1, 1, 1, 1, 1) on duplicate key update c1 = c1 + 1", budgets[5]),
    ];
    for (sql, budget) in cases {
        check(&mut session, sql, budget, &mut |session| drop(session.run(sql).unwrap()));
    }
    check(&mut session, "begin; update (index); update; delete; insert; commit", budgets[6], &mut |session| {
        for sql in [
            "begin",
            "update t set c2 = c2 + 1 where id = 6",
            "update t set c3 = c3 + 1 where id = 7",
            "delete from t where id = 8",
            "insert into t values (8, 8, 1, 8, 8, 8)",
            "commit",
        ] {
            session.run(sql).unwrap();
        }
    });
    for (sql, budget) in [
        ("select c1 from t where id = ?", budgets[7]),
        ("update t set c1 = c1 + 1 where id = ?", budgets[8]),
    ] {
        let prepared = session.prepare_stmt(sql).unwrap();
        let values = [tidb_param::PreparedValue::SignedLongLong(3)];
        check(&mut session, &format!("prepared: {sql}"), budget, &mut |session| {
            session.execute_prepared_stmt(&prepared, &values).unwrap();
        });
    }
    // A cached EXECUTE inside a transaction records its tables' metadata
    // locks once, as Go's `GetPlanFromPlanCache` does, not again in the
    // compile funnel (the budget is tight: a second recording is 5 locks).
    let prepared = session.prepare_stmt("update t set c1 = c1 + 1 where id = ?").unwrap();
    let values = [tidb_param::PreparedValue::SignedLongLong(3)];
    check(&mut session, "begin; prepared: update t set c1 = c1 + 1 where id = ?; commit", budgets[9], &mut |session| {
        session.run("begin").unwrap();
        session.execute_prepared_stmt(&prepared, &values).unwrap();
        session.run("commit").unwrap();
    });
    eprintln!("{report}");
    assert!(!over, "a statement exceeds its lock budget:\n{report}");
}

/// client-go reads a key on the statement's goroutine with no request plan
/// or future around it (Part F of the go-shaped hot path plan): a prepared
/// point select on a connection's goroutine allocates no more than the same
/// statement on a plain thread, which runs the same synchronous Get.
#[test]
fn a_point_select_on_a_goroutine_reads_through_the_synchronous_get() {
    tidb_logutil::set_level("info").unwrap();
    fn allocations_per_point_select() -> u64 {
        let mut session = Session::new();
        session.run("create table t (id int primary key, c1 int)").unwrap();
        session.run("insert into t values (1, 1), (2, 2), (3, 3)").unwrap();
        let prepared = session.prepare_stmt("select c1 from t where id = ?").unwrap();
        let values = [tidb_param::PreparedValue::SignedLongLong(3)];
        for _ in 0..3 {
            session.execute_prepared_stmt(&prepared, &values).unwrap();
        }
        measure(20, || drop(session.execute_prepared_stmt(&prepared, &values).unwrap())).0
    }
    let on_thread = allocations_per_point_select();
    let on_goroutine = tidb_goruntime::go::spawn(allocations_per_point_select).join().unwrap();
    assert!(
        on_goroutine <= on_thread,
        "a goroutine's point select allocates {on_goroutine} times, a thread's {on_thread}"
    );
}

/// client-go's `LockKeys` runs on the statement's goroutine (Part F of the
/// go-shaped hot path plan): a pessimistic transaction's UPDATE a
/// connection's goroutine runs takes its row lock through the synchronous
/// lock chain, allocating no more than the same statement on a plain
/// thread, which runs the same synchronous chain.
#[test]
fn a_pessimistic_update_on_a_goroutine_locks_through_the_synchronous_chain() {
    tidb_logutil::set_level("info").unwrap();
    fn allocations_per_locking_update() -> u64 {
        let mut session = Session::new();
        session.run("create table t (id int primary key, c1 int)").unwrap();
        for id in 1..=30 {
            session.run(&format!("insert into t values ({id}, {id})")).unwrap();
        }
        session.run("begin pessimistic").unwrap();
        let prepared = session.prepare_stmt("update t set c1 = c1 + 1 where id = ?").unwrap();
        // Each execution locks a row the transaction has not locked yet, so
        // each sends its lock request.
        let mut id = 0;
        let mut update = |session: &mut Session| {
            id += 1;
            let values = [tidb_param::PreparedValue::SignedLongLong(id)];
            drop(session.execute_prepared_stmt(&prepared, &values).unwrap());
        };
        for _ in 0..3 {
            update(&mut session);
        }
        let (count, _) = measure(20, || update(&mut session));
        session.run("rollback").unwrap();
        count
    }
    let on_thread = allocations_per_locking_update();
    let on_goroutine = tidb_goruntime::go::spawn(allocations_per_locking_update).join().unwrap();
    assert!(
        on_goroutine <= on_thread,
        "a goroutine's locking update allocates {on_goroutine} times, a thread's {on_thread}"
    );
}

/// Locks per statement shape, in the order
/// `statements_stay_within_their_lock_budgets` runs them. They only move
/// down: lower one when a change lowers its statement's count.
///
/// Measured 2026-12-23 (116, 358, 396, 253, 267, 282, 880, 116, 254 and
/// 316 locks), with 2% of room.
const LOCK_BUDGETS: [u64; 10] = [119, 366, 404, 259, 273, 288, 898, 119, 260, 323];

/// [`LOCK_BUDGETS`] on the NextGen kernel (measured 2026-12-23: 120, 374,
/// 408, 293, 307, 321, 914, 120, 286 and 322 locks).
const NEXTGEN_LOCK_BUDGETS: [u64; 10] = [123, 382, 417, 299, 314, 328, 933, 123, 292, 329];

/// The locks of a statement by the source line that takes them (not run by
/// default):
///
///     TRACE_SQL='update t set c1 = c1 + 1 where id = 4' cargo nextest run -p tidb-session --lib \
///         --cargo-profile gate --run-ignored only -E 'test(lock_sites_of_a_statement)' --no-capture
///
/// `TRACE_SQL` is the measured unit, statements separated by `;`;
/// `TRACE_PREPARED=1` prepares it and executes it over the binary protocol
/// with `TRACE_PARAMS` (comma-separated integers, default 3).
/// `TRACE_SITE` (`a|b`) also prints the call chains that took the locks at
/// the source lines containing it.
#[test]
#[ignore = "diagnostic: lists a statement's locks by source line"]
fn lock_sites_of_a_statement() {
    tidb_logutil::set_level("info").unwrap();
    let mut session = Session::new();
    session.run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))").unwrap();
    for id in 1..=20 {
        session.run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7)).unwrap();
    }
    let sql = std::env::var("TRACE_SQL").unwrap_or_else(|_| "select c1 from t where id = 3".to_owned());
    let values: Vec<tidb_param::PreparedValue> = std::env::var("TRACE_PARAMS")
        .unwrap_or_else(|_| "3".to_owned())
        .split(',')
        .map(|param| tidb_param::PreparedValue::SignedLongLong(param.trim().parse().unwrap()))
        .collect();
    // With `TRACE_PREPARED`, each statement but `BEGIN`/`COMMIT`/`ROLLBACK`
    // (text, as sysbench sends them) is prepared and binds as many values
    // as it has markers.
    let prepare = std::env::var_os("TRACE_PREPARED").is_some();
    let statements: Vec<_> = sql
        .split(';')
        .map(str::trim)
        .filter(|stmt| !stmt.is_empty())
        .map(|stmt| {
            let control = ["begin", "commit", "rollback"].contains(&stmt.to_ascii_lowercase().as_str());
            let prepared = (prepare && !control).then(|| session.prepare_stmt(stmt).unwrap());
            (stmt.to_owned(), prepared, stmt.matches('?').count())
        })
        .collect();
    let run = |session: &mut Session| {
        for (stmt, prepared, bound) in &statements {
            match prepared {
                Some(prepared) => drop(session.execute_prepared_stmt(prepared, &values[..*bound]).unwrap()),
                None => drop(session.run(stmt).unwrap()),
            }
        }
    };
    for _ in 0..3 {
        run(&mut session);
    }
    const RUNS: u64 = 10;
    let filter = std::env::var("TRACE_SITE").unwrap_or_default();
    let filter: Vec<&str> = filter.split('|').filter(|part| !part.is_empty()).collect();
    let ((), sites, chains) = tidb_goruntime::lock_count::sites_with_chains(&filter, || {
        for _ in 0..RUNS {
            run(&mut session);
        }
    });
    let total: u64 = sites.iter().map(|(_, count)| count).sum();
    eprintln!("{} locks per run at {} sites: {sql}", total / RUNS, sites.len());
    for (site, count) in sites {
        eprintln!("{:>8.1}  {site}", count as f64 / RUNS as f64);
    }
    for (chain, count) in chains {
        eprintln!("CHAIN {:.1}x {chain}", count as f64 / RUNS as f64);
    }
}

/// The frames of a statement's deepest call chain (not run by default):
///
///     rust/scripts/stack-chain.sh 'update t set c1 = c1 + 1 where id = 4'
///
/// `TRACE_SQL` is the measured unit, statements separated by `;`;
/// `TRACE_SETUP` runs first. The test prints the stack the unit used and
/// then, with `STACK_CHAIN_OVERFLOW` set, runs it once more on a stack
/// `STACK_CHAIN_MARGIN` bytes (default 2048) too small: the overflow is at
/// the deepest point, and the script's debugger prints each frame there with
/// its size.
#[test]
#[ignore = "diagnostic: lists a statement's deepest call chain"]
fn stack_chain_of_a_statement() {
    tidb_goruntime::go::spawn(stack_chain_of_a_statement_on_a_goroutine).join().unwrap();
}

fn stack_chain_of_a_statement_on_a_goroutine() {
    tidb_logutil::set_level("info").unwrap();
    let mut session = Session::new();
    session.run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))").unwrap();
    for id in 1..=20 {
        session.run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7)).unwrap();
    }
    for setup in std::env::var("TRACE_SETUP").unwrap_or_default().split(';').filter(|stmt| !stmt.trim().is_empty()) {
        session.run(setup).unwrap();
    }
    let sql = std::env::var("TRACE_SQL").unwrap_or_else(|_| "select c1 from t where id = 3".to_owned());
    let run = |session: &mut Session| {
        for statement in sql.split(';').filter(|stmt| !stmt.trim().is_empty()) {
            session.run(statement).unwrap();
        }
    };
    for _ in 0..3 {
        run(&mut session);
    }
    let used = (0..5).map(|_| tidb_goruntime::proc::stack_used_by(|| run(&mut session)).1).max().unwrap_or(0);
    eprintln!("{used} bytes of stack: {sql}");
    if std::env::var_os("STACK_CHAIN_OVERFLOW").is_some() {
        let margin = std::env::var("STACK_CHAIN_MARGIN").ok().and_then(|margin| margin.parse().ok()).unwrap_or(2048);
        tidb_goruntime::proc::on_new_stack(used.saturating_sub(margin), || run(&mut session));
        panic!("the statement fit in {} bytes: raise STACK_CHAIN_MARGIN", used.saturating_sub(margin));
    }
}

/// Bytes of stack per statement shape, in the order
/// `statements_stay_within_their_stack_budgets` runs them. They only move
/// down: lower one when a change lowers its statement's use.
///
/// Measured 2026-12-23 on a goroutine, as connections run, on aarch64 macOS
/// under the gate profile (44.5, 92.7, 138.2, 58.8, 58.8, 63.5, 65.9, 43.7
/// and 56.8 KB), with ~3% of room. Frame layout is the compiler's for one
/// target, so other targets only print.
fn stack_budgets() -> [usize; 9] {
    if tidb_config_kerneltype::is_next_gen() { NEXTGEN_STACK_BUDGETS } else { STACK_BUDGETS }
}

const STACK_BUDGETS: [usize; 9] = if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
    [45_800, 95_500, 142_400, 60_600, 60_600, 65_400, 67_900, 45_000, 58_500]
} else {
    [usize::MAX; 9]
};

/// [`STACK_BUDGETS`] on the NextGen kernel, whose autocommit DML is
/// pessimistic (each update takes its row lock): measured 2026-12-23 (42.5,
/// 94.7, 140.3, 62.0, 62.0, 63.6, 62.1, 41.6 and 59.4 KB), ~3% of room.
const NEXTGEN_STACK_BUDGETS: [usize; 9] = if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
    [43_800, 97_600, 144_500, 63_900, 63_900, 65_500, 64_000, 42_800, 61_100]
} else {
    [usize::MAX; 9]
};

#[test]
fn statements_stay_within_their_allocation_budgets() {
    // Production's level: at Debug, Go (and this port) write every
    // statement's slow-log entry, which a server at Info never formats.
    tidb_logutil::set_level("info").unwrap();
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

    // (statement, budgets: allocations and bytes per statement on the
    // session thread, on the classic kernel and on NextGen). NextGen keys
    // carry the keyspace prefix, and its autocommit DML is pessimistic, so
    // its prepared update locks the row first.
    let next_gen = tidb_config_kerneltype::is_next_gen();
    let budget = |classic: (u64, u64), nextgen: (u64, u64)| if next_gen { nextgen } else { classic };
    let cases: [(&str, (u64, u64)); 5] = [
        ("select c1 from t where id = 3", budget((219, 26_800), (224, 26_800))),
        ("select * from t where id = 3", budget((272, 42_800), (277, 42_800))),
        ("select c1 from t where c2 = 3", budget((974, 218_300), (995, 218_800))),
        ("select count(*) from t where c2 between 1 and 4", budget((1579, 357_500), (1621, 359_300))),
        ("select * from w where id = 1", budget((745, 187_200), (750, 187_200))),
    ];
    let mut report = String::new();
    let mut over = false;
    let mut check = |count: u64, bytes: u64, budget: u64, byte_budget: u64, what: &str| {
        over |= count > budget || bytes > byte_budget;
        report.push_str(&format!("{count:>6} (budget {budget}) {bytes:>8} B (budget {byte_budget}) {what}\n"));
    };
    for (index, (sql, (budget, byte_budget))) in cases.into_iter().enumerate() {
        let (count, bytes) = allocations_per_statement(&mut session, &format!("case{index}"), sql);
        check(count, bytes, budget, byte_budget, sql);
    }
    // The binary protocol's cached executions (sysbench's shapes).
    let prepared_cases: [(&str, &[tidb_param::PreparedValue], (u64, u64)); 3] = [
        (
            "select c1 from t where id = ?",
            &[tidb_param::PreparedValue::SignedLongLong(3)],
            budget((102, 10_100), (107, 10_200)),
        ),
        (
            "update t set c1 = c1 + 1 where id = ?",
            &[tidb_param::PreparedValue::SignedLongLong(4)],
            budget((366, 53_800), (483, 65_000)),
        ),
        (
            // A re-executed range read rebuilds its cached plan in place (Go
            // `RebuildPlan4CachedPlan`): nothing the finished execution
            // kept may share the tree, or the rebuild copies it.
            "select c1 from t where id between ? and ?",
            &[tidb_param::PreparedValue::SignedLongLong(3), tidb_param::PreparedValue::SignedLongLong(12)],
            budget((572, 129_800), (594, 131_000)),
        ),
    ];
    for (sql, values, (budget, byte_budget)) in prepared_cases {
        let prepared = session.prepare_stmt(sql).unwrap();
        let run = |session: &mut Session| {
            session.execute_prepared_stmt(&prepared, values).unwrap();
        };
        for _ in 0..3 {
            run(&mut session);
        }
        let (count, bytes) = measure(20, || run(&mut session));
        check(count, bytes, budget, byte_budget, &format!("prepared: {sql}"));
    }
    // A cached INSERT reuses its plan's value expressions (Go `Insert.Lists`,
    // parameters as marker constants): a hit builds none of them again.
    let sql = "insert into t values (?, ?, ?, ?, ?, ?)";
    let prepared = session.prepare_stmt(sql).unwrap();
    let mut id = 1000;
    let mut insert = |session: &mut Session| {
        id += 1;
        let value = tidb_param::PreparedValue::SignedLongLong;
        session
            .execute_prepared_stmt(&prepared, &[value(id), value(id), value(1), value(id), value(id), value(id)])
            .unwrap();
    };
    for _ in 0..3 {
        insert(&mut session);
    }
    let (count, bytes) = measure(20, || insert(&mut session));
    let (budget, byte_budget) = budget((358, 50_600), (487, 62_300));
    check(count, bytes, budget, byte_budget, &format!("prepared: {sql}"));
    eprintln!("{report}");
    assert!(!over, "a statement exceeds its allocation budget:\n{report}");
}


/// The allocation sites of one statement, for finding what to remove (not a
/// check; run by hand):
///
///     TRACE_SQL='select c1 from t where id = 3' [TRACE_SITE=<name part>] \
///       cargo nextest run -p tidb-session --lib --run-ignored only \
///       -E 'test(allocation_sites_of_a_statement)' --no-capture
///
/// Each allocation on the session thread is attributed to the first TiDB or
/// client frame outside the allocation helpers; `TRACE_SITE` also prints the
/// call chains of the sites whose name contains it (`a|b` for several). Capturing a backtrace
/// per allocation slows each statement past the 300 ms slow threshold, so
/// slow-log formatting shows up here although a production statement never
/// formats it.
#[test]
#[ignore]
fn allocation_sites_of_a_statement() {
    tidb_logutil::set_level("info").unwrap();
    let mut session = Session::new();
    session.run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))").unwrap();
    for id in 1..=20 {
        session.run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7)).unwrap();
    }
    let sql = std::env::var("TRACE_SQL").unwrap_or_else(|_| "select c1 from t where id = 3".to_owned());
    // `TRACE_SETUP='stmt;stmt'`: statements run first, such as the TiKV
    // store's bootstrap settings (`set tidb_enable_1pc = 1`), which a
    // unistore session does not have.
    for setup in std::env::var("TRACE_SETUP").unwrap_or_default().split(';').filter(|stmt| !stmt.trim().is_empty()) {
        session.run(setup).unwrap();
    }
    // `TRACE_PREPARED=1`: the binary protocol's cached execution of `sql`,
    // its `?`s bound to `TRACE_PARAMS` (comma-separated integers, default 3).
    // `sql` may hold several statements (`begin; update ...; commit`): a run
    // is all of them, one transaction, its DML prepared and `BEGIN`/`COMMIT`
    // sent as text, as sysbench sends them.
    let params: Vec<tidb_param::PreparedValue> = std::env::var("TRACE_PARAMS")
        .unwrap_or_else(|_| "3".to_owned())
        .split(',')
        .map(|param| tidb_param::PreparedValue::SignedLongLong(param.trim().parse().unwrap()))
        .collect();
    let prepare = std::env::var("TRACE_PREPARED").is_ok();
    let statements: Vec<_> = sql
        .split(';')
        .map(str::trim)
        .filter(|stmt| !stmt.is_empty())
        .map(|stmt| {
            let control = ["begin", "commit", "rollback"].contains(&stmt.to_ascii_lowercase().as_str());
            let prepared = (prepare && !control).then(|| session.prepare_stmt(stmt).unwrap());
            let bound = stmt.matches('?').count();
            (stmt.to_owned(), prepared, bound)
        })
        .collect();
    let run = |session: &mut Session| {
        for (stmt, prepared, bound) in &statements {
            match prepared {
                Some(prepared) => drop(session.execute_prepared_stmt(prepared, &params[..*bound]).unwrap()),
                None => drop(session.run(stmt).unwrap()),
            }
        }
    };
    const RUNS: usize = 10;
    for _ in 0..5 {
        run(&mut session);
    }
    let traces = tidb_jemalloc::trace_sites(|| {
        for _ in 0..RUNS {
            run(&mut session);
        }
    });
    let helper = |frame: &str| {
        ["alloc::", "core::", "std::", "tidb_jemalloc", "__rust", "hashbrown", "smallvec", "smol_str", "bytes::", "backtrace", "as core::", "as alloc::"]
            .iter()
            .any(|part| frame.contains(part))
    };
    let first_party = |frame: &str| frame.contains("tidb_") || frame.contains("tikv_client");
    let mut by_site: std::collections::HashMap<String, std::collections::BTreeMap<usize, usize>> =
        std::collections::HashMap::new();
    for (bytes, trace) in &traces {
        let text = trace.to_string();
        let frames: Vec<&str> = text
            .lines()
            .filter(|line| line.trim_start().starts_with(|c: char| c.is_ascii_digit()))
            .map(|line| line.split_once(": ").map_or(line, |(_, name)| name).trim())
            .collect();
        let site = frames.iter().find(|frame| first_party(frame) && !helper(frame)).copied().unwrap_or("?");
        let site = site.rsplit_once("::h").filter(|(_, hash)| hash.len() == 16).map_or(site, |(name, _)| name);
        if std::env::var("TRACE_SITE").is_ok_and(|want| want.split('|').any(|want| site.contains(want))) {
            // The frames from the allocator up to the site: what is allocated.
            let at = frames.iter().position(|frame| frame.contains(site)).unwrap_or(0);
            let chain: Vec<&str> = frames[at..].iter().filter(|frame| first_party(frame)).take(12).copied().collect();
            // The library frames just below the site: what it allocates
            // (`String::clone`, `Arc::new`, `Vec::push`...).
            let below: Vec<&str> = frames[..at]
                .iter()
                .rev()
                .filter(|frame| !frame.contains("tidb_jemalloc") && !frame.contains("backtrace") && !frame.contains("__rust"))
                .take(3)
                .copied()
                .collect();
            eprintln!("CHAIN {}\n    allocates {bytes} bytes via {}", chain.join("\n    <- "), below.join(" <- "));
        }
        *by_site.entry(site.to_owned()).or_default().entry(*bytes).or_default() += 1;
    }
    let mut sites: Vec<_> = by_site.into_iter().collect();
    let total = |sizes: &std::collections::BTreeMap<usize, usize>| sizes.values().sum::<usize>();
    sites.sort_by(|a, b| total(&b.1).cmp(&total(&a.1)).then_with(|| a.0.cmp(&b.0)));
    eprintln!("{:.1} allocations per statement: {sql}", traces.len() as f64 / RUNS as f64);
    // Each site with what it allocates: `count x bytes` of each size.
    for (site, sizes) in sites {
        let per_run = |count: usize| count as f64 / RUNS as f64;
        let each: Vec<_> = sizes.iter().map(|(bytes, count)| format!("{}x{bytes}", per_run(*count))).collect();
        eprintln!("{:6.1} {site}  [{}]", per_run(total(&sizes)), each.join(" "));
    }
}

/// A CPU profile target for the session's statement path: one prepared
/// statement (`TRACE_SQL`, one `?` bound to 3; a prepared update by
/// default) run in a loop for `LOOP_SECS` seconds (default 20), printing
/// statements per second. Sample the test process meanwhile, e.g.
/// `sample <pid> 10 -file out.txt`, for per-function time.
///
///     LOOP_SECS=30 cargo nextest run -p tidb-session --lib --run-ignored only \
///       -E 'test(statement_cpu_loop)' --no-capture
#[test]
#[ignore]
fn statement_cpu_loop() {
    tidb_logutil::set_level("info").unwrap();
    let sql = std::env::var("TRACE_SQL").unwrap_or_else(|_| "update t set c1 = c1 + 1 where id = ?".to_owned());
    let secs: u64 = std::env::var("LOOP_SECS").ok().and_then(|value| value.parse().ok()).unwrap_or(20);
    let mut session = Session::new();
    if let Ok(setup) = std::env::var("TRACE_SETUP") {
        for stmt in setup.split(';').filter(|stmt| !stmt.trim().is_empty()) {
            session.run(stmt).unwrap();
        }
    }
    session
        .run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))")
        .unwrap();
    for id in 1..=20 {
        session
            .run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7))
            .unwrap();
    }
    let prepared = session.prepare_stmt(&sql).unwrap();
    let values = [tidb_param::PreparedValue::SignedLongLong(3)];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    let started = std::time::Instant::now();
    let mut count = 0u64;
    while std::time::Instant::now() < deadline {
        for _ in 0..100 {
            session.execute_prepared_stmt(&prepared, &values).unwrap();
        }
        count += 100;
    }
    let elapsed = started.elapsed();
    eprintln!(
        "{count} statements in {elapsed:?}: {:.1} us per statement: {sql}",
        elapsed.as_secs_f64() * 1e6 / count as f64
    );
}

/// Goroutines that park inside a KV read share their workers with other
/// goroutines: a read holds no thread-local runtime guard across the park
/// (tokio panics when guards from interleaved goroutines drop out of
/// order, which once killed the DDL job submitter's goroutine).
#[test]
fn goroutines_parking_in_reads_hold_no_runtime_guard() {
    tidb_logutil::set_level("info").unwrap();
    let readers = (0..32)
        .map(|_| {
            tidb_goruntime::go::spawn(|| {
                let mut session = Session::new();
                session.run("create table t (id int primary key, c1 int)").unwrap();
                session.run("insert into t values (1, 1), (2, 2), (3, 3)").unwrap();
                let prepared = session.prepare_stmt("select c1 from t where id = ?").unwrap();
                for id in 0..20 {
                    let values = [tidb_param::PreparedValue::SignedLongLong(id % 3 + 1)];
                    drop(session.execute_prepared_stmt(&prepared, &values).unwrap());
                }
            })
        })
        .collect::<Vec<_>>();
    for reader in readers {
        reader.join().unwrap();
    }
}

/// Time, instructions and allocations per statement of the sysbench OLTP statement shapes, prepared,
/// on a goroutine over the in-process store: the local yardstick for generic
/// per-statement work (`STMT_LOOPS` iterations, default 20000; run it with
/// the `bench` profile, which optimizes as a release build does).
#[test]
#[ignore = "benchmark: prints microseconds per statement shape"]
fn sysbench_statement_shapes_cost() {
    tidb_goruntime::go::spawn(sysbench_statement_shapes_cost_on_a_goroutine).join().unwrap();
}

fn sysbench_statement_shapes_cost_on_a_goroutine() {
    use tidb_param::PreparedValue::{SignedLongLong as Int, String as Str};
    tidb_logutil::set_level("info").unwrap();
    let mut session = Session::new();
    // A connection has a user; without one the statement summary skips it.
    session.set_user("root@%".to_owned(), "root@%".to_owned());
    session
        .run("create table sbtest1 (id int not null auto_increment, k int not null default 0, c char(120) not null default '', pad char(60) not null default '', primary key (id), key k_1 (k))")
        .unwrap();
    const ROWS: i64 = 1000;
    for first in (1..=ROWS).step_by(100) {
        let values: Vec<String> =
            (first..first + 100).map(|id| format!("({id}, {}, '{:0>119}', '{:0>59}')", id * 7 % ROWS, id, id)).collect();
        session.run(&format!("insert into sbtest1 values {}", values.join(","))).unwrap();
    }
    // Several regions, as a loaded store has: a lookup's reads go to several
    // coprocessor workers.
    session.run("create table sbtest2 like sbtest1").unwrap();
    session.run("insert into sbtest2 select * from sbtest1").unwrap();
    session.run("split table sbtest2 by (250), (500), (750)").unwrap();
    let loops: usize = std::env::var("STMT_LOOPS").ok().and_then(|loops| loops.parse().ok()).unwrap_or(20_000);
    let random_points = format!("select id, k, c, pad from sbtest2 where k in ({})", ["?"; 10].join(", "));
    let random_ranges = format!("select count(k) from sbtest2 where {}", ["k between ? and ?"; 10].join(" or "));
    let shapes: [(&str, &str); 11] = [
        ("point", "select c from sbtest1 where id = ?"),
        ("simple_range", "select c from sbtest1 where id between ? and ?"),
        ("sum_range", "select sum(k) from sbtest1 where id between ? and ?"),
        ("order_range", "select c from sbtest1 where id between ? and ? order by c"),
        ("distinct_range", "select distinct c from sbtest1 where id between ? and ? order by c"),
        ("update_index", "update sbtest1 set k = k + 1 where id = ?"),
        ("update_non_index", "update sbtest1 set c = ? where id = ?"),
        ("delete", "delete from sbtest1 where id = ?"),
        ("insert", "insert into sbtest1 (id, k, c, pad) values (?, ?, ?, ?)"),
        ("random_points", &random_points),
        ("random_ranges", &random_ranges),
    ];
    let prepared: Vec<_> = shapes.iter().map(|(_, sql)| session.prepare_stmt(sql).unwrap()).collect();
    let pad = || Str(vec![b'7'; 59]);
    let c = || Str(vec![b'3'; 119]);
    let params = |shape: usize, i: usize| -> Vec<tidb_param::PreparedValue> {
        let id = (i as i64 * 37) % (ROWS - 100) + 1;
        match shape {
            0 | 5 => vec![Int(id)],
            1..=4 => vec![Int(id), Int(id + 99)],
            6 => vec![c(), Int(id)],
            // The delete and the insert move one row out and back, as
            // sysbench's write transaction does.
            7 => vec![Int(ROWS)],
            8 => vec![Int(ROWS), Int(id), c(), pad()],
            9 => (0..10).map(|point| Int((id + point * 91) % ROWS)).collect(),
            // sysbench's `--delta` of 5.
            _ => (0..10).map(|range| (id + range * 91) % ROWS).flat_map(|k| [Int(k), Int(k + 5)]).collect(),
        }
    };
    let only = std::env::var("STMT_ONLY").ok();
    let mut report = String::new();
    for (shape, (name, _)) in shapes.iter().enumerate() {
        let run = |session: &mut Session, i: usize| {
            if shape == 7 {
                drop(session.execute_prepared_stmt(&prepared[7], &params(7, i)).unwrap());
                drop(session.execute_prepared_stmt(&prepared[8], &params(8, i)).unwrap());
            } else {
                drop(session.execute_prepared_stmt(&prepared[shape], &params(shape, i)).unwrap());
            }
        };
        if shape == 8 {
            continue; // timed with the delete it pairs with
        }
        // `STMT_ONLY=name,name`: only these shapes (`write` for the write
        // transaction), as for a profile of one.
        if only.as_ref().is_some_and(|only| !only.split(',').any(|only| only == *name)) {
            continue;
        }
        let loops = if matches!(shape, 1..=4 | 9..) { loops / 10 } else { loops };
        for i in 0..loops / 10 {
            run(&mut session, i);
        }
        let cost = statement_cost(loops, |i| run(&mut session, i));
        let name = if shape == 7 { "delete+insert" } else { name };
        report.push_str(&format!("{cost}  {name}\n"));
    }
    // sysbench's write transaction: BEGIN, two updates, delete + insert, COMMIT.
    if only.as_ref().is_some_and(|only| !only.split(',').any(|only| only == "write")) {
        eprint!("{report}");
        return;
    }
    let cost = statement_cost(loops / 4, |i| {
        session.run("begin").unwrap();
        drop(session.execute_prepared_stmt(&prepared[5], &params(5, i)).unwrap());
        drop(session.execute_prepared_stmt(&prepared[6], &params(6, i)).unwrap());
        drop(session.execute_prepared_stmt(&prepared[7], &params(7, i)).unwrap());
        drop(session.execute_prepared_stmt(&prepared[8], &params(8, i)).unwrap());
        session.run("commit").unwrap();
    });
    report.push_str(&format!("{cost}  write transaction\n"));
    eprint!("{report}");
}

/// Runs `run` `loops` times: its mean time, instructions (the whole
/// process's, see [`tidb_jemalloc::process_instructions`]) and allocations.
fn statement_cost(loops: usize, mut run: impl FnMut(usize)) -> String {
    let (instructions, allocations) = (tidb_jemalloc::process_instructions(), tidb_jemalloc::thread_allocations());
    let started = std::time::Instant::now();
    (0..loops).for_each(&mut run);
    let us = started.elapsed().as_secs_f64() * 1e6 / loops as f64;
    let each = |after: u64, before: u64| (after - before) as f64 / loops as f64;
    format!(
        "{us:>9.2} us {:>9.0} instructions {:>6.1} allocations",
        each(tidb_jemalloc::process_instructions(), instructions),
        each(tidb_jemalloc::thread_allocations(), allocations)
    )
}

/// The locks two sessions' statements share (not run by default): the
/// sessions run `TRACE_SQL` (as [`lock_sites_of_a_statement`] does, with
/// `TRACE_PREPARED` and `TRACE_PARAMS`) on one domain, and the lock
/// addresses both took are listed by the source line that took them. A
/// shared lock's count is a line every core writes, the costly kind on a
/// busy server. Both sessions run on this thread, so a lock sharded by thread
/// (`ShardedRwLock`) shows here although threads do not share its shards.
///
///     TRACE_SQL='select c1 from t where id = ?' TRACE_PREPARED=1 cargo nextest run -p tidb-session --lib \
///         --cargo-profile gate --run-ignored only -E 'test(shared_lock_sites_of_a_statement)' --no-capture
#[test]
#[ignore = "diagnostic: lists the locks two sessions' statements share"]
fn shared_lock_sites_of_a_statement() {
    tidb_logutil::set_level("info").unwrap();
    let mut first = Session::new();
    first.run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))").unwrap();
    for id in 1..=20 {
        first.run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7)).unwrap();
    }
    let domain = crate::domain::mock_store::domain_of(&first).expect("a mock store session");
    let mut second = domain.new_session().expect("a second session");
    second.run("use test").unwrap();
    let sql = std::env::var("TRACE_SQL").unwrap_or_else(|_| "select c1 from t where id = 3".to_owned());
    let values: Vec<tidb_param::PreparedValue> = std::env::var("TRACE_PARAMS")
        .unwrap_or_else(|_| "3".to_owned())
        .split(',')
        .map(|param| tidb_param::PreparedValue::SignedLongLong(param.trim().parse().unwrap()))
        .collect();
    let prepare = std::env::var_os("TRACE_PREPARED").is_some();
    let statements = |session: &mut Session| -> Vec<(String, Option<_>, usize)> {
        sql.split(';')
            .map(str::trim)
            .filter(|stmt| !stmt.is_empty())
            .map(|stmt| {
                let control = ["begin", "commit", "rollback"].contains(&stmt.to_ascii_lowercase().as_str());
                let prepared = (prepare && !control).then(|| session.prepare_stmt(stmt).unwrap());
                (stmt.to_owned(), prepared, stmt.matches('?').count())
            })
            .collect()
    };
    let run = |session: &mut Session, statements: &[(String, Option<_>, usize)]| {
        for (stmt, prepared, bound) in statements {
            match prepared {
                Some(prepared) => drop(session.execute_prepared_stmt(prepared, &values[..*bound]).unwrap()),
                None => drop(session.run(stmt).unwrap()),
            }
        }
    };
    let first_statements = statements(&mut first);
    let second_statements = statements(&mut second);
    for _ in 0..3 {
        run(&mut first, &first_statements);
        run(&mut second, &second_statements);
    }
    let ((), first_locks) = tidb_goruntime::lock_count::addresses(|| run(&mut first, &first_statements));
    let ((), second_locks) = tidb_goruntime::lock_count::addresses(|| run(&mut second, &second_statements));
    let mut shared: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
    for (lock, site) in &first_locks {
        if second_locks.contains_key(lock) {
            *shared.entry(site.as_str()).or_default() += 1;
        }
    }
    eprintln!(
        "{} shared of {} locks the first session took, {} the second: {sql}",
        shared.values().sum::<usize>(),
        first_locks.len(),
        second_locks.len()
    );
    for (site, count) in shared {
        eprintln!("{count:6} {site}");
    }
}
