//! Statement budgets: what one run of each sysbench statement shape costs
//! (allocations, bytes, locks, stack, requests to the store), checked against
//! the measured costs in [`SHAPES`] so a change that makes the statement path
//! dearer fails here instead of in a benchmark. The other tests in this file
//! list where a statement's costs come from.

use crate::*;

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

/// What one run of a shape costs, as measured.
struct Cost {
    allocations: u64,
    bytes: u64,
    locks: u64,
    stack: usize,
    /// Requests to the store by type, and the timestamps asked for: exact.
    requests: &'static str,
}

/// A statement shape and its cost on the classic and the NextGen kernel. A
/// step with a `?` is prepared and executed over the binary protocol with its
/// values ([`NEXT`]: a number no run used before); one without runs as text.
struct Shape {
    steps: &'static [(&'static str, &'static [i64])],
    cost: [Cost; 2],
}

const NEXT: i64 = i64::MIN;

/// Measured runs of a shape.
const RUNS: u64 = 20;

const fn cost(allocations: u64, bytes: u64, locks: u64, stack: usize, requests: &'static str) -> Cost {
    Cost { allocations, bytes, locks, stack, requests }
}

/// Room over the measured cost, in percent. Counts hardly move between runs.
/// Stack is the frame layout of one compiler and target, and its budget is for
/// a large value on a hot path's frames (a request once walked 145 KB).
const COUNT_ROOM: u64 = 3;
const BYTES_ROOM: u64 = 4;
const STACK_ROOM: usize = 10;

/// The shapes sysbench sends, and text statements whose planning they skip.
/// `statements_stay_within_their_budgets` prints the `cost` lines of today's
/// tree: paste them when a change lowers a cost. Raise one only with the
/// reason in the commit message.
const SHAPES: &[Shape] = &[
    // A point read as text: parsed and planned.
    Shape {
        steps: &[("select c1 from t where id = 3", &[])],
        cost: [
            cost(152, 17519, 115, 45408, "Get 1"),
            cost(157, 17571, 119, 45408, "Get 1"),
        ],
    },
    // A wide row.
    Shape {
        steps: &[("select * from w where id = 1", &[])],
        cost: [
            cost(657, 123783, 115, 45408, "Get 1"),
            cost(662, 123848, 119, 45408, "Get 1"),
        ],
    },
    // An index lookup.
    Shape {
        steps: &[("select c1 from t where c2 = 3", &[])],
        cost: [
            cost(573, 109555, 294, 45160, "Cop 2, TSO 1"),
            cost(592, 110097, 310, 45160, "Cop 2, TSO 1"),
        ],
    },
    // An index range count.
    Shape {
        steps: &[("select count(*) from t where c2 between 1 and 4", &[])],
        cost: [
            cost(1022, 209234, 337, 111072, "Cop 1, TSO 1"),
            cost(1062, 211004, 349, 111072, "Cop 1, TSO 1"),
        ],
    },
    // A write as text.
    Shape {
        steps: &[("insert into t values (100, 1, 1, 1, 1, 1) on duplicate key update c1 = c1 + 1", &[])],
        cost: [
            cost(499, 73553, 244, 71248, "BatchGet 1, Prewrite 1, TSO 1"),
            cost(630, 84815, 293, 71248, "BatchGet 1, PessimisticLock 1, Prewrite 1, TSO 1"),
        ],
    },
    // `oltp_point_select`.
    Shape {
        steps: &[("select c1 from t where id = ?", &[3])],
        cost: [
            cost(97, 9924, 121, 44656, "Get 1"),
            cost(102, 9989, 125, 44656, "Get 1"),
        ],
    },
    // `oltp_read_only`'s ranges. A cached range is rebuilt in place (Go
    // `RebuildPlan4CachedPlan`): nothing the finished execution kept may share
    // the tree, or the rebuild copies it.
    Shape {
        steps: &[("select c1 from t where id between ? and ?", &[3, 12])],
        cost: [
            cost(530, 119610, 177, 108304, "Cop 1, TSO 1"),
            cost(550, 120846, 187, 108304, "Cop 1, TSO 1"),
        ],
    },
    Shape {
        steps: &[("select sum(c2) from t where id between ? and ?", &[3, 12])],
        cost: [
            cost(464, 115949, 195, 110384, "Cop 1, TSO 1"),
            cost(492, 117275, 207, 110384, "Cop 1, TSO 1"),
        ],
    },
    Shape {
        steps: &[("select c1 from t where id between ? and ? order by c1", &[3, 12])],
        cost: [
            cost(554, 130065, 203, 115936, "Cop 1, TSO 1"),
            cost(583, 131460, 215, 115936, "Cop 1, TSO 1"),
        ],
    },
    Shape {
        steps: &[("select distinct c1 from t where id between ? and ? order by c1", &[3, 12])],
        cost: [
            cost(598, 138674, 271, 118288, "Cop 1, TSO 1"),
            cost(627, 140068, 285, 118288, "Cop 1, TSO 1"),
        ],
    },
    // `select_random_points`: a lookup through the index.
    Shape {
        steps: &[("select id, c1, c2, c3 from t use index(k2) where c2 in (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", &[1, 2, 3, 4, 5, 6, 0, 1, 2, 3])],
        cost: [
            cost(220, 50549, 171, 35648, "Cop 2, TSO 1"),
            cost(231, 51002, 185, 35648, "Cop 2, TSO 1"),
        ],
    },
    // `select_random_ranges`: a count over index ranges.
    Shape {
        steps: &[("select count(c2) from t where c2 between ? and ? or c2 between ? and ? or c2 between ? and ? \
             or c2 between ? and ? or c2 between ? and ?", &[0, 1, 10, 11, 20, 21, 30, 31, 40, 41])],
        cost: [
            cost(615, 139534, 232, 114032, "Cop 1, TSO 1"),
            cost(649, 141098, 246, 114032, "Cop 1, TSO 1"),
        ],
    },
    // `oltp_update_non_index`.
    Shape {
        steps: &[("update t set c1 = c1 + 1 where id = ?", &[4])],
        cost: [
            cost(245, 35580, 247, 60176, "Get 1, Prewrite 1, TSO 1"),
            cost(357, 45657, 289, 59536, "PessimisticLock 1, Prewrite 1, TSO 1"),
        ],
    },
    // `oltp_update_index`.
    Shape {
        steps: &[("update t set c2 = c2 + 1 where id = ?", &[5])],
        cost: [
            cost(305, 38958, 257, 60176, "Get 1, Prewrite 1, TSO 1"),
            cost(426, 49550, 299, 59536, "PessimisticLock 1, Prewrite 1, TSO 1"),
        ],
    },
    // `oltp_insert`. A cached INSERT reuses its plan's value expressions (Go
    // `Insert.Lists`): a hit builds none of them again.
    Shape {
        steps: &[("insert into t values (?, ?, ?, ?, ?, ?)", &[NEXT, NEXT, 1, NEXT, NEXT, NEXT])],
        cost: [
            cost(229, 30931, 221, 56928, "Prewrite 1, TSO 1"),
            cost(352, 42022, 264, 56928, "PessimisticLock 1, Prewrite 1, TSO 1"),
        ],
    },
    // `oltp_write_only`.
    Shape {
        steps: &[
            ("begin", &[]),
            ("update t set c2 = c2 + 1 where id = ?", &[6]),
            ("update t set c1 = c1 + 1 where id = ?", &[7]),
            ("delete from t where id = ?", &[8]),
            ("insert into t values (?, ?, ?, ?, ?, ?)", &[8, 8, 1, 8, 8, 8]),
            ("commit", &[]),
        ],
        cost: [
            cost(975, 100995, 927, 59536, "PessimisticLock 3, Prewrite 1, TSO 2"),
            cost(1009, 99099, 939, 59536, "PessimisticLock 3, Prewrite 1, TSO 2"),
        ],
    },
    // `oltp_read_write` with `--db-ps-mode=disable`: its ranges and writes
    // planned for every statement. Last, as they change the rows the shapes
    // above read.
    Shape {
        steps: &[("select sum(c2) from t where id between 3 and 12", &[])],
        cost: [
            cost(979, 223057, 358, 111136, "Cop 1, TSO 1"),
            cost(1007, 224382, 370, 111136, "Cop 1, TSO 1"),
        ],
    },
    Shape {
        steps: &[("select distinct c1 from t where id between 3 and 12 order by c1", &[])],
        cost: [
            cost(1053, 229855, 396, 119040, "Cop 1, TSO 1"),
            cost(1082, 231248, 410, 119040, "Cop 1, TSO 1"),
        ],
    },
    Shape {
        steps: &[("update t set c2 = c2 + 1 where id = 5", &[])],
        cost: [
            cost(444, 62443, 254, 61232, "Get 1, Prewrite 1, TSO 1"),
            cost(566, 73031, 304, 60592, "PessimisticLock 1, Prewrite 1, TSO 1"),
        ],
    },
    Shape {
        steps: &[("delete from t where id = 9", &[]), ("insert into t values (9, 9, 2, 9, 9, 9)", &[])],
        cost: [
            cost(667, 94847, 452, 60624, "Get 1, Prewrite 2, TSO 2"),
            cost(908, 116202, 549, 59984, "PessimisticLock 2, Prewrite 2, TSO 2"),
        ],
    },
    // `bulk_insert`'s many rows in one statement. Rolled back: a delete after
    // it would scan the old versions every run leaves in the mock store.
    Shape {
        steps: &[
            ("begin optimistic", &[]),
            ("insert into t (id, c1) values (200, 0), (201, 1), (202, 2), (203, 3), (204, 4), (205, 5), (206, 6), (207, 7), (208, 8), (209, 9), (210, 10), (211, 11), (212, 12), (213, 13), (214, 14), (215, 15), (216, 16), (217, 17), (218, 18), (219, 19)", &[]),
            ("rollback", &[]),
        ],
        cost: [
            cost(580, 79035, 427, 34656, "TSO 1"),
            cost(582, 79391, 437, 34656, "TSO 1"),
        ],
    },
];

struct BudgetSession {
    session: Session,
    next: i64,
}

impl BudgetSession {
    fn new() -> Self {
        // Production's level: at Debug, Go (and this port) write every
        // statement's slow-log entry, which a server at Info never formats.
        tidb_logutil::set_level("info").unwrap();
        let mut session = Session::new();
        // What a TiKV store's bootstrap sets, and a mock store's does not.
        session.run("set tidb_enable_async_commit = 1").unwrap();
        session.run("set tidb_enable_1pc = 1").unwrap();
        session.run("create table t (id int primary key, c1 int, c2 int, c3 int, c4 int, c5 int, key k2 (c2))").unwrap();
        let wide_columns = (1..=50).map(|i| format!("c{i} int")).collect::<Vec<_>>().join(", ");
        session.run(&format!("create table w (id int primary key, {wide_columns})")).unwrap();
        for id in 1..=20 {
            session.run(&format!("insert into t values ({id}, {id}, {}, {id}, {id}, {id})", id % 7)).unwrap();
        }
        session.run("insert into w (id, c1, c2) values (1, 1, 1), (2, 2, 2)").unwrap();
        Self { session, next: 1000 }
    }

    /// Prepares the shape, runs it until its caches are full, and gives its
    /// run to `measure`.
    fn with<R>(&mut self, shape: &Shape, measure: impl FnOnce(&mut dyn FnMut()) -> R) -> R {
        let Self { session, next } = self;
        let steps: Vec<_> = shape
            .steps
            .iter()
            .map(|(sql, values)| (*sql, sql.contains('?').then(|| session.prepare_stmt(sql).unwrap()), *values))
            .collect();
        let mut run = || {
            *next += 1;
            for (sql, prepared, values) in &steps {
                let Some(prepared) = prepared else {
                    drop(session.run(sql).unwrap());
                    continue;
                };
                let mut bound = [const { tidb_param::PreparedValue::SignedLongLong(0) }; 20];
                for (bound, value) in bound.iter_mut().zip(*values) {
                    *bound = tidb_param::PreparedValue::SignedLongLong(if *value == NEXT { *next } else { *value });
                }
                drop(session.execute_prepared_stmt(prepared, &bound[..values.len()]).unwrap());
            }
        };
        for _ in 0..3 {
            run();
        }
        measure(&mut run)
    }

    /// What one run sends: the user's requests to the store by type (Go
    /// tests' `UnistoreRPCClientSendHook`) and the timestamps asked of PD.
    /// The node's own requests are few, and lost in the division.
    fn requests(&mut self, shape: &Shape) -> String {
        let counts = std::sync::Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::<&str, u64>::new()));
        let sent = std::sync::Arc::clone(&counts);
        self.session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
            let internal = request.tikv_context().is_some_and(|context| context.request_source.contains("internal"));
            if let (false, Some(command)) = (internal, request.command()) {
                *sent.lock().unwrap().entry(command.name()).or_default() += 1;
            }
        })));
        self.with(shape, |run| {
            counts.lock().unwrap().clear();
            let timestamps = tidb_unistore::pd::timestamps_served();
            (0..RUNS).for_each(|_| run());
            let timestamps = tidb_unistore::pd::timestamps_served() - timestamps;
            counts.lock().unwrap().insert("TSO", timestamps);
        });
        self.session.set_store_send_hook(None);
        let counts = counts.lock().unwrap();
        let per_run = counts.iter().map(|(kind, count)| (kind, count / RUNS)).filter(|(_, count)| *count > 0);
        per_run.map(|(kind, count)| format!("{kind} {count}")).collect::<Vec<_>>().join(", ")
    }
}

/// Each shape costs what [`SHAPES`] says, within the room its measure has.
///
/// Allocations and locks are the session thread's. Go reaches the state its
/// goroutine owns with no lock; here interior mutability behind `&self` is
/// one, two atomic writes even when nobody else wants it. Stack is the
/// goroutine's a connection runs on: a frame here holds every by-value
/// temporary of every branch inlined into it. `allocation_sites_of_a_statement`,
/// `lock_sites_of_a_statement` and `rust/scripts/stack-chain.sh` name the
/// source of each.
#[test]
fn statements_stay_within_their_budgets() {
    let stacks = tidb_goruntime::go::spawn(|| {
        let mut session = BudgetSession::new();
        // The shallowest of the runs: a run can go deeper for a reason that
        // is not the statement's (a contended lock's slow path).
        let stack = |run: &mut dyn FnMut()| {
            (0..5).map(|_| tidb_goruntime::proc::stack_used_by(&mut *run).1).min().unwrap_or(0)
        };
        SHAPES.iter().map(|shape| session.with(shape, stack)).collect::<Vec<_>>()
    })
    .join()
    .unwrap();
    let mut session = BudgetSession::new();
    let kernel = usize::from(tidb_config_kerneltype::is_next_gen());
    let (mut report, mut over) = (String::new(), String::new());
    for (shape, stack) in SHAPES.iter().zip(stacks) {
        let (allocations, bytes, locks) = session.with(shape, |run| {
            let (allocations, bytes) = measure(RUNS, &mut *run);
            let locks = tidb_goruntime::lock_count::thread_locks();
            for _ in 0..RUNS {
                run();
            }
            let locks = (tidb_goruntime::lock_count::thread_locks() - locks) / RUNS;
            (allocations, bytes, locks)
        });
        let requests = session.requests(shape);
        let what = shape.steps.iter().map(|(sql, _)| *sql).collect::<Vec<_>>().join("; ");
        report.push_str(&format!("cost({allocations}, {bytes}, {locks}, {stack}, {requests:?}), // {what}\n"));
        let budget = &shape.cost[kernel];
        let mut check = |measure: &str, used: u64, budget: u64, room: u64| {
            if used > budget + budget * room / 100 {
                over.push_str(&format!("{measure}: {used}, budget {budget} + {room}%: {what}\n"));
            }
        };
        check("allocations", allocations, budget.allocations, COUNT_ROOM);
        check("bytes", bytes, budget.bytes, BYTES_ROOM);
        check("locks", locks, budget.locks, COUNT_ROOM);
        // Frame layout is the compiler's for one target: others only print.
        if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
            check("stack", stack as u64, budget.stack as u64, STACK_ROOM as u64);
        }
        if requests != budget.requests {
            over.push_str(&format!("requests: {requests:?}, not {:?}: {what}\n", budget.requests));
        }
    }
    eprintln!("{report}");
    assert!(over.is_empty(), "statements exceed their budgets:\n{over}\ntoday's costs:\n{report}");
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
/// `TRACE_SETUP` runs first; `TRACE_PREPARED` and `TRACE_PARAMS` are
/// [`allocation_sites_of_a_statement`]'s. The test finds the lowest stack
/// address the unit writes and runs it once more after
/// [`stack_chain_watch`], where the script's debugger puts a watchpoint on
/// that address: whoever writes it is at the deepest point.
#[test]
#[ignore = "diagnostic: lists a statement's deepest call chain"]
fn stack_chain_of_a_statement() {
    tidb_goruntime::go::spawn(stack_chain_of_a_statement_on_a_goroutine).join().unwrap();
}

/// The script's debugger stops here and watches `address`.
#[inline(never)] // its stack frame is what is measured
fn stack_chain_watch(address: usize) {
    std::hint::black_box(address);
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
    let params: Vec<_> = std::env::var("TRACE_PARAMS")
        .unwrap_or_else(|_| "3".to_owned())
        .split(',')
        .map(|param| tidb_param::PreparedValue::SignedLongLong(param.trim().parse().unwrap()))
        .collect();
    let prepared = std::env::var_os("TRACE_PREPARED").map(|_| session.prepare_stmt(&sql).unwrap());
    let run = |session: &mut Session| match &prepared {
        Some(prepared) => drop(session.execute_prepared_stmt(prepared, &params).unwrap()),
        None => {
            for statement in sql.split(';').filter(|stmt| !stmt.trim().is_empty()) {
                session.run(statement).unwrap();
            }
        }
    };
    for _ in 0..3 {
        run(&mut session);
    }
    let (mut used, mut lowest) = (0, 0);
    for _ in 0..5 {
        let ((), depth, low) = tidb_goruntime::proc::stack_reached_by(|| run(&mut session));
        (used, lowest) = (depth, low);
    }
    eprintln!("{used} bytes of stack: {sql}");
    // The unit again at the same depth, its stack painted already.
    let watched = tidb_goruntime::proc::stack_reached_by(|| {
        stack_chain_watch(lowest);
        run(&mut session);
    });
    eprintln!("{} bytes while watched", watched.1);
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

/// Time, instructions and allocations per statement of the sysbench OLTP statement shapes, prepared
/// (or as text with `STMT_TEXT=1`),
/// on a goroutine over the in-process store: the local yardstick for generic
/// per-statement work (`STMT_LOOPS` iterations, default 20000; run it with
/// the `bench` profile, which optimizes as a release build does).
///
/// `STMT_SESSIONS=N` (default 1) takes turns between N sessions, a statement
/// each, as a server's workers do between connections: with a few hundred, a
/// session's state has left the CPU's caches when its next statement comes,
/// and the time includes loading it.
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
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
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
    let connections: usize = std::env::var("STMT_SESSIONS").ok().and_then(|n| n.parse().ok()).unwrap_or(1);
    let domain = crate::domain::mock_store::domain_of(&session).expect("a mock store session");
    let mut sessions = vec![session];
    for _ in 1..connections {
        let mut session = domain.new_session().expect("another session");
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
        session.run("use test").unwrap();
        sessions.push(session);
    }
    let prepared: Vec<Vec<_>> = sessions
        .iter_mut()
        .map(|session| shapes.iter().map(|(_, sql)| session.prepare_stmt(sql).unwrap()).collect())
        .collect();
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
    // `STMT_TEXT=1`: the statements as text, parsed and planned each time
    // (sysbench's `--db-ps-mode=disable`).
    let text = std::env::var("STMT_TEXT").is_ok();
    let execute = |sessions: &mut [Session], shape: usize, i: usize| {
        let values = params(shape, i);
        let connection = i % sessions.len();
        let session = &mut sessions[connection];
        if !text {
            drop(session.execute_prepared_stmt(&prepared[connection][shape], &values).unwrap());
            return;
        }
        let mut sql = String::with_capacity(512);
        let mut values = values.iter();
        for piece in shapes[shape].1.split_inclusive('?') {
            sql.push_str(piece.trim_end_matches('?'));
            match values.next() {
                Some(Int(value)) => sql.push_str(&value.to_string()),
                Some(Str(value)) => sql.extend(["'", std::str::from_utf8(value).unwrap(), "'"]),
                _ => {}
            }
        }
        drop(session.run(&sql).unwrap());
    };
    let mut report = String::new();
    for (shape, (name, _)) in shapes.iter().enumerate() {
        let run = |sessions: &mut [Session], i: usize| {
            execute(sessions, shape, i);
            if shape == 7 {
                execute(sessions, 8, i);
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
            run(&mut sessions, i);
        }
        let cost = statement_cost(loops, |i| run(&mut sessions, i));
        let name = if shape == 7 { "delete+insert" } else { name };
        report.push_str(&format!("{cost}  {name}\n"));
    }
    // The statement context alone, which every statement above builds.
    if only.as_ref().is_none_or(|only| only.split(',').any(|only| only == "context")) {
        let cost = statement_cost(loops * 10, |i| drop(sessions[i % connections].statement_context(false)));
        report.push_str(&format!("{cost}  statement context\n"));
    }
    // sysbench's write transaction: BEGIN, two updates, delete + insert, COMMIT.
    if only.as_ref().is_some_and(|only| !only.split(',').any(|only| only == "write")) {
        eprint!("{report}");
        return;
    }
    let cost = statement_cost(loops / 4, |i| {
        sessions[i % connections].run("begin").unwrap();
        (5..=8).for_each(|shape| execute(&mut sessions, shape, i));
        sessions[i % connections].run("commit").unwrap();
    });
    report.push_str(&format!("{cost}  write transaction\n"));
    eprint!("{report}");
}

/// Runs `run` `loops` times: its mean time, instructions (the whole
/// process's, see [`tidb_jemalloc::process_instructions`]) and allocations.
pub(crate) fn statement_cost(loops: usize, mut run: impl FnMut(usize)) -> String {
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
