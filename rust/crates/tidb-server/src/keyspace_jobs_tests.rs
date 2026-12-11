// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/server/handler/tikvhandler/keyspace_jobs_test.go` (Go master
//! 30455d447d6).

use super::*;
use std::sync::atomic::AtomicI32;
use std::sync::mpsc;
use std::time::Instant;

fn unavailable(_: &Context, _: &str, _: &str) -> Result<KsRuntime, String> {
    Err("keyspace unavailable".to_owned())
}

/// Runs its closure when dropped: a failed assertion inside a thread scope
/// still unblocks the request the scope joins, so the test fails instead of
/// hanging.
struct OnDrop<F: FnMut()>(F);

impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

fn post(handler: &KeyspaceActiveJobsHandler<'_>, body: &str) -> Answer {
    handler.serve_http("POST", body, &Context::background())
}

fn with_acquire<'a>(acquire: &'a AcquireRuntime<'a>) -> KeyspaceActiveJobsHandler<'a> {
    KeyspaceActiveJobsHandler {
        domain: None,
        acquire_runtime: Some(acquire),
    }
}

/// Go `jobCountTestRuntime`: a runtime over a real mock store's sessions
/// whose `Release` is recorded (and may block, as a teardown does).
struct TestRuntime {
    domain: Arc<Domain>,
    events: Arc<Mutex<Vec<String>>>,
    on_release: Option<Box<dyn Fn(bool) + Send + Sync>>,
}

impl tidb_domain_sqlsvrapi::Runtime<dyn SessionContext> for TestRuntime {
    fn store(&self) -> Arc<dyn tidb_kv::kv_storage::Storage> {
        self.domain.transactions.kv_storage()
    }
    fn alter_table_mode(
        &self,
        _: &Context,
        _: &tidb_model::AlterTableModeTarget,
    ) -> Result<(), String> {
        Err("unused".to_owned())
    }
    fn store_keyspace(&self) -> String {
        "user_ks".to_owned()
    }
    fn sys_session_pool(&self) -> Arc<dyn tidb_syssession::Pool<dyn SessionContext>> {
        self.domain.dxf_session_pool()
    }
}

impl KsRuntimeHandle<dyn SessionContext> for TestRuntime {
    fn release(&self, close_if_idle: bool) {
        self.events
            .lock()
            .unwrap()
            .push(format!("release({close_if_idle})"));
        if let Some(on_release) = &self.on_release {
            on_release(close_if_idle);
        }
    }
    fn as_runtime(self: Arc<Self>) -> Arc<dyn tidb_domain_sqlsvrapi::Runtime<dyn SessionContext>> {
        self
    }
}

fn mock_domain() -> (
    Arc<tidb_session::domain::mock_store::MockStoreDomain>,
    Arc<Domain>,
) {
    let store = tidb_session::domain::mock_store::MockStoreDomain::create().unwrap();
    let domain = Arc::clone(store.factory());
    (store, domain)
}

/// Go `TestKeyspaceActiveJobs/validation before checks`.
#[test]
fn test_keyspace_active_jobs_validation_before_checks() {
    let checked = AtomicBool::new(false);
    let acquire = |_: &Context, _: &str, _: &str| -> Result<KsRuntime, String> {
        checked.store(true, Ordering::Release);
        Err("keyspace unavailable".to_owned())
    };
    for body in [
        "",
        "null",
        "{}",
        r#"{"keyspaces":[]}"#,
        r#"{"keyspaces":[""]}"#,
        r#"{"keyspaces":["SYSTEM"]}"#,
        r#"{"keyspaces":["bad.name"]}"#,
        r#"{"keyspaces":["https://user:secret@host"]}"#,
        r#"{"keyspaces":["ks"],"concurrency":"2"}"#,
        r#"{"keyspaces":["ks"],"concurrency":1.5}"#,
        r#"{"keyspaces":["ks"]} {}"#,
        r#"{"keyspaces":["ks"]} trailing"#,
    ] {
        let answer = post(&with_acquire(&acquire), body);
        assert_eq!(answer.code, 400, "{body}: {}", answer.body);
        assert!(!answer.body.contains("secret"), "{body}: {}", answer.body);
    }
    assert!(
        !checked.load(Ordering::Acquire),
        "invalid request must not check any keyspace"
    );
    let handler = KeyspaceActiveJobsHandler {
        domain: None,
        acquire_runtime: None,
    };
    assert_eq!(
        handler.serve_http("GET", "", &Context::background()).code,
        405
    );
}

/// Go `TestKeyspaceActiveJobs/request body size limit`.
#[test]
fn test_keyspace_active_jobs_request_body_size_limit() {
    const MAX_BYTES: usize = 256 << 10;
    let input = r#"{"keyspaces":["ks"]}"#;
    let at_limit = format!("{input}{}", " ".repeat(MAX_BYTES - input.len()));
    for (body, code) in [
        (at_limit.clone(), 200),
        (format!("{at_limit} "), 400),
        (format!("{}{input}", " ".repeat(MAX_BYTES)), 400),
        (format!("{input} \"{}\"", "x".repeat(2 * MAX_BYTES)), 400),
    ] {
        let checked = AtomicBool::new(false);
        let acquire = |_: &Context, _: &str, _: &str| -> Result<KsRuntime, String> {
            checked.store(true, Ordering::Release);
            Err("keyspace unavailable".to_owned())
        };
        let answer = post(&with_acquire(&acquire), &body);
        assert_eq!(answer.code, code, "{}", answer.body);
        assert_eq!(checked.load(Ordering::Acquire), code == 200);
    }
}

/// Go `TestKeyspaceActiveJobs/batch size limit`.
#[test]
fn test_keyspace_active_jobs_batch_size_limit() {
    let names: Vec<String> = (0..1000).map(|i| format!("ks{i}")).collect();
    let checked = Mutex::new(Vec::new());
    let deadline = Mutex::new(None);
    let acquire = |ctx: &Context, ks: &str, _: &str| -> Result<KsRuntime, String> {
        let mut checked = checked.lock().unwrap();
        if checked.is_empty() {
            *deadline.lock().unwrap() = ctx.deadline();
        }
        checked.push(ks.to_owned());
        Err("keyspace unavailable".to_owned())
    };
    let body = |names: &[String]| serde_json::json!({ "keyspaces": names }).to_string();
    let started = Instant::now();
    assert_eq!(post(&with_acquire(&acquire), &body(&names)).code, 200);
    assert_eq!(*checked.lock().unwrap(), names);
    let deadline = deadline.lock().unwrap().expect("the batch has a deadline");
    assert!(deadline.duration_since(started) >= Duration::from_secs(120));
    assert!(deadline.saturating_duration_since(Instant::now()) <= Duration::from_secs(120));

    checked.lock().unwrap().clear();
    let mut over = names.clone();
    over.push(names[0].clone());
    let answer = post(&with_acquire(&acquire), &body(&over));
    assert_eq!(answer.code, 400);
    assert!(
        answer.body.contains("at most 1000 entries"),
        "{}",
        answer.body
    );
    assert!(checked.lock().unwrap().is_empty());
}

/// Go `TestKeyspaceActiveJobs/ordered deduplicated partial results`.
#[test]
fn test_keyspace_active_jobs_ordered_deduplicated_partial_results() {
    let (_store, domain) = mock_domain();
    let events = Arc::new(Mutex::new(Vec::new()));
    let runtime: KsRuntime = Arc::new(TestRuntime {
        domain: Arc::clone(&domain),
        events: Arc::clone(&events),
        on_release: None,
    });
    let calls = Mutex::new(Vec::new());
    let acquire = |_: &Context, ks: &str, _: &str| -> Result<KsRuntime, String> {
        calls.lock().unwrap().push(ks.to_owned());
        if ks == "unavailable" {
            return Err("keyspace unavailable".to_owned());
        }
        Ok(Arc::clone(&runtime))
    };
    let answer = post(
        &with_acquire(&acquire),
        r#"{"keyspaces":["ks2","unavailable","ks2","ks1"]}"#,
    );
    assert_eq!(answer.code, 200, "{}", answer.body);
    assert!(answer.json);
    assert_eq!(*calls.lock().unwrap(), ["ks2", "unavailable", "ks1"]);
    let body: serde_json::Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"keyspaces":[
            {"keyspace":"ks2","ddl_jobs":0,"import_jobs":0},
            {"keyspace":"unavailable","error":"keyspace unavailable"},
            {"keyspace":"ks1","ddl_jobs":0,"import_jobs":0}]})
    );
    // Go `WriteData`: `json.MarshalIndent(data, "", " ")`, fields in Go's order.
    assert!(
        answer.body.starts_with(
            "{\n \"keyspaces\": [\n  {\n   \"keyspace\": \"ks2\",\n   \"ddl_jobs\": 0,"
        ),
        "{}",
        answer.body
    );
    assert_eq!(*events.lock().unwrap(), ["release(true)", "release(true)"]);
}

/// Go `TestKeyspaceActiveJobs/cancellation stops unchecked work`.
#[test]
fn test_keyspace_active_jobs_cancellation_stops_unchecked_work() {
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let calls = AtomicI32::new(0);
    let (started_tx, started_rx) = mpsc::channel();
    let started_tx = Mutex::new(Some(started_tx));
    let acquire = |ctx: &Context, _: &str, _: &str| -> Result<KsRuntime, String> {
        if calls.fetch_add(1, Ordering::AcqRel) == 0 {
            started_tx.lock().unwrap().take().unwrap().send(()).unwrap();
        }
        let _ = ctx.done().recv();
        Err(ctx.err().unwrap().to_string())
    };
    let answer = std::thread::scope(|scope| {
        let request = scope.spawn(|| {
            with_acquire(&acquire).serve_http("POST", r#"{"keyspaces":["ks1","ks2","ks3"]}"#, &ctx)
        });
        let cancel_on_exit = OnDrop(|| cancel.cancel());
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("keyspace check did not start");
        drop(cancel_on_exit);
        request.join().unwrap()
    });
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(answer.code, 200);
    let body: serde_json::Value = serde_json::from_str(&answer.body).unwrap();
    let results = body["keyspaces"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    for result in results {
        assert_eq!(result["error"], "context canceled", "{result}");
        assert!(
            result.get("ddl_jobs").is_none() && result.get("import_jobs").is_none(),
            "{result}"
        );
    }
}

/// Go `TestKeyspaceActiveJobsConcurrency/overlapping requests`.
#[test]
fn test_keyspace_active_jobs_overlapping_requests() {
    for cancel_request in [false, true] {
        let (started_tx, started_rx) = mpsc::channel();
        let started_tx = Mutex::new(Some(started_tx));
        let (unblock_tx, unblock_rx) = mpsc::channel::<()>();
        let unblock_rx = Mutex::new(unblock_rx);
        let first = |_: &Context, _: &str, _: &str| -> Result<KsRuntime, String> {
            started_tx.lock().unwrap().take().unwrap().send(()).unwrap();
            // "A driver open can outlive request cancellation."
            let _ = unblock_rx.lock().unwrap().recv();
            Err("keyspace unavailable".to_owned())
        };
        let acquired = AtomicI32::new(0);
        let second = |_: &Context, _: &str, _: &str| -> Result<KsRuntime, String> {
            acquired.fetch_add(1, Ordering::AcqRel);
            Err("keyspace unavailable".to_owned())
        };
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        std::thread::scope(|scope| {
            let request = scope.spawn(|| {
                with_acquire(&first).serve_http("POST", r#"{"keyspaces":["ks1"]}"#, &ctx)
            });
            let unblock = OnDrop(|| {
                let _ = unblock_tx.send(());
            });
            started_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("active request did not start");
            if cancel_request {
                cancel.cancel();
            }
            assert_eq!(
                post(&with_acquire(&second), r#"{"keyspaces":[]}"#).code,
                400
            );
            let answer = post(&with_acquire(&second), r#"{"keyspaces":["ks2"]}"#);
            assert_eq!(answer.code, 429, "{}", answer.body);
            if cancel_request {
                std::thread::sleep(Duration::from_millis(100));
                assert!(
                    !request.is_finished(),
                    "cancellation returned before the worker exited"
                );
                assert_eq!(
                    post(&with_acquire(&second), r#"{"keyspaces":["ks2"]}"#).code,
                    429,
                    "cancellation must not release admission before the worker exits"
                );
            }
            assert_eq!(
                acquired.load(Ordering::Acquire),
                0,
                "overlapping requests must not open another runtime"
            );
            drop(unblock);
            assert_eq!(request.join().unwrap().code, 200);
        });
        assert_eq!(
            post(&with_acquire(&second), r#"{"keyspaces":["ks2"]}"#).code,
            200
        );
        assert_eq!(
            acquired.load(Ordering::Acquire),
            1,
            "admission must recover after the active request exits"
        );
    }
}

/// Go `TestKeyspaceActiveJobsConcurrency`'s concurrency cases, under Go's
/// `mockNumCpu` of 3 (so at most 12 workers).
#[test]
fn test_keyspace_active_jobs_concurrency() {
    tidb_failpoint::enable(
        "github.com/pingcap/tidb/pkg/util/cpu/mockNumCpu",
        "return(3)",
    )
    .unwrap();
    for (raw, want) in [
        ("", 1),
        (r#","concurrency":0"#, 1),
        (r#","concurrency":-2"#, 1),
        (r#","concurrency":2"#, 2),
        (r#","concurrency":100"#, 12),
    ] {
        let (started_tx, started_rx) = mpsc::channel();
        let started_tx = Mutex::new(started_tx);
        let (unblock_tx, unblock_rx) = crossbeam_channel::unbounded::<()>();
        let (current, peak) = (AtomicI32::new(0), AtomicI32::new(0));
        let acquire = |ctx: &Context, _: &str, _: &str| -> Result<KsRuntime, String> {
            let n = current.fetch_add(1, Ordering::AcqRel) + 1;
            peak.fetch_max(n, Ordering::AcqRel);
            started_tx.lock().unwrap().send(()).unwrap();
            let outcome = crossbeam_channel::select! {
                recv(unblock_rx) -> _ => Err("keyspace unavailable".to_owned()),
                recv(ctx.done()) -> _ => Err(ctx.err().unwrap().to_string()),
            };
            current.fetch_sub(1, Ordering::AcqRel);
            outcome
        };
        let body = format!(
            r#"{{"keyspaces":["ks1","ks2","ks3","ks4","ks5","ks6","ks7","ks8","ks9","ks10","ks11","ks12","ks13"]{raw}}}"#
        );
        let mut unblock_tx = Some(unblock_tx);
        let answer = std::thread::scope(|scope| {
            let request = scope.spawn(|| post(&with_acquire(&acquire), &body));
            let unblock = OnDrop(|| drop(unblock_tx.take()));
            for _ in 0..want {
                started_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("workers did not reach requested concurrency");
            }
            drop(unblock);
            request.join().unwrap()
        });
        assert_eq!(peak.load(Ordering::Acquire), want, "{raw}");
        assert_eq!(current.load(Ordering::Acquire), 0);
        assert_eq!(answer.code, 200);
    }
    tidb_failpoint::disable("github.com/pingcap/tidb/pkg/util/cpu/mockNumCpu");
}

fn with_session<T>(domain: &Arc<Domain>, f: impl Fn(&dyn SessionContext) -> T) -> T {
    let mut out = None;
    let pool: Arc<dyn tidb_syssession::Pool<dyn SessionContext>> = domain.dxf_session_pool();
    pool.with_session(
        &mut |session: &tidb_syssession::Session<dyn SessionContext>| {
            out = Some(
                session
                    .with_session_context(|se| Ok::<_, tidb_syssession::SysSessionError>(f(se)))?,
            );
            Ok(())
        },
    )
    .unwrap();
    out.unwrap()
}

fn exec(ctx: &Context, se: &dyn SessionContext, sql: &str) {
    tidb_dxf_storage::exec_sql(ctx, se, sql, &[]).unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// Go `TestKeyspaceActiveJobsCounts`: a DDL job counts while it is in the
/// queue, an IMPORT INTO job while pending or running. The rows are written
/// in the counting session's own transaction, so no scheduler sees them (Go
/// stops the DDL scheduler instead).
#[test]
fn test_keyspace_active_jobs_counts() {
    let (_store, domain) = mock_domain();
    let ctx = Context::background();
    with_session(&domain, |se| {
        assert_eq!(
            count_active_keyspace_jobs(&ctx, se).unwrap(),
            KeyspaceJobCounts::default()
        );
        exec(&ctx, se, "begin");
        exec(
            &ctx,
            se,
            "insert into mysql.tidb_ddl_job(job_id,reorg,schema_ids,table_ids,job_meta,type,processing) \
             values (99999,0,'1','1','{}',1,0)",
        );
        assert_eq!(count_active_keyspace_jobs(&ctx, se).unwrap().ddl_jobs, 1);
        exec(
            &ctx,
            se,
            "delete from mysql.tidb_ddl_job where job_id = 99999",
        );
        assert_eq!(count_active_keyspace_jobs(&ctx, se).unwrap().ddl_jobs, 0);
        for (status, active) in [
            ("pending", true),
            ("running", true),
            ("finished", false),
            ("failed", false),
            ("cancelled", false),
        ] {
            exec(
                &ctx,
                se,
                &format!(
                    "insert into mysql.tidb_import_jobs \
                     (table_schema,table_name,table_id,created_by,parameters,source_file_size,status,step) \
                     values ('test','t',1,'root','{{}}',0,'{status}','none')"
                ),
            );
            assert_eq!(
                count_active_keyspace_jobs(&ctx, se).unwrap().import_jobs,
                i64::from(active),
                "{status}"
            );
            exec(&ctx, se, "delete from mysql.tidb_import_jobs");
        }
        exec(&ctx, se, "rollback");
        let (canceled, cancel) = Context::with_cancel(&Context::background());
        cancel.cancel();
        assert!(count_active_keyspace_jobs(&canceled, se).is_err());
    });
}

/// Go `TestKeyspaceActiveJobsRuntimeCleanup/response and admission wait for
/// teardown`.
#[test]
fn test_keyspace_active_jobs_response_and_admission_wait_for_teardown() {
    let (_store, domain) = mock_domain();
    let events = Arc::new(Mutex::new(Vec::new()));
    let (release_tx, release_rx) = mpsc::channel::<bool>();
    let release_tx = Mutex::new(release_tx);
    let (unblock_tx, unblock_rx) = mpsc::channel::<()>();
    let unblock_rx = Mutex::new(unblock_rx);
    let runtime: KsRuntime = Arc::new(TestRuntime {
        domain,
        events: Arc::clone(&events),
        on_release: Some(Box::new(move |close_if_idle| {
            release_tx.lock().unwrap().send(close_if_idle).unwrap();
            if close_if_idle {
                let _ = unblock_rx.lock().unwrap().recv();
            }
        })),
    });
    let acquire =
        |_: &Context, _: &str, _: &str| -> Result<KsRuntime, String> { Ok(Arc::clone(&runtime)) };
    let acquired = AtomicBool::new(false);
    let next = |_: &Context, _: &str, _: &str| -> Result<KsRuntime, String> {
        acquired.store(true, Ordering::Release);
        Err("keyspace unavailable".to_owned())
    };
    std::thread::scope(|scope| {
        let request = scope.spawn(|| post(&with_acquire(&acquire), r#"{"keyspaces":["user_ks"]}"#));
        let unblock = OnDrop(|| {
            let _ = unblock_tx.send(());
        });
        let close_if_idle = release_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("polling did not release its runtime");
        assert!(
            close_if_idle,
            "polling must start teardown instead of retaining an idle runtime"
        );
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !request.is_finished(),
            "polling responded before runtime teardown finished"
        );
        let answer = post(&with_acquire(&next), r#"{"keyspaces":["another_ks"]}"#);
        assert_eq!(answer.code, 429, "{}", answer.body);
        assert!(
            !acquired.load(Ordering::Acquire),
            "admission must remain held until teardown finishes"
        );
        drop(unblock);
        let answer = request.join().unwrap();
        assert_eq!(answer.code, 200, "{}", answer.body);
    });
    assert_eq!(*events.lock().unwrap(), ["release(true)"]);
    assert_eq!(
        post(&with_acquire(&next), r#"{"keyspaces":["another_ks"]}"#).code,
        200
    );
    assert!(
        acquired.load(Ordering::Acquire),
        "the next poll must be admitted after teardown finishes"
    );
}

/// Go `TestDXFMaintenanceAPINotAvailableInUserKeyspace` (classic): the route
/// exists only for the next-gen SYSTEM keyspace.
#[test]
fn test_keyspace_active_jobs_route_not_registered_in_classic() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (_store, domain) = mock_domain();
    let request = "POST /keyspaces/jobs/active HTTP/1.1\r\n\r\n{\"keyspaces\":[\"ks1\"]}";
    assert!(serve(
        "/keyspaces/jobs/active",
        request,
        Some(&domain),
        &Context::background()
    )
    .is_none());
    let _ = unavailable;
}
