// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! This branch's tests of FLASHBACK CLUSTER's PD schedule hand-off, kept out of upstream's
//! `tests_flashback_cluster.rs` (`rust/docs/multi-keyspace/CONTRIBUTING.md`, 5.4).

use super::*;

/// A schedule manager that keeps its configuration and records every write,
/// installed as the node's until the guard drops.
#[derive(Debug, Default)]
struct RecordingScheduleManager {
    config: Mutex<HashMap<String, serde_json::Value>>,
    writes: Mutex<Vec<HashMap<String, serde_json::Value>>>,
}

impl tidb_domain_infosync::schedule_manager::ScheduleManager for RecordingScheduleManager {
    fn get_schedule_config(&self) -> Result<HashMap<String, serde_json::Value>, String> {
        Ok(self.config.lock().unwrap().clone())
    }

    fn set_schedule_config(
        &self,
        config: &HashMap<String, serde_json::Value>,
    ) -> Result<(), String> {
        self.writes.lock().unwrap().push(config.clone());
        self.config.lock().unwrap().extend(
            config
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        Ok(())
    }
}

struct RecordedSchedule(Arc<RecordingScheduleManager>);

impl RecordedSchedule {
    /// Installs a recording manager whose `merge-schedule-limit` is `limit`.
    fn install(limit: i64) -> Self {
        let manager = Arc::new(RecordingScheduleManager::default());
        manager
            .config
            .lock()
            .unwrap()
            .insert("merge-schedule-limit".to_owned(), serde_json::json!(limit));
        tidb_domain_infosync::info_syncer::init_schedule_manager(Some(manager.clone()));
        Self(manager)
    }

    /// The `merge-schedule-limit` of every write, in order.
    fn writes(&self) -> Vec<serde_json::Value> {
        self.0
            .writes
            .lock()
            .unwrap()
            .iter()
            .map(|write| write["merge-schedule-limit"].clone())
            .collect()
    }

    fn limit(&self) -> serde_json::Value {
        self.0.config.lock().unwrap()["merge-schedule-limit"].clone()
    }
}

impl Drop for RecordedSchedule {
    fn drop(&mut self) {
        tidb_domain_infosync::info_syncer::init_schedule_manager(None);
    }
}

fn pd_schedule_state(job: &mut Job) -> String {
    tidb_model::get_flashback_cluster_args(job)
        .unwrap()
        .unwrap()
        .read()
        .pd_schedule_state
        .clone()
}

/// Rewrites the job's arguments as a node without `pd_schedule_state` (a Go
/// node, or this port before the field) would have left them.
fn forget_pd_schedule_state(job: &mut Job) {
    let args = tidb_model::get_flashback_cluster_args(job)
        .unwrap()
        .unwrap();
    args.write().pd_schedule_state.clear();
    job.fill_args(Some(args));
    job.encode(true).unwrap();
}

/// `ADMIN CANCEL DDL JOBS` on a job between its steps: the next step
/// cancels it.
fn request_cancel(job: &mut Job) {
    job.state = JobState::CANCELLING;
}

fn cancel(job: &mut Job) {
    job.state = JobState::CANCELLED;
    job.error = Some(tidb_model::GoShared::new(
        tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone(),
    ));
}

/// The last finished job's persisted warning, if any.
fn last_history_warning(session: &mut Session) -> Option<String> {
    let meta = rows(
        session,
        "select job_meta from mysql.tidb_ddl_history order by job_id desc limit 1",
    )
    .remove(0)
    .remove(0);
    let job: serde_json::Value = serde_json::from_str(&meta).expect("a job's JSON");
    job["warning"]
        .get("Message")
        .or_else(|| job["warning"].get("message"))
        .map(|message| message.to_string())
}

/// A job that closed PD's schedule limits restores them, whether it
/// finishes, is cancelled after the close, or is refused in the step that
/// closed them.
#[test]
fn flashback_restores_the_pd_schedule_it_closed() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    exec(session, "use test");
    exec(session, "create table t(a int)");
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(1);
    exec(session, &flashback_to(ts));
    assert_eq!(
        schedule.writes(),
        [serde_json::json!(0), serde_json::json!(1)]
    );
    assert_eq!(schedule.limit(), serde_json::json!(1));
    drop(schedule);

    let schedule = RecordedSchedule::install(3);
    let after = enable_call("afterRunOneJobStep", |job| {
        if job.schema_state == SchemaState::WRITE_REORGANIZATION {
            assert_eq!(pd_schedule_state(job), tidb_model::PD_SCHEDULE_CLOSED);
            cancel(job);
        }
    });
    let ts = get_timestamp(session);
    assert_eq!(
        error_of(session, &flashback_to(ts)),
        (8214, "Cancelled DDL job".to_owned())
    );
    drop(after);
    assert_eq!(
        schedule.writes(),
        [serde_json::json!(0), serde_json::json!(3)]
    );
    assert_eq!(last_history_warning(session), None);
}

/// A job refused in the step that closed the limits (here by a DDL job at
/// the flashback timestamp, checked after the close) restores them too.
#[test]
fn flashback_refused_after_closing_the_pd_schedule_restores_it() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    exec(session, "use test");
    exec(session, "create table t(a int)");
    let domain = crate::domain::mock_store::domain_of(session).expect("a mock store session");
    let running = Arc::new(Mutex::new(None));
    let seen = running.clone();
    let before = enable_call("beforeRunOneJobStep", move |job| {
        assert_eq!(job.type_, ActionType::ACTION_ADD_COLUMN);
        let mut seen = seen.lock().unwrap();
        if seen.is_none() {
            std::thread::sleep(std::time::Duration::from_millis(20));
            *seen = Some(get_timestamp(
                &mut domain.new_session().expect("a second session"),
            ));
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    });
    exec(session, "alter table t add column b int");
    drop(before);
    let ts = running.lock().unwrap().expect("the job ran a step");
    let _mock = mock_flashback(session, ts);
    let schedule = RecordedSchedule::install(2);
    assert_eq!(error_of(session, &flashback_to(ts)).0, 1105);
    assert_eq!(
        schedule.writes(),
        [serde_json::json!(0), serde_json::json!(2)]
    );
}

/// A job whose step closed the limits and then hit an error it retries
/// (here the snapshot read of the flashback timestamp's schemas) keeps the
/// close on record. Cancelled before the retry, it restores the limits
/// rather than handing them off to the operator.
#[test]
fn flashback_cancelled_after_a_retryable_error_past_the_close_restores_it() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(8);
    let snapshot_read = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockFlashbackSnapshotSchemasError",
        "1*return(true)",
    );
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    // The failed step committed its retry; the cancellation comes before
    // the retry runs, as ADMIN CANCEL would.
    let before = enable_call("beforeRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY
            && job.error_count > 0
            && !job.is_cancelling()
        {
            seen.lock().unwrap().push(pd_schedule_state(job));
            request_cancel(job);
        }
    });
    // The cancelled job reports the error it last failed with.
    assert_eq!(
        error_of(session, &flashback_to(ts)),
        (
            1105,
            "DDL job rollback, error msg: mock error reading the schemas at the flashback timestamp".to_owned()
        )
    );
    drop(before);
    drop(snapshot_read);
    assert_eq!(
        *states.lock().unwrap(),
        [tidb_model::PD_SCHEDULE_CLOSED.to_owned()]
    );
    assert_eq!(
        schedule.writes(),
        [serde_json::json!(0), serde_json::json!(8)]
    );
    assert_eq!(schedule.limit(), serde_json::json!(8));
    assert_eq!(last_history_warning(session), None);
}

/// A FLASHBACK CLUSTER job admitted before the next-gen refusal (Go
/// 872f496b83), on a single-keyspace node of either kernel, is queued
/// directly through the DDL as such a node did. Its `DELETE_ONLY` step
/// records PD's acknowledged close, then hits an error it retries; cancelled
/// before the retry, the job restores the saved limits exactly once, and its
/// record reads CLOSED.
#[test]
fn a_queued_flashback_cancelled_after_a_retryable_error_past_the_close_restores_it() {
    let mut session = mock_store_session();
    let session = &mut session;
    assert!(
        !tidb_keyspace::is_multi_keyspace_mode(),
        "a single-keyspace node"
    );
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(8);
    let snapshot_read = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockFlashbackSnapshotSchemasError",
        "1*return(true)",
    );
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    let before = enable_call("beforeRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY
            && job.error_count > 0
            && !job.is_cancelling()
        {
            seen.lock().unwrap().push(pd_schedule_state(job));
            request_cancel(job);
        }
    });
    let context = tidb_sessionctx::StmtContext::default().with_ddl_query(flashback_to(ts));
    let job =
        tidb_ddl::cluster_ddl::flashback_cluster::flashback_cluster_job((ts >> 18) << 18, &context);
    let error = session
        .ddl_for_test()
        .do_ddl_job_wrapper(&context, job)
        .expect_err("the job was cancelled");
    drop(before);
    drop(snapshot_read);
    assert_eq!(
        (error.code, error.message.as_str()),
        (1105, "DDL job rollback, error msg: mock error reading the schemas at the flashback timestamp")
    );
    // One close and one restore of the saved value.
    assert_eq!(
        schedule.writes(),
        [serde_json::json!(0), serde_json::json!(8)]
    );
    assert_eq!(schedule.limit(), serde_json::json!(8));
    assert_eq!(
        *states.lock().unwrap(),
        [tidb_model::PD_SCHEDULE_CLOSED.to_owned()],
        "one retry, cancelled"
    );
    assert_eq!(last_history_warning(session), None);
    let meta = rows(
        session,
        "select hex(job_meta) from mysql.tidb_ddl_history order by job_id desc limit 1",
    )
    .remove(0)
    .remove(0);
    let bytes: Vec<u8> = (0..meta.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&meta[i..i + 2], 16).unwrap())
        .collect();
    let mut job = Job::default();
    job.decode(&bytes).unwrap();
    assert_eq!(job.type_, ActionType::ACTION_FLASHBACK_CLUSTER);
    assert_eq!(job.state, JobState::CANCELLED);
    assert_eq!(pd_schedule_state(&mut job), tidb_model::PD_SCHEDULE_CLOSED);
}

/// A job cancelled after it saved the limits and before it asked PD to
/// close them writes nothing to PD: an operator's later setting stays.
#[test]
fn flashback_cancelled_before_closing_the_pd_schedule_writes_no_restore() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(1);
    let manager = schedule.0.clone();
    let after = enable_call("afterRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY
            && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_SAVED
        {
            // The operator raises the limit while the job waits.
            manager
                .config
                .lock()
                .unwrap()
                .insert("merge-schedule-limit".to_owned(), serde_json::json!(5));
            cancel(job);
        }
    });
    assert_eq!(
        error_of(session, &flashback_to(ts)),
        (8214, "Cancelled DDL job".to_owned())
    );
    drop(after);
    assert!(schedule.writes().is_empty(), "{:?}", schedule.writes());
    assert_eq!(schedule.limit(), serde_json::json!(5));
    assert_eq!(last_history_warning(session), None);
}

/// The crash window: the intent to close is persisted and PD took the
/// close, but the job stopped before it recorded the close. Ending there,
/// the job cannot tell its close from an operator's: it leaves the limits
/// and hands off, naming itself and the saved value.
#[test]
fn flashback_between_the_intent_and_the_recorded_close_hands_off_to_the_operator() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(4);
    let manager = schedule.0.clone();
    // The step that persisted the intent has committed: the next step finds
    // it, and the cancellation comes before that step runs (a step's own
    // cancellation would take the job back to its entry bytes).
    let after = enable_call("beforeRunOneJobStep", move |job| {
        if job.schema_state == SchemaState::DELETE_ONLY
            && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_CLOSING
        {
            // The close that reached PD before the node went away.
            manager
                .config
                .lock()
                .unwrap()
                .insert("merge-schedule-limit".to_owned(), serde_json::json!(0));
            request_cancel(job);
        }
    });
    assert_eq!(
        error_of(session, &flashback_to(ts)),
        (8214, "Cancelled DDL job".to_owned())
    );
    drop(after);
    assert!(
        schedule.writes().is_empty(),
        "no restore: {:?}",
        schedule.writes()
    );
    assert_eq!(schedule.limit(), serde_json::json!(0));
    let warning = last_history_warning(session).expect("the handoff warning");
    assert!(
        warning.contains("left as they are") && warning.contains(r#"\"merge-schedule-limit\":4"#),
        "{warning}"
    );
}

/// A job whose arguments carry no record (a Go node's, or this port's before
/// the record): past `DELETE_ONLY` it has closed the limits and restores
/// them; in `DELETE_ONLY` nothing proves the close, so it hands off.
#[test]
fn flashback_without_a_pd_schedule_record_restores_only_past_delete_only() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);

    let schedule = RecordedSchedule::install(6);
    let after = enable_call("beforeRunOneJobStep", |job| {
        if job.schema_state == SchemaState::DELETE_ONLY
            && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_SAVED
        {
            forget_pd_schedule_state(job);
            request_cancel(job);
        }
    });
    assert_eq!(
        error_of(session, &flashback_to(ts)),
        (8214, "Cancelled DDL job".to_owned())
    );
    drop(after);
    assert!(schedule.writes().is_empty(), "{:?}", schedule.writes());
    let warning = last_history_warning(session).expect("the handoff warning");
    assert!(
        warning.contains(r#"\"merge-schedule-limit\":6"#),
        "{warning}"
    );
    drop(schedule);

    let schedule = RecordedSchedule::install(7);
    let after = enable_call("afterRunOneJobStep", |job| {
        if job.schema_state == SchemaState::WRITE_REORGANIZATION {
            forget_pd_schedule_state(job);
            cancel(job);
        }
    });
    let ts = get_timestamp(session);
    assert_eq!(
        error_of(session, &flashback_to(ts)),
        (8214, "Cancelled DDL job".to_owned())
    );
    drop(after);
    assert_eq!(
        schedule.writes(),
        [serde_json::json!(0), serde_json::json!(7)]
    );
}

/// Runs a flashback whose job is rewritten, once saved in `DELETE_ONLY`, as
/// a job with no record (a Go node's, or this port's before the record);
/// `operator` then changes PD's limit (`None`: leaves it). `later`, if set,
/// is the operator's setting after the step that resumes the job. Returns
/// the statement's error and the schema states the job's steps left.
fn resume_without_a_record(
    session: &mut Session,
    schedule: &RecordedSchedule,
    operator: Option<i64>,
    later: Option<i64>,
) -> ((u16, String), Vec<SchemaState>) {
    std::thread::sleep(std::time::Duration::from_millis(10));
    let ts = get_timestamp(session);
    let _mock = mock_flashback(session, ts);
    let manager = schedule.0.clone();
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    let forgotten = std::sync::atomic::AtomicBool::new(false);
    let after = enable_call("afterRunOneJobStep", move |job| {
        let first = job.schema_state == SchemaState::DELETE_ONLY
            && pd_schedule_state(job) == tidb_model::PD_SCHEDULE_SAVED
            && !forgotten.swap(true, std::sync::atomic::Ordering::SeqCst);
        if first {
            forget_pd_schedule_state(job);
            if let Some(limit) = operator {
                manager
                    .config
                    .lock()
                    .unwrap()
                    .insert("merge-schedule-limit".to_owned(), serde_json::json!(limit));
            }
        } else if let Some(limit) = later {
            // After the step that resumed the job, where a comparison of
            // PD's current limits would have been made.
            manager
                .config
                .lock()
                .unwrap()
                .insert("merge-schedule-limit".to_owned(), serde_json::json!(limit));
        }
        seen.lock().unwrap().push(job.schema_state);
    });
    let error = error_of(session, &flashback_to(ts));
    drop(after);
    let states = states.lock().unwrap().clone();
    (error, states)
}

/// A job with no record resumed in `DELETE_ONLY` cannot tell PD's current
/// limits from its own close or an operator's setting, and PD has no
/// compare-and-set to close them only while they hold its saved value: it
/// is cancelled there, writes nothing to PD, and hands the saved and
/// current values off to the operator. With an operator's 0 or 12 in place,
/// and with its saved value still in place but an operator's later setting
/// coming after the step that resumed it, that setting stays.
#[test]
fn flashback_resumed_without_a_pd_schedule_record_hands_off_without_writing() {
    if tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is not supported in nextgen (Go 872f496b83)
        return;
    }
    let mut session = mock_store_session();
    let session = &mut session;
    for (operator, later, left) in [
        (Some(0), None, 0),
        (Some(12), None, 12),
        (None, Some(13), 13),
    ] {
        let schedule = RecordedSchedule::install(8);
        let ((code, message), states) =
            resume_without_a_record(session, &schedule, operator, later);
        assert_eq!(code, 1105, "{message}");
        assert!(
            message.contains("hands them off to the operator"),
            "{message}"
        );
        assert!(
            !states.iter().any(|state| matches!(
                *state,
                SchemaState::WRITE_ONLY | SchemaState::WRITE_REORGANIZATION
            )),
            "the job advanced: {states:?}"
        );
        assert!(
            schedule.writes().is_empty(),
            "{operator:?}/{later:?}: {:?}",
            schedule.writes()
        );
        assert_eq!(schedule.limit(), serde_json::json!(left));
        let warning = last_history_warning(session).expect("the handoff warning");
        assert!(
            warning.contains(r#"\"merge-schedule-limit\":8"#),
            "{warning}"
        );
        if operator.is_some() {
            assert!(
                warning.contains(&format!(r#"now {{\"merge-schedule-limit\":{left}}}"#)),
                "{warning}"
            );
        }
    }
}
