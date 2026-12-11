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

//! Go `pkg/dxf/framework`'s tests that need a store (`storage`'s
//! `table_test.go` and `task_state_test.go`, `handle`'s and `planner`'s),
//! over the embedded unistore node's DXF session pool.

use super::*;
use chrono::{DateTime, FixedOffset, Local, TimeZone as _};
use tidb_dxf::*;
use tidb_dxf_storage::{set_task_manager, TaskManager};
use tidb_dxf_testutil as testutil;

/// Go `testutil.InitTableTest`: a store and a task manager over the node's
/// DXF session pool, set as the instance's task manager. Go mocks the CPU
/// count to 8, the node resource's default.
fn init_table_test() -> (UnistoreClusterStack, Arc<TaskManager>) {
    let (stack, _users) = cop_backed_stack();
    let gm = Arc::new(TaskManager::new(stack.factory.dxf_session_pool()));
    set_task_manager(Some(Arc::clone(&gm)));
    (stack, gm)
}

/// Go `time.Unix(time.Now().Unix(), 0)`.
fn now_secs() -> DateTime<FixedOffset> {
    Local
        .timestamp_opt(Local::now().timestamp(), 0)
        .unwrap()
        .fixed_offset()
}

fn err(message: &str) -> std::io::Error {
    std::io::Error::other(message.to_owned())
}

fn tp(name: &str) -> TaskType {
    TaskType::new(name)
}

/// Go `checkTaskStateStep`.
fn check_task_state_step(task: &Task, state: &TaskState, step: Step) {
    assert_eq!(&task.base.state, state);
    assert_eq!(task.base.step, step);
}

/// Go `TestTaskTable`.
/// Go `MockDisableDistTask` (TestHandle and the other DXF tests that drive
/// their own scheduler): InitDistTaskLoop sets the task manager and returns
/// before computing the node resource or starting the framework.
#[test]
fn mock_disable_dist_task_stops_after_the_task_manager() {
    let _guard = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask",
        "return(true)",
    );
    let (stack, _users) = cop_backed_stack();
    set_task_manager(None);
    let _dist_task_loop = stack.factory.init_dist_task_loop().unwrap();
    assert!(tidb_dxf_storage::get_task_manager().is_ok());
    // Go `init`'s default, which the full loop replaces with this node's.
    assert_eq!(
        tidb_dxf_storage::get_node_resource(),
        NodeResource::new(8, 16 << 30, 100 << 30)
    );
}

#[test]
fn test_task_table() {
    let (_stack, gm) = init_table_test();

    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();

    let error = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            999,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("task required slots(999) larger than cpu count"),
        "{error}"
    );

    let time_before_create = now_secs();
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "test_keyspace",
            4,
            "aaa",
            12,
            &ExtraParams {
                manual_recovery: true,
                ..ExtraParams::default()
            },
            b"testmeta",
        )
        .unwrap();
    assert_eq!(id, 1);

    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.id, 1);
    assert_eq!(task.base.key, "key1");
    assert_eq!(task.base.tp, tp("test"));
    assert_eq!(task.base.state, TASK_STATE_PENDING);
    assert_eq!(task.base.priority, NORMAL_PRIORITY);
    assert_eq!(task.base.required_slots, 4);
    assert_eq!(task.base.step, STEP_INIT);
    assert_eq!(task.base.target_scope, "aaa");
    assert_eq!(task.base.max_node_count, 12);
    assert!(task.base.extra_params.manual_recovery);
    assert_eq!(task.base.keyspace, "test_keyspace");
    assert_eq!(task.meta, b"testmeta");
    assert!(task.base.create_time >= time_before_create);
    assert_eq!(task.start_time, go_zero_time());
    assert_eq!(task.state_update_time, go_zero_time());
    assert!(task.error.is_none());

    let task2 = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), 1)
        .unwrap();
    assert_eq!(format!("{task:?}"), format!("{task2:?}"));

    let tasks_base3 = gm
        .get_task_bases_in_states(
            &tidb_gocontext::Context::background(),
            &[TASK_STATE_PENDING],
        )
        .unwrap();
    assert_eq!(tasks_base3.len(), 1);
    assert_eq!(format!("{:?}", task.base), format!("{:?}", tasks_base3[0]));

    let tasks_base4 = gm
        .get_task_bases_in_states(
            &tidb_gocontext::Context::background(),
            &[TASK_STATE_PENDING, TASK_STATE_RUNNING],
        )
        .unwrap();
    assert_eq!(tasks_base4.len(), 1);
    assert_eq!(format!("{:?}", task.base), format!("{:?}", tasks_base4[0]));

    gm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &[],
    )
    .unwrap();

    let task5 = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task5.base.state, TASK_STATE_RUNNING);

    let task6 = gm
        .get_task_by_key(&tidb_gocontext::Context::background(), "key1")
        .unwrap();
    assert_eq!(task5.base.state, task6.base.state);

    // test cannot insert task with dup key
    let error = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test2"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test2",
        )
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "[kv:1062]Duplicate entry 'key1' for key 'tidb_global_task.task_key'"
    );

    // test cancel task
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key2",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    assert!(
        !testutil::is_task_cancelling(&tidb_gocontext::Context::background(), &gm, id).unwrap()
    );
    gm.cancel_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert!(testutil::is_task_cancelling(&tidb_gocontext::Context::background(), &gm, id).unwrap());

    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key-fail",
            &tp("test2"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test2",
        )
        .unwrap();
    // state not right, update nothing
    gm.fail_task(
        &tidb_gocontext::Context::background(),
        id,
        &TASK_STATE_RUNNING,
        Some(&err("test error")),
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_PENDING);
    assert!(task.error.is_none());
    let cur_time = now_secs();
    gm.fail_task(
        &tidb_gocontext::Context::background(),
        id,
        &TASK_STATE_PENDING,
        Some(&err("test error")),
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_FAILED);
    assert!(task
        .error
        .as_ref()
        .unwrap()
        .to_string()
        .contains("test error"));
    let end_time =
        testutil::get_task_end_time(&tidb_gocontext::Context::background(), &gm, id).unwrap();
    assert!(end_time - cur_time <= Local::now().fixed_offset() - cur_time);
    assert!(end_time >= cur_time);

    // succeed a pending task, no effect
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key-success",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    gm.succeed_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_PENDING, STEP_INIT);
    // succeed a running task
    gm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &[],
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_RUNNING, STEP_ONE);
    let start_time = now_secs();
    gm.succeed_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_SUCCEED, STEP_DONE);
    assert!(task.state_update_time >= start_time);

    // reverted a pending task, no effect
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key-reverted",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    gm.reverted_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_PENDING, STEP_INIT);
    // reverted a reverting task
    gm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &[],
    )
    .unwrap();
    let mut task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_RUNNING, STEP_ONE);
    task.base.state = TASK_STATE_REVERTING;
    gm.revert_task(
        &tidb_gocontext::Context::background(),
        task.base.id,
        &TASK_STATE_RUNNING,
        Some(&err("test error")),
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_REVERTING);
    assert!(task
        .error
        .as_ref()
        .unwrap()
        .to_string()
        .contains("test error"));
    gm.reverted_task(&tidb_gocontext::Context::background(), task.base.id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_REVERTED);

    // paused
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key-paused",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    gm.paused_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let mut task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_PENDING, STEP_INIT);
    // reverted a reverting task
    task.base.state = TASK_STATE_PAUSING;
    let found = gm
        .pause_task(&tidb_gocontext::Context::background(), &task.base.key)
        .unwrap();
    assert!(found);
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_PAUSING);
    gm.paused_task(&tidb_gocontext::Context::background(), task.base.id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_PAUSED);
}

/// Go `checkAfterSwitchStep`.
fn check_after_switch_step(
    start_time: DateTime<FixedOffset>,
    task: &Task,
    subtasks: &[Subtask],
    step: Step,
) {
    let tm = tidb_dxf_storage::get_task_manager().unwrap();

    check_task_state_step(task, &TASK_STATE_RUNNING, step);
    assert!(task.start_time >= start_time);
    assert!(task.state_update_time >= start_time);
    let mut got_subtasks = tm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            task.base.id,
            task.base.step,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(got_subtasks.len(), subtasks.len());
    got_subtasks.sort_by_key(|subtask| subtask.base.ordinal);
    for (i, subtask) in got_subtasks.iter().enumerate() {
        assert_eq!(subtask.meta, i.to_string().into_bytes());
        assert_eq!(subtask.base.ordinal, i as isize + 1);
        assert_eq!(subtask.base.concurrency, 11);
        assert_eq!(subtask.base.exec_id, ":4000");
        assert_eq!(subtask.base.tp, TASK_TYPE_EXAMPLE);
        assert!(subtask.base.create_time >= start_time);
    }
}

/// Go's three example subtasks of a step: metas "0".."2", ordinals 1..3.
fn new_subtasks(step: Step, task_id: i64) -> Vec<Subtask> {
    (0..3)
        .map(|i| {
            Subtask::new(
                step,
                task_id,
                TASK_TYPE_EXAMPLE,
                ":4000",
                11,
                i.to_string().into_bytes(),
                i + 1,
            )
        })
        .collect()
}

/// Go `TestGetActiveTaskCountsByKeyspace`.
#[test]
fn test_get_active_task_counts_by_keyspace() {
    let (_stack, gm) = init_table_test();
    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();

    let summary = gm
        .get_active_task_counts_by_keyspace(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(summary.total, 0);
    assert!(summary.per_keyspace.is_empty());

    gm.create_task(
        &tidb_gocontext::Context::background(),
        "key-ks1-1",
        &tp("test"),
        "ks1",
        1,
        "",
        0,
        &ExtraParams::default(),
        b"test",
    )
    .unwrap();
    gm.create_task(
        &tidb_gocontext::Context::background(),
        "key-ks1-2",
        &tp("test"),
        "ks1",
        1,
        "",
        0,
        &ExtraParams::default(),
        b"test",
    )
    .unwrap();
    gm.create_task(
        &tidb_gocontext::Context::background(),
        "key-ks2-1",
        &tp("test"),
        "ks2",
        1,
        "",
        0,
        &ExtraParams::default(),
        b"test",
    )
    .unwrap();

    let summary = gm
        .get_active_task_counts_by_keyspace(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(summary.total, 3);
    assert_eq!(summary.per_keyspace["ks1"], 2);
    assert_eq!(summary.per_keyspace["ks2"], 1);
}

/// Go `TestSwitchTaskStep`.
#[test]
fn test_switch_task_step() {
    let (stack, tm) = init_table_test();
    let mut tk = stack.factory.open_session(session_context(301)).unwrap();

    tm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let task_id = tm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    let mut task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_PENDING, STEP_INIT);
    let subtasks_step_one = new_subtasks(STEP_ONE, task_id);
    let start_time = now_secs();
    task.meta = b"changed meta".to_vec();
    tm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &subtasks_step_one,
    )
    .unwrap();
    let mut task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    assert_eq!(task.meta, b"changed meta");
    check_after_switch_step(start_time, &task, &subtasks_step_one, STEP_ONE);
    // switch step again, no effect
    // some fields are changed in prev call, change back.
    task.base.state = TASK_STATE_PENDING;
    task.base.step = STEP_INIT;
    tm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &subtasks_step_one,
    )
    .unwrap();
    let task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    check_after_switch_step(start_time, &task, &subtasks_step_one, STEP_ONE);
    // switch step to step two
    std::thread::sleep(Duration::from_secs(1));
    let task_start_time = task.start_time;
    let subtasks_step_two = new_subtasks(STEP_TWO, task_id);
    rows(&mut tk, "set tidb_mem_quota_query = 1024");
    tm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_TWO,
        &subtasks_step_two,
    )
    .unwrap();
    assert_eq!(
        displayed(rows(&mut tk, "select @@tidb_mem_quota_query")),
        [["1024"]]
    );
    let task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    // start time should not change
    assert_eq!(task.start_time, task_start_time);
    check_after_switch_step(start_time, &task, &subtasks_step_two, STEP_TWO);

    // prepare transition persists fields and exposes zero-row CAS
    let prepare_task_id = tm
        .create_task(
            &tidb_gocontext::Context::background(),
            "prepare-key",
            &tp("test"),
            "",
            1,
            "",
            1,
            &ExtraParams::default(),
            b"init-meta",
        )
        .unwrap();
    let mut prepare_task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), prepare_task_id)
        .unwrap();
    check_task_state_step(&prepare_task, &TASK_STATE_PENDING, STEP_INIT);

    prepare_task.meta = br#"{"prepare":"done"}"#.to_vec();
    prepare_task.base.required_slots = 8;
    prepare_task.base.max_node_count = 6;
    prepare_task.base.extra_params = ExtraParams {
        manual_recovery: true,
        prepare_mode: PREPARE_MODE_REQUIRED,
        ..ExtraParams::default()
    };
    let switch_time = now_secs();
    assert!(tm
        .switch_task_step_after_prepare(&tidb_gocontext::Context::background(), &prepare_task)
        .unwrap());

    let persisted_task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), prepare_task_id)
        .unwrap();
    check_task_state_step(&persisted_task, &TASK_STATE_PENDING, STEP_PREPARED);
    assert_eq!(persisted_task.meta, br#"{"prepare":"done"}"#);
    assert_eq!(persisted_task.base.required_slots, 8);
    assert_eq!(persisted_task.base.max_node_count, 6);
    assert_eq!(
        format!("{:?}", persisted_task.base.extra_params),
        format!("{:?}", ExtraParams::default())
    );
    assert_eq!(persisted_task.start_time, go_zero_time());
    assert!(persisted_task.state_update_time >= switch_time);
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!("select count(1) from mysql.tidb_background_subtask where task_key = '{prepare_task_id}'")
        )),
        [["0"]]
    );

    prepare_task.meta = br#"{"prepare":"stale-owner"}"#.to_vec();
    prepare_task.base.required_slots = 99;
    prepare_task.base.max_node_count = 99;
    prepare_task.base.extra_params = ExtraParams {
        prepare_mode: PREPARE_MODE_DISABLED,
        ..ExtraParams::default()
    };
    assert!(!tm
        .switch_task_step_after_prepare(&tidb_gocontext::Context::background(), &prepare_task)
        .unwrap());

    let persisted_task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), prepare_task_id)
        .unwrap();
    assert_eq!(persisted_task.meta, br#"{"prepare":"done"}"#);
    assert_eq!(persisted_task.base.required_slots, 8);
    assert_eq!(persisted_task.base.max_node_count, 6);
    assert_eq!(
        format!("{:?}", persisted_task.base.extra_params),
        format!("{:?}", ExtraParams::default())
    );
}

/// Go `TestGetSubtaskSummaries`.
#[test]
fn test_get_subtask_summaries() {
    let (stack, tm) = init_table_test();
    let mut tk = stack.factory.open_session(session_context(302)).unwrap();

    tm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let task_id = tm
        .create_task(
            &tidb_gocontext::Context::background(),
            "test",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    let subtasks = new_subtasks(STEP_ONE, task_id);

    let task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    tm.switch_task_step_in_batch(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &subtasks,
    )
    .unwrap();

    let summary = tidb_dxf_execute::SubtaskSummary::default();
    summary
        .row_cnt
        .store(100, std::sync::atomic::Ordering::Relaxed);
    summary
        .processed
        .store(200, std::sync::atomic::Ordering::Relaxed);
    let bytes = tidb_stringutil::go_json_marshal(&summary);

    rows(
        &mut tk,
        &format!(
            "update mysql.tidb_background_subtask set summary = '{bytes}' where task_key = '{}'",
            task.base.id
        ),
    );
    let summaries = tm
        .get_all_subtask_summary_by_step(
            &tidb_gocontext::Context::background(),
            subtasks[0].base.task_id,
            STEP_ONE,
        )
        .unwrap();
    assert_eq!(summaries.len(), subtasks.len());
    for summary in &summaries {
        assert_eq!(
            summary.row_cnt.load(std::sync::atomic::Ordering::Relaxed),
            100
        );
        assert_eq!(
            summary.processed.load(std::sync::atomic::Ordering::Relaxed),
            200
        );
    }

    // If the JSON value is wrong, we still get an empty summary.
    // This can only happen if the summary field is manually updated.
    // It's acceptable, as the correct summary will be set by the executor later.
    rows(
        &mut tk,
        &format!(
            r#"update mysql.tidb_background_subtask set summary = '{{"wrong_key": 123}}' where task_key = '{}'"#,
            task.base.id
        ),
    );
    let summaries = tm
        .get_all_subtask_summary_by_step(
            &tidb_gocontext::Context::background(),
            subtasks[0].base.task_id,
            STEP_ONE,
        )
        .unwrap();
    for summary in &summaries {
        assert_eq!(
            summary.row_cnt.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert_eq!(
            summary.processed.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }
}

/// Go's raw insert of one subtask, as another scheduler would.
fn insert_raw_subtask(session: &mut Session, subtask: &Subtask) {
    rows(
        session,
        &format!(
            "
\t\t\tinsert into mysql.tidb_background_subtask(
\t\t\t\tstep, task_key, exec_id, meta, state, type, concurrency, ordinal, create_time, checkpoint, summary)
\t\t\tvalues ({}, {}, '{}', '{}', '{}', {}, {}, {}, CURRENT_TIMESTAMP(), '{{}}', '{{}}')",
            subtask.base.step.0,
            subtask.base.task_id,
            subtask.base.exec_id,
            String::from_utf8_lossy(&subtask.meta),
            TASK_STATE_PENDING,
            type_2_int(&subtask.base.tp),
            subtask.base.concurrency,
            subtask.base.ordinal,
        ),
    );
}

/// Go `TestSwitchTaskStepInBatch`.
#[test]
fn test_switch_task_step_in_batch() {
    let (stack, tm) = init_table_test();
    let mut tk = stack.factory.open_session(session_context(303)).unwrap();

    tm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    // normal flow
    let prepare = |task_key: &str| {
        let task_id = tm
            .create_task(
                &tidb_gocontext::Context::background(),
                task_key,
                &tp("test"),
                "",
                4,
                "",
                0,
                &ExtraParams::default(),
                b"test",
            )
            .unwrap();
        let task = tm
            .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
            .unwrap();
        check_task_state_step(&task, &TASK_STATE_PENDING, STEP_INIT);
        (task, new_subtasks(STEP_ONE, task_id))
    };
    let start_time = now_secs();
    let (task1, subtasks1) = prepare("key1");
    tm.switch_task_step_in_batch(
        &tidb_gocontext::Context::background(),
        &task1,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &subtasks1,
    )
    .unwrap();
    let task1 = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task1.base.id)
        .unwrap();
    check_after_switch_step(start_time, &task1, &subtasks1, STEP_ONE);

    // mock another scheduler inserted some subtasks
    tidb_failpoint::enable(
        "github.com/pingcap/tidb/pkg/dxf/framework/storage/waitBeforeInsertSubtasks",
        "1*return(true)",
    )
    .unwrap();
    let (task2, subtasks2) = prepare("key2");
    let other = {
        let factory = Arc::clone(&stack.factory);
        let subtask = subtasks2[0].clone();
        std::thread::spawn(move || {
            tidb_dxf_storage::TEST_CHANNEL.0.send(()).unwrap();
            let mut tk2 = factory.open_session(session_context(304)).unwrap();
            insert_raw_subtask(&mut tk2, &subtask);
            tidb_dxf_storage::TEST_CHANNEL.0.send(()).unwrap();
        })
    };
    let error = tm
        .switch_task_step_in_batch(
            &tidb_gocontext::Context::background(),
            &task2,
            &TASK_STATE_RUNNING,
            STEP_ONE,
            &subtasks2,
        )
        .unwrap_err();
    other.join().unwrap();
    tidb_failpoint::disable(
        "github.com/pingcap/tidb/pkg/dxf/framework/storage/waitBeforeInsertSubtasks",
    );
    assert!(
        matches!(&error, tidb_dxf_storage::StorageError::Terror(t_err) if *t_err == *tidb_kv::kv_errors::ERR_KEY_EXISTS),
        "{error:?}"
    );
    let task2 = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task2.base.id)
        .unwrap();
    check_task_state_step(&task2, &TASK_STATE_PENDING, STEP_INIT);
    let got_subtasks = tm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            task2.base.id,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(got_subtasks.len(), 1);
    // run again, should success
    tm.switch_task_step_in_batch(
        &tidb_gocontext::Context::background(),
        &task2,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &subtasks2,
    )
    .unwrap();
    let task2 = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), task2.base.id)
        .unwrap();
    check_after_switch_step(start_time, &task2, &subtasks2, STEP_ONE);

    // mock subtasks unstable
    let (task3, subtasks3) = prepare("key3");
    for subtask in &subtasks3[..2] {
        insert_raw_subtask(&mut tk, subtask);
    }
    let error = tm
        .switch_task_step_in_batch(
            &tidb_gocontext::Context::background(),
            &task3,
            &TASK_STATE_RUNNING,
            STEP_ONE,
            &subtasks3[..1],
        )
        .unwrap_err();
    assert!(error.is(&tidb_dxf_storage::StorageError::UnstableSubtasks));
    assert!(error.to_string().contains("expected 1, got 2"), "{error}");

    // Go master e04f0af14ed: reconcile conflicting pending exec_id from a
    // concurrent/previous scheduler before making the step runnable, and
    // ignore stale schedulers after switch.
    let ctx = tidb_gocontext::Context::background();
    let (task4, subtasks4) = prepare("key4");
    let mut conflicting = subtasks4[0].clone();
    conflicting.base.exec_id = ":4001".to_owned();
    insert_raw_subtask(&mut tk, &conflicting);
    tm.switch_task_step_in_batch(&ctx, &task4, &TASK_STATE_RUNNING, STEP_ONE, &subtasks4)
        .unwrap();
    let task4_after = tm.get_task_by_id(&ctx, task4.base.id).unwrap();
    check_after_switch_step(start_time, &task4_after, &subtasks4, STEP_ONE);

    // A stale scheduler retrying SwitchTaskStepInBatch with old task state/step
    // must not overwrite the winning scheduler's subtask assignments.
    let stale_subtasks: Vec<Subtask> = subtasks4
        .iter()
        .map(|st| {
            let mut cp = st.clone();
            cp.base.exec_id = ":4001".to_owned();
            cp
        })
        .collect();
    tm.switch_task_step_in_batch(&ctx, &task4, &TASK_STATE_RUNNING, STEP_ONE, &stale_subtasks)
        .unwrap();
    check_after_switch_step(start_time, &task4_after, &subtasks4, STEP_ONE);

    // Reconciling large-metadata pending subtasks across transactions must stay
    // within TxnTotalSizeLimit when all individually valid rows move to a new node.
    let (task6, _) = prepare("key6");
    let large_subtasks: Vec<Subtask> = (0..3u8)
        .map(|i| {
            Subtask::new(
                STEP_ONE,
                task6.base.id,
                TASK_TYPE_EXAMPLE,
                ":4000",
                11,
                vec![b'a' + i; 70 * 1024],
                i as isize + 1,
            )
        })
        .collect();
    for st in &large_subtasks {
        let mut on_other = st.clone();
        on_other.base.exec_id = ":4001".to_owned();
        insert_raw_subtask(&mut tk, &on_other);
    }
    let old_txn_limit = tidb_kv::txn_total_size_limit();
    tidb_kv::set_txn_total_size_limit(128 * 1024);
    let result =
        tm.switch_task_step_in_batch(&ctx, &task6, &TASK_STATE_RUNNING, STEP_ONE, &large_subtasks);
    tidb_kv::set_txn_total_size_limit(old_txn_limit);
    result.unwrap();
    let task6_after = tm.get_task_by_id(&ctx, task6.base.id).unwrap();
    check_task_state_step(&task6_after, &TASK_STATE_RUNNING, STEP_ONE);
    let got_large = tm
        .get_all_subtasks_by_step_and_state(&ctx, task6.base.id, STEP_ONE, &SUBTASK_STATE_PENDING)
        .unwrap();
    assert_eq!(got_large.len(), large_subtasks.len());
    for st in &got_large {
        assert_eq!(st.base.exec_id, ":4000");
        assert_eq!(st.meta.len(), 70 * 1024);
    }
}

/// Go `TestGetTopUnfinishedTasks`.
#[test]
fn test_get_top_unfinished_tasks() {
    let (_stack, gm) = init_table_test();

    let restore = set_max_concurrent_task_for_test(4);
    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let task_states = [
        TASK_STATE_SUCCEED,
        TASK_STATE_PENDING,
        TASK_STATE_RUNNING,
        TASK_STATE_REVERTING,
        TASK_STATE_CANCELLING,
        TASK_STATE_PAUSING,  // key/5
        TASK_STATE_RESUMING, // key/6
        TASK_STATE_FAILED,
        TASK_STATE_PENDING,
        TASK_STATE_PENDING,
        TASK_STATE_PENDING,
        TASK_STATE_PENDING,
        TASK_STATE_MODIFYING,
    ];
    for (i, state) in task_states.iter().enumerate() {
        let task_key = format!("key/{i}");
        gm.create_task(
            &tidb_gocontext::Context::background(),
            &task_key,
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
        let state = state.to_string();
        gm.execute_sql_with_new_session(
            &tidb_gocontext::Context::background(),
            "
\t\t\t\tupdate mysql.tidb_global_task set state = %? where task_key = %?",
            &[
                tidb_sqlescape::SqlArg::String(state.as_bytes()),
                tidb_sqlescape::SqlArg::String(task_key.as_bytes()),
            ],
        )
        .unwrap();
    }
    // adjust task order
    gm.execute_sql_with_new_session(
        &tidb_gocontext::Context::background(),
        "
\t\t\t\tupdate mysql.tidb_global_task set create_time = current_timestamp",
        &[],
    )
    .unwrap();
    gm.execute_sql_with_new_session(
        &tidb_gocontext::Context::background(),
        "
\t\t\t\tupdate mysql.tidb_global_task
\t\t\t\tset create_time = timestampadd(minute, -10, current_timestamp)
\t\t\t\twhere task_key = 'key/5'",
        &[],
    )
    .unwrap();
    gm.execute_sql_with_new_session(
        &tidb_gocontext::Context::background(),
        "
\t\t\t\tupdate mysql.tidb_global_task set priority = 100 where task_key = 'key/6'",
        &[],
    )
    .unwrap();
    let rs = gm
        .execute_sql_with_new_session(
            &tidb_gocontext::Context::background(),
            "
\t\t\t\tselect count(1) from mysql.tidb_global_task",
            &[],
        )
        .unwrap();
    assert_eq!(displayed(rs), [["13"]]);
    let get_task_keys = |tasks: &[TaskBase]| {
        tasks
            .iter()
            .map(|task| task.key.clone())
            .collect::<Vec<_>>()
    };
    let tasks = gm
        .get_top_unfinished_tasks(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(tasks.len(), 8);
    assert_eq!(
        get_task_keys(&tasks),
        ["key/6", "key/5", "key/1", "key/2", "key/3", "key/4", "key/8", "key/9"]
    );

    let restore_max_concurrent_task = set_max_concurrent_task_for_test(6);
    let tasks = gm
        .get_top_unfinished_tasks(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(tasks.len(), 11);
    assert_eq!(
        get_task_keys(&tasks),
        [
            "key/6", "key/5", "key/1", "key/2", "key/3", "key/4", "key/8", "key/9", "key/10",
            "key/11", "key/12"
        ]
    );
    restore_max_concurrent_task();

    let restore_max_concurrent_task = set_max_concurrent_task_for_test(3);
    let tasks = gm
        .get_top_no_need_resource_tasks(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(get_task_keys(&tasks), ["key/5", "key/3", "key/4", "key/12"]);
    restore_max_concurrent_task();

    let restore_max_concurrent_task = set_max_concurrent_task_for_test(1);
    let tasks = gm
        .get_top_no_need_resource_tasks(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(get_task_keys(&tasks), ["key/5", "key/3"]);
    restore_max_concurrent_task();
    restore();
}

/// Go `TestGetUsedSlotsOnNodesAndBusyNodes`.
#[test]
fn test_get_used_slots_on_nodes_and_busy_nodes() {
    let (_stack, sm) = init_table_test();

    testutil::insert_subtask(
        &sm,
        1,
        STEP_ONE,
        "tidb-1",
        Some(b""),
        &SUBTASK_STATE_RUNNING,
        &tp("test"),
        12,
    );
    testutil::insert_subtask(
        &sm,
        1,
        STEP_ONE,
        "tidb-2",
        Some(b""),
        &SUBTASK_STATE_PENDING,
        &tp("test"),
        12,
    );
    testutil::insert_subtask(
        &sm,
        2,
        STEP_ONE,
        "tidb-2",
        Some(b""),
        &SUBTASK_STATE_PENDING,
        &tp("test"),
        8,
    );
    testutil::insert_subtask(
        &sm,
        3,
        STEP_ONE,
        "tidb-3",
        Some(b""),
        &SUBTASK_STATE_PENDING,
        &tp("test"),
        8,
    );
    testutil::insert_subtask(
        &sm,
        4,
        STEP_ONE,
        "tidb-3",
        Some(b""),
        &SUBTASK_STATE_FAILED,
        &tp("test"),
        8,
    );
    testutil::insert_subtask(
        &sm,
        5,
        STEP_ONE,
        "tidb-4",
        Some(b""),
        &SUBTASK_STATE_FAILED,
        &tp("test"),
        8,
    );

    let slots_on_nodes = sm
        .get_used_slots_on_nodes(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(
        slots_on_nodes,
        [
            ("tidb-1".to_owned(), 12),
            ("tidb-2".to_owned(), 20),
            ("tidb-3".to_owned(), 8)
        ]
        .into_iter()
        .collect()
    );

    let mut busy_nodes = sm
        .get_busy_nodes(&tidb_gocontext::Context::background())
        .unwrap();
    busy_nodes.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(
        busy_nodes
            .iter()
            .map(|node| (node.id.as_str(), node.is_owner))
            .collect::<Vec<_>>(),
        [("tidb-1", false), ("tidb-2", false), ("tidb-3", false)]
    );
}

/// Go `TestGetActiveSubtasks`.
#[test]
fn test_get_active_subtasks() {
    let (_stack, tm) = init_table_test();
    tm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let id = tm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    assert_eq!(id, 1);
    let task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();

    let subtasks: Vec<Subtask> = (0..3)
        .map(|i| {
            Subtask::new(
                STEP_ONE,
                id,
                tp("test"),
                format!("tidb{i}"),
                8,
                b"{}}".to_vec(),
                i + 1,
            )
        })
        .collect();
    tm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &subtasks,
    )
    .unwrap();
    tm.finish_subtask(&tidb_gocontext::Context::background(), "tidb0", 1, b"{}}")
        .unwrap();
    tm.start_subtask(&tidb_gocontext::Context::background(), 2, "tidb1")
        .unwrap();

    let mut active_subtasks = tm
        .get_active_subtasks(&tidb_gocontext::Context::background(), task.base.id)
        .unwrap();
    assert_eq!(active_subtasks.len(), 2);
    active_subtasks.sort_by_key(|subtask| subtask.id);
    assert_eq!(active_subtasks[0].id, 2);
    assert_eq!(active_subtasks[0].state, SUBTASK_STATE_RUNNING);
    assert_eq!(active_subtasks[1].id, 3);
    assert_eq!(active_subtasks[1].state, SUBTASK_STATE_PENDING);

    const ADJACENT_TASK_ID: i64 = 9007199254740992;
    const TARGET_TASK_ID: i64 = 9007199254740993;
    const LARGE_ID_EXEC: &str = "large-id-exec";
    testutil::insert_subtask(
        &tm,
        ADJACENT_TASK_ID,
        STEP_ONE,
        LARGE_ID_EXEC,
        None,
        &SUBTASK_STATE_PENDING,
        &TASK_TYPE_EXAMPLE,
        8,
    );
    testutil::insert_subtask(
        &tm,
        TARGET_TASK_ID,
        STEP_ONE,
        LARGE_ID_EXEC,
        None,
        &SUBTASK_STATE_PENDING,
        &TASK_TYPE_EXAMPLE,
        8,
    );

    let active_subtasks = tm
        .get_active_subtasks(&tidb_gocontext::Context::background(), TARGET_TASK_ID)
        .unwrap();
    assert_eq!(active_subtasks.len(), 1);
    assert_eq!(active_subtasks[0].task_id, TARGET_TASK_ID);

    let filtered_subtasks = tm
        .get_subtasks_by_exec_id_and_step_and_states(
            &tidb_gocontext::Context::background(),
            LARGE_ID_EXEC,
            TARGET_TASK_ID,
            STEP_ONE,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap();
    assert_eq!(filtered_subtasks.len(), 1);
    assert_eq!(filtered_subtasks[0].base.task_id, TARGET_TASK_ID);
}

/// Go `TestSubTaskTable`.
#[test]
fn test_sub_task_table() {
    let (_stack, sm) = init_table_test();
    let time_before_create = now_secs();
    sm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let id = sm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    assert_eq!(id, 1);
    let task = Task {
        base: TaskBase {
            id: 1,
            state: TASK_STATE_PENDING,
            step: STEP_INIT,
            ..TaskBase::default()
        },
        ..Task::default()
    };
    sm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &[Subtask::new(
            STEP_ONE,
            1,
            TASK_TYPE_EXAMPLE,
            "tidb1",
            11,
            b"test".to_vec(),
            1,
        )],
    )
    .unwrap();

    let nil_task = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "tidb2",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap();
    assert!(nil_task.is_none());

    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "tidb1",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask.base.step, STEP_ONE);
    assert_eq!(subtask.base.tp, TASK_TYPE_EXAMPLE);
    assert_eq!(subtask.base.task_id, 1);
    assert_eq!(subtask.base.state, SUBTASK_STATE_PENDING);
    assert_eq!(subtask.base.exec_id, "tidb1");
    assert_eq!(subtask.meta, b"test");
    assert_eq!(subtask.base.concurrency, 11);
    assert!(subtask.base.create_time >= time_before_create);
    assert_eq!(subtask.base.ordinal, 1);
    assert_eq!(subtask.base.start_time, go_zero_time());
    assert_eq!(subtask.update_time, go_zero_time());
    assert_eq!(subtask.summary, "{}");

    let subtask2 = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "tidb1",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap()
        .unwrap();
    assert_eq!(format!("{subtask:?}"), format!("{subtask2:?}"));

    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_ONE)
        .unwrap();
    assert_eq!(cnt_by_states.len(), 1);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_PENDING], 1);

    let ts = Local::now().fixed_offset();
    std::thread::sleep(Duration::from_secs(1));
    sm.start_subtask(&tidb_gocontext::Context::background(), 1, "tidb1")
        .unwrap();

    let error = sm
        .start_subtask(&tidb_gocontext::Context::background(), 1, "tidb2")
        .unwrap_err();
    assert!(error.is(&tidb_dxf_storage::StorageError::SubtaskNotFound));

    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "tidb1",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap();
    assert!(subtask.is_none());

    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "tidb1",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_RUNNING],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask.base.tp, TASK_TYPE_EXAMPLE);
    assert_eq!(subtask.base.task_id, 1);
    assert_eq!(subtask.base.state, SUBTASK_STATE_RUNNING);
    assert_eq!(subtask.base.exec_id, "tidb1");
    assert_eq!(subtask.meta, b"test");
    assert!(subtask.base.start_time >= ts);
    assert!(subtask.update_time >= ts);

    // check update time after state change to cancel
    std::thread::sleep(Duration::from_secs(1));
    sm.fail_subtask(
        &tidb_gocontext::Context::background(),
        "tidb1",
        1,
        Some(&err("mock err")),
    )
    .unwrap();
    let subtask2 = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "tidb1",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_FAILED],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask2.base.state, SUBTASK_STATE_FAILED);
    assert!(subtask2.update_time > subtask.update_time);

    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_ONE)
        .unwrap();
    assert_eq!(
        cnt_by_states
            .get(&SUBTASK_STATE_PENDING)
            .copied()
            .unwrap_or(0),
        0
    );

    testutil::delete_subtasks_by_task_id(&tidb_gocontext::Context::background(), &sm, 1).unwrap();

    testutil::create_sub_task(
        &sm,
        2,
        STEP_ONE,
        "tidb1",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );

    let subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            2,
            STEP_ONE,
            &SUBTASK_STATE_SUCCEED,
        )
        .unwrap();
    assert!(subtasks.is_empty());

    let subtasks =
        testutil::get_subtasks_by_task_id(&tidb_gocontext::Context::background(), &sm, 2).unwrap();
    assert_eq!(subtasks.len(), 1);
    let subtask_id = subtasks[0].base.id;
    sm.finish_subtask(
        &tidb_gocontext::Context::background(),
        "tidb1",
        subtask_id,
        &[],
    )
    .unwrap();

    let subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            2,
            STEP_ONE,
            &SUBTASK_STATE_SUCCEED,
        )
        .unwrap();
    assert_eq!(subtasks.len(), 1);

    let row_count = sm
        .get_subtask_row_count(&tidb_gocontext::Context::background(), 2, STEP_ONE)
        .unwrap();
    assert_eq!(row_count, 0);
    let summary = tidb_dxf_execute::SubtaskSummary::default();
    summary
        .row_cnt
        .store(100, std::sync::atomic::Ordering::Relaxed);
    sm.update_subtask_summary(&tidb_gocontext::Context::background(), subtask_id, &summary)
        .unwrap();
    let row_count = sm
        .get_subtask_row_count(&tidb_gocontext::Context::background(), 2, STEP_ONE)
        .unwrap();
    assert_eq!(row_count, 100);

    let get_subtask_base_slice =
        |sts: &[Subtask]| sts.iter().map(|st| st.base.clone()).collect::<Vec<_>>();
    // test UpdateSubtasksExecIDs
    // 1. update one subtask
    testutil::create_sub_task(
        &sm,
        5,
        STEP_ONE,
        "tidb1",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    let mut subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            5,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    subtasks[0].base.exec_id = "tidb2".to_owned();
    sm.update_subtasks_exec_ids(
        &tidb_gocontext::Context::background(),
        &get_subtask_base_slice(&subtasks),
    )
    .unwrap();
    let subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            5,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(subtasks[0].base.exec_id, "tidb2");
    // 2. update 2 subtasks
    testutil::create_sub_task(
        &sm,
        5,
        STEP_ONE,
        "tidb1",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    let mut subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            5,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    subtasks[0].base.exec_id = "tidb3".to_owned();
    sm.update_subtasks_exec_ids(
        &tidb_gocontext::Context::background(),
        &get_subtask_base_slice(&subtasks),
    )
    .unwrap();
    let subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            5,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(subtasks[0].base.exec_id, "tidb3");
    assert_eq!(subtasks[1].base.exec_id, "tidb1");
    // update fail
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        "tidb1",
        subtasks[0].base.id,
        &SUBTASK_STATE_RUNNING,
        None,
    )
    .unwrap();
    let mut subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            5,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(subtasks[0].base.exec_id, "tidb3");
    subtasks[0].base.exec_id = "tidb2".to_owned();
    // update success
    sm.update_subtasks_exec_ids(
        &tidb_gocontext::Context::background(),
        &get_subtask_base_slice(&subtasks),
    )
    .unwrap();
    let subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            5,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(subtasks[0].base.exec_id, "tidb2");

    // test GetSubtaskErrors
    testutil::create_sub_task(
        &sm,
        7,
        STEP_ONE,
        "tidb1",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    let subtasks = sm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            7,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(subtasks.len(), 1);
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        "tidb1",
        subtasks[0].base.id,
        &SUBTASK_STATE_FAILED,
        Some(&err("test err")),
    )
    .unwrap();
    let subtask_errs = sm
        .get_subtask_errors(&tidb_gocontext::Context::background(), 7)
        .unwrap();
    assert_eq!(subtask_errs.len(), 1);
    assert!(subtask_errs[0]
        .as_ref()
        .unwrap()
        .to_string()
        .contains("test err"));
}

/// Go `TestBothTaskAndSubTaskTable`.
#[test]
fn test_both_task_and_sub_task_table() {
    let (_stack, sm) = init_table_test();
    sm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let id = sm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    assert_eq!(id, 1);

    let task = testutil::get_one_task(&tidb_gocontext::Context::background(), &sm)
        .unwrap()
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_PENDING);

    // isSubTaskRevert: false
    let sub_tasks = [
        Subtask::new(
            STEP_ONE,
            task.base.id,
            TASK_TYPE_EXAMPLE,
            "instance1",
            1,
            b"m1".to_vec(),
            1,
        ),
        Subtask::new(
            STEP_ONE,
            task.base.id,
            TASK_TYPE_EXAMPLE,
            "instance2",
            1,
            b"m2".to_vec(),
            2,
        ),
    ];
    sm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &sub_tasks,
    )
    .unwrap();

    let task = sm
        .get_task_by_id(&tidb_gocontext::Context::background(), 1)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_RUNNING);

    let subtask1 = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "instance1",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask1.base.id, 1);
    assert_eq!(subtask1.base.tp, TASK_TYPE_EXAMPLE);
    assert_eq!(subtask1.meta, b"m1");

    let subtask2 = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "instance2",
            1,
            STEP_ONE,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask2.base.id, 2);
    assert_eq!(subtask2.base.tp, TASK_TYPE_EXAMPLE);
    assert_eq!(subtask2.meta, b"m2");

    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_ONE)
        .unwrap();
    assert_eq!(cnt_by_states.len(), 1);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_PENDING], 2);
}

/// Go `TestGetSubtaskCntByStates`.
#[test]
fn test_get_subtask_cnt_by_states() {
    let (_stack, sm) = init_table_test();
    testutil::insert_subtask(
        &sm,
        1,
        STEP_ONE,
        "tidb1",
        None,
        &SUBTASK_STATE_PENDING,
        &tp("test"),
        1,
    );
    testutil::insert_subtask(
        &sm,
        1,
        STEP_ONE,
        "tidb1",
        None,
        &SUBTASK_STATE_PENDING,
        &tp("test"),
        1,
    );
    testutil::insert_subtask(
        &sm,
        1,
        STEP_ONE,
        "tidb1",
        None,
        &SUBTASK_STATE_RUNNING,
        &tp("test"),
        1,
    );
    testutil::insert_subtask(
        &sm,
        1,
        STEP_ONE,
        "tidb1",
        None,
        &SUBTASK_STATE_SUCCEED,
        &tp("test"),
        1,
    );
    testutil::insert_subtask(
        &sm,
        1,
        STEP_ONE,
        "tidb1",
        None,
        &SUBTASK_STATE_FAILED,
        &tp("test"),
        1,
    );
    testutil::insert_subtask(
        &sm,
        1,
        STEP_TWO,
        "tidb1",
        None,
        &SUBTASK_STATE_FAILED,
        &tp("test"),
        1,
    );
    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_ONE)
        .unwrap();
    assert_eq!(cnt_by_states.len(), 4);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_PENDING], 2);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_RUNNING], 1);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_SUCCEED], 1);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_FAILED], 1);
    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_TWO)
        .unwrap();
    assert_eq!(cnt_by_states.len(), 1);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_FAILED], 1);

    let task_id = 2;
    let failed_with_err =
        testutil::create_sub_task(&sm, task_id, STEP_ONE, "tidb1", None, &TASK_TYPE_EXAMPLE, 1);
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        "tidb1",
        failed_with_err,
        &SUBTASK_STATE_FAILED,
        Some(&err("subtask failed")),
    )
    .unwrap();
    let failed_without_err =
        testutil::create_sub_task(&sm, task_id, STEP_ONE, "tidb2", None, &TASK_TYPE_EXAMPLE, 1);
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        "tidb2",
        failed_without_err,
        &SUBTASK_STATE_FAILED,
        None,
    )
    .unwrap();
    let canceled_without_err =
        testutil::create_sub_task(&sm, task_id, STEP_ONE, "tidb3", None, &TASK_TYPE_EXAMPLE, 1);
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        "tidb3",
        canceled_without_err,
        &SUBTASK_STATE_CANCELED,
        None,
    )
    .unwrap();

    let (cnt_by_states, sub_task_errs) = sm
        .get_subtask_state_cnt_and_errors_by_step(
            &tidb_gocontext::Context::background(),
            task_id,
            STEP_ONE,
        )
        .unwrap();
    assert_eq!(cnt_by_states[&SUBTASK_STATE_FAILED], 2);
    assert_eq!(cnt_by_states[&SUBTASK_STATE_CANCELED], 1);
    assert_eq!(sub_task_errs.len(), 1);
    assert!(sub_task_errs[0].to_string().contains("subtask failed"));
}

fn node(id: &str, role: &str, cpu_count: isize) -> ManagedNode {
    ManagedNode {
        id: id.to_owned(),
        role: role.to_owned(),
        cpu_count,
    }
}

/// Go `TestDistFrameworkMeta`.
#[test]
fn test_dist_framework_meta() {
    use tidb_dxf_storage::{get_node_resource, set_node_resource};

    let (_stack, sm) = init_table_test();
    let origin_node_resource = get_node_resource();

    // when no node
    let error = sm
        .get_cpu_count_of_node(&tidb_gocontext::Context::background())
        .unwrap_err();
    assert!(error.to_string().contains("no managed nodes"), "{error}");
    set_node_resource(NodeResource::new(0, 0, 0));
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4000",
        "background",
    )
    .unwrap();
    let error = sm
        .get_cpu_count_of_node(&tidb_gocontext::Context::background())
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no managed node have enough resource"),
        "{error}"
    );

    set_node_resource(NodeResource::new(100, 100, 100));
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4000",
        "background",
    )
    .unwrap();
    set_node_resource(NodeResource::new(8, 8, 100));
    sm.init_meta(&tidb_gocontext::Context::background(), ":4001", "")
        .unwrap();
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4002",
        "background",
    )
    .unwrap();
    assert_eq!(
        sm.get_all_nodes(&tidb_gocontext::Context::background())
            .unwrap(),
        [
            node(":4000", "background", 100),
            node(":4001", "", 8),
            node(":4002", "background", 8)
        ]
    );

    set_node_resource(NodeResource::new(100, 100, 100));
    sm.init_meta(&tidb_gocontext::Context::background(), ":4002", "")
        .unwrap();
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4003",
        "background",
    )
    .unwrap();

    assert_eq!(
        sm.get_all_nodes(&tidb_gocontext::Context::background())
            .unwrap(),
        [
            node(":4000", "background", 100),
            node(":4001", "", 8),
            node(":4002", "", 100),
            node(":4003", "background", 100),
        ]
    );
    assert_eq!(
        sm.get_cpu_count_of_node(&tidb_gocontext::Context::background())
            .unwrap(),
        100
    );

    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4002",
        "background",
    )
    .unwrap();

    sm.delete_dead_nodes(
        &tidb_gocontext::Context::background(),
        &[":4000".to_owned()],
    )
    .unwrap();
    assert_eq!(
        sm.get_all_nodes(&tidb_gocontext::Context::background())
            .unwrap(),
        [
            node(":4001", "", 8),
            node(":4002", "background", 100),
            node(":4003", "background", 100)
        ]
    );

    sm.delete_dead_nodes(
        &tidb_gocontext::Context::background(),
        &[":4003".to_owned()],
    )
    .unwrap();
    assert_eq!(
        sm.get_all_nodes(&tidb_gocontext::Context::background())
            .unwrap(),
        [node(":4001", "", 8), node(":4002", "background", 100)]
    );

    sm.delete_dead_nodes(
        &tidb_gocontext::Context::background(),
        &[":4002".to_owned()],
    )
    .unwrap();
    assert_eq!(
        sm.get_all_nodes(&tidb_gocontext::Context::background())
            .unwrap(),
        [node(":4001", "", 8)]
    );
    assert_eq!(
        sm.get_cpu_count_of_node(&tidb_gocontext::Context::background())
            .unwrap(),
        8
    );

    sm.recover_meta(
        &tidb_gocontext::Context::background(),
        ":4002",
        "background",
    )
    .unwrap();
    assert_eq!(
        sm.get_all_nodes(&tidb_gocontext::Context::background())
            .unwrap(),
        [node(":4001", "", 8), node(":4002", "background", 100)]
    );
    // should not reset role
    sm.recover_meta(&tidb_gocontext::Context::background(), ":4002", "")
        .unwrap();
    assert_eq!(
        sm.get_all_nodes(&tidb_gocontext::Context::background())
            .unwrap(),
        [node(":4001", "", 8), node(":4002", "background", 100)]
    );

    set_node_resource(NodeResource::new(100, 100, 100));
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4000",
        "background",
    )
    .unwrap();
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4001",
        "background",
    )
    .unwrap();
    set_node_resource(NodeResource::new(8, 8, 100));
    sm.init_meta(&tidb_gocontext::Context::background(), ":4002", "")
        .unwrap();
    sm.init_meta(&tidb_gocontext::Context::background(), ":4003", "")
        .unwrap();
    assert_eq!(
        sm.get_cpu_count_of_node(&tidb_gocontext::Context::background())
            .unwrap(),
        100
    );
    assert_eq!(
        sm.get_cpu_count_of_node_by_role(&tidb_gocontext::Context::background(), "")
            .unwrap(),
        8
    );
    assert_eq!(
        sm.get_cpu_count_of_node_by_role(&tidb_gocontext::Context::background(), "background")
            .unwrap(),
        100
    );

    set_node_resource(NodeResource::new(5, 5, 100));
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        ":4004",
        "background",
    )
    .unwrap();
    let limited_node = sm
        .get_all_nodes(&tidb_gocontext::Context::background())
        .unwrap()
        .into_iter()
        .find(|n| n.id == ":4004")
        .unwrap_or_default();
    assert_eq!(limited_node, node(":4004", "background", 5));

    set_node_resource(NodeResource::new(1, 1, 100));
    sm.recover_meta(&tidb_gocontext::Context::background(), ":4004", "")
        .unwrap();
    let limited_node = sm
        .get_all_nodes(&tidb_gocontext::Context::background())
        .unwrap()
        .into_iter()
        .find(|n| n.id == ":4004")
        .unwrap_or_default();
    assert_eq!(limited_node, node(":4004", "background", 1));

    set_node_resource(origin_node_resource);
}

/// Go `TestSubtaskHistoryTable`.
#[test]
fn test_subtask_history_table() {
    let (_stack, sm) = init_table_test();

    const TASK_ID: i64 = 1;
    const TASK_ID2: i64 = 2;
    const TIDB1: &str = "tidb1";
    const TIDB2: &str = "tidb2";
    const TIDB3: &str = "tidb3";
    const META: &[u8] = b"test";
    const FINISHED_META: &[u8] = b"finished";

    let sub_task1 = testutil::create_sub_task(
        &sm,
        TASK_ID,
        STEP_INIT,
        TIDB1,
        Some(META),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    sm.finish_subtask(
        &tidb_gocontext::Context::background(),
        TIDB1,
        sub_task1,
        FINISHED_META,
    )
    .unwrap();
    let sub_task2 = testutil::create_sub_task(
        &sm,
        TASK_ID,
        STEP_INIT,
        TIDB2,
        Some(META),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        TIDB2,
        sub_task2,
        &SUBTASK_STATE_CANCELED,
        None,
    )
    .unwrap();
    let sub_task3 = testutil::create_sub_task(
        &sm,
        TASK_ID,
        STEP_INIT,
        TIDB3,
        Some(META),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        TIDB3,
        sub_task3,
        &SUBTASK_STATE_FAILED,
        None,
    )
    .unwrap();

    assert_eq!(
        testutil::get_subtasks_by_task_id(&tidb_gocontext::Context::background(), &sm, TASK_ID)
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        testutil::get_subtasks_from_history(&tidb_gocontext::Context::background(), &sm).unwrap(),
        0
    );
    assert_eq!(
        sm.get_subtasks_with_history(&tidb_gocontext::Context::background(), TASK_ID, STEP_INIT)
            .unwrap()
            .len(),
        3
    );

    // test TransferSubTasks2History
    testutil::transfer_sub_tasks2_history(&tidb_gocontext::Context::background(), &sm, TASK_ID)
        .unwrap();

    assert!(testutil::get_subtasks_by_task_id(
        &tidb_gocontext::Context::background(),
        &sm,
        TASK_ID
    )
    .unwrap()
    .is_empty());
    assert_eq!(
        testutil::get_subtasks_from_history(&tidb_gocontext::Context::background(), &sm).unwrap(),
        3
    );
    assert_eq!(
        sm.get_subtasks_with_history(&tidb_gocontext::Context::background(), TASK_ID, STEP_INIT)
            .unwrap()
            .len(),
        3
    );

    // test GC history table.
    tidb_failpoint::enable_call(
        "github.com/pingcap/tidb/pkg/dxf/framework/storage/subtaskHistoryKeepSeconds",
        |interval| {
            *interval.downcast_mut::<i64>().unwrap() = 1;
        },
    )
    .unwrap();
    std::thread::sleep(Duration::from_secs(2));

    let sub_task4 = testutil::create_sub_task(
        &sm,
        TASK_ID2,
        STEP_INIT,
        TIDB1,
        Some(META),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        TIDB1,
        sub_task4,
        &SUBTASK_STATE_FAILED,
        None,
    )
    .unwrap();
    testutil::transfer_sub_tasks2_history(&tidb_gocontext::Context::background(), &sm, TASK_ID2)
        .unwrap();

    sm.gc_subtasks(&tidb_gocontext::Context::background())
        .unwrap();
    tidb_failpoint::disable(
        "github.com/pingcap/tidb/pkg/dxf/framework/storage/subtaskHistoryKeepSeconds",
    );

    assert_eq!(
        testutil::get_subtasks_from_history(&tidb_gocontext::Context::background(), &sm).unwrap(),
        1
    );
}

/// Go `TestTransferTasks2HistoryWithAdjacentLargeTaskIDs`.
#[test]
fn test_transfer_tasks2_history_with_adjacent_large_task_ids() {
    let (stack, tm) = init_table_test();
    let mut tk = stack.factory.open_session(session_context(305)).unwrap();
    tm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();

    // task_key is VARCHAR, so formatting task IDs as unquoted SQL integers makes TiDB
    // use a numeric comparison and cast task_key to DOUBLE. DOUBLE has 53 bits of
    // integer precision: 2^53 is exact, but 2^53+1 rounds to the same value. As a
    // result, task_key IN (9007199254740992) can also match the string
    // "9007199254740993", causing the adjacent task's subtask to be moved and deleted.
    // Quoting the IDs keeps the comparison in the string domain and avoids this collision.
    const FIRST_EXPECTED_TASK_ID: i64 = 1 << 53;
    rows(
        &mut tk,
        &format!("alter table mysql.tidb_global_task auto_increment = {FIRST_EXPECTED_TASK_ID}"),
    );
    let first_task_id = tm
        .create_task(
            &tidb_gocontext::Context::background(),
            "first-large-id",
            &TASK_TYPE_EXAMPLE,
            "",
            1,
            "",
            0,
            &ExtraParams::default(),
            b"first-original",
        )
        .unwrap();
    assert_eq!(first_task_id, FIRST_EXPECTED_TASK_ID);
    let second_task_id = tm
        .create_task(
            &tidb_gocontext::Context::background(),
            "second-large-id",
            &TASK_TYPE_EXAMPLE,
            "",
            1,
            "",
            0,
            &ExtraParams::default(),
            b"second-original",
        )
        .unwrap();
    assert_eq!(second_task_id, first_task_id + 1);

    let first_subtask_id = testutil::insert_subtask(
        &tm,
        first_task_id,
        STEP_ONE,
        "tidb1",
        Some(EMPTY_META),
        &SUBTASK_STATE_RUNNING,
        &TASK_TYPE_EXAMPLE,
        1,
    );
    let second_subtask_id = testutil::insert_subtask(
        &tm,
        second_task_id,
        STEP_ONE,
        "tidb1",
        Some(EMPTY_META),
        &SUBTASK_STATE_RUNNING,
        &TASK_TYPE_EXAMPLE,
        1,
    );
    let mut first_task = tm
        .get_task_by_id(&tidb_gocontext::Context::background(), first_task_id)
        .unwrap();
    first_task.meta = b"first-redacted".to_vec();
    tm.transfer_tasks2_history(&tidb_gocontext::Context::background(), &[first_task])
        .unwrap();

    assert_eq!(
        displayed(rows(
            &mut tk,
            "select id, meta from mysql.tidb_global_task_history order by id"
        )),
        [[first_task_id.to_string(), "first-redacted".to_owned()]]
    );
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!("select count(*) from mysql.tidb_global_task where id = {first_task_id}")
        )),
        [["0"]]
    );
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!("select meta from mysql.tidb_global_task where id = {second_task_id}")
        )),
        [["second-original"]]
    );
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!(
                "select count(*) from mysql.tidb_global_task_history where id = {second_task_id}"
            )
        )),
        [["0"]]
    );
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!("select count(*) from mysql.tidb_background_subtask_history where id = {first_subtask_id}")
        )),
        [["1"]]
    );
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!(
                "select task_key from mysql.tidb_background_subtask where id = {second_subtask_id}"
            )
        )),
        [[second_task_id.to_string()]]
    );
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!("select count(*) from mysql.tidb_background_subtask_history where id = {second_subtask_id}")
        )),
        [["0"]]
    );
}

/// Go `TestCleanupTasksAreBatchLimited`.
#[test]
fn test_cleanup_tasks_are_batch_limited() {
    let restore = set_task_cleanup_batch_size_for_test(2);
    let (_stack, gm) = init_table_test();
    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();

    let task_ids: Vec<i64> = (0..5)
        .map(|i| {
            gm.create_task(
                &tidb_gocontext::Context::background(),
                &format!("cleanup-batch-{i}"),
                &TASK_TYPE_EXAMPLE,
                "",
                1,
                "",
                0,
                &ExtraParams::default(),
                b"",
            )
            .unwrap()
        })
        .collect();

    let tasks: Vec<Task> = task_ids
        .iter()
        .map(|task_id| {
            gm.get_task_by_id(&tidb_gocontext::Context::background(), *task_id)
                .unwrap()
        })
        .collect();
    for (i, task) in tasks.iter().enumerate() {
        match i % 3 {
            0 => gm
                .fail_task(
                    &tidb_gocontext::Context::background(),
                    task.base.id,
                    &TASK_STATE_PENDING,
                    Some(&err("cleanup test")),
                )
                .unwrap(),
            1 => {
                gm.switch_task_step(
                    &tidb_gocontext::Context::background(),
                    task,
                    &TASK_STATE_RUNNING,
                    STEP_ONE,
                    &[],
                )
                .unwrap();
                gm.succeed_task(&tidb_gocontext::Context::background(), task.base.id)
                    .unwrap();
            }
            _ => {
                gm.switch_task_step(
                    &tidb_gocontext::Context::background(),
                    task,
                    &TASK_STATE_RUNNING,
                    STEP_ONE,
                    &[],
                )
                .unwrap();
                gm.revert_task(
                    &tidb_gocontext::Context::background(),
                    task.base.id,
                    &TASK_STATE_RUNNING,
                    None,
                )
                .unwrap();
                gm.reverted_task(&tidb_gocontext::Context::background(), task.base.id)
                    .unwrap();
            }
        }
    }
    let pending_task_id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "not-ready-for-cleanup",
            &TASK_TYPE_EXAMPLE,
            "",
            1,
            "",
            0,
            &ExtraParams::default(),
            b"",
        )
        .unwrap();

    let mut cleanup_tasks = gm
        .get_cleanup_tasks(&tidb_gocontext::Context::background())
        .unwrap();
    assert_eq!(cleanup_tasks.len(), 2);
    let mut cleaned_states = Vec::with_capacity(tasks.len());
    while !cleanup_tasks.is_empty() {
        cleaned_states.extend(cleanup_tasks.iter().map(|task| task.base.state.to_string()));
        gm.transfer_tasks2_history(&tidb_gocontext::Context::background(), &cleanup_tasks)
            .unwrap();
        cleanup_tasks = gm
            .get_cleanup_tasks(&tidb_gocontext::Context::background())
            .unwrap();
    }
    cleaned_states.sort();
    let mut expected = [
        TASK_STATE_FAILED.to_string(),
        TASK_STATE_SUCCEED.to_string(),
        TASK_STATE_REVERTED.to_string(),
        TASK_STATE_FAILED.to_string(),
        TASK_STATE_SUCCEED.to_string(),
    ];
    expected.sort();
    assert_eq!(cleaned_states, expected);
    let pending_task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), pending_task_id)
        .unwrap();
    assert_eq!(pending_task.base.state, TASK_STATE_PENDING);
    restore();
}

/// Go `TestTaskHistoryTable`.
#[test]
fn test_task_history_table() {
    use tidb_terror::{annotate, TerrorCode, TerrorError};

    let (_stack, gm) = init_table_test();

    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let first_task_id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "1",
            &TASK_TYPE_EXAMPLE,
            "",
            1,
            "",
            0,
            &ExtraParams::default(),
            b"original",
        )
        .unwrap();
    let task_id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "2",
            &TASK_TYPE_EXAMPLE,
            "",
            1,
            "",
            0,
            &ExtraParams::default(),
            b"original",
        )
        .unwrap();

    let mut tasks: Vec<Task> = [first_task_id, task_id]
        .iter()
        .map(|id| {
            gm.get_task_by_id(&tidb_gocontext::Context::background(), *id)
                .unwrap()
        })
        .collect();
    let task_bases = gm
        .get_task_bases_in_states(
            &tidb_gocontext::Context::background(),
            &[TASK_STATE_PENDING],
        )
        .unwrap();
    assert_eq!(
        format!("{task_bases:?}"),
        format!("{:?}", [&tasks[0].base, &tasks[1].base].map(Clone::clone))
    );
    for task in &tasks {
        testutil::insert_subtask(
            &gm,
            task.base.id,
            STEP_ONE,
            "tidb1",
            Some(EMPTY_META),
            &SUBTASK_STATE_RUNNING,
            &TASK_TYPE_EXAMPLE,
            1,
        );
    }
    for (i, task) in tasks.iter_mut().enumerate() {
        task.meta = format!("redacted-{i}").into_bytes();
    }
    let untouched_task_id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "3",
            &TASK_TYPE_EXAMPLE,
            "",
            1,
            "",
            0,
            &ExtraParams::default(),
            b"untouched",
        )
        .unwrap();
    testutil::insert_subtask(
        &gm,
        untouched_task_id,
        STEP_ONE,
        "tidb1",
        Some(EMPTY_META),
        &SUBTASK_STATE_RUNNING,
        &TASK_TYPE_EXAMPLE,
        1,
    );
    gm.transfer_tasks2_history(&tidb_gocontext::Context::background(), &tasks)
        .unwrap();

    let mut untouched_task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), untouched_task_id)
        .unwrap();
    assert_eq!(untouched_task.base.state, TASK_STATE_PENDING);
    assert_eq!(
        testutil::get_tasks_from_history(&tidb_gocontext::Context::background(), &gm).unwrap(),
        2
    );
    for (i, old_task) in tasks.iter().enumerate() {
        assert_eq!(
            testutil::get_subtasks_from_history_by_task_id(
                &tidb_gocontext::Context::background(),
                &gm,
                old_task.base.id
            )
            .unwrap(),
            1
        );

        let history_task = gm
            .get_task_by_id_with_history(&tidb_gocontext::Context::background(), old_task.base.id)
            .unwrap();
        assert_eq!(history_task.meta, format!("redacted-{i}").into_bytes());

        assert!(testutil::get_subtasks_by_task_id(
            &tidb_gocontext::Context::background(),
            &gm,
            old_task.base.id
        )
        .unwrap()
        .is_empty());
    }

    assert_eq!(untouched_task.meta, b"untouched");
    assert_eq!(
        testutil::get_subtasks_by_task_id(
            &tidb_gocontext::Context::background(),
            &gm,
            untouched_task_id
        )
        .unwrap()
        .len(),
        1
    );
    assert_eq!(
        testutil::get_subtasks_from_history_by_task_id(
            &tidb_gocontext::Context::background(),
            &gm,
            untouched_task_id
        )
        .unwrap(),
        0
    );

    gm.get_task_by_id_with_history(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    gm.get_task_by_key_with_history(&tidb_gocontext::Context::background(), "1")
        .unwrap();

    // task with fail transfer
    untouched_task.error = Some(Arc::new(err("mock err")));
    gm.transfer_tasks2_history(&tidb_gocontext::Context::background(), &[untouched_task])
        .unwrap();
    assert_eq!(
        testutil::get_tasks_from_history(&tidb_gocontext::Context::background(), &gm).unwrap(),
        3
    );

    // list history tasks with pagination and keyspace
    for sql in [
        "delete from mysql.tidb_background_subtask",
        "delete from mysql.tidb_background_subtask_history",
        "delete from mysql.tidb_global_task",
        "delete from mysql.tidb_global_task_history",
    ] {
        gm.execute_sql_with_new_session(&tidb_gocontext::Context::background(), sql, &[])
            .unwrap();
    }

    let task_specs: [(&str, &str, Option<std::io::Error>); 5] = [
        ("history-task-1", "ks1", None),
        ("history-task-2", "ks2", None),
        ("history-task-3", "ks1", None),
        ("history-task-4", "ks3", None),
        ("history-task-5", "ks1", Some(err("history task failed"))),
    ];
    let mut all_ids = Vec::with_capacity(task_specs.len());
    let mut tasks_to_transfer = Vec::with_capacity(task_specs.len());
    for (key, keyspace, task_err) in &task_specs {
        let id = gm
            .create_task(
                &tidb_gocontext::Context::background(),
                key,
                &IMPORT_INTO,
                keyspace,
                8,
                "",
                0,
                &ExtraParams::default(),
                b"meta",
            )
            .unwrap();
        let task = gm
            .get_task_by_id(&tidb_gocontext::Context::background(), id)
            .unwrap();
        gm.switch_task_step(
            &tidb_gocontext::Context::background(),
            &task,
            &TASK_STATE_RUNNING,
            STEP_ONE,
            &[],
        )
        .unwrap();
        match task_err {
            Some(task_err) => gm
                .fail_task(
                    &tidb_gocontext::Context::background(),
                    id,
                    &TASK_STATE_RUNNING,
                    Some(task_err),
                )
                .unwrap(),
            None => gm
                .succeed_task(&tidb_gocontext::Context::background(), id)
                .unwrap(),
        }
        all_ids.push(id);
        tasks_to_transfer.push(
            gm.get_task_by_id(&tidb_gocontext::Context::background(), id)
                .unwrap(),
        );
    }
    gm.transfer_tasks2_history(&tidb_gocontext::Context::background(), &tasks_to_transfer)
        .unwrap();

    all_ids.reverse();
    let first_page = gm
        .list_history_tasks(&tidb_gocontext::Context::background(), 2, 0, "")
        .unwrap();
    assert_eq!(first_page.items.len(), 2);
    assert_eq!(first_page.approx_total_count, 5);
    assert!(first_page.has_more);
    assert_eq!(first_page.items[0].task_base.id, all_ids[0]);
    assert_eq!(first_page.items[1].task_base.id, all_ids[1]);
    assert_eq!(first_page.next_page_token, all_ids[1]);
    assert_eq!(first_page.items[0].task_base.key, "history-task-5");
    assert_eq!(first_page.items[0].task_base.keyspace, "ks1");
    assert_eq!(first_page.items[0].task_base.state, TASK_STATE_FAILED);
    assert!(first_page.items[0].error_code.is_empty());
    assert_eq!(first_page.items[0].error_category, "failed");
    assert!(first_page.items[1].error_code.is_empty());
    assert!(first_page.items[1].error_category.is_empty());
    assert_ne!(first_page.items[0].task_base.create_time, go_zero_time());
    assert_ne!(first_page.items[0].start_time, go_zero_time());
    assert_ne!(first_page.items[0].state_update_time, go_zero_time());
    assert_ne!(first_page.items[0].end_time, go_zero_time());

    let second_page = gm
        .list_history_tasks(
            &tidb_gocontext::Context::background(),
            2,
            first_page.items[1].task_base.id,
            "",
        )
        .unwrap();
    assert_eq!(second_page.items.len(), 2);
    assert_eq!(second_page.approx_total_count, 5);
    assert!(second_page.has_more);
    assert_eq!(second_page.items[0].task_base.id, all_ids[2]);
    assert_eq!(second_page.items[1].task_base.id, all_ids[3]);
    assert_eq!(second_page.next_page_token, all_ids[3]);

    let last_page = gm
        .list_history_tasks(
            &tidb_gocontext::Context::background(),
            2,
            second_page.items[1].task_base.id,
            "",
        )
        .unwrap();
    assert_eq!(last_page.items.len(), 1);
    assert_eq!(last_page.approx_total_count, 5);
    assert!(!last_page.has_more);
    assert_eq!(last_page.items[0].task_base.id, all_ids[4]);
    assert_eq!(last_page.next_page_token, 0);

    let filtered_page = gm
        .list_history_tasks(&tidb_gocontext::Context::background(), 1, 0, "ks1")
        .unwrap();
    assert_eq!(filtered_page.items.len(), 1);
    assert_eq!(filtered_page.approx_total_count, 3);
    assert!(filtered_page.has_more);
    assert_eq!(filtered_page.items[0].task_base.keyspace, "ks1");
    assert!(filtered_page.next_page_token > 0);

    let filtered_page_with_token = gm
        .list_history_tasks(
            &tidb_gocontext::Context::background(),
            1,
            filtered_page.items[0].task_base.id,
            "ks1",
        )
        .unwrap();
    assert_eq!(filtered_page_with_token.items.len(), 1);
    assert_eq!(filtered_page_with_token.approx_total_count, 3);
    assert!(filtered_page_with_token.has_more);
    assert_eq!(filtered_page_with_token.items[0].task_base.keyspace, "ks1");

    for page_size in [0, 201] {
        let error = gm
            .list_history_tasks(&tidb_gocontext::Context::background(), page_size, 0, "")
            .unwrap_err();
        assert!(
            error.to_string().contains("page size should be within"),
            "{error}"
        );
    }

    // classify history task errors without messages
    for sql in [
        "delete from mysql.tidb_global_task",
        "delete from mysql.tidb_global_task_history",
    ] {
        gm.execute_sql_with_new_session(&tidb_gocontext::Context::background(), sql, &[])
            .unwrap();
    }

    let normalize = |message: &str, rfc_code: &str, code: isize| {
        TerrorError::normalize(message, rfc_code, TerrorCode::new(code))
    };
    let task_specs: Vec<(&str, Box<dyn std::error::Error>, bool)> = vec![
        (
            "named-failure",
            Box::new(annotate(
                Arc::new(
                    normalize("sensitive named failure", "DXF:History:Named", 0)
                        .wrap(Arc::new(err("sensitive inner failure"))),
                ),
                "sensitive annotated context",
            )),
            false,
        ),
        (
            "two-part-code",
            Box::new(normalize("sensitive two-part failure", "kv:1062", 0)),
            false,
        ),
        (
            "code-less-normalized",
            Box::new(normalize("sensitive code-less failure", "", 0)),
            false,
        ),
        (
            "plain-failure",
            Box::new(err("sensitive plain failure")),
            false,
        ),
        (
            "legacy-kv-code",
            Box::new(TerrorError::compatible(
                TerrorCode::new(1062),
                "sensitive legacy kv failure",
            )),
            false,
        ),
        (
            "numeric-code-only",
            Box::new(TerrorError::compatible(
                TerrorCode::new(1062),
                "sensitive numeric-only failure",
            )),
            false,
        ),
        ("cancelled", Box::new(err("cancelled by user")), true),
        (
            "data-error",
            Box::new(err(
                "[Lightning:Restore:ErrEncodeKV]Value conversion failed for column 'a'",
            )),
            true,
        ),
        (
            "ordinary-revert",
            Box::new(err("sensitive ordinary failure")),
            true,
        ),
    ];
    let mut tasks_to_transfer = Vec::with_capacity(task_specs.len());
    for (key, task_err, reverted) in &task_specs {
        let id = gm
            .create_task(
                &tidb_gocontext::Context::background(),
                key,
                &IMPORT_INTO,
                "ks1",
                8,
                "",
                0,
                &ExtraParams::default(),
                b"",
            )
            .unwrap();
        let task = gm
            .get_task_by_id(&tidb_gocontext::Context::background(), id)
            .unwrap();
        gm.switch_task_step(
            &tidb_gocontext::Context::background(),
            &task,
            &TASK_STATE_RUNNING,
            STEP_ONE,
            &[],
        )
        .unwrap();
        if *reverted {
            gm.revert_task(
                &tidb_gocontext::Context::background(),
                id,
                &TASK_STATE_RUNNING,
                Some(task_err.as_ref()),
            )
            .unwrap();
            gm.reverted_task(&tidb_gocontext::Context::background(), id)
                .unwrap();
        } else {
            gm.fail_task(
                &tidb_gocontext::Context::background(),
                id,
                &TASK_STATE_RUNNING,
                Some(task_err.as_ref()),
            )
            .unwrap();
        }
        tasks_to_transfer.push(
            gm.get_task_by_id(&tidb_gocontext::Context::background(), id)
                .unwrap(),
        );
    }
    gm.transfer_tasks2_history(&tidb_gocontext::Context::background(), &tasks_to_transfer)
        .unwrap();
    let legacy_errors: [(&str, &[u8]); 2] = [
        (
            "legacy-kv-code",
            br#"{"class":8,"code":1062,"message":"sensitive legacy kv failure","rfccode":""}"#,
        ),
        (
            "numeric-code-only",
            br#"{"class":0,"code":1062,"message":"sensitive legacy numeric failure","rfccode":""}"#,
        ),
    ];
    for (key, error_data) in legacy_errors {
        gm.execute_sql_with_new_session(
            &tidb_gocontext::Context::background(),
            "
\t\t\t\tupdate mysql.tidb_global_task_history
\t\t\t\tset error = %?
\t\t\t\twhere task_key = %?",
            &[
                tidb_sqlescape::SqlArg::Bytes(Some(error_data)),
                tidb_sqlescape::SqlArg::String(key.as_bytes()),
            ],
        )
        .unwrap();
    }

    let page = gm
        .list_history_tasks(
            &tidb_gocontext::Context::background(),
            task_specs.len() as isize,
            0,
            "",
        )
        .unwrap();
    assert_eq!(page.items.len(), task_specs.len());
    let items_by_key: std::collections::HashMap<&str, &tidb_dxf_storage::HistoryTaskSummary> = page
        .items
        .iter()
        .map(|item| (item.task_base.key.as_str(), item))
        .collect();
    assert_eq!(
        items_by_key["named-failure"].error_code,
        "DXF:History:Named"
    );
    assert_eq!(items_by_key["named-failure"].error_category, "failed");
    assert_eq!(items_by_key["two-part-code"].error_code, "kv:1062");
    assert_eq!(items_by_key["two-part-code"].error_category, "failed");
    assert!(items_by_key["code-less-normalized"].error_code.is_empty());
    assert!(items_by_key["plain-failure"].error_code.is_empty());
    assert_eq!(items_by_key["plain-failure"].error_category, "failed");
    assert_eq!(items_by_key["legacy-kv-code"].error_code, "kv:1062");
    assert_eq!(items_by_key["legacy-kv-code"].error_category, "failed");
    assert_eq!(items_by_key["numeric-code-only"].error_code, "1062");
    assert_eq!(items_by_key["numeric-code-only"].error_category, "failed");
    assert_eq!(items_by_key["cancelled"].error_category, "cancelled");
    assert_eq!(items_by_key["data-error"].error_category, "data-error");
    assert_eq!(items_by_key["ordinary-revert"].error_category, "failed");
}

/// Go `TestPauseAndResume`.
#[test]
fn test_pause_and_resume() {
    let (_stack, sm) = init_table_test();

    for _ in 0..3 {
        testutil::create_sub_task(
            &sm,
            1,
            STEP_INIT,
            "tidb1",
            Some(b"test"),
            &TASK_TYPE_EXAMPLE,
            11,
        );
    }
    // 1.1 pause all subtasks.
    sm.pause_subtasks(&tidb_gocontext::Context::background(), "tidb1", 1)
        .unwrap();
    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_INIT)
        .unwrap();
    assert_eq!(cnt_by_states[&SUBTASK_STATE_PAUSED], 3);
    // 1.2 resume all subtasks.
    sm.resume_subtasks(&tidb_gocontext::Context::background(), 1)
        .unwrap();
    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_INIT)
        .unwrap();
    assert_eq!(cnt_by_states[&SUBTASK_STATE_PENDING], 3);

    // 2.1 pause 2 subtasks.
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        "tidb1",
        1,
        &SUBTASK_STATE_SUCCEED,
        None,
    )
    .unwrap();
    sm.pause_subtasks(&tidb_gocontext::Context::background(), "tidb1", 1)
        .unwrap();
    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_INIT)
        .unwrap();
    assert_eq!(cnt_by_states[&SUBTASK_STATE_PAUSED], 2);
    // 2.2 resume 2 subtasks.
    sm.resume_subtasks(&tidb_gocontext::Context::background(), 1)
        .unwrap();
    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 1, STEP_INIT)
        .unwrap();
    assert_eq!(cnt_by_states[&SUBTASK_STATE_PENDING], 2);
}

/// Go `TestCancelAndExecIdChanged`.
#[test]
fn test_cancel_and_exec_id_changed() {
    let (_stack, sm) = init_table_test();
    // Go `InitTableTestWithCancel`.
    let (ctx, cancel) =
        tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
    let ctx = tidb_dxf_storage::with_internal_source_type(&ctx, "table_test");

    testutil::create_sub_task(
        &sm,
        1,
        STEP_INIT,
        "tidb1",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    let subtask = sm
        .get_first_subtask_in_states(&ctx, "tidb1", 1, STEP_INIT, &[SUBTASK_STATE_PENDING])
        .unwrap()
        .unwrap();
    // 1. cancel the ctx, then update subtask state.
    cancel.cancel();
    assert_eq!(
        sm.update_subtask_state_and_error(
            &ctx,
            "tidb1",
            subtask.base.id,
            &SUBTASK_STATE_FAILED,
            None
        ),
        Err(tidb_dxf_storage::StorageError::Context(
            tidb_gocontext::CtxError::Canceled
        ))
    );
    let ctx = tidb_dxf_storage::with_internal_source_type(
        &tidb_gocontext::Context::background(),
        "table_test",
    );
    let subtask = sm
        .get_first_subtask_in_states(&ctx, "tidb1", 1, STEP_INIT, &[SUBTASK_STATE_PENDING])
        .unwrap()
        .unwrap();
    // task state not changed
    assert_eq!(subtask.base.state, SUBTASK_STATE_PENDING);

    // 2. change the exec_id
    // exec_id changed
    testutil::update_subtask_exec_id(
        &tidb_gocontext::Context::background(),
        &sm,
        "tidb2",
        subtask.base.id,
    )
    .unwrap();
    // exec_id in memory unchanged, call UpdateSubtaskStateAndError.
    sm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        &subtask.base.exec_id,
        subtask.base.id,
        &SUBTASK_STATE_FAILED,
        None,
    )
    .unwrap();
    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "tidb2",
            1,
            STEP_INIT,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap();
    // state unchanged
    assert!(subtask.is_some());
}

/// Go `TestTaskNotFound`.
#[test]
fn test_task_not_found() {
    let (_stack, gm) = init_table_test();
    let not_found = |result: tidb_dxf_storage::Result<Task>| {
        assert!(result
            .unwrap_err()
            .is(&tidb_dxf_storage::StorageError::TaskNotFound));
    };
    not_found(gm.get_task_by_id(&tidb_gocontext::Context::background(), 1));
    not_found(gm.get_task_by_id_with_history(&tidb_gocontext::Context::background(), 1));
    not_found(gm.get_task_by_key(&tidb_gocontext::Context::background(), "key"));
    not_found(gm.get_task_by_key_with_history(&tidb_gocontext::Context::background(), "key"));
}

/// Go `TestInitMeta`.
#[test]
fn test_init_meta() {
    let (stack, sm) = init_table_test();
    let mut tk = stack.factory.open_session(session_context(306)).unwrap();
    let role = |tk: &mut Session| {
        displayed(rows(
            tk,
            r#"select role from mysql.dist_framework_meta where host="tidb1""#,
        ))
    };
    sm.init_meta(&tidb_gocontext::Context::background(), "tidb1", "")
        .unwrap();
    assert_eq!(role(&mut tk), [[""]]);
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        "tidb1",
        "background",
    )
    .unwrap();
    assert_eq!(role(&mut tk), [["background"]]);
    rows(&mut tk, r#"set global tidb_service_scope="""#);
    assert_eq!(
        displayed(rows(&mut tk, "select @@global.tidb_service_scope")),
        [[""]]
    );

    // 1. delete then start.
    sm.delete_dead_nodes(
        &tidb_gocontext::Context::background(),
        &["tidb1".to_owned()],
    )
    .unwrap();
    sm.init_meta(&tidb_gocontext::Context::background(), "tidb1", "")
        .unwrap();
    assert_eq!(role(&mut tk), [[""]]);

    sm.delete_dead_nodes(
        &tidb_gocontext::Context::background(),
        &["tidb1".to_owned()],
    )
    .unwrap();
    sm.init_meta(
        &tidb_gocontext::Context::background(),
        "tidb1",
        "background",
    )
    .unwrap();
    assert_eq!(role(&mut tk), [["background"]]);

    // 2. delete then set.
    sm.delete_dead_nodes(
        &tidb_gocontext::Context::background(),
        &["tidb1".to_owned()],
    )
    .unwrap();
    rows(&mut tk, r#"set global tidb_service_scope="""#);
    assert_eq!(
        displayed(rows(&mut tk, "select @@global.tidb_service_scope")),
        [[""]]
    );

    sm.delete_dead_nodes(
        &tidb_gocontext::Context::background(),
        &["tidb1".to_owned()],
    )
    .unwrap();
    rows(&mut tk, r#"set global tidb_service_scope="background""#);
    assert_eq!(
        displayed(rows(&mut tk, "select @@global.tidb_service_scope")),
        [["background"]]
    );
    rows(&mut tk, r#"set global tidb_service_scope="""#);
}

/// Go `TestSubtaskType`.
#[test]
fn test_subtask_type() {
    let (_stack, sm) = init_table_test();
    let cases = [TASK_TYPE_EXAMPLE, IMPORT_INTO, BACKFILL, tp("")];
    for (i, c) in cases.iter().enumerate() {
        let task_id = i as i64 + 1;
        testutil::insert_subtask(
            &sm,
            task_id,
            STEP_ONE,
            "tidb-1",
            Some(b""),
            &SUBTASK_STATE_RUNNING,
            c,
            12,
        );
        let subtask = sm
            .get_first_subtask_in_states(
                &tidb_gocontext::Context::background(),
                "tidb-1",
                task_id,
                STEP_ONE,
                &[SUBTASK_STATE_RUNNING],
            )
            .unwrap()
            .unwrap();
        assert_eq!(&subtask.base.tp, c);
    }
}

/// Go `TestRunningSubtasksBack2Pending`.
#[test]
fn test_running_subtasks_back2_pending() {
    let (_stack, sm) = init_table_test();
    // (task id, exec id, state, update time)
    let mut subtasks = vec![
        (
            1,
            "tidb-1".to_owned(),
            SUBTASK_STATE_PENDING.to_string(),
            go_zero_time(),
        ),
        (
            1,
            "tidb-1".to_owned(),
            SUBTASK_STATE_RUNNING.to_string(),
            go_zero_time(),
        ),
        (
            1,
            "tidb-2".to_owned(),
            SUBTASK_STATE_PENDING.to_string(),
            go_zero_time(),
        ),
        (
            2,
            "tidb-1".to_owned(),
            SUBTASK_STATE_PENDING.to_string(),
            go_zero_time(),
        ),
    ];
    for (task_id, exec_id, state, _) in &subtasks {
        testutil::insert_subtask(
            &sm,
            *task_id,
            STEP_ONE,
            exec_id,
            Some(b""),
            &SubtaskState::new(state.clone()),
            &TASK_TYPE_EXAMPLE,
            12,
        );
    }

    let get_all_subtasks = || {
        sm.execute_sql_with_new_session(
            &tidb_gocontext::Context::background(),
            "
\t\t\t\tselect cast(task_key as signed), exec_id, state, state_update_time
\t\t\t\tfrom mysql.tidb_background_subtask
\t\t\t\torder by task_key, exec_id, state",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|r| {
            let displayed = displayed(vec![r.clone()]).remove(0);
            let update_time = match &r[3] {
                Datum::Null => go_zero_time(),
                Datum::Int(seconds) => Local.timestamp_opt(*seconds, 0).unwrap().fixed_offset(),
                Datum::UInt(seconds) => Local
                    .timestamp_opt(*seconds as i64, 0)
                    .unwrap()
                    .fixed_offset(),
                other => panic!("state_update_time {other:?}"),
            };
            (
                displayed[0].parse::<i64>().unwrap(),
                displayed[1].clone(),
                displayed[2].clone(),
                update_time,
            )
        })
        .collect::<Vec<_>>()
    };

    assert_eq!(subtasks, get_all_subtasks());
    sm.running_subtasks_back2_pending(&tidb_gocontext::Context::background(), &[])
        .unwrap();
    assert_eq!(subtasks, get_all_subtasks());

    let active_subtasks = sm
        .get_active_subtasks(&tidb_gocontext::Context::background(), 1)
        .unwrap();
    assert_eq!(active_subtasks.len(), 3);
    let start_time = now_secs();
    // this list contains running and pending subtasks, just for test.
    sm.running_subtasks_back2_pending(&tidb_gocontext::Context::background(), &active_subtasks)
        .unwrap();
    let mut all_subtasks = get_all_subtasks();
    assert!(all_subtasks[1].3 >= start_time);
    all_subtasks[1].3 = go_zero_time();
    subtasks[1].2 = SUBTASK_STATE_PENDING.to_string();
    assert_eq!(subtasks, all_subtasks);
}

/// Go `TestSubtasksState`.
#[test]
fn test_subtasks_state() {
    let (_stack, sm) = init_table_test();
    let ts = Local::now().fixed_offset();
    std::thread::sleep(Duration::from_secs(1));
    // 1. test FailSubtask do update start/update time
    testutil::create_sub_task(
        &sm,
        3,
        STEP_INIT,
        "for_test",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    sm.fail_subtask(
        &tidb_gocontext::Context::background(),
        "for_test",
        3,
        Some(&err("fail")),
    )
    .unwrap();
    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "for_test",
            3,
            STEP_INIT,
            &[SUBTASK_STATE_FAILED],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask.base.state, SUBTASK_STATE_FAILED);
    assert!(subtask.base.start_time > ts);
    assert!(subtask.update_time > ts);

    let end_time = testutil::get_subtask_end_time(
        &tidb_gocontext::Context::background(),
        &sm,
        subtask.base.id,
    )
    .unwrap();
    assert!(end_time > ts);

    // 2. test FinishSubtask do update update time
    testutil::create_sub_task(
        &sm,
        4,
        STEP_INIT,
        "for_test1",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "for_test1",
            4,
            STEP_INIT,
            &[SUBTASK_STATE_PENDING],
        )
        .unwrap()
        .unwrap();
    sm.start_subtask(
        &tidb_gocontext::Context::background(),
        subtask.base.id,
        "for_test1",
    )
    .unwrap();

    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "for_test1",
            4,
            STEP_INIT,
            &[SUBTASK_STATE_RUNNING],
        )
        .unwrap()
        .unwrap();
    assert!(subtask.base.start_time > ts);
    assert!(subtask.update_time > ts);
    let ts = Local::now().fixed_offset();
    std::thread::sleep(Duration::from_secs(1));
    sm.finish_subtask(
        &tidb_gocontext::Context::background(),
        "for_test1",
        subtask.base.id,
        &[],
    )
    .unwrap();
    let subtask2 = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "for_test1",
            4,
            STEP_INIT,
            &[SUBTASK_STATE_SUCCEED],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask2.base.start_time, subtask.base.start_time);
    assert!(subtask2.update_time > subtask.update_time);
    let end_time = testutil::get_subtask_end_time(
        &tidb_gocontext::Context::background(),
        &sm,
        subtask.base.id,
    )
    .unwrap();
    assert!(end_time > ts);

    // 3. test CancelSubtask
    testutil::create_sub_task(
        &sm,
        3,
        STEP_INIT,
        "for_test",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    sm.cancel_subtask(&tidb_gocontext::Context::background(), "for_test", 3)
        .unwrap();
    let subtask = sm
        .get_first_subtask_in_states(
            &tidb_gocontext::Context::background(),
            "for_test",
            3,
            STEP_INIT,
            &[SUBTASK_STATE_CANCELED],
        )
        .unwrap()
        .unwrap();
    assert_eq!(subtask.base.state, SUBTASK_STATE_CANCELED);
    assert!(subtask.base.start_time > ts);
    assert!(subtask.update_time > ts);

    let end_time = testutil::get_subtask_end_time(
        &tidb_gocontext::Context::background(),
        &sm,
        subtask.base.id,
    )
    .unwrap();
    assert!(end_time > ts);

    // 4. CancelSubtask should cancel all pending/running subtasks for one exec/task.
    let subtask_id1 = testutil::create_sub_task(
        &sm,
        5,
        STEP_INIT,
        "for_test_multi",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    testutil::create_sub_task(
        &sm,
        5,
        STEP_INIT,
        "for_test_multi",
        Some(b"test"),
        &TASK_TYPE_EXAMPLE,
        11,
    );
    sm.start_subtask(
        &tidb_gocontext::Context::background(),
        subtask_id1,
        "for_test_multi",
    )
    .unwrap();
    sm.cancel_subtask(&tidb_gocontext::Context::background(), "for_test_multi", 5)
        .unwrap();
    let cnt_by_states = sm
        .get_subtask_cnt_group_by_states(&tidb_gocontext::Context::background(), 5, STEP_INIT)
        .unwrap();
    assert_eq!(cnt_by_states[&SUBTASK_STATE_CANCELED], 2);
    assert_eq!(
        cnt_by_states
            .get(&SUBTASK_STATE_PENDING)
            .copied()
            .unwrap_or(0),
        0
    );
    assert_eq!(
        cnt_by_states
            .get(&SUBTASK_STATE_RUNNING)
            .copied()
            .unwrap_or(0),
        0
    );
}

/// Go `checkBasicTaskEq`.
fn check_basic_task_eq(expected_task: &TaskBase, task: &TaskBase) {
    assert_eq!(expected_task.id, task.id);
    assert_eq!(expected_task.key, task.key);
    assert_eq!(expected_task.tp, task.tp);
    assert_eq!(expected_task.state, task.state);
    assert_eq!(expected_task.step, task.step);
    assert_eq!(expected_task.priority, task.priority);
    assert_eq!(expected_task.required_slots, task.required_slots);
    assert_eq!(expected_task.create_time, task.create_time);
}

/// Go `TestGetActiveTaskExecInfo`.
#[test]
fn test_get_active_task_exec_info() {
    let (_stack, tm) = init_table_test();

    tm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let task_states = [
        TASK_STATE_RUNNING,
        TASK_STATE_REVERTING,
        TASK_STATE_REVERTING,
        TASK_STATE_PAUSING,
    ];
    let mut tasks = Vec::with_capacity(task_states.len());
    for (i, expected_state) in task_states.iter().enumerate() {
        let task_id = tm
            .create_task(
                &tidb_gocontext::Context::background(),
                &format!("key-{i}"),
                &TASK_TYPE_EXAMPLE,
                "",
                8,
                "",
                0,
                &ExtraParams::default(),
                b"",
            )
            .unwrap();
        let mut task = tm
            .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
            .unwrap();
        tm.switch_task_step(
            &tidb_gocontext::Context::background(),
            &task,
            &TASK_STATE_RUNNING,
            STEP_TWO,
            &[],
        )
        .unwrap();
        task.base.state = expected_state.clone();
        task.base.step = STEP_TWO;
        if *expected_state == TASK_STATE_REVERTING {
            tm.revert_task(
                &tidb_gocontext::Context::background(),
                task.base.id,
                &TASK_STATE_RUNNING,
                None,
            )
            .unwrap();
        } else if *expected_state == TASK_STATE_PAUSING {
            tm.pause_task(&tidb_gocontext::Context::background(), &task.base.key)
                .unwrap();
        }
        tasks.push(task);
    }
    // mock a pending subtask of step 1, this should not happen, just for test
    let insert =
        |task: &Task, step: Step, exec_id: &str, state: &SubtaskState, concurrency: isize| {
            testutil::insert_subtask(
                &tm,
                task.base.id,
                step,
                exec_id,
                Some(b"test"),
                state,
                &TASK_TYPE_EXAMPLE,
                concurrency,
            );
        };
    insert(&tasks[0], STEP_ONE, ":4000", &SUBTASK_STATE_PENDING, 4);
    insert(&tasks[0], STEP_TWO, ":4000", &SUBTASK_STATE_PENDING, 4);
    insert(&tasks[0], STEP_TWO, ":4000", &SUBTASK_STATE_RUNNING, 4);
    insert(&tasks[0], STEP_TWO, ":4001", &SUBTASK_STATE_SUCCEED, 4);
    insert(&tasks[0], STEP_TWO, ":4001", &SUBTASK_STATE_PENDING, 4);
    // task 1 has no subtask
    insert(&tasks[2], STEP_TWO, ":4001", &SUBTASK_STATE_PENDING, 6);
    insert(&tasks[3], STEP_TWO, ":4001", &SUBTASK_STATE_RUNNING, 8);

    tm.get_active_subtasks(&tidb_gocontext::Context::background(), 1)
        .unwrap();
    // :4000
    let task_exec_infos = tm
        .get_task_exec_info_by_exec_id(&tidb_gocontext::Context::background(), ":4000")
        .unwrap();
    assert_eq!(task_exec_infos.len(), 1);
    check_basic_task_eq(&tasks[0].base, &task_exec_infos[0].task_base);
    assert_eq!(task_exec_infos[0].subtask_concurrency, 4);
    // :4001
    let task_exec_infos = tm
        .get_task_exec_info_by_exec_id(&tidb_gocontext::Context::background(), ":4001")
        .unwrap();
    assert_eq!(task_exec_infos.len(), 3);
    check_basic_task_eq(&tasks[0].base, &task_exec_infos[0].task_base);
    assert_eq!(task_exec_infos[0].subtask_concurrency, 4);
    check_basic_task_eq(&tasks[2].base, &task_exec_infos[1].task_base);
    assert_eq!(task_exec_infos[1].subtask_concurrency, 6);
    check_basic_task_eq(&tasks[3].base, &task_exec_infos[2].task_base);
    assert_eq!(task_exec_infos[2].subtask_concurrency, 8);
    // :4002, no such subtasks
    assert!(tm
        .get_task_exec_info_by_exec_id(&tidb_gocontext::Context::background(), ":4002")
        .unwrap()
        .is_empty());
}

/// Go `TestTaskManagerEntrySize`.
#[test]
fn test_task_manager_entry_size() {
    let (stack, tm) = init_table_test();
    let get_meta = |l: usize| vec![b'a'; l];
    let insert_subtask = |meta: &[u8]| {
        let state = SUBTASK_STATE_PENDING.to_string();
        tm.with_new_session(&mut |se| {
            tidb_dxf_storage::exec_sql(
                &tidb_sqlexec::BackgroundContext,
                se,
                &format!(
                    "
\t\t\tinsert into mysql.tidb_background_subtask({}) values(%?, %?, %?, %?, %?, %?, %?, NULL, CURRENT_TIMESTAMP(), '{{}}', '{{}}')",
                    tidb_dxf_storage::INSERT_SUBTASK_COLUMNS
                ),
                &[
                    tidb_sqlescape::SqlArg::Signed(1),
                    tidb_sqlescape::SqlArg::String(b"1"),
                    tidb_sqlescape::SqlArg::String(b"execID"),
                    tidb_sqlescape::SqlArg::Bytes(Some(meta)),
                    tidb_sqlescape::SqlArg::String(state.as_bytes()),
                    tidb_sqlescape::SqlArg::Signed(type_2_int(&TASK_TYPE_EXAMPLE) as i64),
                    tidb_sqlescape::SqlArg::Signed(1),
                ],
            )
            .map(drop)
        })
    };
    let meta6m = get_meta(6 << 20);
    let error = insert_subtask(&meta6m).unwrap_err();
    assert!(error.to_string().contains("entry too large"), "{error}");
    let mut tk = stack.factory.open_session(session_context(307)).unwrap();
    rows(
        &mut tk,
        &format!("set global tidb_txn_entry_size_limit = {}", 7 << 20),
    );
    insert_subtask(&meta6m).unwrap();
    // TiKV also have a limit raftstore.raft-entry-max-size which is 8M by default,
    // we won't test that param here
}

/// Go `TestTaskState` (`task_state_test.go`).
#[test]
fn test_task_state() {
    let (_stack, gm) = init_table_test();

    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();

    // 1. cancel task
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    gm.cancel_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_CANCELLING, STEP_INIT);

    // 2. cancel task by key session
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key2",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    gm.with_new_txn(&tidb_gocontext::Context::background(), &mut |se| {
        TaskManager::cancel_task_by_key_session(&tidb_gocontext::Context::background(), se, "key2")
    })
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_CANCELLING, STEP_INIT);

    // 3. fail task
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key3",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    gm.fail_task(
        &tidb_gocontext::Context::background(),
        id,
        &TASK_STATE_PENDING,
        Some(&err("test err")),
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_FAILED, STEP_INIT);
    assert!(task
        .error
        .as_ref()
        .unwrap()
        .to_string()
        .contains("test err"));

    // 4. Reverted task
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key4",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_PENDING, STEP_INIT);
    gm.revert_task(
        &tidb_gocontext::Context::background(),
        task.base.id,
        &TASK_STATE_PENDING,
        None,
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_REVERTING, STEP_INIT);

    gm.reverted_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_REVERTED, STEP_INIT);

    // 5. pause task
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key5",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    assert!(gm
        .pause_task(&tidb_gocontext::Context::background(), "key5")
        .unwrap());
    assert_eq!(
        gm.get_task_by_id(&tidb_gocontext::Context::background(), id)
            .unwrap()
            .base
            .state,
        TASK_STATE_PAUSING
    );

    // 6. paused task
    gm.paused_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(
        gm.get_task_by_id(&tidb_gocontext::Context::background(), id)
            .unwrap()
            .base
            .state,
        TASK_STATE_PAUSED
    );

    // 7. resume task
    assert!(gm
        .resume_task(&tidb_gocontext::Context::background(), "key5")
        .unwrap());
    assert_eq!(
        gm.get_task_by_id(&tidb_gocontext::Context::background(), id)
            .unwrap()
            .base
            .state,
        TASK_STATE_RESUMING
    );
    gm.resumed_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(
        gm.get_task_by_id(&tidb_gocontext::Context::background(), id)
            .unwrap()
            .base
            .state,
        TASK_STATE_RUNNING
    );

    // 8. succeed task
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key6",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_PENDING, STEP_INIT);
    gm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &[],
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_RUNNING, STEP_ONE);
    gm.succeed_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    check_task_state_step(&task, &TASK_STATE_SUCCEED, STEP_DONE);
}

/// Sets the task's state directly (Go's
/// `update mysql.tidb_global_task set state = %? where id = %?`).
fn set_task_state(gm: &TaskManager, id: i64, state: &TaskState) {
    let state = state.to_string();
    gm.execute_sql_with_new_session(
        &tidb_gocontext::Context::background(),
        "update mysql.tidb_global_task set state = %? where id = %?",
        &[
            tidb_sqlescape::SqlArg::String(state.as_bytes()),
            tidb_sqlescape::SqlArg::Signed(id),
        ],
    )
    .unwrap();
}

/// Go master `TestCancelTaskNonTerminalStatesAndSubtasks` (f964de317be).
#[test]
fn test_cancel_task_non_terminal_states_and_subtasks() {
    let (_stack, gm) = init_table_test();
    let ctx = tidb_gocontext::Context::background();
    gm.init_meta(&ctx, ":4000", "").unwrap();

    for (key, state) in [
        ("cancel-pending", TASK_STATE_PENDING),
        ("cancel-running", TASK_STATE_RUNNING),
        ("cancel-awaiting", TASK_STATE_AWAITING_RESOLUTION),
        ("cancel-paused", TASK_STATE_PAUSED),
    ] {
        let id = gm
            .create_task(
                &ctx,
                key,
                &tp("test"),
                "",
                4,
                "",
                0,
                &ExtraParams::default(),
                b"test",
            )
            .unwrap();
        set_task_state(&gm, id, &state);
        gm.cancel_task(&ctx, id).unwrap();
        assert_eq!(
            gm.get_task_by_id(&ctx, id).unwrap().base.state,
            TASK_STATE_CANCELLING,
            "{key}"
        );
    }

    // Terminal or already-cancelling states remain idempotent no-ops.
    for (key, state) in [
        ("cancel-cancelling", TASK_STATE_CANCELLING),
        ("cancel-reverting", TASK_STATE_REVERTING),
        ("cancel-succeed", TASK_STATE_SUCCEED),
        ("cancel-reverted", TASK_STATE_REVERTED),
        ("cancel-failed", TASK_STATE_FAILED),
    ] {
        let id = gm
            .create_task(
                &ctx,
                key,
                &tp("test"),
                "",
                4,
                "",
                0,
                &ExtraParams::default(),
                b"test",
            )
            .unwrap();
        set_task_state(&gm, id, &state);
        gm.cancel_task(&ctx, id).unwrap();
        assert_eq!(
            gm.get_task_by_id(&ctx, id).unwrap().base.state,
            state,
            "{key}"
        );
    }

    // Verify CancelTaskByKeySession also cancels paused tasks cleanly.
    let id = gm
        .create_task(
            &ctx,
            "cancel-key-paused",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    set_task_state(&gm, id, &TASK_STATE_PAUSED);
    gm.with_new_txn(&ctx, &mut |se| {
        TaskManager::cancel_task_by_key_session(&ctx, se, "cancel-key-paused")
    })
    .unwrap();
    assert_eq!(
        gm.get_task_by_id(&ctx, id).unwrap().base.state,
        TASK_STATE_CANCELLING
    );

    // Verify StartSubtask is idempotent if already running for the same execID,
    // and rejects subtasks that are no longer pending (e.g., canceled).
    let running_subtask_id = testutil::insert_subtask(
        &gm,
        id,
        STEP_ONE,
        ":4000",
        Some(b""),
        &SUBTASK_STATE_PENDING,
        &tp("test"),
        1,
    );
    gm.start_subtask(&ctx, running_subtask_id, ":4000").unwrap();
    gm.start_subtask(&ctx, running_subtask_id, ":4000").unwrap();
    let pending_subtask_id = testutil::insert_subtask(
        &gm,
        id,
        STEP_ONE,
        ":4000",
        Some(b""),
        &SUBTASK_STATE_PENDING,
        &tp("test"),
        1,
    );
    gm.cancel_subtask(&ctx, ":4000", id).unwrap();
    assert!(gm
        .start_subtask(&ctx, pending_subtask_id, ":4000")
        .unwrap_err()
        .is(&tidb_dxf_storage::StorageError::SubtaskNotFound));
}

/// Go master `TestCancelTaskRejectsIntermediateStates` (f964de317be).
#[test]
fn test_cancel_task_rejects_intermediate_states() {
    let (_stack, gm) = init_table_test();
    let ctx = tidb_gocontext::Context::background();
    gm.init_meta(&ctx, ":4000", "").unwrap();

    for (key, state) in [
        ("cancel-pausing", TASK_STATE_PAUSING),
        ("cancel-resuming", TASK_STATE_RESUMING),
        ("cancel-modifying", TASK_STATE_MODIFYING),
    ] {
        let id = gm
            .create_task(
                &ctx,
                key,
                &tp("test"),
                "",
                4,
                "",
                0,
                &ExtraParams::default(),
                b"test",
            )
            .unwrap();
        set_task_state(&gm, id, &state);

        let error = gm.cancel_task(&ctx, id).unwrap_err();
        assert!(
            error.is(&tidb_dxf_storage::StorageError::TaskStateNotAllow),
            "{key}: {error}"
        );
        let error = gm
            .with_new_txn(&ctx, &mut |se| {
                TaskManager::cancel_task_by_key_session(&ctx, se, key)
            })
            .unwrap_err();
        assert!(
            error.is(&tidb_dxf_storage::StorageError::TaskStateNotAllow),
            "{key}: {error}"
        );

        assert_eq!(
            gm.get_task_by_id(&ctx, id).unwrap().base.state,
            state,
            "{key}"
        );
    }
}

/// Go master `TestCancelPausedSubtasks` (f964de317be).
#[test]
fn test_cancel_paused_subtasks() {
    let (_stack, gm) = init_table_test();
    let ctx = tidb_gocontext::Context::background();
    gm.init_meta(&ctx, ":4000", "").unwrap();

    let id = gm
        .create_task(
            &ctx,
            "cancel-paused-subtasks",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    let insert = |step, state: &SubtaskState| {
        testutil::insert_subtask(&gm, id, step, ":4000", Some(b""), state, &tp("test"), 1)
    };
    let pending_id = insert(STEP_ONE, &SUBTASK_STATE_PENDING);
    let running_id = insert(STEP_ONE, &SUBTASK_STATE_RUNNING);
    let paused_step1_id = insert(STEP_ONE, &SUBTASK_STATE_PAUSED);
    let paused_step2_id = insert(STEP_TWO, &SUBTASK_STATE_PAUSED);

    gm.cancel_paused_subtasks(&ctx, id).unwrap();

    let states_step1: std::collections::HashMap<i64, SubtaskState> = gm
        .get_subtasks_with_history(&ctx, id, STEP_ONE)
        .unwrap()
        .into_iter()
        .map(|subtask| (subtask.base.id, subtask.base.state))
        .collect();
    assert_eq!(states_step1[&pending_id], SUBTASK_STATE_PENDING);
    assert_eq!(states_step1[&running_id], SUBTASK_STATE_RUNNING);
    assert_eq!(states_step1[&paused_step1_id], SUBTASK_STATE_CANCELED);

    let subtasks_step2 = gm.get_subtasks_with_history(&ctx, id, STEP_TWO).unwrap();
    assert_eq!(subtasks_step2.len(), 1);
    assert_eq!(subtasks_step2[0].base.id, paused_step2_id);
    assert_eq!(subtasks_step2[0].base.state, SUBTASK_STATE_CANCELED);

    let rows = gm
        .execute_sql_with_new_session(
            &ctx,
            "select id, state_update_time, end_time from mysql.tidb_background_subtask where id in (%?, %?)",
            &[tidb_sqlescape::SqlArg::Signed(paused_step1_id), tidb_sqlescape::SqlArg::Signed(paused_step2_id)],
        )
        .unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert!(!row[1].is_null(), "{row:?}");
        assert!(!row[2].is_null(), "{row:?}");
    }
}

/// Go `TestWithNewTxnRollbackOnCanceledCtx`: a transaction whose caller is
/// cancelled mid-statement rolls back on a background context, so the
/// pooled session takes the next transaction.
#[test]
fn test_with_new_txn_rollback_on_canceled_ctx() {
    let (_stack, gm) = init_table_test();

    let (ctx, cancel) =
        tidb_gocontext::Context::with_cancel(&tidb_dxf_storage::with_internal_source_type(
            &tidb_gocontext::Context::background(),
            tidb_kv::INTERNAL_DIST_TASK,
        ));
    let err = gm.with_new_txn(&ctx, &mut |se| {
        let cancel = cancel.clone();
        let timer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            cancel.cancel();
        });
        let result = tidb_dxf_storage::exec_sql(&ctx, se, "select sleep(10)", &[]);
        timer.join().unwrap();
        result?;
        match ctx.err() {
            Some(err) => Err(tidb_dxf_storage::StorageError::Context(err)),
            None => Ok(()),
        }
    });
    assert_eq!(
        err,
        Err(tidb_dxf_storage::StorageError::Context(
            tidb_gocontext::CtxError::Canceled
        ))
    );

    let verify_ctx = tidb_dxf_storage::with_internal_source_type(
        &tidb_gocontext::Context::background(),
        tidb_kv::INTERNAL_DIST_TASK,
    );
    gm.with_new_txn(&verify_ctx, &mut |se| {
        tidb_dxf_storage::exec_sql(&verify_ctx, se, "select 1", &[]).map(drop)
    })
    .unwrap();
}

/// Go `TestPauseTaskOnError`.
#[test]
fn test_pause_task_on_error() {
    use tidb_terror::{TerrorCode, TerrorError};

    let (_stack, gm) = init_table_test();
    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();

    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key-pause-on-error",
            &tp("test"),
            "",
            4,
            "",
            0,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let subtasks = [Subtask::new(
        STEP_ONE,
        task.base.id,
        task.base.tp.clone(),
        ":4000",
        task.base.required_slots,
        EMPTY_META.to_vec(),
        1,
    )];
    gm.switch_task_step(
        &tidb_gocontext::Context::background(),
        &task,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        &subtasks,
    )
    .unwrap();
    let failed_subtasks = gm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            task.base.id,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(failed_subtasks.len(), 1);
    // Go `errdef.ErrKVDiskFull` (`pkg/ingestor/errdef`).
    let err_kv_disk_full = TerrorError::normalize(
        "store disk full",
        "Ingest:StoreDiskFull",
        TerrorCode::new(0),
    );
    let task_err = err_kv_disk_full.gen_with_stack("store 1 disk full");
    gm.update_subtask_state_and_error(
        &tidb_gocontext::Context::background(),
        ":4000",
        failed_subtasks[0].base.id,
        &SUBTASK_STATE_FAILED,
        Some(&task_err),
    )
    .unwrap();

    let error = gm
        .pause_task_on_error(
            &tidb_gocontext::Context::background(),
            task.base.id,
            &TASK_STATE_PENDING,
            STEP_ONE,
            Some(&task_err),
        )
        .unwrap_err();
    assert!(error.is(&tidb_dxf_storage::StorageError::TaskChanged));
    let paused_subtasks = gm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            task.base.id,
            STEP_ONE,
            &SUBTASK_STATE_PAUSED,
        )
        .unwrap();
    assert!(paused_subtasks.is_empty());

    gm.pause_task_on_error(
        &tidb_gocontext::Context::background(),
        task.base.id,
        &TASK_STATE_RUNNING,
        STEP_ONE,
        Some(&task_err),
    )
    .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_PAUSING);
    let stored = task.error.as_ref().unwrap();
    assert_eq!(
        stored.downcast_ref::<TerrorError>(),
        Some(&err_kv_disk_full)
    );
    let paused_subtasks = gm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            task.base.id,
            STEP_ONE,
            &SUBTASK_STATE_PAUSED,
        )
        .unwrap();
    assert_eq!(paused_subtasks.len(), 1);

    gm.paused_task(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert!(gm
        .resume_task(&tidb_gocontext::Context::background(), "key-pause-on-error")
        .unwrap());
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_RESUMING);
    assert!(task.error.is_none());
    gm.resume_subtasks(&tidb_gocontext::Context::background(), id)
        .unwrap();
    let pending_subtasks = gm
        .get_all_subtasks_by_step_and_state(
            &tidb_gocontext::Context::background(),
            task.base.id,
            STEP_ONE,
            &SUBTASK_STATE_PENDING,
        )
        .unwrap();
    assert_eq!(pending_subtasks.len(), 1);
    assert!(gm
        .get_subtask_errors(&tidb_gocontext::Context::background(), id)
        .unwrap()
        .is_empty());
}

/// Go `TestUpdateTaskExtraParams`.
#[test]
fn test_update_task_extra_params() {
    let (_stack, gm) = init_table_test();
    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let params = ExtraParams {
        manual_recovery: true,
        prepare_mode: PREPARE_MODE_REQUIRED,
        ..ExtraParams::default()
    };
    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            4,
            "",
            0,
            &params,
            b"test",
        )
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(
        format!("{:?}", task.base.extra_params),
        format!("{params:?}")
    );
    let params = ExtraParams {
        max_runtime_slots: 123,
        ..ExtraParams::default()
    };
    gm.update_task_extra_params(&tidb_gocontext::Context::background(), id, &params)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(
        format!("{:?}", task.base.extra_params),
        format!("{params:?}")
    );

    let params = ExtraParams {
        target_steps: vec![STEP_ONE],
        ..ExtraParams::default()
    };
    gm.update_task_extra_params(&tidb_gocontext::Context::background(), id, &params)
        .unwrap();
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(
        format!("{:?}", task.base.extra_params),
        format!("{params:?}")
    );
}

/// Go `checkTaskAfterModify`.
fn check_task_after_modify(
    gm: &TaskManager,
    task_id: i64,
    expect_concurrency: isize,
    expect_max_node: isize,
    expected_meta: &[u8],
    expected_st_concurrencies: &[isize],
) {
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_RUNNING);
    assert_eq!(task.base.required_slots, expect_concurrency);
    assert_eq!(task.base.max_node_count, expect_max_node);
    assert_eq!(task.meta, expected_meta);
    assert_eq!(
        format!("{:?}", task.modify_param),
        format!("{:?}", ModifyParam::default())
    );
    let mut got_subtasks = gm
        .get_subtasks_with_history(
            &tidb_gocontext::Context::background(),
            task.base.id,
            STEP_ONE,
        )
        .unwrap();
    assert_eq!(got_subtasks.len(), expected_st_concurrencies.len());
    got_subtasks.sort_by_key(|subtask| subtask.base.ordinal);
    for (i, expected) in expected_st_concurrencies.iter().enumerate() {
        assert_eq!(got_subtasks[i].base.concurrency, *expected);
    }
}

/// Go `TestModifyTask`.
#[test]
fn test_modify_task() {
    use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

    let (_stack, gm) = init_table_test();
    gm.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();

    let id = gm
        .create_task(
            &tidb_gocontext::Context::background(),
            "key1",
            &tp("test"),
            "",
            4,
            "",
            1,
            &ExtraParams::default(),
            b"test",
        )
        .unwrap();

    let modify = |task_id: i64, prev_state: TaskState| {
        gm.modify_task_by_id(
            &tidb_gocontext::Context::background(),
            task_id,
            &ModifyParam {
                prev_state,
                ..ModifyParam::default()
            },
        )
    };
    assert!(modify(id, TASK_STATE_REVERTING)
        .unwrap_err()
        .is(&tidb_dxf_storage::StorageError::TaskStateNotAllow));
    assert!(modify(123123123, TASK_STATE_PAUSED)
        .unwrap_err()
        .is(&tidb_dxf_storage::StorageError::TaskNotFound));
    assert!(modify(id, TASK_STATE_PAUSED)
        .unwrap_err()
        .is(&tidb_dxf_storage::StorageError::TaskChanged));

    // task changed in middle of modifying
    let (tx, rx) = crossbeam_channel::bounded::<()>(0);
    let counter = Arc::new(AtomicI32::new(0));
    {
        let (counter, rx) = (Arc::clone(&counter), rx.clone());
        tidb_failpoint::enable_call(
            "github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeMoveToModifying",
            move |_| {
                if counter.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
                    rx.recv().unwrap();
                    rx.recv().unwrap();
                }
            },
        )
        .unwrap();
    }
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_PENDING);
    assert_eq!(task.base.max_node_count, 1);
    let subtasks: Vec<Subtask> = (0..4)
        .map(|i| {
            Subtask::new(
                STEP_ONE,
                task.base.id,
                task.base.tp.clone(),
                ":4000",
                task.base.required_slots,
                EMPTY_META.to_vec(),
                i + 1,
            )
        })
        .collect();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            tx.send(()).unwrap();
            gm.switch_task_step(
                &tidb_gocontext::Context::background(),
                &task,
                &TASK_STATE_RUNNING,
                STEP_ONE,
                &subtasks,
            )
            .unwrap();
            tx.send(()).unwrap();
        });
        assert!(modify(id, TASK_STATE_PENDING)
            .unwrap_err()
            .is(&tidb_dxf_storage::StorageError::TaskChanged));
    });
    tidb_failpoint::disable(
        "github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeMoveToModifying",
    );

    // move to 'modifying' success
    let task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_RUNNING);
    let param = ModifyParam {
        prev_state: TASK_STATE_RUNNING,
        modifications: vec![
            Modification {
                tp: MODIFY_REQUIRED_SLOTS,
                to: 2,
            },
            Modification {
                tp: MODIFY_MAX_NODE_COUNT,
                to: 3,
            },
        ],
    };
    gm.modify_task_by_id(&tidb_gocontext::Context::background(), id, &param)
        .unwrap();
    let mut task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_MODIFYING);
    assert_eq!(format!("{:?}", task.modify_param), format!("{param:?}"));

    // modified
    let mut got_subtasks = gm
        .get_subtasks_with_history(
            &tidb_gocontext::Context::background(),
            task.base.id,
            STEP_ONE,
        )
        .unwrap();
    got_subtasks.sort_by_key(|subtask| subtask.base.ordinal);
    assert_eq!(got_subtasks.len(), subtasks.len());
    gm.finish_subtask(
        &tidb_gocontext::Context::background(),
        &got_subtasks[0].base.exec_id,
        got_subtasks[0].base.id,
        &[],
    )
    .unwrap();
    gm.start_subtask(
        &tidb_gocontext::Context::background(),
        got_subtasks[1].base.id,
        &got_subtasks[1].base.exec_id,
    )
    .unwrap();
    gm.execute_sql_with_new_session(
        &tidb_gocontext::Context::background(),
        "update mysql.tidb_background_subtask set state='paused' where id=%?",
        &[tidb_sqlescape::SqlArg::Signed(got_subtasks[2].base.id)],
    )
    .unwrap();
    task.base.required_slots = 2;
    task.base.max_node_count = 3;
    task.meta = b"modified".to_vec();
    gm.modified_task(&tidb_gocontext::Context::background(), &task)
        .unwrap();
    check_task_after_modify(&gm, task.base.id, 2, 3, b"modified", &[4, 2, 2, 2]);

    // task state changed before move to 'modified'
    let param = ModifyParam {
        prev_state: TASK_STATE_RUNNING,
        modifications: vec![Modification {
            tp: MODIFY_REQUIRED_SLOTS,
            to: 3,
        }],
    };
    gm.modify_task_by_id(&tidb_gocontext::Context::background(), id, &param)
        .unwrap();
    let mut task = gm
        .get_task_by_id(&tidb_gocontext::Context::background(), id)
        .unwrap();
    assert_eq!(task.base.state, TASK_STATE_MODIFYING);
    assert_eq!(format!("{:?}", task.modify_param), format!("{param:?}"));
    let (tx, rx) = crossbeam_channel::bounded::<()>(0);
    let called = Arc::new(AtomicBool::new(false));
    {
        let called = Arc::clone(&called);
        tidb_failpoint::enable_call(
            "github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeModifiedTask",
            move |_| {
                if called.swap(true, Ordering::SeqCst) {
                    return;
                }
                rx.recv().unwrap();
                rx.recv().unwrap();
            },
        )
        .unwrap();
    }
    let mut task_clone = task.clone();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            tx.send(()).unwrap();
            // NOTE: this will NOT happen in real case, because the task can NOT move
            // to 'modifying' again to change modify params.
            // here just to show that if another client finishes modifying, our modify
            // will skip silently.
            task_clone.base.required_slots = 5;
            task_clone.base.max_node_count = 50;
            task_clone.meta = b"modified-other".to_vec();
            gm.modified_task(&tidb_gocontext::Context::background(), &task_clone)
                .unwrap();
            tx.send(()).unwrap();
        });
        task.base.required_slots = 3;
        task.base.max_node_count = 30;
        task.meta = b"modified2".to_vec();
        gm.modified_task(&tidb_gocontext::Context::background(), &task)
            .unwrap();
    });
    tidb_failpoint::disable("github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeModifiedTask");
    check_task_after_modify(&gm, task.base.id, 5, 50, b"modified-other", &[4, 5, 5, 5]);
}

/// The store's task manager, which Go's `BootstrapSession` always sets
/// (`InitDistTaskLoop`'s first step, before it may stop for
/// `MockDisableDistTask`); the test stacks do not start the DXF loop.
fn bootstrap_task_manager(stack: &UnistoreClusterStack) {
    set_task_manager(Some(Arc::new(TaskManager::new(
        stack.factory.dxf_session_pool(),
    ))));
}

/// The node's exec ID (Go's mock infosync answers `:4000`).
fn local_exec_id(stack: &UnistoreClusterStack) -> String {
    let syncer = stack.factory.server_info().unwrap();
    tidb_util_disttask::generate_subtask_exec_id(
        &syncer,
        &syncer.get_local_server_info().static_info.id,
    )
}

/// Go `TestSetTiDBServiceScopeCaseInsensitive` (`pkg/executor/set_test.go`).
#[test]
fn test_set_tidb_service_scope_case_insensitive() {
    let (stack, _users) = cop_backed_stack();
    bootstrap_task_manager(&stack);
    let mut tk = stack.factory.open_session(session_context(308)).unwrap();
    let role = format!(
        "select role from mysql.dist_framework_meta where host='{}'",
        local_exec_id(&stack)
    );

    let origin_config = tidb_config::config_tree::config::get_global_config();
    let origin_service_scope = tidb_vardef::service_scope();

    rows(&mut tk, "set global tidb_service_scope='BaCkGround'");
    assert_eq!(
        displayed(rows(&mut tk, "select @@global.tidb_service_scope")),
        [["background"]]
    );
    assert_eq!(tidb_vardef::service_scope(), "background");
    assert_eq!(
        tidb_config::config_tree::config::get_global_config()
            .instance
            .tidb_service_scope,
        "background"
    );
    assert_eq!(displayed(rows(&mut tk, &role)), [["background"]]);

    rows(&mut tk, "set instance tidb_service_scope='BackGround'");
    assert_eq!(
        displayed(rows(&mut tk, "select @@global.tidb_service_scope")),
        [["background"]]
    );
    assert_eq!(tidb_vardef::service_scope(), "background");
    assert_eq!(
        tidb_config::config_tree::config::get_global_config()
            .instance
            .tidb_service_scope,
        "background"
    );
    assert_eq!(displayed(rows(&mut tk, &role)), [["background"]]);

    tidb_config::config_tree::config::store_global_config(origin_config);
    tidb_vardef::set_service_scope(origin_service_scope);
}

/// `tidb_service_scope` is a node-wide identifier. Go validates the original
/// spelling through `pkg/util/naming.Check`, stores its ASCII-lowercase form,
/// and leaves the previous value untouched when validation fails.
#[test]
fn service_scope_uses_the_shared_naming_contract() {
    let (stack, _users) = cop_backed_stack();
    bootstrap_task_manager(&stack);
    let mut first = stack.factory.open_session(session_context(309)).unwrap();
    let mut second = stack.factory.open_session(session_context(310)).unwrap();

    rows(&mut first, "SET GLOBAL tidb_service_scope = 'Scope_1-A'");
    assert_eq!(
        displayed(rows(&mut first, "SELECT @@tidb_service_scope")),
        [["scope_1-a"]]
    );
    assert_eq!(
        displayed(rows(&mut second, "SELECT @@global.tidb_service_scope")),
        [["scope_1-a"]]
    );

    let invalid = "bad scope";
    let error = first
        .node_conn()
        .execute(&format!("SET GLOBAL tidb_service_scope = '{invalid}'"))
        .err()
        .expect("an invalid scope is refused");
    assert_eq!(error.code, 1105, "{error:?}");
    assert_eq!(
        error.message,
        "the value 'bad scope' is invalid. It must be 64 characters or fewer and consist only of letters (a-z, A-Z), numbers (0-9), hyphens (-), and underscores (_)"
    );
    assert_eq!(
        displayed(rows(&mut first, "SELECT @@tidb_service_scope")),
        [["scope_1-a"]],
        "a rejected assignment must not mutate the node-wide value"
    );

    let too_long = "a".repeat(65);
    let error = first
        .node_conn()
        .execute(&format!("SET GLOBAL tidb_service_scope = '{too_long}'"))
        .err()
        .expect("a too long scope is refused");
    assert_eq!(error.code, 1105, "{error:?}");
    assert!(error.message.contains("64 characters or fewer"));
}

/// Go `TestScheduleFlag` (`handle/status_testkit_test.go`).
#[test]
fn test_schedule_flag() {
    use tidb_dxf::schstatus::{TtlFlag, TtlInfo, PAUSE_SCALE_IN_FLAG};

    let (_stack, task_mgr) = init_table_test();
    // not set
    assert!(
        tidb_dxf_handle::get_schedule_flags(&tidb_gocontext::Context::background(), &task_mgr)
            .unwrap()
            .is_empty()
    );
    // enabled flag
    // in CI, the stored and unmarshalled time might have different time zone,
    // so unify to UTC.
    let expire_time = chrono::Utc
        .timestamp_opt(Local::now().timestamp() + 3600, 0)
        .unwrap()
        .fixed_offset();
    let hour_nanos = 3_600_000_000_000;
    let mut flag = TtlFlag {
        enabled: true,
        ttl_info: TtlInfo {
            ttl_nanoseconds: hour_nanos,
            expire_time,
        },
    };
    tidb_dxf_handle::update_pause_scale_in_flag(&tidb_gocontext::Context::background(), &flag)
        .unwrap();
    let flags =
        tidb_dxf_handle::get_schedule_flags(&tidb_gocontext::Context::background(), &task_mgr)
            .unwrap();
    assert_eq!(flags.len(), 1);
    let mut got_flag = flags[&PAUSE_SCALE_IN_FLAG].clone();
    got_flag.ttl_info.expire_time = got_flag
        .ttl_info
        .expire_time
        .with_timezone(&chrono::Utc)
        .fixed_offset();
    assert_eq!(got_flag, flag);
    // expired flag
    flag.ttl_info.expire_time = (Local::now() - chrono::Duration::hours(1)).fixed_offset();
    tidb_dxf_handle::update_pause_scale_in_flag(&tidb_gocontext::Context::background(), &flag)
        .unwrap();
    assert!(
        tidb_dxf_handle::get_schedule_flags(&tidb_gocontext::Context::background(), &task_mgr)
            .unwrap()
            .is_empty()
    );
    // disabled flag
    let flag = TtlFlag {
        enabled: false,
        ..TtlFlag::default()
    };
    tidb_dxf_handle::update_pause_scale_in_flag(&tidb_gocontext::Context::background(), &flag)
        .unwrap();
    assert!(
        tidb_dxf_handle::get_schedule_flags(&tidb_gocontext::Context::background(), &task_mgr)
            .unwrap()
            .is_empty()
    );
}

/// Go `TestPlanner` (`planner/planner_test.go`). Go's mock store runs the
/// domain's DXF loop, which registers the node in
/// `mysql.dist_framework_meta`; the Rust domain composes that loop in a
/// later milestone, so the test registers the node itself.
#[test]
fn test_planner() {
    use tidb_dxf_planner::{LogicalPlan, PhysicalPlan, PlanCtx, PlanError, Planner};

    /// Go `mock.MockLogicalPlan`, as the test sets its expectations.
    struct MockLogicalPlan;

    impl LogicalPlan for MockLogicalPlan {
        fn get_task_extra_params(&self) -> ExtraParams {
            ExtraParams {
                manual_recovery: true,
                ..ExtraParams::default()
            }
        }
        fn to_task_meta(&self) -> Result<Vec<u8>, PlanError> {
            Ok(b"mock".to_vec())
        }
        fn from_task_meta(&mut self, _: &[u8]) -> Result<(), PlanError> {
            unreachable!("the test sets no expectation")
        }
        fn to_physical_plan(&self, _: &PlanCtx<'_>) -> Result<PhysicalPlan, PlanError> {
            unreachable!("the test sets no expectation")
        }
    }

    let (_stack, mgr) = init_table_test();
    mgr.init_meta(&tidb_gocontext::Context::background(), ":4000", "")
        .unwrap();
    let p = Planner::new();
    let mut task_id = 0;
    mgr.with_new_session(&mut |se| {
        let p_ctx = PlanCtx {
            session_ctx: Some(se),
            task_key: "1".to_owned(),
            task_type: tp("example"),
            thread_cnt: 1,
            ..PlanCtx::default()
        };
        task_id = p
            .run(&p_ctx, &MockLogicalPlan, &mgr)
            .map_err(|error| tidb_dxf_storage::StorageError::Other(error.to_string()))?;
        Ok(())
    })
    .unwrap();
    let task = mgr
        .get_task_by_id(&tidb_gocontext::Context::background(), task_id)
        .unwrap();
    assert_eq!(task.base.required_slots, 1);
    assert_eq!(task.base.tp, tp("example"));
    assert!(task.base.extra_params.manual_recovery);
}

/// Go `dxfutil.AcquireTaskRuntime` and `CheckTaskRuntime` over the node's
/// own server (Go's `Domain`): a task of the node's keyspace runs on the
/// domain's runtime; on a classic kernel no other keyspace is reachable,
/// with Go's `crossks` errors.
#[test]
fn dxf_task_runtime_is_the_domain_on_a_classic_kernel() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (_stack, tm) = init_table_test();
    let current_ks = tidb_config::config_tree::config::get_global_keyspace_name();

    let (runtime, release) = tidb_dxf_dxfutil::acquire_task_runtime(
        tm.as_ref(),
        &current_ks,
        &tidb_dxf_dxfutil::gen_holder_id("executor", 1),
    )
    .unwrap();
    tidb_dxf_dxfutil::check_task_runtime(runtime.as_ref(), &current_ks).unwrap();
    release();

    let error = tidb_dxf_dxfutil::acquire_task_runtime(tm.as_ref(), "other_ks", "")
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "cross keyspace runtime holderID must not be empty"
    );
    let error = tidb_dxf_dxfutil::acquire_task_runtime(tm.as_ref(), "other_ks", "DXF/executor/1")
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "cross keyspace is not available in classic kernel or current keyspace"
    );
}

/// Go `pkg/dxf/example`'s `TestExampleApplication`: the example task runs
/// through both steps on the node's DXF framework loop.
#[test]
fn test_example_application() {
    use tidb_dxf_example::{new_scheduler, new_task_executor, PostCleanupImpl, TaskMeta};

    tidb_dxf_scheduler::register_scheduler_factory(
        TASK_TYPE_EXAMPLE,
        Arc::new(|ctx, task, param| {
            new_scheduler(ctx, task, param) as Arc<dyn tidb_dxf_scheduler::Scheduler>
        }),
    );
    tidb_dxf_scheduler::register_scheduler_clean_up_factory(
        TASK_TYPE_EXAMPLE,
        Arc::new(|| Arc::new(PostCleanupImpl) as Arc<dyn tidb_dxf_scheduler::CleanUpRoutine>),
    );

    tidb_dxf_taskexecutor::register_task_type(
        TASK_TYPE_EXAMPLE,
        Arc::new(|ctx, task, param| {
            new_task_executor(ctx, task, param) as Arc<dyn tidb_dxf_taskexecutor::TaskExecutor>
        }),
    );

    // Go `testkit.CreateMockStore`: `BootstrapSession` ends with
    // `InitDistTaskLoop`.
    let (stack, _users) = cop_backed_stack();
    let _dist_task_loop = stack.factory.init_dist_task_loop().unwrap();
    let ctx = tidb_gocontext::Context::background();
    let meta = TaskMeta { subtask_count: 3 };
    let bytes = serde_json::to_vec(&meta).unwrap();
    let scope = tidb_dxf_handle::get_target_scope();
    let task = tidb_dxf_handle::submit_task(
        &ctx,
        "test",
        &TASK_TYPE_EXAMPLE,
        stack.factory.store_keyspace(),
        1,
        &scope,
        0,
        &bytes,
    )
    .unwrap();
    tidb_dxf_handle::wait_task_done_by_key(&ctx, &task.base.key).unwrap();
}

/// Go `TestSetScope` (`integrationtests/framework_scope_test.go`); Go's
/// `:4000` is the node's exec ID under Go's mock infosync.
#[test]
fn test_set_scope() {
    let (stack, _users) = cop_backed_stack();
    bootstrap_task_manager(&stack);
    let mut tk = stack.factory.open_session(session_context(311)).unwrap();
    let host = local_exec_id(&stack);

    // 1. set rand sys var.
    rows(&mut tk, "set global tidb_service_scope=rand");
    // 2. set keyspace id.
    rows(
        &mut tk,
        &format!(
            "update mysql.dist_framework_meta set keyspace_id = 16777216 where host = '{host}'"
        ),
    );
    assert_eq!(
        displayed(rows(
            &mut tk,
            &format!("select keyspace_id from mysql.dist_framework_meta where host = '{host}'")
        )),
        [["16777216"]]
    );
    rows(&mut tk, r#"set global tidb_service_scope="""#);
}

/// Go probe `TestStoreKeyspaceIdentitySurvivesConfigChange` in `zzprobe/o15_store`:
/// changing global config after opening the store does not change its identity.
#[test]
fn test_store_keyspace_identity_survives_config_change() {
    use tidb_config::config_tree::config::{get_global_config, store_global_config, update_global};
    let (_stack, tm) = init_table_test();
    struct Restore(std::sync::Arc<tidb_config::config_tree::config::Config>);
    impl Drop for Restore {
        fn drop(&mut self) {
            store_global_config(std::sync::Arc::clone(&self.0));
        }
    }
    let _restore = Restore(get_global_config());
    update_global(|config| config.keyspace_name = "changed_after_open".into());
    tm.with_new_session(&mut |session| {
        let expected = if tidb_config_kerneltype::is_next_gen() {
            "SYSTEM"
        } else {
            ""
        };
        assert_eq!(session.store_keyspace(), expected);
        assert_eq!(
            session.sql_server().get_runtime().store_keyspace(),
            expected
        );
        Ok(())
    })
    .unwrap();
}

/// Go `TestGetScheduleStatus` (`handle/status_testkit_test.go`).
#[test]
fn test_get_schedule_status() {
    let (stack, gm) = init_table_test();
    let ctx = tidb_gocontext::Context::background();
    let syncer = stack.factory.server_info().unwrap();
    let info = syncer.get_local_server_info();
    let exec_id = tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
        &info.static_info.ip,
        info.static_info.port,
    );
    // Go's testkit starts the DXF loop; this fixture registers its node explicitly.
    gm.init_meta(&ctx, &exec_id, "").unwrap();
    let status = tidb_dxf_handle::get_schedule_status(&ctx, &syncer).unwrap();
    assert_eq!(status.version, schstatus::VERSION1);
    assert_eq!(status.task_queue.scheduled_count, 0);
    assert_eq!(
        status.tidb_worker.cpu_count,
        tidb_dxf_storage::get_dxf_cpu_count()
    );
    assert_eq!(status.tidb_worker.current_count, 1);
    assert_eq!(status.tidb_worker.required_count, 1);
    assert_eq!(
        status.tidb_worker.busy_nodes,
        [schstatus::Node {
            id: exec_id,
            is_owner: true
        }]
    );
    assert_eq!(status.tikv_worker.required_count, 1);
    assert!(status.flags.is_empty());
}

/// Go `TestNodeInfoAndBusyNodes` (`handle/status_testkit_test.go`).
#[test]
fn test_node_info_and_busy_nodes() {
    let (stack, gm) = init_table_test();
    let ctx = tidb_gocontext::Context::background();
    assert_eq!(
        tidb_dxf_handle::get_nodes_info(&ctx, &gm).unwrap(),
        (0, tidb_dxf_storage::get_dxf_cpu_count())
    );
    gm.init_meta(&ctx, "node1", "").unwrap();
    assert_eq!(
        tidb_dxf_handle::get_nodes_info(&ctx, &gm).unwrap(),
        (1, tidb_dxf_storage::get_dxf_cpu_count())
    );
    let syncer = stack.factory.server_info().unwrap();
    let info = syncer.get_local_server_info();
    let owner_id = tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
        &info.static_info.ip,
        info.static_info.port,
    );
    let owner = schstatus::Node {
        id: owner_id.clone(),
        is_owner: true,
    };
    assert_eq!(
        tidb_dxf_handle::get_busy_nodes(&ctx, &gm, &syncer).unwrap(),
        [owner.clone()]
    );
    for (id, state) in [(&*owner_id, "pending"), (":4001", "running")] {
        gm.execute_sql_with_new_session(&ctx, &format!(
            "insert into mysql.tidb_background_subtask({}) values(1, '1', %?, '{{}}', %?, 1, 1, NULL, CURRENT_TIMESTAMP(), '{{}}', '{{}}')",
            tidb_dxf_storage::INSERT_SUBTASK_COLUMNS), &[
                tidb_sqlescape::SqlArg::String(id.as_bytes()), tidb_sqlescape::SqlArg::String(state.as_bytes())
            ]).unwrap();
    }
    let mut nodes = tidb_dxf_handle::get_busy_nodes(&ctx, &gm, &syncer).unwrap();
    let mut expected = vec![
        owner,
        schstatus::Node {
            id: ":4001".into(),
            is_owner: false,
        },
    ];
    nodes.sort_by(|a, b| a.id.cmp(&b.id));
    expected.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(nodes, expected);
}

/// Go `jobhistory_test.TestGetFromHistory`.
#[test]
fn test_get_from_history() {
    use tidb_sqlescape::SqlArg;
    let (_stack, tm) = init_table_test();
    let ctx = tidb_gocontext::Context::background();
    tm.init_meta(&ctx, ":4000", "").unwrap();
    let meta = br#"{"Plan":{"DistSQLScanConcurrency":16,"DesiredTableInfo":{"index_info":[{"id":1},{"id":2}],"cols":[{"id":1},{"id":2},{"id":3}]},"TotalFileSize":2147483648},"Summary":{"row-count":1024}}"#;
    let task_id = tm
        .create_task(
            &ctx,
            &tidb_dxf_importinto_taskkey::for_job_in_keyspace("ks1", 9527),
            &IMPORT_INTO,
            "ks1",
            8,
            "",
            4,
            &ExtraParams::default(),
            meta,
        )
        .unwrap();
    for (step, group, start, end, bytes) in [
        (IMPORT_STEP_ENCODE_AND_SORT, "data", 100, 700, 1_073_741_824),
        (
            IMPORT_STEP_WRITE_AND_INGEST,
            "data",
            700,
            2500,
            1_073_741_824,
        ),
        (
            IMPORT_STEP_WRITE_AND_INGEST,
            "index-1",
            900,
            2100,
            536_870_912,
        ),
        (IMPORT_STEP_POST_PROCESS, "data", 0, 0, 0),
    ] {
        let meta = format!(r#"{{"kv-group":"{group}"}}"#);
        let id = testutil::insert_subtask(
            &tm,
            task_id,
            step,
            "tidb-1",
            Some(meta.as_bytes()),
            &SUBTASK_STATE_SUCCEED,
            &IMPORT_INTO,
            8,
        );
        let summary = format!(r#"{{"bytes":{bytes}}}"#);
        tm.execute_sql_with_new_session(&ctx,
            "update mysql.tidb_background_subtask set start_time = %?, state_update_time = %?, summary = %?, meta = %? where id = %?",
            &[SqlArg::Signed(start), SqlArg::Signed(end), SqlArg::String(summary.as_bytes()),
              SqlArg::Bytes(Some(meta.as_bytes())), SqlArg::Signed(id)]).unwrap();
    }
    let task = tm.get_task_by_id(&ctx, task_id).unwrap();
    tm.transfer_tasks2_history(&ctx, &[task]).unwrap();
    let info = tidb_dxf_importinto_jobhistory::get_from_history(&ctx, &tm, "ks1", 9527).unwrap();
    assert_eq!(info.job_id, 9527);
    assert_eq!(info.keyspace, "ks1");
    assert_eq!(info.task_id, task_id);
    assert_eq!(info.state, "pending");
    assert_eq!(info.concurrency, 8);
    assert_eq!(info.max_node_count, 4);
    assert_eq!(info.distsql_scan_concurrency, 16);
    assert_eq!(info.index_count, 2);
    assert_eq!(info.column_count, 3);
    assert_eq!(info.file_size, "2GiB");
    assert_eq!(info.data_kv_size, "1GiB");
    assert_eq!(info.index_kv_size, "512MiB");
    assert!(!info.per_core_speed.is_empty());
    assert!(!info.overall_speed.is_empty());
    assert_eq!(info.row_count, 1024);
    assert_eq!(info.row_length, 2_097_152);
    assert_eq!(info.duration.total, "40m0s");
    assert_eq!(info.duration.encode, "10m0s");
    assert_eq!(info.duration.ingest, "30m0s");
    assert!(info.duration.merge_sort.is_empty());
    assert!(info.duration.collect_conflicts.is_empty());
    assert!(info.duration.resolve_conflicts.is_empty());
    assert!(info.duration.post_process.is_empty());
    let error =
        tidb_dxf_importinto_jobhistory::get_from_history(&ctx, &tm, "ks1", 9528).unwrap_err();
    assert!(error.to_string().contains("not found in history"));
    assert!(error.is(&tidb_dxf_storage::StorageError::TaskNotFound));
}

/// Go `TestGetScheduleTuneFactors` (`handle/status_testkit_test.go`).
#[test]
fn test_get_schedule_tune_factors() {
    let (stack, tm) = init_table_test();
    tidb_dxf_storage::set_dxf_svc_task_mgr(tm);
    let ctx = tidb_gocontext::Context::background();
    let keyspace = stack.factory.store_keyspace();
    assert_eq!(
        tidb_dxf_handle::get_schedule_tune_factors(&ctx, keyspace).unwrap(),
        schstatus::get_default_tune_factors()
    );
    let mut factors = schstatus::TtlTuneFactors {
        ttl_info: schstatus::TtlInfo {
            ttl_nanoseconds: 3_600_000_000_000,
            expire_time: (chrono::Utc::now() + chrono::Duration::hours(1)).fixed_offset(),
        },
        tune_factors: schstatus::TuneFactors {
            amplify_factor: 1.5,
        },
    };
    let store = stack.factory.meta_store.get().unwrap();
    store
        .run_in_new_txn(&ctx, tidb_kv::INTERNAL_DIST_TASK, true, &mut |txn| {
            tidb_meta::transaction::Mutator::new(txn)
                .set_dxf_schedule_tune_factors(keyspace, &factors)
        })
        .unwrap();
    assert_eq!(
        tidb_dxf_handle::get_schedule_tune_factors(&ctx, keyspace).unwrap(),
        factors.tune_factors
    );
    factors.ttl_info.expire_time = (chrono::Utc::now() - chrono::Duration::hours(1)).fixed_offset();
    store
        .run_in_new_txn(&ctx, tidb_kv::INTERNAL_DIST_TASK, true, &mut |txn| {
            tidb_meta::transaction::Mutator::new(txn)
                .set_dxf_schedule_tune_factors(keyspace, &factors)
        })
        .unwrap();
    assert_eq!(
        tidb_dxf_handle::get_schedule_tune_factors(&ctx, keyspace).unwrap(),
        schstatus::get_default_tune_factors()
    );
}
