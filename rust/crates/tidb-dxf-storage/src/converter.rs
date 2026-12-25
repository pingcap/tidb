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


//! Go `converter.go`: the framework's table rows as `proto` values.

use chrono::{DateTime, FixedOffset, TimeZone};
use tidb_datatype::DatumRow as _;
use tidb_datatype::Datum;
use tidb_dxf::{int_2_type, ExtraParams, ModifyParam, Step, Subtask, SubtaskBase, SubtaskState, Task, TaskBase, TaskState, TaskType};

/// Go's zero `time.Time`, as this port's `proto` values hold it.
pub(crate) fn zero_time() -> DateTime<FixedOffset> {
    tidb_dxf::go_zero_time()
}

/// Go `r.GetJSON(idx).String()`.
pub(crate) fn get_json_string(row: &[Datum], idx: usize) -> String {
    match row.get(idx) {
        Some(Datum::Json(value)) => value.to_string(),
        _ => row.get_string(idx),
    }
}

/// Go `r.GetTime(idx).GoTime(time.Local)`, its error ignored.
pub(crate) fn get_local_time(row: &[Datum], idx: usize) -> DateTime<FixedOffset> {
    match row.get(idx) {
        Some(Datum::Time(value)) => value
            .go_time(&chrono::Local)
            .map_or_else(|_| zero_time(), |time| time.fixed_offset()),
        _ => zero_time(),
    }
}

/// Go `time.Unix(ts, 0)`, in the local zone.
fn unix_local(seconds: i64) -> DateTime<FixedOffset> {
    chrono::Local
        .timestamp_opt(seconds, 0)
        .single()
        .map_or_else(zero_time, |time| time.fixed_offset())
}

/// Go `row2TaskBasic`.
pub(crate) fn row2_task_basic(r: &[Datum]) -> TaskBase {
    let create_time = get_local_time(r, 7);
    let mut extra_params = ExtraParams::default();
    if !r.is_null(10) {
        let text = get_json_string(r, 10);
        match serde_json::from_str(&text) {
            Ok(params) => extra_params = params,
            Err(error) => tracing::error!(%error, "unmarshal task extra params"),
        }
    }
    TaskBase {
        id: r.get_int64(0),
        key: r.get_string(1),
        tp: TaskType::new(r.get_string(2)),
        state: TaskState::new(r.get_string(3)),
        step: Step(r.get_int64(4)),
        priority: r.get_int64(5) as isize,
        required_slots: r.get_int64(6) as isize,
        create_time,
        target_scope: r.get_string(8),
        max_node_count: r.get_int64(9) as isize,
        extra_params,
        keyspace: r.get_string(11),
    }
}

/// Go `errors.New(text)`: a stored error that is not Go's `*errors.Error`
/// JSON, kept as its raw text.
#[derive(Debug)]
pub struct TaskError(pub String);

impl std::fmt::Display for TaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TaskError {}

/// Go `row2TaskError`: Go's `*errors.Error` read back from its JSON.
pub(crate) fn row2_task_error(r: &[Datum], idx: usize) -> Option<std::sync::Arc<dyn std::error::Error + Send + Sync>> {
    if r.is_null(idx) {
        return None;
    }
    let err_bytes = r.get_bytes(idx);
    match serde_json::from_slice::<tidb_terror::TerrorError>(&err_bytes) {
        Ok(std_err) => Some(std::sync::Arc::new(std_err)),
        Err(error) => {
            tracing::error!(%error, "unmarshal task error");
            Some(std::sync::Arc::new(TaskError(String::from_utf8_lossy(&err_bytes).into_owned())))
        }
    }
}

/// Go `Row2Task`.
#[must_use]
pub fn row2_task(r: &[Datum]) -> Task {
    let base = row2_task_basic(r);
    let start_time = if r.is_null(12) { zero_time() } else { get_local_time(r, 12) };
    let state_update_time = if r.is_null(13) { zero_time() } else { get_local_time(r, 13) };
    let mut modify_param = ModifyParam::default();
    if !r.is_null(17) {
        match serde_json::from_str(&get_json_string(r, 17)) {
            Ok(param) => modify_param = param,
            Err(error) => tracing::error!(%error, "unmarshal task modify param"),
        }
    }
    Task {
        base,
        scheduler_id: r.get_string(15),
        start_time,
        state_update_time,
        meta: r.get_bytes(14).to_vec(),
        error: row2_task_error(r, 16),
        modify_param,
    }
}

/// Go `TaskIDToKey`: the decimal key the subtask tables store (their
/// `task_key` column is a varchar holding the task's id).
#[must_use]
pub fn task_id_to_key(task_id: i64) -> String {
    task_id.to_string()
}

/// Go `row2BasicSubTask`.
pub(crate) fn row2_basic_sub_task(r: &[Datum]) -> SubtaskBase {
    let task_id_str = r.get_string(2);
    let task_id = task_id_str.parse::<i64>().unwrap_or_else(|_| {
        tracing::warn!(subtask_id = %task_id_str, "unexpected subtask id");
        0
    });
    let ordinal = if r.is_null(8) { 0 } else { r.get_int64(8) as isize };
    // The subtask table defines start time as bigint.
    let start_time = if r.is_null(9) { zero_time() } else { unix_local(r.get_int64(9)) };
    SubtaskBase {
        id: r.get_int64(0),
        step: Step(r.get_int64(1)),
        task_id,
        tp: int_2_type(r.get_int64(3) as isize),
        exec_id: r.get_string(4),
        state: SubtaskState::new(r.get_string(5)),
        concurrency: r.get_int64(6) as isize,
        create_time: get_local_time(r, 7),
        ordinal,
        start_time,
    }
}

/// Go `Row2SubTask`.
#[must_use]
pub fn row2_sub_task(r: &[Datum]) -> Subtask {
    // The subtask table defines update time as bigint.
    let update_time = if r.is_null(10) { zero_time() } else { unix_local(r.get_int64(10)) };
    Subtask {
        base: row2_basic_sub_task(r),
        update_time,
        meta: r.get_bytes(11).to_vec(),
        summary: get_json_string(r, 12),
    }
}
