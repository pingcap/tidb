// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `utils.go`.

use std::fmt::Write as _;

use chrono::{DateTime, Days, Local, NaiveDate, NaiveTime};
use tidb_model::TableInfo;
use tidb_terror::MysqlError;

use crate::worker::{atoi, wrong_value_for_var, Worker, REPOSITORY_RETENTION_DAYS};

/// Go `generatePartitionDef`.
pub(crate) fn generate_partition_def(sb: &mut String, col: &str, now: DateTime<Local>) -> Result<(), String> {
    let _ = write!(sb, " PARTITION BY RANGE( TO_DAYS({col}) ) (");
    // No table is given, so the answer must be false.
    if generate_partition_ranges(sb, None, now)? {
        return Err("could not generate partition ranges".to_owned());
    }
    sb.push(')');
    Ok(())
}

/// Go `generatePartitionName`.
pub(crate) fn generate_partition_name(day: NaiveDate) -> String {
    format!("p{}", day.format("%Y%m%d"))
}

/// Go `parsePartitionName`: the midnight that starts the named day.
pub(crate) fn parse_partition_name(part: &str) -> Result<DateTime<Local>, String> {
    tidb_go_time_layout::parse("p20060102", part).map(|time| midnight(time.wall.date()))
}

/// Go `time.Date(day, 0, 0, 0, 0, time.Local)`.
pub(crate) fn midnight(day: NaiveDate) -> DateTime<Local> {
    tidb_go_zoneinfo::date(&Local, day.and_time(NaiveTime::MIN))
}

/// The names of a table's partitions, in definition order: none for Go's
/// `pi == nil || pi.Definitions == nil`.
pub(crate) fn partition_names(tb_info: &TableInfo) -> Vec<String> {
    tb_info.get_partition_info().map_or_else(Vec::new, |pi| {
        pi.read().definitions.map_visible(|definition| definition.name.lowercase().to_owned())
    })
}

/// Go `generatePartitionRanges`: whether today's and tomorrow's partitions
/// all exist; the missing ones are written.
pub(crate) fn generate_partition_ranges(
    sb: &mut String,
    tb_info: Option<&TableInfo>,
    now: DateTime<Local>,
) -> Result<bool, String> {
    // The latest partition of the table, or yesterday's if it has none. Note:
    // the partition named for today's date holds yesterday's data.
    let today = now.date_naive();
    let mut last_part = midnight(today);
    if let Some(name) = tb_info.map(partition_names).unwrap_or_default().last() {
        last_part = last_part.max(parse_partition_name(name)?);
    }

    // Add partitions for today and tomorrow.
    let mut all_existed = true;
    for i in 1..=2 {
        let new_part_date = today + Days::new(i);
        if midnight(new_part_date) > last_part {
            if !all_existed {
                sb.push_str(", ");
            }
            let _ = write!(
                sb,
                "PARTITION {} VALUES LESS THAN (TO_DAYS('{}'))",
                generate_partition_name(new_part_date),
                new_part_date.format("%Y-%m-%d")
            );
            all_existed = false;
        }
    }
    Ok(all_existed)
}

/// Go `errors.Join`: the errors there are, one per line.
pub(crate) fn join_errors(errors: impl IntoIterator<Item = String>) -> Option<String> {
    errors.into_iter().reduce(|joined, error| joined + "\n" + &error)
}

impl Worker {
    /// Go `setRetentionDays`.
    pub(crate) fn set_retention_days(&self, d: &str) -> Result<(), MysqlError> {
        let n = atoi(d).ok_or_else(|| wrong_value_for_var(REPOSITORY_RETENTION_DAYS, d))?;
        self.settings().retention_days = n;
        Ok(())
    }
}
