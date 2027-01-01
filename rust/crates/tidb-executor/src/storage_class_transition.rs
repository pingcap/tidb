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

//! Go `executor/storage_class_transition.go`: the rows of
//! `INFORMATION_SCHEMA.TIKV_STORAGE_CLASS_TRANSITIONS`.

use std::sync::Arc;

use tidb_datatype::{Datum, SessionTimeZone};
use tidb_ddl::storage_class_transition::StorageClassTransitionStatus;

use crate::infoschema_reader::{PrivMask, SchemaVisibility};

/// Go `storageClassTransitionRows`.
pub(crate) fn storage_class_transition_rows(
    mut statuses: Vec<StorageClassTransitionStatus>,
    visibility: &SchemaVisibility,
    location: &SessionTimeZone,
) -> Vec<Vec<Datum>> {
    statuses.sort_by_key(|status| (status.start_time, status.table_id, status.partition_id));
    statuses
        .iter()
        .filter(|status| {
            visibility.allows(&status.table_schema.to_lowercase(), &status.table_name.to_lowercase(), PrivMask::Any)
        })
        .map(|status| storage_class_transition_status_to_datums(location, status))
        .collect()
}

/// Go `storageClassTransitionStatusToDatums`.
fn storage_class_transition_status_to_datums(
    location: &SessionTimeZone,
    status: &StorageClassTransitionStatus,
) -> Vec<Datum> {
    let text = |value: &str| Datum::Bytes(value.as_bytes().to_vec());
    let time = |time: chrono::DateTime<chrono::Utc>| {
        tidb_datatype::Time::new(
            tidb_datatype::from_go_time(time.with_timezone(location)),
            tidb_datatype::TimeType::DateTime,
            6,
        )
        .map_or(Datum::Null, Datum::Time)
    };
    let valid = |datum: Datum| if status.status_valid { datum } else { Datum::Null };
    let (partition_name, partition_id) = if status.partition_id == 0 {
        (Datum::Null, Datum::Null)
    } else {
        (text(&status.partition_name), Datum::Int(status.partition_id))
    };
    vec![
        text(&status.table_schema),
        text(&status.table_name),
        Datum::Int(status.table_id),
        partition_name,
        partition_id,
        text(status.direction),
        valid(Datum::UInt(status.total_replicas)),
        valid(Datum::UInt(status.completed_replicas)),
        if status.progress_valid { valid(Datum::Real(status.progress)) } else { Datum::Null },
        time(status.start_time),
        Datum::UInt(status.duration.as_secs()),
        valid(time(status.last_update_time)),
    ]
}

/// Go `storageClassTransitionTimeZoneSetup`.
pub(crate) fn storage_class_transition_time_zone_setup(location: SessionTimeZone) -> tidb_sqlexec::SessionVarsSetup {
    Arc::new(move |vars| {
        let original_time_zone = vars.replace_time_zone(location.clone());
        Some(Box::new(move |vars| {
            vars.replace_time_zone(original_time_zone);
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestStorageClassTransitionToDatums`.
    #[test]
    fn test_storage_class_transition_to_datums() {
        let start = chrono::DateTime::parse_from_rfc3339("2026-08-12T01:02:03.456Z").unwrap().to_utc();
        let mut transition = StorageClassTransitionStatus::default();
        transition.table_schema = "test".to_owned();
        transition.table_name = "orders".to_owned();
        transition.table_id = 100;
        transition.direction = "TO_IA";
        transition.start_time = start;
        transition.duration = std::time::Duration::from_millis(2500);
        transition.total_replicas = 3;
        transition.progress = 0.5;
        let utc = SessionTimeZone::utc();
        let row = storage_class_transition_status_to_datums(&utc, &transition);
        assert_eq!(row.len(), 12);
        for null in [3, 4, 6, 7, 8, 11] {
            assert_eq!(row[null], Datum::Null, "{null}");
        }
        assert_eq!(row[10], Datum::UInt(2));

        transition.partition_name = "p0".to_owned();
        transition.partition_id = 101;
        transition.status_valid = true;
        transition.progress_valid = true;
        transition.completed_replicas = 1;
        transition.last_update_time = start + chrono::Duration::seconds(1);
        let row = storage_class_transition_status_to_datums(&utc, &transition);
        assert_eq!(row[3], Datum::Bytes(b"p0".to_vec()));
        assert_eq!(row[4], Datum::Int(101));
        assert_eq!((&row[6], &row[7], &row[8]), (&Datum::UInt(3), &Datum::UInt(1), &Datum::Real(0.5)));
        assert!(matches!(&row[11], Datum::Time(time) if time.to_string() == "2026-08-12 01:02:04.456000"), "{:?}", row[11]);
    }

    /// Go `TestStorageClassTransitionTimeZoneSetup`.
    #[test]
    fn test_storage_class_transition_time_zone_setup() {
        let mut vars = tidb_variable::SessionVars::new();
        let zone = |name: &str| tidb_timeutil::parse_time_zone(name).unwrap();
        vars.replace_time_zone(zone("-12:00"));
        let restore = storage_class_transition_time_zone_setup(zone("+14:00"))(&mut vars).unwrap();
        assert_eq!(vars.session_time_zone(), zone("+14:00"));
        restore(&mut vars);
        assert_eq!(vars.session_time_zone(), zone("-12:00"));
    }
}
