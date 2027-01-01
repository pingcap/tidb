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

use super::*;
use crate::ColumnarIndexType;

pub(crate) fn encoded_job<T: JobArgs>(
    version: JobVersion,
    action: ActionType,
    value: GoShared<T>,
) -> Job {
    let mut job = Job {
        version,
        type_: action,
        ..Default::default()
    };
    job.fill_args(Some(value));
    let bytes = job.encode(true).expect("encode job arguments");
    let mut decoded = Job::default();
    decoded.decode(&bytes).expect("decode job envelope");
    decoded
}

pub(crate) fn encoded_finished_job<T: FinishedJobArgs>(
    version: JobVersion,
    action: ActionType,
    value: GoShared<T>,
) -> Job {
    let mut job = Job {
        version,
        type_: action,
        ..Default::default()
    };
    job.fill_finished_args(Some(value));
    let bytes = job.encode(true).expect("encode finished job arguments");
    let mut decoded = Job::default();
    decoded
        .decode(&bytes)
        .expect("decode finished job envelope");
    decoded
}

#[test]
pub(crate) fn v2_getter_reuses_the_exact_typed_pointer() {
    let database = GoShared::new(DBInfo::default());
    let args = GoShared::new(CreateSchemaArgs {
        db_info: GoField::new(Some(database.clone())),
    });
    let mut job = Job {
        version: JobVersion::V2,
        ..Default::default()
    };
    job.fill_args(Some(args.clone()));

    let fetched = get_create_schema_args(&mut job)
        .expect("cached V2 args")
        .expect("non-nil CreateSchemaArgs");
    assert!(fetched.ptr_eq(&args));
    assert!(fetched
        .read()
        .db_info
        .get()
        .expect("DBInfo pointer")
        .ptr_eq(&database));
    assert_eq!(
        job.decoded_args()
            .get(0)
            .dynamic_type()
            .expect("typed pointer")
            .display_name(),
        "*model.CreateSchemaArgs"
    );

    let wrong = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        get_drop_schema_args(&mut job)
    }));
    assert!(wrong.is_err(), "Go type assertion must panic");

    job.encode(true).expect("persist V2 typed args");
    job.clear_decoded_args();
    let rebuilt = get_create_schema_args(&mut job)
        .expect("decode V2 raw args")
        .expect("non-nil rebuilt args");
    assert!(!rebuilt.ptr_eq(&args));
}

#[test]
fn v2_null_retains_a_non_nil_interface_with_a_typed_nil_pointer() {
    let mut job = Job {
        version: JobVersion::V2,
        raw_args: Some(crate::PersistedRawJson::from_bytes(b"null".to_vec())),
        ..Default::default()
    };
    assert!(get_create_schema_args(&mut job)
        .expect("typed null decode")
        .is_none());
    let cached = job.decoded_args().get(0);
    assert!(!cached.is_nil(), "typed nil is a non-nil interface");
    assert_eq!(
        cached.dynamic_type().unwrap().display_name(),
        "*model.CreateSchemaArgs"
    );
    assert!(get_create_schema_args(&mut job)
        .expect("cached typed null")
        .is_none());
}

#[test]
fn create_schema_v1_and_v2_round_trip_their_distinct_wire_shapes() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let database = GoShared::new(DBInfo::default());
        let args = GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(database)),
        });
        let mut decoded = encoded_job(version, ActionType::ACTION_CREATE_SCHEMA, args);
        let raw = decoded.raw_args.as_ref().unwrap().get();
        if version == JobVersion::V1 {
            assert!(raw.starts_with("[{"), "{raw}");
        } else {
            assert!(raw.starts_with("{"), "{raw}");
        }

        let fetched = get_create_schema_args(&mut decoded)
            .expect("decode typed schema args")
            .expect("non-nil CreateSchemaArgs");
        assert!(fetched.read().db_info.get().is_some());
        if version == JobVersion::V1 {
            assert_eq!(decoded.decoded_args().len(), 1);
            assert_eq!(
                decoded
                    .decoded_args()
                    .get(0)
                    .dynamic_type()
                    .unwrap()
                    .display_name(),
                "*model.DBInfo"
            );
        } else {
            assert_eq!(decoded.decoded_args().len(), 1);
        }
    }
}

#[test]
fn v1_decode_uses_minimum_length_and_accepts_null_argument_arrays() {
    let mut null = Job {
        version: JobVersion::V1,
        raw_args: Some(crate::PersistedRawJson::from_bytes(b"null".to_vec())),
        ..Default::default()
    };
    let args = get_create_schema_args(&mut null)
        .expect("null V1 args")
        .expect("allocated receiver");
    assert!(args.read().db_info.get().is_some());
    assert!(!null.decoded_args().is_allocated());

    let mut extra = Job {
        version: JobVersion::V1,
        raw_args: Some(crate::PersistedRawJson::from_bytes(
            br#"[null,true]"#.to_vec(),
        )),
        ..Default::default()
    };
    let args = get_create_schema_args(&mut extra)
        .expect("extra V1 args")
        .expect("allocated receiver");
    assert!(args.read().db_info.get().is_some());
    assert_eq!(
        extra.decoded_args().len(),
        1,
        "extra raw values are ignored"
    );
}

#[test]
fn drop_schema_submission_and_finished_shapes_are_independent() {
    let args = GoShared::new(DropSchemaArgs {
        fk_check: GoField::new(true),
        all_dropped_table_ids: GoField::new(GoSharedSlice::from_vec_with_capacity(vec![3, 5], 4)),
        ..Default::default()
    });
    let mut submission = Job {
        version: JobVersion::V1,
        ..Default::default()
    };
    submission.fill_args(Some(args.clone()));
    submission.encode(true).unwrap();
    assert_eq!(submission.raw_args.as_ref().unwrap().get(), "[true]");

    let mut finished = Job {
        version: JobVersion::V1,
        ..Default::default()
    };
    finished.fill_finished_args(Some(args));
    finished.encode(true).unwrap();
    assert_eq!(finished.raw_args.as_ref().unwrap().get(), "[[3,5]]");

    let bytes = finished.encode(false).unwrap();
    let mut decoded = Job::default();
    decoded.decode(&bytes).unwrap();
    let decoded = get_finished_drop_schema_args(&mut decoded)
        .unwrap()
        .unwrap();
    assert_eq!(
        decoded.read().all_dropped_table_ids.get().snapshot(),
        [3, 5]
    );
}

#[test]
fn modify_schema_v1_switches_only_on_charset_action() {
    let policy = GoShared::new(PolicyRefInfo::default());
    let args = GoShared::new(ModifySchemaArgs {
        to_charset: GoField::new(GoString::from("utf8mb4")),
        to_collate: GoField::new(GoString::from("utf8mb4_bin")),
        policy_ref: GoField::new(Some(policy)),
        ..Default::default()
    });
    let mut charset = Job {
        version: JobVersion::V1,
        type_: ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE,
        ..Default::default()
    };
    charset.fill_args(Some(args.clone()));
    charset.encode(true).unwrap();
    assert_eq!(
        charset.raw_args.as_ref().unwrap().get(),
        r#"["utf8mb4","utf8mb4_bin"]"#
    );

    let mut placement = Job {
        version: JobVersion::V1,
        type_: ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT,
        ..Default::default()
    };
    placement.fill_args(Some(args));
    placement.encode(true).unwrap();
    assert!(placement.raw_args.as_ref().unwrap().get().starts_with("[{"));
}

#[test]
fn create_table_v1_action_matrix_matches_source_switch() {
    let args = GoShared::new(CreateTableArgs {
        table_info: GoField::new(Some(GoShared::new(TableInfo::default()))),
        on_exist_replace: GoField::new(true),
        old_view_table_id: GoField::new(91),
        fk_check: GoField::new(true),
    });
    let rows = [
        (ActionType::ACTION_CREATE_TABLE, 2_usize),
        (ActionType::ACTION_CREATE_VIEW, 3),
        (ActionType::ACTION_CREATE_SEQUENCE, 1),
    ];
    for (action, expected_len) in rows {
        let mut job = Job {
            version: JobVersion::V1,
            type_: action,
            ..Default::default()
        };
        job.fill_args(Some(args.clone()));
        assert_eq!(job.decoded_args().len(), expected_len);
        job.encode(true).unwrap();
        let raw: Vec<Box<RawValue>> =
            serde_json::from_str(&job.raw_args.as_ref().unwrap().get()).unwrap();
        assert_eq!(raw.len(), expected_len);
    }

    let mut unknown = Job {
        version: JobVersion::V1,
        type_: ActionType(u8::MAX),
        ..Default::default()
    };
    unknown.fill_args(Some(args));
    assert!(!unknown.decoded_args().is_allocated());
    unknown.encode(true).unwrap();
    assert_eq!(unknown.raw_args.as_ref().unwrap().get(), "null");
}

#[test]
pub(crate) fn batch_create_table_v1_shares_one_fk_flag_and_v2_keeps_each_value() {
    let tables = GoSharedPointerSlice::from_handles(vec![
        Some(GoShared::new(CreateTableArgs {
            table_info: GoField::new(Some(GoShared::new(TableInfo {
                id: 100,
                ..Default::default()
            }))),
            fk_check: GoField::new(true),
            ..Default::default()
        })),
        Some(GoShared::new(CreateTableArgs {
            table_info: GoField::new(Some(GoShared::new(TableInfo {
                id: 101,
                ..Default::default()
            }))),
            fk_check: GoField::new(false),
            ..Default::default()
        })),
    ]);
    let args = GoShared::new(BatchCreateTableArgs {
        tables: GoField::new(tables),
    });

    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(version, ActionType::ACTION_CREATE_TABLES, args.clone());
        let decoded = get_batch_create_table_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read().tables.get();
        assert_eq!(decoded.len(), 2);
        assert_eq!(
            decoded
                .get(0)
                .unwrap()
                .read()
                .table_info
                .get()
                .unwrap()
                .read()
                .id,
            100
        );
        assert_eq!(
            decoded
                .get(1)
                .unwrap()
                .read()
                .table_info
                .get()
                .unwrap()
                .read()
                .id,
            101
        );
        assert!(decoded.get(0).unwrap().read().fk_check.get());
        assert_eq!(
            decoded.get(1).unwrap().read().fk_check.get(),
            version == JobVersion::V1
        );
    }

    for tables in [
        GoSharedPointerSlice::<CreateTableArgs>::from_handles(vec![]),
        GoSharedPointerSlice::from_handles(vec![None]),
    ] {
        let args = GoShared::new(BatchCreateTableArgs {
            tables: GoField::new(tables),
        });
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut job = Job {
                version: JobVersion::V1,
                type_: ActionType::ACTION_CREATE_TABLES,
                ..Default::default()
            };
            job.fill_args(Some(args));
        }));
        assert!(panic.is_err());
    }
}

#[test]
pub(crate) fn truncate_table_submission_and_finished_action_matrix_matches_source() {
    let args = GoShared::new(TruncateTableArgs {
        new_table_id: GoField::new(1),
        fk_check: GoField::new(true),
        old_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![11, 2])),
        new_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![2, 3])),
        ..Default::default()
    });
    for action in [
        ActionType::ACTION_TRUNCATE_TABLE,
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let mut job = encoded_job(version, action, args.clone());
            let decoded = get_truncate_table_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read();
            if action == ActionType::ACTION_TRUNCATE_TABLE {
                assert_eq!(decoded.new_table_id.get(), 1);
                assert!(decoded.fk_check.get());
            } else {
                assert_eq!(decoded.old_partition_ids.get().snapshot(), [11, 2]);
            }
            assert_eq!(decoded.new_partition_ids.get().snapshot(), [2, 3]);
        }
    }

    let finished = GoShared::new(TruncateTableArgs {
        old_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![5, 6])),
        ..Default::default()
    });
    for action in [
        ActionType::ACTION_TRUNCATE_TABLE,
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let mut job = encoded_finished_job(version, action, finished.clone());
            if version == JobVersion::V1 && action == ActionType::ACTION_TRUNCATE_TABLE {
                assert_eq!(job.raw_args.as_ref().unwrap().get(), r#"["",[5,6]]"#);
            }
            let decoded = get_finished_truncate_table_args(&mut job).unwrap().unwrap();
            assert_eq!(decoded.read().old_partition_ids.get().snapshot(), [5, 6]);
        }
    }
}

fn table_partition_names(value: &TablePartitionArgs) -> Vec<Vec<u8>> {
    value
        .part_names
        .get()
        .snapshot()
        .into_iter()
        .map(|name| name.as_bytes().to_vec())
        .collect()
}

fn assert_table_partition_submission_action_matrix_matches_source() {
    let args = GoShared::new(TablePartitionArgs {
        part_names: GoField::new(GoSharedSlice::from_vec(vec![
            GoString::from("a"),
            GoString::from("b"),
        ])),
        part_info: GoField::new(Some(GoShared::new(PartitionInfo {
            new_table_id: 91,
            ..Default::default()
        }))),
        new_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![7, 8])),
        ..Default::default()
    });
    for action in [
        ActionType::ACTION_ALTER_TABLE_PARTITIONING,
        ActionType::ACTION_REMOVE_PARTITIONING,
        ActionType::ACTION_REORGANIZE_PARTITION,
        ActionType::ACTION_ADD_TABLE_PARTITION,
        ActionType::ACTION_DROP_TABLE_PARTITION,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let mut job = encoded_job(version, action, args.clone());
            assert!(
                !job.raw_args
                    .as_ref()
                    .unwrap()
                    .get()
                    .contains("new_partition_ids"),
                "runtime-only field entered persisted JSON"
            );
            let decoded = get_table_partition_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read();
            let names = table_partition_names(&decoded);
            let info_id = decoded
                .part_info
                .get()
                .expect("GetTablePartitionArgs repairs PartInfo")
                .read()
                .new_table_id;
            if version == JobVersion::V2 {
                assert_eq!(names, [b"a".to_vec(), b"b".to_vec()]);
                assert_eq!(info_id, 91);
            } else {
                if action == ActionType::ACTION_ADD_TABLE_PARTITION {
                    assert!(names.is_empty());
                } else {
                    assert_eq!(names, [b"a".to_vec(), b"b".to_vec()]);
                }
                if action == ActionType::ACTION_DROP_TABLE_PARTITION {
                    assert_eq!(info_id, 0);
                } else {
                    assert_eq!(info_id, 91);
                }
            }
        }
    }

    let missing_info = GoShared::new(TablePartitionArgs {
        part_names: GoField::new(GoSharedSlice::from_vec(vec![GoString::from("a")])),
        ..Default::default()
    });
    let mut job = encoded_job(
        JobVersion::V2,
        ActionType::ACTION_DROP_TABLE_PARTITION,
        missing_info,
    );
    assert!(job.raw_args.as_ref().unwrap().get().contains("part_names"));
    assert!(!job.raw_args.as_ref().unwrap().get().contains("part_info"));
    assert!(get_table_partition_args(&mut job)
        .unwrap()
        .unwrap()
        .read()
        .part_info
        .get()
        .is_some());

    let nil = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut job = Job {
            version: JobVersion::V2,
            raw_args: Some(crate::PersistedRawJson::from_bytes(b"null".to_vec())),
            ..Default::default()
        };
        get_table_partition_args(&mut job)
    }));
    assert!(nil.is_err(), "Go dereferences the decoded nil receiver");
}

fn assert_add_partition_rollback_reencodes_drop_shape_and_shares_names() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = Job {
            version,
            type_: ActionType::ACTION_ADD_TABLE_PARTITION,
            ..Default::default()
        };
        job.fill_args(Some(GoShared::new(TablePartitionArgs::default())));
        job.encode(true).unwrap();

        let names = GoSharedSlice::from_vec(vec![GoString::from("aaaa"), GoString::from("bbb")]);
        let rollback = GoShared::new(TablePartitionArgs {
            part_names: GoField::new(names.clone()),
            part_info: GoField::new(Some(GoShared::new(PartitionInfo {
                new_table_id: 123,
                ..Default::default()
            }))),
            ..Default::default()
        });
        fill_rollback_args_for_add_partition(&mut job, Some(&rollback));
        assert_eq!(job.decoded_args().len(), 1);
        assert_eq!(
            job.decoded_args()
                .get(0)
                .dynamic_type()
                .unwrap()
                .display_name(),
            if version == JobVersion::V1 {
                "[]string"
            } else {
                "*model.TablePartitionArgs"
            }
        );

        names.set(0, GoString::from("changed"));
        job.state = JobState::ROLLINGBACK;
        let bytes = job.encode(true).unwrap();
        if version == JobVersion::V1 {
            assert_eq!(
                job.raw_args.as_ref().unwrap().get(),
                r#"[["changed","bbb"]]"#
            );
        } else {
            assert_eq!(
                job.raw_args.as_ref().unwrap().get(),
                r#"{"part_names":["changed","bbb"]}"#
            );
        }
        let mut decoded = Job::default();
        decoded.decode(&bytes).unwrap();
        let decoded = get_table_partition_args(&mut decoded).unwrap().unwrap();
        let decoded = decoded.read();
        assert_eq!(
            table_partition_names(&decoded),
            [b"changed".to_vec(), b"bbb".to_vec()]
        );
        assert_eq!(decoded.part_info.get().unwrap().read().new_table_id, 0);
    }

    let wrong_action = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut job = Job {
            version: JobVersion::V1,
            type_: ActionType::ACTION_DROP_TABLE_PARTITION,
            ..Default::default()
        };
        let args = GoShared::new(TablePartitionArgs::default());
        fill_rollback_args_for_add_partition(&mut job, Some(&args));
    }));
    assert!(wrong_action.is_err());
}

#[test]
pub(crate) fn table_partition_args_match_source() {
    assert_table_partition_submission_action_matrix_matches_source();
    assert_add_partition_rollback_reencodes_drop_shape_and_shares_names();
}

#[test]
pub(crate) fn finished_table_partition_matrix_and_add_assertion_match_source() {
    let args = GoShared::new(TablePartitionArgs {
        old_physical_table_ids: GoField::new(GoSharedSlice::from_vec(vec![1, 2])),
        old_global_indexes: GoField::new(GoSharedSlice::from_vec(vec![TableIDIndexID {
            table_id: 3,
            index_id: 4,
        }])),
        ..Default::default()
    });
    for action in [
        ActionType::ACTION_ALTER_TABLE_PARTITIONING,
        ActionType::ACTION_REMOVE_PARTITIONING,
        ActionType::ACTION_REORGANIZE_PARTITION,
        ActionType::ACTION_DROP_TABLE_PARTITION,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let mut job = encoded_finished_job(version, action, args.clone());
            let decoded = get_finished_table_partition_args(&mut job)
                .unwrap()
                .unwrap();
            assert_eq!(
                decoded.read().old_physical_table_ids.get().snapshot(),
                [1, 2]
            );
            assert_eq!(
                decoded.read().old_global_indexes.get().snapshot(),
                [TableIDIndexID {
                    table_id: 3,
                    index_id: 4
                }]
            );
            if version == JobVersion::V1 {
                assert_eq!(
                    job.decoded_args()
                        .get(1)
                        .dynamic_type()
                        .unwrap()
                        .display_name(),
                    "*[]model.TableIDIndexID"
                );
            }
        }
    }

    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = Job {
            version,
            type_: ActionType::ACTION_ADD_TABLE_PARTITION,
            state: JobState::ROLLBACK_DONE,
            ..Default::default()
        };
        job.fill_finished_args(Some(args.clone()));
        let bytes = job.encode(true).unwrap();
        let mut decoded = Job::default();
        decoded.decode(&bytes).unwrap();
        assert_eq!(
            get_finished_table_partition_args(&mut decoded)
                .unwrap()
                .unwrap()
                .read()
                .old_physical_table_ids
                .get()
                .snapshot(),
            [1, 2]
        );
    }

    let invalid_v1 = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut job = Job {
            version: JobVersion::V1,
            type_: ActionType::ACTION_ADD_TABLE_PARTITION,
            state: JobState::DONE,
            ..Default::default()
        };
        job.fill_finished_args(Some(args.clone()));
    }));
    assert!(invalid_v1.is_err());

    let mut v2 = Job {
        version: JobVersion::V2,
        type_: ActionType::ACTION_ADD_TABLE_PARTITION,
        state: JobState::DONE,
        ..Default::default()
    };
    v2.fill_finished_args(Some(args));
    assert_eq!(v2.decoded_args().len(), 1);

    assert_eq!(
        serde_json::to_string(&TableIDIndexID::default()).unwrap(),
        r#"{"TableID":0,"IndexID":0}"#
    );
}

#[test]
pub(crate) fn exchange_table_partition_args_match_source() {
    let args = GoShared::new(ExchangeTablePartitionArgs {
        partition_id: GoField::new(100),
        partitioned_table_schema_id: GoField::new(123),
        partitioned_table_id: GoField::new(345),
        partition_name: GoField::new(GoString::from("c")),
        with_validation: GoField::new(true),
    });
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(
            version,
            ActionType::ACTION_EXCHANGE_TABLE_PARTITION,
            args.clone(),
        );
        assert_eq!(
            job.raw_args.as_ref().unwrap().get(),
            if version == JobVersion::V1 {
                r#"[100,123,345,"c",true]"#
            } else {
                r#"{"partition_id":100,"pt_schema_id":123,"pt_table_id":345,"partition_name":"c","with_validation":true}"#
            }
        );
        let decoded = get_exchange_table_partition_args(&mut job)
            .unwrap()
            .unwrap();
        let decoded = decoded.read();
        assert_eq!(decoded.partition_id.get(), 100);
        assert_eq!(decoded.partitioned_table_schema_id.get(), 123);
        assert_eq!(decoded.partitioned_table_id.get(), 345);
        assert_eq!(decoded.partition_name.get().as_bytes(), b"c");
        assert!(decoded.with_validation.get());
    }

    assert_eq!(
        crate::serde_helpers::to_go_json(&ExchangeTablePartitionArgs::default()).unwrap(),
        b"{}"
    );
    let mut typed_nil = Job {
        version: JobVersion::V2,
        raw_args: Some(crate::PersistedRawJson::from_bytes(b"null".to_vec())),
        ..Default::default()
    };
    assert!(get_exchange_table_partition_args(&mut typed_nil)
        .unwrap()
        .is_none());
}

#[test]
pub(crate) fn alter_table_partition_args_match_source() {
    let label_rule = GoShared::new(serde_json::json!({
        "id": "ss",
        "index": 0,
        "labels": null,
        "rule_type": "",
        "data": null,
    }));
    let policy_ref_info = GoShared::new(PolicyRefInfo {
        id: 462,
        ..Default::default()
    });
    let args = GoShared::new(AlterTablePartitionArgs {
        partition_id: GoField::new(123),
        label_rule: GoField::new(Some(label_rule.clone())),
        policy_ref_info: GoField::new(Some(policy_ref_info.clone())),
    });

    for action in [
        ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES,
        ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let mut job = encoded_job(version, action, args.clone());
            let decoded = get_alter_table_partition_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read();
            assert_eq!(decoded.partition_id.get(), 123);
            if action == ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES {
                let actual = decoded.label_rule.get();
                let actual = actual.as_ref().unwrap();
                assert_eq!(*actual.read(), *label_rule.read());
            } else {
                let actual = decoded.policy_ref_info.get();
                let actual = actual.as_ref().unwrap();
                assert_eq!(*actual.read(), *policy_ref_info.read());
            }
        }
    }
}

#[test]
pub(crate) fn rebase_auto_id_args_match_source_matrix() {
    let args = GoShared::new(RebaseAutoIDArgs {
        new_base: GoField::new(9527),
        force: GoField::new(true),
    });
    for action in [
        ActionType::ACTION_REBASE_AUTO_ID,
        ActionType::ACTION_REBASE_AUTO_RANDOM_BASE,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let mut job = encoded_job(version, action, args.clone());
            assert_eq!(
                job.raw_args.as_ref().unwrap().get(),
                if version == JobVersion::V1 {
                    r#"[9527,true]"#
                } else {
                    r#"{"new_base":9527,"force":true}"#
                }
            );
            let decoded = get_rebase_auto_id_args(&mut job).unwrap().unwrap();
            assert_eq!(decoded.read().new_base.get(), 9527);
            assert!(decoded.read().force.get());
        }
    }
}

#[test]
pub(crate) fn modify_table_comment_args_match_source_matrix() {
    let args = GoShared::new(ModifyTableCommentArgs {
        comment: GoField::new(GoString::from("TiDB is great")),
    });
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(
            version,
            ActionType::ACTION_MODIFY_TABLE_COMMENT,
            args.clone(),
        );
        assert_eq!(
            job.raw_args.as_ref().unwrap().get(),
            if version == JobVersion::V1 {
                r#"["TiDB is great"]"#
            } else {
                r#"{"comment":"TiDB is great"}"#
            }
        );
        assert_eq!(
            get_modify_table_comment_args(&mut job)
                .unwrap()
                .unwrap()
                .read()
                .comment
                .get()
                .as_bytes(),
            b"TiDB is great"
        );
    }
}

#[test]
pub(crate) fn modify_table_charset_and_collate_args_pin_every_field() {
    let args = GoShared::new(ModifyTableCharsetAndCollateArgs {
        to_charset: GoField::new(GoString::from("utf8mb4")),
        to_collate: GoField::new(GoString::from("utf8mb4_bin")),
        needs_overwrite_columns: GoField::new(true),
    });
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(
            version,
            ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE,
            args.clone(),
        );
        assert_eq!(
            job.raw_args.as_ref().unwrap().get(),
            if version == JobVersion::V1 {
                r#"["utf8mb4","utf8mb4_bin",true]"#
            } else {
                r#"{"to_charset":"utf8mb4","to_collate":"utf8mb4_bin","needs_overwrite_cols":true}"#
            }
        );
        let decoded = get_modify_table_charset_and_collate_args(&mut job)
            .unwrap()
            .unwrap();
        assert_eq!(decoded.read().to_charset.get().as_bytes(), b"utf8mb4");
        assert_eq!(decoded.read().to_collate.get().as_bytes(), b"utf8mb4_bin");
        assert!(decoded.read().needs_overwrite_columns.get());
    }
    assert_eq!(
        crate::serde_helpers::to_go_json(&ModifyTableCharsetAndCollateArgs::default()).unwrap(),
        b"{}"
    );
}

#[test]
pub(crate) fn v2_job_args_decode_uses_go_object_stream_rules() {
    let mut table = Job {
        version: JobVersion::V2,
        raw_args: Some(crate::PersistedRawJson::from_bytes(
            br#"{"table_info":{"id":7},"table_info":{"comment":"kept"},"unknown":1}"#.to_vec(),
        )),
        ..Default::default()
    };
    let table = get_create_table_args(&mut table).unwrap().unwrap();
    let table = table.read().table_info.get().unwrap();
    assert_eq!(table.read().id, 7, "duplicate pointer members merge");
    assert_eq!(table.read().comment, "kept");

    let mut scalar = Job {
        version: JobVersion::V2,
        raw_args: Some(crate::PersistedRawJson::from_bytes(
            br#"{"new_base":1,"new_ba\u017fe":2,"new_base":null}"#.to_vec(),
        )),
        ..Default::default()
    };
    assert_eq!(
        get_rebase_auto_id_args(&mut scalar)
            .unwrap()
            .unwrap()
            .read()
            .new_base
            .get(),
        2,
        "Unicode SimpleFold matches and scalar null is a no-op"
    );

    let mut slice = Job {
        version: JobVersion::V2,
        raw_args: Some(crate::PersistedRawJson::from_bytes(
            br#"{"new_partition_ids":[1,2,3],"new_partition_ids":[9]}"#.to_vec(),
        )),
        ..Default::default()
    };
    let slice = get_truncate_table_args(&mut slice).unwrap().unwrap();
    let header = slice.read().new_partition_ids.get();
    assert_eq!(header.snapshot(), [9]);
    assert_eq!(header.capacity(), 4, "later duplicate reuses Go backing");

    let mut object_slice = Job {
        version: JobVersion::V2,
        raw_args: Some(crate::PersistedRawJson::from_bytes(
            br#"{"old_global_indexes":[{"TableID":1,"tableid":2,"IndexID":3}]}"#.to_vec(),
        )),
        ..Default::default()
    };
    assert_eq!(
        get_finished_table_partition_args(&mut object_slice)
            .unwrap()
            .unwrap()
            .read()
            .old_global_indexes
            .get()
            .snapshot(),
        [TableIDIndexID {
            table_id: 2,
            index_id: 3
        }]
    );
}

#[test]
pub(crate) fn first_source_getter_matrix_round_trips_values_in_both_versions() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let schema_args = GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(DBInfo {
                id: 100,
                ..Default::default()
            }))),
        });
        let mut schema_job = encoded_job(
            version,
            ActionType::ACTION_CREATE_SCHEMA,
            schema_args.clone(),
        );
        let decoded_schema = get_create_schema_args(&mut schema_job).unwrap().unwrap();
        assert!(!decoded_schema.ptr_eq(&schema_args));
        assert_eq!(decoded_schema.read().db_info.get().unwrap().read().id, 100);

        let drop_args = GoShared::new(DropSchemaArgs {
            fk_check: GoField::new(true),
            all_dropped_table_ids: GoField::new(GoSharedSlice::from_vec(vec![1, 2])),
            ..Default::default()
        });
        let mut drop_job = encoded_job(version, ActionType::ACTION_DROP_SCHEMA, drop_args.clone());
        assert!(get_drop_schema_args(&mut drop_job)
            .unwrap()
            .unwrap()
            .read()
            .fk_check
            .get());

        let mut finished_job =
            encoded_finished_job(version, ActionType::ACTION_DROP_SCHEMA, drop_args);
        assert_eq!(
            get_finished_drop_schema_args(&mut finished_job)
                .unwrap()
                .unwrap()
                .read()
                .all_dropped_table_ids
                .get()
                .snapshot(),
            [1, 2]
        );

        let charset_args = GoShared::new(ModifySchemaArgs {
            to_charset: GoField::new(GoString::from("aa")),
            to_collate: GoField::new(GoString::from("bb")),
            policy_ref: GoField::default(),
            ..Default::default()
        });
        let mut charset_job = encoded_job(
            version,
            ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE,
            charset_args,
        );
        let charset = get_modify_schema_args(&mut charset_job).unwrap().unwrap();
        assert_eq!(charset.read().to_charset.get().as_bytes(), b"aa");
        assert_eq!(charset.read().to_collate.get().as_bytes(), b"bb");

        for policy in [
            Some(GoShared::new(PolicyRefInfo {
                id: 123,
                ..Default::default()
            })),
            None,
        ] {
            let expected_id = policy.as_ref().map(|policy| policy.read().id);
            let policy_args = GoShared::new(ModifySchemaArgs {
                policy_ref: GoField::new(policy),
                ..Default::default()
            });
            let mut policy_job = encoded_job(
                version,
                ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT,
                policy_args,
            );
            let decoded = get_modify_schema_args(&mut policy_job).unwrap().unwrap();
            assert_eq!(
                decoded
                    .read()
                    .policy_ref
                    .get()
                    .map(|policy| policy.read().id),
                expected_id
            );
        }

        // Go (bf712cf67f6): `ActionModifySchemaReadOnly` carries the flag and
        // the submitter's start TS.
        let read_only_args = GoShared::new(ModifySchemaArgs {
            read_only: GoField::new(true),
            ddl_start_ts: GoField::new(123),
            ..Default::default()
        });
        let mut read_only_job = encoded_job(version, ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY, read_only_args);
        let decoded = get_modify_schema_args(&mut read_only_job).unwrap().unwrap();
        assert!(decoded.read().read_only.get());
        assert_eq!(decoded.read().ddl_start_ts.get(), 123);

        for (action, id, replace, old_id, fk_check) in [
            (ActionType::ACTION_CREATE_TABLE, 100, false, 0, true),
            (ActionType::ACTION_CREATE_VIEW, 122, true, 123, false),
            (ActionType::ACTION_CREATE_SEQUENCE, 22, false, 0, false),
        ] {
            let table_args = GoShared::new(CreateTableArgs {
                table_info: GoField::new(Some(GoShared::new(TableInfo {
                    id,
                    ..Default::default()
                }))),
                on_exist_replace: GoField::new(replace),
                old_view_table_id: GoField::new(old_id),
                fk_check: GoField::new(fk_check),
            });
            let mut table_job = encoded_job(version, action, table_args);
            let decoded = get_create_table_args(&mut table_job).unwrap().unwrap();
            let decoded = decoded.read();
            assert_eq!(decoded.table_info.get().unwrap().read().id, id);
            assert_eq!(decoded.on_exist_replace.get(), replace);
            assert_eq!(decoded.old_view_table_id.get(), old_id);
            assert_eq!(decoded.fk_check.get(), fk_check);
        }
    }
}

// Go `TestRepairTableArgs`.
#[test]
fn repair_table_args_round_trip_like_go() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(RepairTableArgs {
            table_info: GoField::new(Some(GoShared::new(TableInfo {
                id: 1,
                name: CiString::new("t"),
                ..Default::default()
            }))),
        });
        let mut job = encoded_job(version, ActionType::ACTION_REPAIR_TABLE, args);
        let decoded = get_repair_table_args(&mut job).unwrap().unwrap();
        let table = decoded.read().table_info.get().unwrap();
        assert_eq!(table.read().id, 1);
        assert_eq!(table.read().name.original(), "t");
    }
}

#[test]
fn columnar_index_type_preserves_all_source_boundaries() {
    assert_eq!(
        index_arg_columnar_index_type(ColumnarIndexType::NA, false),
        ColumnarIndexType::NA
    );
    assert_eq!(
        index_arg_columnar_index_type(ColumnarIndexType::NA, true),
        ColumnarIndexType::VECTOR
    );
    for explicit in [
        ColumnarIndexType::INVERTED,
        ColumnarIndexType::VECTOR,
        ColumnarIndexType::FULLTEXT,
        ColumnarIndexType(255),
    ] {
        assert_eq!(index_arg_columnar_index_type(explicit, false), explicit);
        assert_eq!(index_arg_columnar_index_type(explicit, true), explicit);
    }
}

#[test]
fn rename_parallel_slices_keep_source_order_and_json_boundaries() {
    let args = get_rename_tables_args_from_v1(
        &vec![11, i64::MIN].into(),
        &vec![CiString::new("OldDB"), CiString::new("Σ")].into(),
        &vec![CiString::new("OldT"), CiString::new("İ")].into(),
        &vec![22, i64::MAX].into(),
        &vec![CiString::new("NewT"), CiString::new("")].into(),
        &vec![33, -1].into(),
    );
    assert_eq!(args.len(), 2);
    assert_eq!(args[0].old_schema_name.original(), "OldDB");
    assert_eq!(args[1].old_schema_name.lowercase(), "σ");
    assert_eq!(args[1].old_table_name.lowercase(), "i");
    assert_eq!(args[1].new_schema_id, i64::MAX);
    assert_eq!(args[1].table_id, -1);

    let encoded = serde_json::to_value(&args[0]).expect("rename args serialize");
    assert_eq!(encoded["old_schema_id"], 11);
    assert_eq!(encoded["old_schema_name"]["O"], "OldDB");
    assert_eq!(encoded["old_schema_name"]["L"], "olddb");
    assert!(encoded.get("old_schema_id_for_schema_diff").is_none());

    let zero =
        serde_json::to_value(RenameTableArgs::default()).expect("zero rename args serialize");
    assert!(zero.get("old_schema_id").is_none());
    assert_eq!(zero["old_schema_name"], serde_json::json!({"O":"","L":""}));
}

#[test]
fn rename_empty_and_mismatched_parallel_slices_match_go() {
    let (ids, names) = (GoSharedSlice::default(), GoSharedSlice::default());
    assert!(get_rename_tables_args_from_v1(&ids, &names, &names, &ids, &names, &ids).is_empty());
    let name = CiString::new("x");
    for missing in 0..5 {
        let old_schema_names = (missing != 0)
            .then_some(name.clone())
            .into_iter()
            .collect::<Vec<_>>();
        let old_table_names = (missing != 1)
            .then_some(name.clone())
            .into_iter()
            .collect::<Vec<_>>();
        let new_schema_ids = (missing != 2).then_some(2).into_iter().collect::<Vec<_>>();
        let new_table_names = (missing != 3)
            .then_some(name.clone())
            .into_iter()
            .collect::<Vec<_>>();
        let table_ids = (missing != 4).then_some(3).into_iter().collect::<Vec<_>>();
        let missing_parallel = std::panic::catch_unwind(|| {
            get_rename_tables_args_from_v1(
                &vec![1].into(),
                &old_schema_names.clone().into(),
                &old_table_names.clone().into(),
                &new_schema_ids.clone().into(),
                &new_table_names.clone().into(),
                &table_ids.clone().into(),
            )
        });
        assert!(missing_parallel.is_err(), "parallel slice {missing}");
    }
}

#[test]
fn index_operation_values_keep_go_iota_and_byte_width() {
    assert_eq!(IndexOp::ADD_INDEX.0, 0);
    assert_eq!(IndexOp::DROP_INDEX.0, 1);
    assert_eq!(IndexOp::ROLLBACK_ADD_INDEX.0, 2);
    assert_eq!(serde_json::to_string(&IndexOp(255)).unwrap(), "255");
}

#[test]
pub(crate) fn scalar_and_existing_model_args_match_the_source_v1_v2_matrix() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(
            version,
            ActionType::ACTION_ALTER_INDEX_VISIBILITY,
            GoShared::new(AlterIndexVisibilityArgs {
                index_name: GoField::new(CiString::new("index-name")),
                invisible: GoField::new(true),
            }),
        );
        let args = get_alter_index_visibility_args(&mut job).unwrap().unwrap();
        assert_eq!(args.read().index_name.get().original(), "index-name");
        assert!(args.read().invisible.get());

        let mut job = encoded_job(
            version,
            ActionType::ACTION_DROP_FOREIGN_KEY,
            GoShared::new(DropForeignKeyArgs {
                foreign_key_name: GoField::new(CiString::new("fk-name")),
            }),
        );
        let args = get_drop_foreign_key_args(&mut job).unwrap().unwrap();
        assert_eq!(args.read().foreign_key_name.get().original(), "fk-name");

        let mut job = encoded_job(
            version,
            ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE,
            GoShared::new(ModifyTableAutoIDCacheArgs {
                new_cache: GoField::new(7_527),
            }),
        );
        assert_eq!(
            get_modify_table_auto_id_cache_args(&mut job)
                .unwrap()
                .unwrap()
                .read()
                .new_cache
                .get(),
            7_527
        );

        let mut job = encoded_job(
            version,
            ActionType::ACTION_SHARD_ROW_ID,
            GoShared::new(ShardRowIDArgs {
                shard_row_id_bits: GoField::new(101),
            }),
        );
        assert_eq!(
            get_shard_row_id_args(&mut job)
                .unwrap()
                .unwrap()
                .read()
                .shard_row_id_bits
                .get(),
            101
        );

        let column = GoShared::new(ColumnInfo {
            id: 7_527,
            name: CiString::new("col_name"),
            ..Default::default()
        });
        let mut job = encoded_job(
            version,
            ActionType::ACTION_SET_DEFAULT_VALUE,
            GoShared::new(SetDefaultValueArgs {
                column: GoField::new(Some(column)),
            }),
        );
        let args = get_set_default_value_args(&mut job).unwrap().unwrap();
        let column = args.read().column.get().unwrap();
        assert_eq!(column.read().id, 7_527);
        assert_eq!(column.read().name.original(), "col_name");

        let mut job = encoded_job(
            version,
            ActionType::ACTION_REFRESH_META,
            GoShared::new(RefreshMetaArgs {
                schema_id: GoField::new(i64::MIN),
                table_id: GoField::new(i64::MAX),
                involved_database: GoField::new(GoString::from("db")),
                involved_table: GoField::new(GoString::from("table")),
            }),
        );
        let args = get_refresh_meta_args(&mut job).unwrap().unwrap();
        assert_eq!(args.read().schema_id.get(), i64::MIN);
        assert_eq!(args.read().table_id.get(), i64::MAX);
        assert_eq!(args.read().involved_database.get().as_bytes(), b"db");
        assert_eq!(args.read().involved_table.get().as_bytes(), b"table");

        let mut job = encoded_job(
            version,
            ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE,
            GoShared::new(ModifyTableEngineAttributeArgs {
                engine_attribute: GoField::new(GoString::from("attribute")),
            }),
        );
        assert_eq!(
            get_modify_table_engine_attribute_args(&mut job)
                .unwrap()
                .unwrap()
                .read()
                .engine_attribute
                .get()
                .as_bytes(),
            b"attribute"
        );

        let mut job = encoded_job(
            version,
            ActionType::ACTION_ALTER_TABLE_MODE,
            GoShared::new(AlterTableModeArgs {
                table_mode: GoField::new(TableMode(255)),
                schema_id: GoField::new(-1),
                table_id: GoField::new(2),
            }),
        );
        let args = get_alter_table_mode_args(&mut job).unwrap().unwrap();
        assert_eq!(args.read().table_mode.get(), TableMode(255));
        assert_eq!(args.read().schema_id.get(), -1);
        assert_eq!(args.read().table_id.get(), 2);
    }
}

#[test]
pub(crate) fn new_native_args_preserve_go_null_duplicate_and_pointer_rules() {
    let visibility: AlterIndexVisibilityArgs = serde_json::from_str(
        r#"{"index_name":{"O":"first","L":"first"},"INDEX_NAME":"last","invisible":true,"INVISIBLE":null}"#,
    )
    .unwrap();
    assert_eq!(visibility.index_name.get().original(), "last");
    assert_eq!(visibility.index_name.get().lowercase(), "last");
    assert!(visibility.invisible.get(), "scalar null is a no-op");

    let default: SetDefaultValueArgs =
        serde_json::from_str(r#"{"column_info":{"id":7},"COLUMN_INFO":{"name":"Col"}}"#).unwrap();
    let column = default.column.get().unwrap();
    assert_eq!(column.read().id, 7);
    assert_eq!(column.read().name.original(), "Col");

    let refresh: RefreshMetaArgs = serde_json::from_str(
        r#"{"schema_id":1,"SCHEMA_ID":null,"involved_db":"first","INVOLVED_DB":"last"}"#,
    )
    .unwrap();
    assert_eq!(refresh.schema_id.get(), 1);
    assert_eq!(refresh.involved_database.get().as_bytes(), b"last");

    let zero_visibility = serde_json::to_value(AlterIndexVisibilityArgs::default()).unwrap();
    assert_eq!(
        zero_visibility,
        serde_json::json!({"index_name":{"O":"","L":""}})
    );

    let mut v1_null = Job {
        version: JobVersion::V1,
        raw_args: Some(crate::PersistedRawJson::from_bytes(b"[null]".to_vec())),
        ..Default::default()
    };
    let default = get_set_default_value_args(&mut v1_null).unwrap().unwrap();
    assert!(default.read().column.get().is_some());
    assert_eq!(
        v1_null
            .decoded_args()
            .get(0)
            .dynamic_type()
            .unwrap()
            .display_name(),
        "*model.ColumnInfo"
    );
}

// ---- Verbatim Go-test ports (pkg/meta/model/job_args_test.go) -------------
// Each test below translates the same-named Go test's rows and assertions
// one-for-one, for name-auditable Go/Rust parity.

#[test]
pub(crate) fn go_test_create_schema_args() {
    let in_db_id = 100i64;
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(DBInfo {
                id: in_db_id,
                ..Default::default()
            }))),
        });
        let mut job = encoded_job(version, ActionType::ACTION_CREATE_SCHEMA, args);
        let decoded = get_create_schema_args(&mut job).unwrap().unwrap();
        assert_eq!(
            decoded.read().db_info.get().map(|db| db.read().id),
            Some(in_db_id)
        );
    }
}

#[test]
pub(crate) fn go_test_drop_schema_args() {
    // Go: inArgs = &DropSchemaArgs{FKCheck: true}; both versions round-trip.
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(DropSchemaArgs {
            fk_check: GoField::new(true),
            ..Default::default()
        });
        let mut job = encoded_job(version, ActionType::ACTION_DROP_SCHEMA, args);
        let decoded = get_drop_schema_args(&mut job).unwrap().unwrap();
        assert!(decoded.read().fk_check.get());
    }
    // Go finished args: AllDroppedTableIDs: []int64{1, 2}; both versions.
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(DropSchemaArgs {
            all_dropped_table_ids: GoField::new(GoSharedSlice::from_vec(vec![1, 2])),
            ..Default::default()
        });
        let mut job = encoded_finished_job(version, ActionType::ACTION_DROP_SCHEMA, args);
        let decoded = get_finished_drop_schema_args(&mut job).unwrap().unwrap();
        assert_eq!(
            decoded.read().all_dropped_table_ids.get().snapshot(),
            [1, 2]
        );
        // Go master 6cc48a0c639: an unknown HasAffinityTables adds nothing.
        assert_eq!(decoded.read().has_affinity_tables.get(), None);
        let raw = job.raw_args.as_ref().map(crate::PersistedRawJson::get).unwrap_or_default();
        if version == JobVersion::V1 {
            let slots: Vec<serde_json::Value> = serde_json::from_str(&raw).unwrap();
            assert_eq!(slots.len(), 1, "unknown-affinity V1 DropSchemaArgs must stay 1 slot");
        } else {
            assert!(!raw.contains("has_affinity_tables"), "{raw}");
        }
    }
    for has_affinity in [false, true] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let args = GoShared::new(DropSchemaArgs {
                all_dropped_table_ids: GoField::new(GoSharedSlice::from_vec(vec![10, 11, 12])),
                has_affinity_tables: GoField::new(Some(has_affinity)),
                ..Default::default()
            });
            let mut job = encoded_finished_job(version, ActionType::ACTION_DROP_SCHEMA, args);
            let decoded = get_finished_drop_schema_args(&mut job).unwrap().unwrap();
            assert_eq!(decoded.read().all_dropped_table_ids.get().snapshot(), [10, 11, 12]);
            assert_eq!(decoded.read().has_affinity_tables.get(), Some(has_affinity));
            // Re-encoding after GetFinishedDropSchemaArgs (as finishDDLJob
            // does) preserves HasAffinityTables.
            let bytes = job.encode(true).unwrap();
            let mut again = Job::default();
            again.decode(&bytes).unwrap();
            let decoded = get_finished_drop_schema_args(&mut again).unwrap().unwrap();
            assert_eq!(decoded.read().all_dropped_table_ids.get().snapshot(), [10, 11, 12]);
            assert_eq!(decoded.read().has_affinity_tables.get(), Some(has_affinity));
        }
    }
}

#[test]
pub(crate) fn go_test_add_check_constraint_args() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(AddCheckConstraintArgs {
            constraint: GoField::new(Some(GoShared::new(ConstraintInfo {
                name: CiString::new("t3_c1"),
                table: CiString::new("t3"),
                expr_string: "id<10".to_owned(),
                state: crate::SchemaState::DELETE_ONLY,
                ..Default::default()
            }))),
        });
        let mut job = encoded_job(version, ActionType::ACTION_ADD_CHECK_CONSTRAINT, args);
        let decoded = get_add_check_constraint_args(&mut job)
            .unwrap()
            .unwrap()
            .read()
            .constraint
            .get()
            .unwrap();
        let decoded = decoded.read();
        assert_eq!(decoded.name.original(), "t3_c1");
        assert_eq!(decoded.table.original(), "t3");
        assert_eq!(decoded.expr_string, "id<10");
        assert_eq!(decoded.state, crate::SchemaState::DELETE_ONLY);
    }
}

#[test]
pub(crate) fn go_test_check_constraint_args() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(CheckConstraintArgs {
            constraint_name: GoField::new(CiString::new("c1")),
            enforced: GoField::new(true),
        });
        let mut job = encoded_job(version, ActionType::ACTION_DROP_CHECK_CONSTRAINT, args);
        let decoded = get_check_constraint_args(&mut job).unwrap().unwrap();
        assert_eq!(decoded.read().constraint_name.get().original(), "c1");
        assert!(decoded.read().enforced.get());
    }
}

#[test]
pub(crate) fn go_test_modify_schema_args() {
    // Go: ToCharset "aa" / ToCollate "bb" over ActionModifySchemaCharsetAndCollate.
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(ModifySchemaArgs {
            to_charset: GoField::new(GoString::from("aa")),
            to_collate: GoField::new(GoString::from("bb")),
            ..Default::default()
        });
        let mut job = encoded_job(
            version,
            ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE,
            args,
        );
        let decoded = get_modify_schema_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read();
        assert_eq!(decoded.to_charset.get(), "aa");
        assert_eq!(decoded.to_collate.get(), "bb");
    }
    // Go: {PolicyRef: &PolicyRefInfo{ID: 123}} then {} over
    // ActionModifySchemaDefaultPlacement; PolicyRef round-trips (or stays nil).
    for in_policy_id in [Some(123i64), None] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let args = GoShared::new(ModifySchemaArgs {
                policy_ref: GoField::new(in_policy_id.map(|id| {
                    GoShared::new(PolicyRefInfo {
                        id,
                        ..Default::default()
                    })
                })),
                ..Default::default()
            });
            let mut job = encoded_job(
                version,
                ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT,
                args,
            );
            let decoded = get_modify_schema_args(&mut job).unwrap().unwrap();
            assert_eq!(
                decoded.read().policy_ref.get().map(|p| p.read().id),
                in_policy_id
            );
        }
    }
}

#[test]
pub(crate) fn go_test_create_table_args() {
    // Subtest "create table": TableInfo ID 100 + FKCheck true.
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(CreateTableArgs {
            table_info: GoField::new(Some(GoShared::new(TableInfo {
                id: 100,
                ..Default::default()
            }))),
            fk_check: GoField::new(true),
            ..Default::default()
        });
        let mut job = encoded_job(version, ActionType::ACTION_CREATE_TABLE, args);
        let decoded = get_create_table_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read();
        assert_eq!(decoded.table_info.get().map(|t| t.read().id), Some(100));
        assert!(decoded.fk_check.get());
    }
    // Subtest "create view": ID 122, OnExistReplace, OldViewTblID 123.
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(CreateTableArgs {
            table_info: GoField::new(Some(GoShared::new(TableInfo {
                id: 122,
                ..Default::default()
            }))),
            on_exist_replace: GoField::new(true),
            old_view_table_id: GoField::new(123),
            ..Default::default()
        });
        let mut job = encoded_job(version, ActionType::ACTION_CREATE_VIEW, args);
        let decoded = get_create_table_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read();
        assert_eq!(decoded.table_info.get().map(|t| t.read().id), Some(122));
        assert!(decoded.on_exist_replace.get());
        assert_eq!(decoded.old_view_table_id.get(), 123);
    }
    // Subtest "create sequence": ID 22 only.
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = GoShared::new(CreateTableArgs {
            table_info: GoField::new(Some(GoShared::new(TableInfo {
                id: 22,
                ..Default::default()
            }))),
            ..Default::default()
        });
        let mut job = encoded_job(version, ActionType::ACTION_CREATE_SEQUENCE, args);
        let decoded = get_create_table_args(&mut job).unwrap().unwrap();
        assert_eq!(
            decoded.read().table_info.get().map(|t| t.read().id),
            Some(22)
        );
    }
}

#[test]
pub(crate) fn go_test_truncate_table_args() {
    // Go: NewTableID 1, FKCheck true, OldPartitionIDs [11 2], NewPartitionIDs [2 3],
    // over ActionTruncateTable AND ActionTruncateTablePartition, V1+V2.
    let args = GoShared::new(TruncateTableArgs {
        new_table_id: GoField::new(1),
        fk_check: GoField::new(true),
        old_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![11, 2])),
        new_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![2, 3])),
        ..Default::default()
    });
    for action in [
        ActionType::ACTION_TRUNCATE_TABLE,
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let mut job = encoded_job(version, action, args.clone());
            let decoded = get_truncate_table_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read();
            // Go asserts conditionally per action: NewTableID/FKCheck only on
            // ActionTruncateTable; OldPartitionIDs only on the partition action.
            if action == ActionType::ACTION_TRUNCATE_TABLE {
                assert_eq!(decoded.new_table_id.get(), 1);
                assert!(decoded.fk_check.get());
            } else {
                assert_eq!(decoded.old_partition_ids.get().snapshot(), [11, 2]);
                assert!(!decoded.affinity_groups_prepared.get());
            }
            assert_eq!(decoded.new_partition_ids.get().snapshot(), [2, 3]);
        }
    }

    // Go master 727915525b9: AffinityGroupsPrepared round-trips for TRUNCATE
    // PARTITION (a third V1 argument).
    let prepared = GoShared::new(TruncateTableArgs {
        old_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![11, 2])),
        new_partition_ids: GoField::new(GoSharedSlice::from_vec(vec![2, 3])),
        affinity_groups_prepared: GoField::new(true),
        ..Default::default()
    });
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(version, ActionType::ACTION_TRUNCATE_TABLE_PARTITION, prepared.clone());
        let decoded = get_truncate_table_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read();
        assert_eq!(decoded.old_partition_ids.get().snapshot(), [11, 2]);
        assert_eq!(decoded.new_partition_ids.get().snapshot(), [2, 3]);
        assert!(decoded.affinity_groups_prepared.get());
    }
}

#[test]
pub(crate) fn go_test_add_index_args() {
    let index = IndexArg {
        unique: true,
        index_name: tidb_ast::CiString::new("idx1"),
        index_part_specifications: vec![tidb_ast::IndexPartSpecification {
            length: 2,
            ..Default::default()
        }]
        .into(),
        index_option: Some(GoShared::new(tidb_ast::IndexOption::default())),
        hidden_cols: vec![ColumnInfo::default(), ColumnInfo::default()].into(),
        sql_mode: 1,
        index_id: 1,
        func_expr: "test_string".to_owned(),
        ..Default::default()
    };

    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(
            version,
            ActionType::ACTION_ADD_INDEX,
            GoShared::new(ModifyIndexArgs {
                index_args: vec![index.clone()].into(),
                partition_ids: GoSharedSlice::from_vec(vec![100, 101, 102]),
                op_type: IndexOp::ADD_INDEX,
            }),
        );
        let decoded = get_modify_index_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read().index_args.get(0).unwrap();
        let decoded = decoded.read();
        assert!(decoded.unique);
        assert_eq!(decoded.index_name, index.index_name);
        assert_eq!(
            decoded
                .index_part_specifications
                .get(0)
                .unwrap()
                .read()
                .length,
            2
        );
        assert!(decoded.index_option.is_some());
        assert_eq!(decoded.hidden_cols.len(), 2);
    }

    for version in [JobVersion::V1, JobVersion::V2] {
        let mut primary = index.clone();
        primary.is_pk = true;
        let mut job = encoded_job(
            version,
            ActionType::ACTION_ADD_PRIMARY_KEY,
            GoShared::new(ModifyIndexArgs {
                index_args: vec![primary].into(),
                ..Default::default()
            }),
        );
        let decoded = get_modify_index_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read().index_args.get(0).unwrap();
        let decoded = decoded.read();
        assert!(decoded.unique);
        assert!(decoded.is_pk);
        assert_eq!(decoded.sql_mode, 1);
        assert!(decoded.index_option.is_some());
    }

    for version in [JobVersion::V1, JobVersion::V2] {
        let mut columnar = index.clone();
        columnar.is_columnar = true;
        columnar.columnar_index_type = ColumnarIndexType::INVERTED;
        let mut job = encoded_job(
            version,
            ActionType::ACTION_ADD_COLUMNAR_INDEX,
            GoShared::new(ModifyIndexArgs {
                index_args: vec![columnar].into(),
                ..Default::default()
            }),
        );
        let decoded = get_modify_index_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read().index_args.get(0).unwrap();
        let decoded = decoded.read();
        assert!(decoded.is_columnar);
        assert_eq!(decoded.columnar_index_type, ColumnarIndexType::INVERTED);
        assert_eq!(decoded.func_expr, "test_string");
    }

    for version in [JobVersion::V1, JobVersion::V2] {
        let mut finished = index.clone();
        finished.is_global = true;
        let mut job = encoded_finished_job(
            version,
            ActionType::ACTION_ADD_INDEX,
            GoShared::new(ModifyIndexArgs {
                index_args: vec![finished].into(),
                partition_ids: GoSharedSlice::from_vec(vec![100, 101, 102]),
                op_type: IndexOp::ADD_INDEX,
            }),
        );
        let decoded = get_finished_modify_index_args(&mut job).unwrap().unwrap();
        let decoded_read = decoded.read();
        let decoded_index = decoded_read.index_args.get(0).unwrap();
        assert_eq!(decoded_index.read().index_id, 1);
        assert!(decoded_index.read().is_global);
        assert_eq!(decoded_read.partition_ids.snapshot(), [100, 101, 102]);
    }

    // Each rollback step decodes the drop arguments and persists them for the next owner.
    let mut job = encoded_finished_job(
        JobVersion::V1,
        ActionType::ACTION_ADD_INDEX,
        GoShared::new(ModifyIndexArgs {
            index_args: vec![index].into(),
            partition_ids: GoSharedSlice::from_vec(vec![100, 101, 102]),
            op_type: IndexOp::ROLLBACK_ADD_INDEX,
        }),
    );
    job.state = JobState::ROLLINGBACK;
    get_drop_index_args(&mut job).unwrap();
    let data = job.encode(true).unwrap();
    let mut next = Job::default();
    next.decode(&data).unwrap();
    let rollback_args = get_finished_modify_index_args(&mut next).unwrap().unwrap();
    assert_eq!(rollback_args.read().partition_ids.snapshot(), [100, 101, 102]);
}

#[test]
pub(crate) fn go_test_auto_pre_split_index_arg_json_is_separate_from_manual_split() {
    let auto = IndexArg {
        auto_pre_split: true,
        ..Default::default()
    };
    let encoded = serde_json::to_value(&auto).expect("AUTO index arg serializes");
    assert_eq!(encoded["auto_presplit"], true);
    assert!(encoded.get("split_opt").is_none());

    let decoded: IndexArg = serde_json::from_value(serde_json::json!({
        "auto_presplit": true,
    }))
    .expect("AUTO index arg decodes");
    assert!(decoded.auto_pre_split);
    assert!(decoded.split_opt.is_none());

    let manual: IndexArg = serde_json::from_value(serde_json::json!({
        "auto_presplit": true,
        "split_opt": {"num": 4},
    }))
    .expect("manual split payload decodes");
    // The persisted shape can contain both fields after a mixed-version
    // handoff; the executor's manual path decides precedence.
    assert!(manual.auto_pre_split);
    assert_eq!(manual.split_opt.unwrap().read().num, 4);
}

/// Go `TestAddFullTextIndexArgsV2`.
#[test]
fn go_test_add_full_text_index_args_v2() {
    use tidb_ast::index_full_text::{full_text_parser_type, FullTextNgramParserParams, FullTextPathHierarchyParserParams};
    use tidb_ast::{FullTextIndexPartSpecification, FullTextParserSpec};
    let of = FullTextParserSpec::of_type;
    let part = |name: &str, parser_specs| FullTextIndexPartSpecification {
        column: Some(Box::new(tidb_ast::ColumnName {
            name: tidb_ast::CiString::new(name),
            ..Default::default()
        })),
        parser_specs,
    };
    let parts = vec![
        part(
            "title",
            vec![
                of(full_text_parser_type::MULTILINGUAL_V1),
                FullTextParserSpec {
                    ngram: Some(FullTextNgramParserParams { min_gram: Some(3), ..Default::default() }),
                    ..of(full_text_parser_type::NGRAM_V1)
                },
            ],
        ),
        part(
            "path",
            vec![
                of(full_text_parser_type::EXACT_VALUE_V1),
                FullTextParserSpec {
                    path_hierarchy: Some(FullTextPathHierarchyParserParams { delimiter: Some("/".to_owned()) }),
                    ..of(full_text_parser_type::PATH_HIERARCHY_V1)
                },
            ],
        ),
    ];
    let args = GoShared::new(ModifyIndexArgs {
        index_args: vec![IndexArg {
            index_name: tidb_ast::CiString::new("idx_fts"),
            full_text_index_part_specifications: parts.clone().into(),
            is_columnar: true,
            columnar_index_type: ColumnarIndexType::FULLTEXT,
            ..Default::default()
        }]
        .into(),
        op_type: IndexOp::ADD_INDEX,
        ..Default::default()
    });
    let mut job = encoded_job(JobVersion::V2, ActionType::ACTION_ADD_COLUMNAR_INDEX, args);
    let decoded = get_modify_index_args(&mut job).unwrap().unwrap();
    let index = decoded.read().index_args.get(0).unwrap();
    let decoded: Vec<_> = index
        .read()
        .full_text_index_part_specifications
        .iter_deref()
        .map(|part| part.read().clone())
        .collect();
    assert_eq!(decoded, parts);
}

/// Go `TestAddLegacyFullTextIndexArgsV2RollingUpgrade`.
#[test]
fn go_test_add_legacy_full_text_index_args_v2_rolling_upgrade() {
    use tidb_ast::index_full_text::full_text_parser_type::MULTILINGUAL_V1;
    let args = |index_option| {
        GoShared::new(ModifyIndexArgs {
            index_args: vec![IndexArg {
                index_name: tidb_ast::CiString::new("idx_fts"),
                index_option: Some(GoShared::new(index_option)),
                is_columnar: true,
                columnar_index_type: ColumnarIndexType::FULLTEXT,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        })
    };
    let parser = tidb_ast::FullTextParserSpec::of_type(MULTILINGUAL_V1);
    let mut option = tidb_ast::IndexOption {
        full_text_parser: Some(Box::new(parser.clone())),
        ..Default::default()
    };
    option.fill_legacy_full_text_parser_name();
    let job = encoded_job(JobVersion::V2, ActionType::ACTION_ADD_COLUMNAR_INDEX, args(option));
    let raw: serde_json::Value = serde_json::from_slice(&job.raw_args.as_ref().unwrap().bytes()).unwrap();
    assert_eq!(raw["index_args"][0]["index_option"]["ParserName"]["O"], "MULTILINGUAL");

    let legacy = tidb_ast::IndexOption {
        parser_name: tidb_ast::CiString::new("MULTILINGUAL"),
        ..Default::default()
    };
    let mut job = encoded_job(JobVersion::V2, ActionType::ACTION_ADD_COLUMNAR_INDEX, args(legacy));
    let decoded = get_modify_index_args(&mut job).unwrap().unwrap();
    let index = decoded.read().index_args.get(0).unwrap();
    let option = index.read().index_option.clone().unwrap();
    assert!(option.read().full_text_parser.is_none());
    assert_eq!(option.read().normalized_full_text_parser().as_deref(), Some(&parser));
}

#[test]
pub(crate) fn go_test_drop_index_arguments() {
    let args = GoShared::new(ModifyIndexArgs {
        index_args: vec![IndexArg {
            index_name: tidb_ast::CiString::new("i2"),
            if_exist: true,
            is_columnar: true,
            index_id: 1,
            ..Default::default()
        }]
        .into(),
        partition_ids: GoSharedSlice::from_vec(vec![100, 101, 102, 103]),
        op_type: IndexOp::DROP_INDEX,
    });
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(version, ActionType::ACTION_DROP_INDEX, args.clone());
        let decoded = get_drop_index_args(&mut job).unwrap().unwrap();
        let index = decoded.read().index_args.get(0).unwrap();
        assert_eq!(index.read().index_name, tidb_ast::CiString::new("i2"));
        assert!(index.read().if_exist);

        let mut job = encoded_finished_job(version, ActionType::ACTION_DROP_INDEX, args.clone());
        let decoded = get_finished_modify_index_args(&mut job).unwrap().unwrap();
        let decoded_read = decoded.read();
        let index = decoded_read.index_args.get(0).unwrap();
        assert_eq!(index.read().index_id, 1);
        assert_eq!(decoded_read.partition_ids.snapshot(), [100, 101, 102, 103]);
    }
}

#[test]
pub(crate) fn go_test_get_rename_index_args() {
    let args = GoShared::new(ModifyIndexArgs {
        index_args: vec![
            IndexArg {
                index_name: tidb_ast::CiString::new("old"),
                ..Default::default()
            },
            IndexArg {
                index_name: tidb_ast::CiString::new("new"),
                ..Default::default()
            },
        ]
        .into(),
        ..Default::default()
    });
    for version in [JobVersion::V1, JobVersion::V2] {
        let mut job = encoded_job(version, ActionType::ACTION_RENAME_INDEX, args.clone());
        let decoded = get_modify_index_args(&mut job).unwrap().unwrap();
        let decoded = decoded.read();
        assert_eq!(
            decoded.index_args.get(0).unwrap().read().index_name,
            tidb_ast::CiString::new("old")
        );
        assert_eq!(
            decoded.index_args.get(1).unwrap().read().index_name,
            tidb_ast::CiString::new("new")
        );
    }
}

/// Go `RecoverArgs` through `FillArgs` / `Encode` / `Decode`, against the
/// bytes Go's own `model` package writes (`testdata/recover_args_go.txt`:
/// v1 table, v1 schema, v2 table, v2 schema; the schema rows' `DBInfo`
/// carries Go master's `read_only`, bf712cf67f6), and back through
/// `GetRecoverArgs`.
#[test]
fn recover_args_encode_and_decode_as_go() {
    let go = include_str!("testdata/recover_args_go.txt")
        .lines()
        .collect::<Vec<_>>();
    let table = GoShared::new(RecoverTableInfo {
        schema_id: 2,
        table_info: Some(GoShared::new(TableInfo {
            id: 7,
            name: tidb_ast::CiString::new("t"),
            ..Default::default()
        })),
        drop_job_id: 9,
        snapshot_ts: 11,
        auto_ids: AutoIdGroup {
            row_id: 3,
            increment_id: 4,
            random_id: 5,
        },
        old_schema_name: "test".to_owned(),
        old_table_name: "t".to_owned(),
    });
    let table_args = GoShared::new(RecoverArgs {
        recover_info: Some(GoShared::new(RecoverSchemaInfo {
            recover_table_infos: Some(vec![table.clone()]),
            ..Default::default()
        })),
        check_flag: 1,
        affected_physical_ids: Vec::new(),
    });
    let schema_args = GoShared::new(RecoverArgs {
        recover_info: Some(GoShared::new(RecoverSchemaInfo {
            db_info: Some(GoShared::new(crate::db::DBInfo {
                id: 2,
                name: tidb_ast::CiString::new("test"),
                ..Default::default()
            })),
            recover_table_infos: Some(vec![table]),
            load_tables_on_execute: true,
            drop_job_id: 12,
            snapshot_ts: 13,
            old_schema_name: tidb_ast::CiString::new("Test"),
        })),
        check_flag: 2,
        affected_physical_ids: Vec::new(),
    });
    let cases = [
        (JobVersion::V1, ActionType::ACTION_RECOVER_TABLE, &table_args, go[0]),
        (JobVersion::V1, ActionType::ACTION_RECOVER_SCHEMA, &schema_args, go[1]),
        (JobVersion::V2, ActionType::ACTION_RECOVER_TABLE, &table_args, go[2]),
        (JobVersion::V2, ActionType::ACTION_RECOVER_SCHEMA, &schema_args, go[3]),
    ];
    for (version, action, args, go_bytes) in cases {
        let mut job = encoded_job(version, action, args.clone());
        assert_eq!(job.raw_args.as_ref().unwrap().get(), go_bytes, "{version:?} {action}");
        let decoded = get_recover_args(&mut job)
            .unwrap_or_else(|error| panic!("{version:?} {action}: {error}"))
            .unwrap();
        let decoded = decoded.read();
        assert_eq!(decoded.check_flag, args.read().check_flag);
        let tables = decoded.recover_table_infos();
        let first = tables[0].read();
        assert_eq!(
            (first.schema_id, first.drop_job_id, first.snapshot_ts, first.auto_ids.random_id),
            (2, 9, 11, 5)
        );
        assert_eq!(first.table_info.as_ref().unwrap().read().id, 7);
        if action == ActionType::ACTION_RECOVER_SCHEMA {
            let info = decoded.recover_info.as_ref().unwrap().read();
            assert_eq!(info.db_info.as_ref().unwrap().read().id, 2);
            assert_eq!((info.drop_job_id, info.old_schema_name.original()), (12, "Test"));
            assert!(info.load_tables_on_execute);
        }
    }
}

#[test]
fn flashback_cluster_args_encode_and_decode_as_go() {
    let go = include_str!("testdata/flashback_cluster_args_go.txt")
        .lines()
        .collect::<Vec<_>>();
    let flashback_ts = 451_234_567_890_123_456;
    let submitted = FlashbackClusterArgs {
        flashback_ts,
        pd_schedule_value: Some(std::collections::BTreeMap::new()),
        enable_gc: true,
        enable_auto_analyze: true,
        enable_ttl_job: true,
        ..Default::default()
    };
    let running = FlashbackClusterArgs {
        flashback_ts,
        pd_schedule_value: Some(std::collections::BTreeMap::from([(
            "merge-schedule-limit".to_owned(),
            serde_json::json!(8.0),
        )])),
        enable_gc: true,
        super_read_only: true,
        locked_region_cnt: 3,
        start_ts: 451_234_567_890_123_999,
        commit_ts: 451_234_567_890_124_000,
        flashback_key_ranges: Some(vec![
            KeyRange {
                start_key: Some(b"m".to_vec()),
                end_key: Some(b"n".to_vec()),
            },
            KeyRange {
                start_key: Some(vec![0x74, 0x80, 0, 0]),
                end_key: None,
            },
        ]),
        ..Default::default()
    };
    let zero = FlashbackClusterArgs::default();
    let cases = [
        (JobVersion::V1, &submitted, go[0]),
        (JobVersion::V1, &running, go[1]),
        (JobVersion::V1, &zero, go[2]),
        (JobVersion::V2, &submitted, go[3]),
        (JobVersion::V2, &running, go[4]),
        (JobVersion::V2, &zero, go[5]),
    ];
    for (version, args, go_bytes) in cases {
        let mut job = encoded_job(
            version,
            ActionType::ACTION_FLASHBACK_CLUSTER,
            GoShared::new(args.clone()),
        );
        assert_eq!(job.raw_args.as_ref().unwrap().get(), go_bytes, "{version:?}");
        let decoded = get_flashback_cluster_args(&mut job)
            .unwrap_or_else(|error| panic!("{version:?}: {error}"))
            .unwrap();
        let decoded = decoded.read();
        assert_eq!(
            (
                decoded.flashback_ts,
                decoded.enable_gc,
                decoded.enable_auto_analyze,
                decoded.enable_ttl_job,
                decoded.super_read_only,
                decoded.locked_region_cnt,
                decoded.start_ts,
                decoded.commit_ts,
            ),
            (
                args.flashback_ts,
                args.enable_gc,
                args.enable_auto_analyze,
                args.enable_ttl_job,
                args.super_read_only,
                args.locked_region_cnt,
                args.start_ts,
                args.commit_ts,
            ),
            "{version:?}"
        );
        // Go: a v2 empty map is omitted and comes back nil; v1 keeps `{}`.
        let schedule = args
            .pd_schedule_value
            .clone()
            .filter(|map| version == JobVersion::V1 || !map.is_empty());
        // Go decodes a JSON number into `float64`; `8` and `8.0` are one value.
        let floats = |map: &Option<std::collections::BTreeMap<String, serde_json::Value>>| {
            map.as_ref().map(|map| {
                map.iter()
                    .map(|(key, value)| (key.clone(), value.as_f64()))
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(floats(&decoded.pd_schedule_value), floats(&schedule), "{version:?}");
        assert_eq!(decoded.flashback_key_ranges, args.flashback_key_ranges, "{version:?}");
    }
}

/// The port's own `pd_schedule_state` rides after Go's fields: a trailing
/// v1 argument and an extra v2 key, both of which Go's decoders ignore, and
/// both absent while it is empty (the Go bytes above).
#[test]
fn flashback_cluster_args_keep_the_pd_schedule_state() {
    for version in [JobVersion::V1, JobVersion::V2] {
        let args = FlashbackClusterArgs {
            flashback_ts: 7,
            pd_schedule_state: PD_SCHEDULE_CLOSING.to_owned(),
            ..Default::default()
        };
        let mut job = encoded_job(version, ActionType::ACTION_FLASHBACK_CLUSTER, GoShared::new(args));
        let raw = job.raw_args.as_ref().unwrap().get().to_owned();
        assert!(raw.contains("\"closing\""), "{version:?}: {raw}");
        let decoded = get_flashback_cluster_args(&mut job).unwrap().unwrap();
        assert_eq!(decoded.read().pd_schedule_state, PD_SCHEDULE_CLOSING, "{version:?}");
        assert_eq!(decoded.read().flashback_ts, 7, "{version:?}");
    }
}

/// Go master `eca4674a6f`'s encoding of its materialized view job arguments
/// (`job.FillArgs` + `job.Encode`, V1 and V2), captured from Go: each encodes
/// to Go's raw args and decodes back from them.
#[test]
fn materialized_view_job_args_are_go_masters_bytes() {
    let fixture = include_str!("testdata/mview_job_args_go.txt");
    let go = |name: &str, version: JobVersion| -> String {
        let tag = format!("{name} v{} ", if version == JobVersion::V1 { 1 } else { 2 });
        fixture.lines().find_map(|line| line.strip_prefix(&tag)).unwrap_or_else(|| panic!("{tag}")).to_owned()
    };
    let raw = |job: &Job| job.raw_args.as_ref().unwrap().get().to_owned();
    let from_go = |name: &str, version: JobVersion, action: ActionType| -> Job {
        Job {
            version,
            type_: action,
            raw_args: Some(crate::PersistedRawJson::from_bytes(go(name, version).into_bytes())),
            ..Default::default()
        }
    };
    let ident = |schema: &str, name: &str| Ident { schema: CiString::new(schema), name: CiString::new(name) };
    for version in [JobVersion::V1, JobVersion::V2] {
        let mlog = TableInfo {
            id: 101,
            name: CiString::new("$mlog$t"),
            materialized_view_log: Some(GoShared::new(crate::table::MaterializedViewLogInfo {
                base_table_id: 88,
                columns: vec![CiString::new("a")].into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let args = GoShared::new(CreateMaterializedViewLogArgs { table_info: Some(GoShared::new(mlog)) });
        let job = encoded_job(version, ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG, args);
        assert_eq!(raw(&job), go("create_mlog", version));
        let mut job = from_go("create_mlog", version, ActionType::ACTION_CREATE_MATERIALIZED_VIEW_LOG);
        let decoded = get_create_materialized_view_log_args(&mut job).unwrap().unwrap();
        let table = decoded.read().table_info.clone().unwrap();
        assert_eq!(table.read().materialized_view_log.as_ref().unwrap().read().base_table_id, 88);

        let mview = TableInfo {
            id: 102,
            materialized_view: Some(GoShared::new(crate::table::MaterializedViewInfo {
                base_table_ids: vec![88].into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let args = GoShared::new(CreateMaterializedViewArgs {
            table_info: Some(GoShared::new(mview)),
            mlog_table_ids: vec![99],
        });
        let job = encoded_job(version, ActionType::ACTION_CREATE_MATERIALIZED_VIEW, args);
        assert_eq!(raw(&job), go("create_mview", version));
        let mut job = from_go("create_mview", version, ActionType::ACTION_CREATE_MATERIALIZED_VIEW);
        let decoded = get_create_materialized_view_args(&mut job).unwrap().unwrap();
        assert_eq!(decoded.read().mlog_table_ids, [99]);
        assert_eq!(decoded.read().table_info.as_ref().unwrap().read().id, 102);

        let shadow = TableInfo {
            id: 103,
            materialized_view_shadow: Some(GoShared::new(crate::table::MaterializedViewShadowInfo {
                source_mview_id: 88,
                ..Default::default()
            })),
            ..Default::default()
        };
        let args = GoShared::new(CreateTableArgs {
            table_info: GoField::new(Some(GoShared::new(shadow))),
            fk_check: GoField::new(true),
            ..Default::default()
        });
        let job = encoded_job(version, ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW, args);
        assert_eq!(raw(&job), go("create_shadow", version));
        let mut job = from_go("create_shadow", version, ActionType::ACTION_CREATE_MATERIALIZED_VIEW_SHADOW);
        let decoded = get_create_table_args(&mut job).unwrap().unwrap();
        assert!(decoded.read().fk_check.get());

        let args = GoShared::new(AlterMaterializedViewRefreshArgs {
            refresh_method: "FAST".into(),
            refresh_start_with: "NOW()".into(),
            refresh_next: "300".into(),
            refresh_schedule_sql_mode: 2_097_152,
            update_refresh_schedule: true,
        });
        let job = encoded_job(version, ActionType::ACTION_ALTER_MATERIALIZED_VIEW_REFRESH, args);
        assert_eq!(raw(&job), go("alter_refresh", version));
        let mut job = from_go("alter_refresh", version, ActionType::ACTION_ALTER_MATERIALIZED_VIEW_REFRESH);
        let decoded = get_alter_materialized_view_refresh_args(&mut job).unwrap().unwrap();
        assert_eq!((decoded.read().refresh_next.as_str(), decoded.read().refresh_schedule_sql_mode), ("300", 2_097_152));

        let args = GoShared::new(AlterMaterializedViewAttributesArgs {
            alert_warning_sec: 10,
            alert_overdue_sec: 20,
            alert_refresh_failed: true,
        });
        let job = encoded_job(version, ActionType::ACTION_ALTER_MATERIALIZED_VIEW_ATTRIBUTES, args);
        assert_eq!(raw(&job), go("alter_attributes", version));
        let mut job = from_go("alter_attributes", version, ActionType::ACTION_ALTER_MATERIALIZED_VIEW_ATTRIBUTES);
        let decoded = get_alter_materialized_view_attributes_args(&mut job).unwrap().unwrap();
        assert_eq!(
            (decoded.read().alert_warning_sec, decoded.read().alert_overdue_sec, decoded.read().alert_refresh_failed),
            (10, 20, true)
        );

        let args = GoShared::new(AlterMaterializedViewLogPurgeArgs {
            purge_method: "DEFERRED".into(),
            purge_start_with: "NOW()".into(),
            purge_next: "600".into(),
            purge_schedule_sql_mode: 4,
            update_purge_schedule: true,
        });
        let job = encoded_job(version, ActionType::ACTION_ALTER_MATERIALIZED_VIEW_LOG_PURGE, args);
        assert_eq!(raw(&job), go("alter_mlog_purge", version));
        let mut job = from_go("alter_mlog_purge", version, ActionType::ACTION_ALTER_MATERIALIZED_VIEW_LOG_PURGE);
        let decoded = get_alter_materialized_view_log_purge_args(&mut job).unwrap().unwrap();
        assert_eq!((decoded.read().purge_method.as_str(), decoded.read().purge_schedule_sql_mode), ("DEFERRED", 4));

        // Go `RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs`: every
        // field set, then the nil pointers and nil sources.
        let full = RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs {
            old_mlog_id: 501,
            new_mlog_id: 502,
            old_mview_id: 88,
            shadow_table_id: 103,
            build_read_tso: 4242,
            build_sources: Some(vec![MViewRefreshSource { table_id: 77, mlog_id: 101 }]),
            expected_old_mview_revision: Some(7),
            expected_last_success_read_tso: 4000,
            expected_last_success_read_tso_null: false,
            next_refresh_unix_seconds: Some(1_700_000_000),
            should_update_next_refresh_unix_seconds: true,
            old_mview_has_affinity: true,
        };
        let null = RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs {
            old_mview_id: 88,
            shadow_table_id: 103,
            build_read_tso: 4242,
            expected_last_success_read_tso_null: true,
            should_update_next_refresh_unix_seconds: true,
            ..Default::default()
        };
        for (name, args) in [("cutover_full", full), ("cutover_null", null)] {
            let action = ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER;
            let job = encoded_job(version, action, GoShared::new(args.clone()));
            assert_eq!(raw(&job), go(name, version), "{name}");
            let mut job = from_go(name, version, action);
            let decoded = get_refresh_materialized_view_complete_out_of_place_cutover_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read();
            assert_eq!(
                (
                    (decoded.old_mlog_id, decoded.new_mlog_id),
                    decoded.old_mview_id,
                    decoded.shadow_table_id,
                    decoded.build_read_tso,
                    decoded.build_sources.clone(),
                    decoded.expected_old_mview_revision,
                    decoded.expected_last_success_read_tso,
                    decoded.expected_last_success_read_tso_null,
                    decoded.next_refresh_unix_seconds,
                    decoded.should_update_next_refresh_unix_seconds,
                    decoded.old_mview_has_affinity,
                ),
                (
                    (args.old_mlog_id, args.new_mlog_id),
                    args.old_mview_id,
                    args.shadow_table_id,
                    args.build_read_tso,
                    args.build_sources.clone(),
                    args.expected_old_mview_revision,
                    args.expected_last_success_read_tso,
                    args.expected_last_success_read_tso_null,
                    args.next_refresh_unix_seconds,
                    args.should_update_next_refresh_unix_seconds,
                    args.old_mview_has_affinity,
                ),
                "{name}"
            );
        }

        for (name, action, ident_name, fk_check) in [
            ("drop_mview", ActionType::ACTION_DROP_MATERIALIZED_VIEW, "mv", true),
            ("drop_mlog", ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG, "$mlog$t", false),
            ("drop_shadow", ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW, "s", false),
        ] {
            let args = GoShared::new(DropTableArgs {
                identifiers: vec![ident("db", ident_name)],
                fk_check,
                ..Default::default()
            });
            let job = encoded_job(version, action, args);
            assert_eq!(raw(&job), go(name, version), "{name}");
            let mut job = from_go(name, version, action);
            let decoded = get_drop_table_args(&mut job).unwrap().unwrap();
            assert_eq!(decoded.read().identifiers[0].name.original(), ident_name);
            assert_eq!(decoded.read().fk_check, fk_check);
        }
    }

    // Go: a job from before `AlertRefreshFailed` carries two V1 arguments.
    let mut legacy = Job {
        version: JobVersion::V1,
        type_: ActionType::ACTION_ALTER_MATERIALIZED_VIEW_ATTRIBUTES,
        raw_args: Some(crate::PersistedRawJson::from_bytes(b"[10,20]".to_vec())),
        ..Default::default()
    };
    let decoded = get_alter_materialized_view_attributes_args(&mut legacy).unwrap().unwrap();
    assert_eq!(
        (decoded.read().alert_warning_sec, decoded.read().alert_overdue_sec, decoded.read().alert_refresh_failed),
        (10, 20, false)
    );
}

// Go `TestAlterTableAffinityPolicyArgs` (Go master dae13f380e6).
#[test]
fn test_alter_table_affinity_policy_args() {
    for (policy, partition_names) in [("fixed", vec![]), ("auto", vec![tidb_ast::CiString::new("P0")])] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let args = GoShared::new(crate::AlterTableAffinityPolicyArgs {
                policy: policy.to_owned(),
                partition_names: partition_names.clone(),
            });
            let mut job = encoded_job(version, ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY, args);
            let decoded = crate::get_alter_table_affinity_policy_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read();
            assert_eq!(decoded.policy, policy);
            let names = |names: &[tidb_ast::CiString]| {
                names.iter().map(|name| (name.original().to_owned(), name.lowercase().to_owned())).collect::<Vec<_>>()
            };
            assert_eq!(names(&decoded.partition_names), names(&partition_names));
        }
    }
}

// Go `TestAlterTableAffinityArgs`.
#[test]
fn test_alter_table_affinity_args() {
    let affinity = |level: &str| {
        crate::new_table_affinity_info_with_level(level)
            .unwrap()
            .map(GoShared::new)
    };
    let level = |value: &Option<GoShared<crate::table::TableAffinityInfo>>| {
        value.as_ref().map(|affinity| affinity.read().level.clone())
    };
    for version in [JobVersion::V1, JobVersion::V2] {
        for new_affinity in [None, affinity("partition")] {
            for old_affinity in [None, affinity("table"), affinity("partition")] {
                let args = GoShared::new(AlterTableAffinityArgs {
                    affinity: new_affinity.clone(),
                    old_affinity: old_affinity.clone(),
                });
                let mut job = encoded_job(version, ActionType::ACTION_ALTER_TABLE_AFFINITY, args);
                let decoded = get_alter_table_affinity_args(&mut job).unwrap().unwrap();
                let decoded = decoded.read();
                assert_eq!(level(&decoded.affinity), level(&new_affinity));
                assert_eq!(level(&decoded.old_affinity), level(&old_affinity));
            }
        }
    }
}

/// Go `TestAffinityTableGroupArgs`.
#[test]
fn test_affinity_table_group_args() {
    let group = crate::AffinityTableGroupInfo {
        id: 100,
        name: CiString::new("Group1"),
        partitions: 4,
        member_slots: 8,
        start_id: 101,
        ..Default::default()
    };
    for action in [
        ActionType::ACTION_CREATE_AFFINITY_TABLE_GROUP,
        ActionType::ACTION_DROP_AFFINITY_TABLE_GROUP,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let args = GoShared::new(crate::AffinityTableGroupArgs {
                group_info: GoField::new(Some(GoShared::new(group.clone()))),
            });
            let mut job = encoded_job(version, action, args);
            let decoded = crate::get_affinity_table_group_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read().group_info.get().unwrap();
            assert_eq!(*decoded.read(), group);
        }
    }
}

/// Go `TestMaskingPolicyArgs`: round trips by action and version, and
/// release-8.5's persisted alter actions (the parser's AST enums must not
/// change what a job means).
#[test]
fn test_masking_policy_args() {
    let policy = crate::MaskingPolicyInfo {
        id: 1,
        name: CiString::new("policy"),
        state: crate::SchemaState::DELETE_ONLY,
        ..Default::default()
    };
    for action in [
        ActionType::ACTION_CREATE_MASKING_POLICY,
        ActionType::ACTION_ALTER_MASKING_POLICY,
        ActionType::ACTION_DROP_MASKING_POLICY,
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let args = GoShared::new(MaskingPolicyArgs {
                policy: Some(GoShared::new(policy.clone())),
                policy_name: CiString::new("policy_name"),
                policy_id: 123,
                replace_on_exist: false,
                alter_action: crate::MaskingPolicyAlterAction::RESTRICT_ON,
            });
            let mut job = encoded_job(version, action, args);
            job.schema_id = 123;
            let decoded = get_masking_policy_args(&mut job).unwrap().unwrap();
            let decoded = decoded.read();
            if action == ActionType::ACTION_DROP_MASKING_POLICY {
                assert_eq!(decoded.policy_name.original(), "policy_name");
                assert_eq!(decoded.policy_id, 123);
                continue;
            }
            let got = decoded.policy.as_ref().unwrap().read().clone();
            assert_eq!((got.id, got.name.original(), got.state), (1, "policy", crate::SchemaState::DELETE_ONLY));
            if action == ActionType::ACTION_ALTER_MASKING_POLICY {
                assert_eq!(decoded.policy_id, 123);
                assert_eq!(decoded.alter_action, crate::MaskingPolicyAlterAction::RESTRICT_ON);
            }
        }
    }
    for (name, v1, v2, action) in [
        ("enable", r#"[{"id":1},61]"#, r#"{"policy":{"id":1},"policy_id":1,"alter_action":61}"#, 61),
        ("disable", r#"[{"id":1},62]"#, r#"{"policy":{"id":1},"policy_id":1,"alter_action":62}"#, 62),
        ("expression", r#"[{"id":1},64]"#, r#"{"policy":{"id":1},"policy_id":1,"alter_action":64}"#, 64),
        ("restrict_on", r#"[{"id":1},65]"#, r#"{"policy":{"id":1},"policy_id":1,"alter_action":65}"#, 65),
        // Jobs from before AlterAction carry a full replacement policy.
        ("legacy", r#"[{"id":1}]"#, r#"{"policy":{"id":1},"policy_id":1}"#, 0),
    ] {
        for version in [JobVersion::V1, JobVersion::V2] {
            let raw = if version == JobVersion::V1 { v1 } else { v2 };
            let mut job = Job {
                version,
                type_: ActionType::ACTION_ALTER_MASKING_POLICY,
                schema_id: 1,
                raw_args: Some(crate::PersistedRawJson::from_bytes(raw.as_bytes().to_vec())),
                ..Default::default()
            };
            let args = get_masking_policy_args(&mut job).unwrap().unwrap();
            assert_eq!(args.read().alter_action, crate::MaskingPolicyAlterAction(action), "{name}/{version:?}");
            if action == 0 {
                continue;
            }
            let encoded = encoded_job(version, ActionType::ACTION_ALTER_MASKING_POLICY, args);
            let payload: serde_json::Value =
                serde_json::from_slice(&encoded.raw_args.as_ref().unwrap().bytes()).unwrap();
            if version == JobVersion::V1 {
                assert_eq!(payload.as_array().unwrap().len(), 2, "{name}");
                assert_eq!(payload[1], serde_json::json!(action), "{name}");
            } else {
                assert_eq!(payload["alter_action"], serde_json::json!(action), "{name}");
            }
        }
    }
}
