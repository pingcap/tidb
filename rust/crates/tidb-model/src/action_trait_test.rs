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

//! Go `pkg/meta/model/action_trait_test.go` (Go master 8288e4cd50).

use super::*;
use crate::go_runtime::GoSharedPointerSlice;
use crate::job::{MultiSchemaInfo, SubJob};
use std::collections::BTreeMap;

/// Go `declaredActionTypes`: the `ActionType` constants declared in the
/// source (Go parses `job.go`; Rust's are in `action_type.rs`).
fn declared_action_types() -> BTreeMap<ActionType, String> {
    let source = include_str!("action_type.rs");
    let mut declared = BTreeMap::new();
    for line in source.lines() {
        let line = line.trim();
        let Some(rest) = line.strip_prefix("pub const ") else {
            continue;
        };
        let Some((name, value)) = rest.split_once(": ActionType = ActionType(") else {
            continue;
        };
        let value: u8 = value
            .trim_end_matches(");")
            .parse()
            .expect("an ActionType value");
        let previous = declared.insert(ActionType(value), name.to_owned());
        assert!(
            previous.is_none(),
            "duplicate ActionType value {value} ({name})"
        );
    }
    declared
}

/// Go `TestActionTraitsComplete`.
#[test]
fn test_action_traits_complete() {
    let declared = declared_action_types();
    let none = ACTION_TRAITS[0];
    assert_eq!(
        none.lifecycle,
        ActionLifecycle::Unknown,
        "ActionNone sentinel must not be registered"
    );
    assert_eq!(none.reorg, ReorgNeed::Unset);
    assert!(none.is_rollbackable.is_none());
    assert!(!ActionType::ACTION_NONE.is_active());

    // Independently pin intentionally deprecated/reserved ActionTypes so an
    // executable action cannot bypass worker spec checks by being
    // misclassified as inactive.
    let expected_inactive = BTreeMap::from([
        (ActionType::ACTION_ADD_COLUMNS, ActionLifecycle::Deprecated),
        (ActionType::ACTION_DROP_COLUMNS, ActionLifecycle::Deprecated),
        (
            ActionType::DEPRECATEDACTION_ALTER_TABLE_ALTER_PARTITION,
            ActionLifecycle::Deprecated,
        ),
        (
            ActionType::DEPRECATEDACTION_DROP_INDEXES,
            ActionLifecycle::Deprecated,
        ),
        (
            ActionType::ACTION_ALTER_TABLE_STATS_OPTIONS,
            ActionLifecycle::Reserved,
        ),
        (
            ActionType::ACTION_ALTER_TABLE_SOFT_DELETE_INFO,
            ActionLifecycle::Reserved,
        ),
        (
            ActionType::ACTION_MODIFY_SCHEMA_SOFT_DELETE_AND_ACTIVE_ACTIVE,
            ActionLifecycle::Reserved,
        ),
    ]);
    for tp in expected_inactive.keys() {
        assert!(
            declared.contains_key(tp),
            "expected_inactive[{}] is no longer declared",
            tp.0
        );
    }
    let action_map: BTreeMap<ActionType, &str> =
        crate::action_type::ACTION_MAP.iter().copied().collect();
    let bdr_map = crate::bdr::ACTION_BDR_MAP.read();
    let mut active_count = 0;
    for (tp, name) in &declared {
        if *tp == ActionType::ACTION_NONE {
            continue;
        }
        let entry = ACTION_TRAITS[usize::from(tp.0)];
        if let Some(lifecycle) = expected_inactive.get(tp) {
            assert_eq!(
                entry.lifecycle, *lifecycle,
                "ActionType {name} lifecycle mismatch"
            );
            assert_eq!(
                entry.reorg,
                ReorgNeed::Unset,
                "inactive ActionType {name} must not set reorg"
            );
            assert!(
                entry.is_rollbackable.is_none(),
                "inactive ActionType {name} must not set is_rollbackable"
            );
            assert!(
                !tp.is_active(),
                "inactive ActionType {name} must not report is_active"
            );
            continue;
        }
        active_count += 1;
        assert_eq!(
            entry.lifecycle,
            ActionLifecycle::Active,
            "ActionType {name} must be active (or pinned inactive)"
        );
        assert!(
            tp.is_active(),
            "active ActionType {name} must report is_active"
        );
        assert_ne!(
            entry.reorg,
            ReorgNeed::Unset,
            "active ActionType {name} must declare a reorg mode"
        );
        assert!(
            entry.is_rollbackable.is_some(),
            "active ActionType {name} must declare is_rollbackable"
        );
        assert!(
            action_map.get(tp).is_some_and(|name| !name.is_empty()),
            "active ActionType {name} must have an ActionMap name"
        );
        assert!(
            bdr_map.contains_key(tp),
            "active ActionType {name} must have an ActionBDRMap entry"
        );
    }
    assert!(active_count > 0);

    // Cross-check ActionMap and ActionBDRMap so an ActionType declared
    // elsewhere cannot slip through.
    for tp in action_map.keys().chain(bdr_map.keys()) {
        assert!(
            declared.contains_key(tp),
            "ActionType {} must be declared",
            tp.0
        );
        assert_ne!(
            ACTION_TRAITS[usize::from(tp.0)].lifecycle,
            ActionLifecycle::Unknown,
            "ActionType {} misses its trait",
            tp.0
        );
    }
    // No stray entries for undeclared ActionType IDs.
    for (index, entry) in ACTION_TRAITS.iter().enumerate() {
        let tp = ActionType(u8::try_from(index).unwrap());
        if tp != ActionType::ACTION_NONE && declared.contains_key(&tp) {
            continue;
        }
        assert_eq!(
            entry.lifecycle,
            ActionLifecycle::Unknown,
            "undeclared action_traits[{index}] must remain unknown"
        );
        assert_eq!(
            entry.reorg,
            ReorgNeed::Unset,
            "undeclared action_traits[{index}] must not set reorg"
        );
        assert!(
            entry.is_rollbackable.is_none(),
            "undeclared action_traits[{index}] must not set is_rollbackable"
        );
    }
}

/// Go `expectedMayNeedReorg`: the switch the table replaced.
fn expected_may_need_reorg(job: &Job) -> bool {
    match job.type_ {
        ActionType::ACTION_ADD_INDEX
        | ActionType::ACTION_ADD_PRIMARY_KEY
        | ActionType::ACTION_CREATE_MATERIALIZED_VIEW
        | ActionType::ACTION_REORGANIZE_PARTITION
        | ActionType::ACTION_REMOVE_PARTITIONING
        | ActionType::ACTION_ALTER_TABLE_PARTITIONING => true,
        ActionType::ACTION_MODIFY_COLUMN => job.need_reorg,
        ActionType::ACTION_MULTI_SCHEMA_CHANGE => {
            job.multi_schema_info.as_ref().is_some_and(|info| {
                info.read().sub_jobs.iter_handles().flatten().any(|sub| {
                    let sub = sub.read();
                    expected_may_need_reorg(&Job {
                        type_: sub.type_,
                        need_reorg: sub.need_reorg,
                        ..Default::default()
                    })
                })
            })
        }
        _ => false,
    }
}

/// Go `expectedIsRollbackable`: the switch the table replaced.
fn expected_is_rollbackable(job: &Job) -> bool {
    let state = job.schema_state;
    match job.type_ {
        ActionType::ACTION_DROP_INDEX | ActionType::ACTION_DROP_PRIMARY_KEY => {
            state != SchemaState::DELETE_ONLY
                && state != SchemaState::DELETE_REORGANIZATION
                && state != SchemaState::WRITE_ONLY
        }
        ActionType::ACTION_MODIFY_COLUMN
        | ActionType::ACTION_REORGANIZE_PARTITION
        | ActionType::ACTION_REMOVE_PARTITIONING
        | ActionType::ACTION_ALTER_TABLE_PARTITIONING => state != SchemaState::PUBLIC,
        ActionType::ACTION_CREATE_MATERIALIZED_VIEW => {
            state == SchemaState::NONE || state == SchemaState::WRITE_REORGANIZATION
        }
        ActionType::ACTION_ADD_TABLE_PARTITION => {
            state == SchemaState::NONE || state == SchemaState::REPLICA_ONLY
        }
        ActionType::ACTION_DROP_COLUMN
        | ActionType::ACTION_DROP_SCHEMA
        | ActionType::ACTION_DROP_TABLE
        | ActionType::ACTION_DROP_SEQUENCE
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
        | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW
        | ActionType::ACTION_DROP_FOREIGN_KEY
        | ActionType::ACTION_DROP_TABLE_PARTITION => state == SchemaState::PUBLIC,
        ActionType::ACTION_TRUNCATE_TABLE_PARTITION => {
            state == SchemaState::PUBLIC || state == SchemaState::WRITE_ONLY
        }
        ActionType::ACTION_REBASE_AUTO_ID
        | ActionType::ACTION_SHARD_ROW_ID
        | ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER
        | ActionType::ACTION_TRUNCATE_TABLE
        | ActionType::ACTION_ADD_FOREIGN_KEY
        | ActionType::ACTION_RENAME_TABLE
        | ActionType::ACTION_RENAME_TABLES
        | ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE
        | ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE
        | ActionType::ACTION_REPAIR_TABLE
        | ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE
        | ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT
        | ActionType::ACTION_DROP_CHECK_CONSTRAINT => state == SchemaState::NONE,
        ActionType::ACTION_MULTI_SCHEMA_CHANGE => job
            .multi_schema_info
            .as_ref()
            .is_some_and(|info| info.read().revertible),
        ActionType::ACTION_FLASHBACK_CLUSTER => {
            state != SchemaState::WRITE_REORGANIZATION && state != SchemaState::WRITE_ONLY
        }
        _ => true,
    }
}

fn multi_schema_info(
    revertible: bool,
    sub_jobs: Vec<Option<SubJob>>,
) -> Option<crate::GoShared<MultiSchemaInfo>> {
    Some(crate::GoShared::new(MultiSchemaInfo {
        revertible,
        sub_jobs: GoSharedPointerSlice::from_nullable(sub_jobs),
        ..Default::default()
    }))
}

/// Go `TestActionTraitsBehaviorParity`.
#[test]
fn test_action_traits_behavior_parity() {
    let all_states = [
        SchemaState::NONE,
        SchemaState::DELETE_ONLY,
        SchemaState::WRITE_ONLY,
        SchemaState::WRITE_REORGANIZATION,
        SchemaState::DELETE_REORGANIZATION,
        SchemaState::PUBLIC,
        SchemaState::REPLICA_ONLY,
        SchemaState::GLOBAL_TXN_ONLY,
        SchemaState::PENDING_READ_ONLY,
    ];
    // Frozen at the ActionTypes migrated into the table.
    let max_migrated = ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL;
    let mut types: Vec<ActionType> = declared_action_types()
        .into_keys()
        .filter(|tp| *tp <= max_migrated)
        .collect();
    types.push(ActionType(255));
    for tp in types {
        for need_reorg in [false, true] {
            let job = Job {
                type_: tp,
                need_reorg,
                ..Default::default()
            };
            assert_eq!(
                expected_may_need_reorg(&job),
                job.may_need_reorg(),
                "may_need_reorg for {} ({need_reorg})",
                tp.0
            );
        }
        for state in all_states {
            let mut job = Job {
                type_: tp,
                schema_state: state,
                ..Default::default()
            };
            if tp == ActionType::ACTION_MULTI_SCHEMA_CHANGE {
                for revertible in [false, true] {
                    job.multi_schema_info = multi_schema_info(revertible, Vec::new());
                    assert_eq!(
                        expected_is_rollbackable(&job),
                        job.is_rollbackable(),
                        "multi-schema {state:?} {revertible}"
                    );
                }
                job.multi_schema_info = None;
            }
            assert_eq!(
                expected_is_rollbackable(&job),
                job.is_rollbackable(),
                "is_rollbackable for {} at {state:?}",
                tp.0
            );
        }
    }

    // Multi-schema sub-job delegation and nil safety, nil sub-jobs included.
    let multi = |info| Job {
        type_: ActionType::ACTION_MULTI_SCHEMA_CHANGE,
        multi_schema_info: info,
        ..Default::default()
    };
    assert!(!multi(None).may_need_reorg());
    assert!(!multi(None).is_rollbackable());
    let sub = |type_, need_reorg| {
        Some(SubJob {
            type_,
            need_reorg,
            ..Default::default()
        })
    };
    assert!(multi(multi_schema_info(
        true,
        vec![
            None,
            sub(ActionType::ACTION_ADD_COLUMN, false),
            sub(ActionType::ACTION_MODIFY_COLUMN, true)
        ],
    ))
    .may_need_reorg());
    assert!(!multi(multi_schema_info(
        false,
        vec![
            None,
            sub(ActionType::ACTION_ADD_COLUMN, false),
            sub(ActionType::ACTION_MODIFY_COLUMN, false)
        ],
    ))
    .may_need_reorg());
}
