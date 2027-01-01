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

//! Go `pkg/planner/util/coretestsdk`: the planner tests' table fixtures.
//!
//! Go's `PlannerSuite` over them (`CreatePlannerSuite`, `CreatePlannerSuiteElems`, `MockContext`,
//! `MockPartitionInfoSchema`) has no port: the tests here plan through a
//! session or the plan builder's own `TestCatalog`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_ast::{CiString, PartitionType, ViewSecurity};
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags, UNSPECIFIED_LENGTH};
use tidb_model::go_runtime::{GoShared, GoSharedPointerSlice};
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_model::serde_helpers::GoValueSlice;
use tidb_model::table::ViewInfo;
use tidb_model::{
    ColumnInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, SchemaState,
    TableInfo,
};
use tidb_parser::auth::UserIdentity;

fn long_type() -> FieldType {
    FieldType::parser(FieldTypeCode::Long)
}

fn string_type() -> FieldType {
    FieldType::new(FieldTypeCode::Varchar)
}

fn date_type() -> FieldType {
    FieldType::parser(FieldTypeCode::Date)
}

fn column(id: i64, offset: i64, name: &str, field_type: FieldType, flags: u32) -> ColumnInfo {
    let mut column = ColumnInfo {
        id,
        offset,
        name: CiString::new(name),
        field_type,
        state: SchemaState::PUBLIC,
        ..ColumnInfo::default()
    };
    column.set_flag(u64::from(flags));
    column
}

fn index_column(name: &str, offset: i64, length: i64) -> IndexColumn {
    IndexColumn {
        name: CiString::new(name),
        offset,
        length,
        ..IndexColumn::default()
    }
}

fn index(
    id: i64,
    name: &str,
    columns: impl IntoIterator<Item = IndexColumn>,
    state: SchemaState,
    unique: bool,
    global: bool,
) -> IndexInfo {
    IndexInfo {
        id,
        name: CiString::new(name),
        columns: GoSharedPointerSlice::from_handles(
            columns
                .into_iter()
                .map(|column| Some(GoShared::new(column)))
                .collect(),
        ),
        state,
        unique,
        global,
        ..IndexInfo::default()
    }
}

fn pointer_slice<T>(values: impl IntoIterator<Item = T>) -> GoSharedPointerSlice<T> {
    GoSharedPointerSlice::from_handles(
        values
            .into_iter()
            .map(|value| Some(GoShared::new(value)))
            .collect(),
    )
}

/// Go `MockSignedTable`.
pub fn mock_signed_table() -> TableInfo {
    let columns = vec![
        column(
            1,
            0,
            "a",
            long_type(),
            FieldTypeFlags::PRI_KEY | FieldTypeFlags::NOT_NULL,
        ),
        column(2, 1, "b", long_type(), FieldTypeFlags::NOT_NULL),
        column(3, 2, "c", long_type(), FieldTypeFlags::NOT_NULL),
        column(4, 3, "d", long_type(), FieldTypeFlags::NOT_NULL),
        column(5, 4, "e", long_type(), 0),
        column(6, 5, "c_str", string_type(), 0),
        column(7, 6, "d_str", string_type(), 0),
        column(8, 7, "e_str", string_type(), 0),
        column(9, 8, "f", long_type(), FieldTypeFlags::NOT_NULL),
        column(10, 9, "g", long_type(), FieldTypeFlags::NOT_NULL),
        column(11, 10, "h", long_type(), FieldTypeFlags::NO_DEFAULT_VALUE),
        column(12, 11, "i_date", date_type(), 0),
    ];
    let indexes = vec![
        index(
            1,
            "c_d_e",
            [
                index_column("c", 2, UNSPECIFIED_LENGTH),
                index_column("d", 3, UNSPECIFIED_LENGTH),
                index_column("e", 4, UNSPECIFIED_LENGTH),
            ],
            SchemaState::PUBLIC,
            true,
            false,
        ),
        index(
            2,
            "x",
            [index_column("e", 4, UNSPECIFIED_LENGTH)],
            SchemaState::WRITE_ONLY,
            true,
            false,
        ),
        index(
            3,
            "f",
            [index_column("f", 8, UNSPECIFIED_LENGTH)],
            SchemaState::PUBLIC,
            true,
            false,
        ),
        index(
            4,
            "g",
            [index_column("g", 9, UNSPECIFIED_LENGTH)],
            SchemaState::PUBLIC,
            false,
            false,
        ),
        index(
            5,
            "f_g",
            [
                index_column("f", 8, UNSPECIFIED_LENGTH),
                index_column("g", 9, UNSPECIFIED_LENGTH),
            ],
            SchemaState::PUBLIC,
            true,
            false,
        ),
        index(
            6,
            "c_d_e_str",
            [
                index_column("c_str", 5, UNSPECIFIED_LENGTH),
                index_column("d_str", 6, UNSPECIFIED_LENGTH),
                index_column("e_str", 7, UNSPECIFIED_LENGTH),
            ],
            SchemaState::PUBLIC,
            false,
            false,
        ),
        index(
            7,
            "e_d_c_str_prefix",
            [
                index_column("e_str", 7, UNSPECIFIED_LENGTH),
                index_column("d_str", 6, UNSPECIFIED_LENGTH),
                index_column("c_str", 5, 10),
            ],
            SchemaState::PUBLIC,
            false,
            false,
        ),
    ];
    TableInfo {
        id: 1,
        name: CiString::new("t"),
        columns: pointer_slice(columns),
        indices: pointer_slice(indexes),
        state: SchemaState::PUBLIC,
        pk_is_handle: true,
        ..TableInfo::default()
    }
}

/// Go `MockUnsignedTable`.
pub fn mock_unsigned_table() -> TableInfo {
    TableInfo {
        id: 2,
        name: CiString::new("t2"),
        columns: pointer_slice([
            column(
                1,
                0,
                "a",
                long_type(),
                FieldTypeFlags::PRI_KEY | FieldTypeFlags::NOT_NULL | FieldTypeFlags::UNSIGNED,
            ),
            column(2, 1, "b", long_type(), FieldTypeFlags::NOT_NULL),
            column(3, 2, "c", long_type(), FieldTypeFlags::UNSIGNED),
        ]),
        indices: pointer_slice([
            index(
                0,
                "b",
                [index_column("b", 1, UNSPECIFIED_LENGTH)],
                SchemaState::PUBLIC,
                true,
                false,
            ),
            index(
                0,
                "b_c",
                [
                    index_column("b", 1, UNSPECIFIED_LENGTH),
                    index_column("c", 2, UNSPECIFIED_LENGTH),
                ],
                SchemaState::PUBLIC,
                false,
                false,
            ),
        ]),
        state: SchemaState::PUBLIC,
        pk_is_handle: true,
        ..TableInfo::default()
    }
}

/// Go `MockNoPKTable`.
pub fn mock_no_pk_table() -> TableInfo {
    TableInfo {
        id: 3,
        name: CiString::new("t3"),
        columns: pointer_slice([
            column(2, 1, "a", long_type(), FieldTypeFlags::NOT_NULL),
            column(3, 2, "b", long_type(), FieldTypeFlags::UNSIGNED),
        ]),
        state: SchemaState::PUBLIC,
        pk_is_handle: true,
        ..TableInfo::default()
    }
}

/// Go `MockView`.
pub fn mock_view() -> TableInfo {
    let columns = [
        ColumnInfo {
            id: 1,
            offset: 0,
            name: CiString::new("b"),
            state: SchemaState::PUBLIC,
            ..ColumnInfo::default()
        },
        ColumnInfo {
            id: 2,
            offset: 1,
            name: CiString::new("c"),
            state: SchemaState::PUBLIC,
            ..ColumnInfo::default()
        },
        ColumnInfo {
            id: 3,
            offset: 2,
            name: CiString::new("d"),
            state: SchemaState::PUBLIC,
            ..ColumnInfo::default()
        },
    ];
    TableInfo {
        id: 4,
        name: CiString::new("v"),
        columns: pointer_slice(columns),
        view: Some(GoShared::new(ViewInfo {
            select_stmt: "select b,c,d from t".to_owned(),
            security: ViewSecurity::DEFINER,
            definer: Some(Box::new(UserIdentity {
                username: "root".to_owned(),
                hostname: String::new(),
                ..UserIdentity::default()
            })),
            cols: GoValueSlice::from(vec![
                CiString::new("b"),
                CiString::new("c"),
                CiString::new("d"),
            ]),
            ..ViewInfo::default()
        })),
        state: SchemaState::PUBLIC,
        ..TableInfo::default()
    }
}

fn partition_column(table: &TableInfo) -> ColumnInfo {
    let last = table
        .columns
        .iter_deref()
        .last()
        .expect("the signed fixture has columns");
    let last = last.read();
    column(last.id + 1, last.offset + 1, "ptn", long_type(), 0)
}

fn partitioned_table(
    id: i64,
    name: &str,
    partition_type: PartitionType,
    definitions: Vec<PartitionDefinition>,
) -> TableInfo {
    let mut table = mock_signed_table();
    table.id = id;
    table.name = CiString::new(name);
    table.columns.push_go(partition_column(&table));
    table.partition = Some(GoShared::new(PartitionInfo {
        partition_type,
        expr: "ptn".to_owned(),
        enable: true,
        num: if partition_type == PartitionType::HASH {
            2
        } else {
            0
        },
        definitions: GoSharedSlice::from_vec(definitions),
        ..PartitionInfo::default()
    }));
    table
}

fn definition(id: i64, name: &str) -> PartitionDefinition {
    PartitionDefinition {
        id,
        name: CiString::new(name),
        ..PartitionDefinition::default()
    }
}

/// Go `MockRangePartitionTable`.
pub fn mock_range_partition_table() -> TableInfo {
    let mut p1 = definition(41, "p1");
    p1.less_than = GoSharedSlice::from_vec(vec!["16".to_owned()]);
    let mut p2 = definition(42, "p2");
    p2.less_than = GoSharedSlice::from_vec(vec!["32".to_owned()]);
    partitioned_table(5, "pt1", PartitionType::RANGE, vec![p1, p2])
}

/// Go `MockHashPartitionTable`.
pub fn mock_hash_partition_table() -> TableInfo {
    partitioned_table(
        6,
        "pt2",
        PartitionType::HASH,
        vec![definition(51, "p1"), definition(52, "p2")],
    )
}

/// Go `MockListPartitionTable`.
pub fn mock_list_partition_table() -> TableInfo {
    let mut p1 = definition(61, "p1");
    p1.in_values = GoSharedSlice::from_vec(vec![GoSharedSlice::from_vec(vec!["1".to_owned()])]);
    let mut p2 = definition(62, "p2");
    p2.in_values = GoSharedSlice::from_vec(vec![GoSharedSlice::from_vec(vec!["2".to_owned()])]);
    let table = partitioned_table(7, "pt3", PartitionType::LIST, vec![p1, p2]);
    table.partition.as_ref().unwrap().write().num = 2;
    table
}

/// Go `MockGlobalIndexHashPartitionTable`.
pub fn mock_global_index_hash_partition_table() -> TableInfo {
    let mut table = partitioned_table(
        1,
        "pt2_global_index",
        PartitionType::HASH,
        vec![definition(51, "p1"), definition(52, "p2")],
    );
    for index in [
        index(
            0,
            "b",
            [index_column("b", 1, UNSPECIFIED_LENGTH)],
            SchemaState::PUBLIC,
            false,
            false,
        ),
        index(
            0,
            "b_global",
            [index_column("b", 1, UNSPECIFIED_LENGTH)],
            SchemaState::PUBLIC,
            true,
            true,
        ),
        index(
            0,
            "b_c",
            [
                index_column("b", 1, UNSPECIFIED_LENGTH),
                index_column("c", 2, UNSPECIFIED_LENGTH),
            ],
            SchemaState::PUBLIC,
            false,
            false,
        ),
        index(
            0,
            "b_c_global",
            [
                index_column("b", 1, UNSPECIFIED_LENGTH),
                index_column("c", 2, UNSPECIFIED_LENGTH),
            ],
            SchemaState::PUBLIC,
            true,
            true,
        ),
    ] {
        table.indices.push_go(index);
    }
    table
}

/// Go `MockStateNoneColumnTable`.
pub fn mock_state_none_column_table() -> TableInfo {
    let mut hidden_state = column(3, 2, "c", long_type(), FieldTypeFlags::UNSIGNED);
    hidden_state.state = SchemaState::NONE;
    TableInfo {
        id: 8,
        name: CiString::new("T_StateNoneColumn"),
        columns: pointer_slice([
            column(
                1,
                0,
                "a",
                long_type(),
                FieldTypeFlags::PRI_KEY | FieldTypeFlags::NOT_NULL | FieldTypeFlags::UNSIGNED,
            ),
            column(2, 1, "b", long_type(), FieldTypeFlags::NOT_NULL),
            hidden_state,
        ]),
        indices: pointer_slice([index(
            0,
            "b",
            [index_column("b", 1, UNSPECIFIED_LENGTH)],
            SchemaState::PUBLIC,
            true,
            false,
        )]),
        state: SchemaState::PUBLIC,
        pk_is_handle: true,
        ..TableInfo::default()
    }
}

/// Go `GetFieldValue`, including its deliberate `idx > 0` and `end > 0`
/// boundaries.
pub fn get_field_value(prefix: &str, row: &str) -> String {
    if let Some(index) = row.find(prefix).filter(|index| *index > 0) {
        let start = index + prefix.len();
        if let Some(end) = row[start..].find(' ').filter(|end| *end > 0) {
            return row[start..start + end].trim_matches(',').to_owned();
        }
    }
    String::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_field_value_preserves_source_boundaries() {
        assert_eq!(get_field_value("x:", "prefix x:value, tail"), "value");
        assert_eq!(get_field_value("x:", "x:value tail"), "");
        assert_eq!(get_field_value("x:", "prefix x: tail"), "");
        assert_eq!(get_field_value("x:", "prefix x:value"), "");
    }

    #[test]
    fn signed_fixture_matches_every_source_shape() {
        let table = mock_signed_table();
        assert_eq!(
            (table.id, table.name.original(), table.pk_is_handle),
            (1, "t", true)
        );
        let columns: Vec<_> = table
            .columns
            .iter_deref()
            .map(|column| {
                let column = column.read();
                (
                    column.id,
                    column.offset,
                    column.name.original().to_owned(),
                    column.field_type.code(),
                    column.get_flag(),
                    column.state,
                )
            })
            .collect();
        assert_eq!(
            columns,
            [
                (
                    1,
                    0,
                    "a".to_owned(),
                    FieldTypeCode::Long,
                    3,
                    SchemaState::PUBLIC
                ),
                (
                    2,
                    1,
                    "b".to_owned(),
                    FieldTypeCode::Long,
                    1,
                    SchemaState::PUBLIC
                ),
                (
                    3,
                    2,
                    "c".to_owned(),
                    FieldTypeCode::Long,
                    1,
                    SchemaState::PUBLIC
                ),
                (
                    4,
                    3,
                    "d".to_owned(),
                    FieldTypeCode::Long,
                    1,
                    SchemaState::PUBLIC
                ),
                (
                    5,
                    4,
                    "e".to_owned(),
                    FieldTypeCode::Long,
                    0,
                    SchemaState::PUBLIC
                ),
                (
                    6,
                    5,
                    "c_str".to_owned(),
                    FieldTypeCode::Varchar,
                    0,
                    SchemaState::PUBLIC
                ),
                (
                    7,
                    6,
                    "d_str".to_owned(),
                    FieldTypeCode::Varchar,
                    0,
                    SchemaState::PUBLIC
                ),
                (
                    8,
                    7,
                    "e_str".to_owned(),
                    FieldTypeCode::Varchar,
                    0,
                    SchemaState::PUBLIC
                ),
                (
                    9,
                    8,
                    "f".to_owned(),
                    FieldTypeCode::Long,
                    1,
                    SchemaState::PUBLIC
                ),
                (
                    10,
                    9,
                    "g".to_owned(),
                    FieldTypeCode::Long,
                    1,
                    SchemaState::PUBLIC
                ),
                (
                    11,
                    10,
                    "h".to_owned(),
                    FieldTypeCode::Long,
                    4096,
                    SchemaState::PUBLIC
                ),
                (
                    12,
                    11,
                    "i_date".to_owned(),
                    FieldTypeCode::Date,
                    0,
                    SchemaState::PUBLIC
                ),
            ]
        );
        let indexes: Vec<_> = table.indices.iter_deref().collect();
        let indexes: Vec<_> = indexes
            .iter()
            .map(|index| {
                let index = index.read();
                (
                    index.id,
                    index.name.original().to_owned(),
                    index
                        .columns
                        .iter_deref()
                        .map(|column| {
                            let column = column.read();
                            (
                                column.name.original().to_owned(),
                                column.offset,
                                column.length,
                            )
                        })
                        .collect::<Vec<_>>(),
                    index.state,
                    index.unique,
                )
            })
            .collect();
        assert_eq!(
            indexes,
            [
                (
                    1,
                    "c_d_e".to_owned(),
                    vec![
                        ("c".to_owned(), 2, -1),
                        ("d".to_owned(), 3, -1),
                        ("e".to_owned(), 4, -1)
                    ],
                    SchemaState::PUBLIC,
                    true
                ),
                (
                    2,
                    "x".to_owned(),
                    vec![("e".to_owned(), 4, -1)],
                    SchemaState::WRITE_ONLY,
                    true
                ),
                (
                    3,
                    "f".to_owned(),
                    vec![("f".to_owned(), 8, -1)],
                    SchemaState::PUBLIC,
                    true
                ),
                (
                    4,
                    "g".to_owned(),
                    vec![("g".to_owned(), 9, -1)],
                    SchemaState::PUBLIC,
                    false
                ),
                (
                    5,
                    "f_g".to_owned(),
                    vec![("f".to_owned(), 8, -1), ("g".to_owned(), 9, -1)],
                    SchemaState::PUBLIC,
                    true
                ),
                (
                    6,
                    "c_d_e_str".to_owned(),
                    vec![
                        ("c_str".to_owned(), 5, -1),
                        ("d_str".to_owned(), 6, -1),
                        ("e_str".to_owned(), 7, -1)
                    ],
                    SchemaState::PUBLIC,
                    false
                ),
                (
                    7,
                    "e_d_c_str_prefix".to_owned(),
                    vec![
                        ("e_str".to_owned(), 7, -1),
                        ("d_str".to_owned(), 6, -1),
                        ("c_str".to_owned(), 5, 10)
                    ],
                    SchemaState::PUBLIC,
                    false
                ),
            ]
        );
    }

    #[test]
    fn all_specialized_fixtures_match_the_pinned_metadata() {
        let unsigned = mock_unsigned_table();
        assert_eq!(unsigned.columns.len(), 3);
        assert_ne!(
            unsigned
                .columns
                .iter_deref()
                .next()
                .unwrap()
                .read()
                .get_flag()
                & u64::from(FieldTypeFlags::UNSIGNED),
            0
        );
        let no_pk = mock_no_pk_table();
        assert!(no_pk.indices.is_empty());
        assert_eq!(no_pk.columns.iter_deref().next().unwrap().read().offset, 1);
        let view = mock_view();
        let view_info = view.view.unwrap();
        assert_eq!(view_info.read().select_stmt, "select b,c,d from t");
        assert_eq!(view_info.read().security, ViewSecurity::DEFINER);
        assert_eq!(view_info.read().definer.as_ref().unwrap().username, "root");
        assert_eq!(view_info.read().definer.as_ref().unwrap().hostname, "");
        assert_eq!(
            view_info
                .read()
                .cols
                .iter()
                .map(CiString::original)
                .collect::<Vec<_>>(),
            ["b", "c", "d"]
        );
        let range = mock_range_partition_table();
        assert_eq!(
            range.partition.unwrap().read().definitions.snapshot()[1]
                .less_than
                .snapshot(),
            ["32"]
        );
        let hash = mock_hash_partition_table();
        assert_eq!(hash.partition.unwrap().read().num, 2);
        let list = mock_list_partition_table();
        assert_eq!(
            list.partition.unwrap().read().definitions.snapshot()[0]
                .in_values
                .snapshot()[0]
                .snapshot(),
            ["1"]
        );
        let global = mock_global_index_hash_partition_table();
        let global_indexes: Vec<_> = global
            .indices
            .iter_deref()
            .skip(7)
            .map(|index| {
                let index = index.read();
                (index.name.original().to_owned(), index.unique, index.global)
            })
            .collect();
        assert_eq!(
            global_indexes,
            [
                ("b".to_owned(), false, false),
                ("b_global".to_owned(), true, true),
                ("b_c".to_owned(), false, false),
                ("b_c_global".to_owned(), true, true),
            ]
        );
        let state_none = mock_state_none_column_table();
        assert_eq!(
            state_none.columns.iter_deref().nth(2).unwrap().read().state,
            SchemaState::NONE
        );
    }
}
