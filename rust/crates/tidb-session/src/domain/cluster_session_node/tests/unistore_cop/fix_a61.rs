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

//! Go `pkg/ddl/multi_schema_change_test.go` of `95f8ee9f55` (one ALTER TABLE
//! ordered by what its specifications need of each other), recorded from Go
//! into `testdata/fix_a61_go.txt`: `TestMultiSchemaChangeCheckConstraint`,
//! `TestMultiSchemaChangeDependencyErrors`,
//! `TestMultiSchemaChangeDependencyMView`,
//! `TestMultiSchemaChangeForeignKeyProjection` and
//! `TestMultiSchemaChangeIndexDependencies` among them. The cases that write during the job are in
//! `tests/ddl_multi_schema_change_test.rs`.

use super::sql_kit::*;

go_answers! {
    "fix_a61_go.txt":
    charset_option_order,
    convert_after_rename,
    column_dependencies,
    column_added_after_an_added_column,
    primary_key_dependency,
    index_dependencies,
    expression_indexes,
    check_constraint,
    dependency_errors,
    unsupported_specifications,
    invisible_implicit_primary_key,
    dependency_rollback,
    materialized_view_indexes,
    rollback_add_foreign_key,
    rollback_drop_foreign_key,
    foreign_key_projection,
    foreign_key_with_its_index,
    merge_before_rename,
    defaults_of_added_indexed_columns,
}
