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
// See the License for the specific language governing permissions and
// limitations under the License.

//! The `tidb-parser` unit test suite: one test per grammar/statement area,
//! asserting `r(sql)` (parse-then-restore) round-trips to the exact
//! canonical SQL real TiDB's own AST would produce (see each test's own
//! doc for what it covers and, where relevant, which `godump restore`
//! probe confirmed the assertion). Split by concern, mirroring the source
//! modules (`admin`/`binding`/`ddl`/`dml`/`expr`/`privilege`/`select`/`set`/
//! `show`/`user`), plus [`hints`] (optimizer-hint grammar, a cohesive family
//! of its own) and [`stmt`] (the remaining statement-level odds and ends).
//! Shared helpers (`r`) and imports live here; every submodule starts with
//! `use super::*;`.

use super::*;
use tidb_ast::{
    AlterTableAction, ColumnDef, ColumnOption, ColumnPosition, ColumnType, ColumnTypeArg,
    CompactReplicaKind, DdlStmt, Expr, IndexPart, InlineKeyOption, PrimaryKeyType, SelectField,
    TableConstraint, TableOption,
};

/// Parses and restores, asserting the canonical SQL output.
#[track_caller]
fn r(sql: &str) -> String {
    parse(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}")).restore()
}

/// Unwraps a parsed statement to a specific DDL payload, shared by the
/// `ddl`, `ddl_create_table`, and `ddl_alter_table` submodules.
macro_rules! ddl_payload {
    ($stmt:expr, $variant:ident) => {{
        let Stmt::Ddl(ddl) = $stmt else {
            panic!("expected DDL envelope")
        };
        let tidb_ast::DdlStmt::$variant(payload) = ddl.into_inner() else {
            panic!("expected {} payload", stringify!($variant))
        };
        payload
    }};
}

fn plain_key_parts(names: &[&str]) -> Vec<IndexPart> {
    names
        .iter()
        .map(|name| IndexPart::Column {
            qualifier: Default::default(),
            name: (*name).to_string(),
            prefix_len: None,
            desc: false,
            parsers: Vec::new(),
        })
        .collect()
}

/// Exercises the package-wide mutable visitor contract on parsed source.
/// Individual owner tests supply the original Go vectors; the shared helper
/// only checks the invariant common to all of them.
fn assert_full_visitor_traversal(sql: &str) {
    let mut statement = parse(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    assert_full_visitor_traversal_statement(&mut statement, sql);
}

/// Runs the same balanced visitor over every statement returned by Go's
/// multi-statement parser. This keeps parse-boundary coverage separate from
/// the single-statement helper above while preserving the visitor invariant.
fn assert_full_visitor_traversal_multi(sql: &str) {
    let mut statements = parse_multi(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    assert!(!statements.is_empty(), "{sql}");
    for statement in &mut statements {
        assert_full_visitor_traversal_statement(statement, sql);
    }
}

fn assert_full_visitor_traversal_statement(statement: &mut Stmt, sql: &str) {
    #[derive(Default)]
    struct BalancedVisitor {
        entered: usize,
        left: usize,
    }

    impl tidb_ast::Visitor for BalancedVisitor {
        fn enter(&mut self, _node: &mut dyn std::any::Any) -> bool {
            self.entered += 1;
            false
        }

        fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
            self.left += 1;
            true
        }
    }

    use tidb_ast::Visitable;

    let mut visitor = BalancedVisitor::default();
    assert!(statement.accept(&mut visitor), "{sql}");
    assert!(visitor.entered > 0, "{sql}");
    assert_eq!(visitor.entered, visitor.left, "{sql}");
}

mod admin;
mod affinity_table_group;
mod performance_regressions;
mod admin_alter_ddl_jobs_source;
mod admin_cleanup_table_lock_source;
mod admin_ddl_job_control_source;
mod admin_flush_plan_cache_source;
mod alter_add_columns_source;
mod alter_analyze_partition_source;
mod alter_auto_id_options_source;
mod alter_auto_increment_source;
mod alter_check_source;
mod alter_column_default_source;
mod alter_drop_check_source;
mod alter_drop_foreign_key_source;
mod alter_drop_primary_key_source;
mod alter_engine_attribute_source;
mod alter_index_visibility_source;
mod alter_lock_source;
mod alter_order_qualified_modify_source;
mod alter_rename_column_source;
mod alter_rename_index_source;
mod alter_shard_row_id_bits_source;
mod alter_table_cache_source;
mod alter_table_comment_source;
mod alter_table_engine_row_format_source;
mod alter_table_generic_options_source;
mod alter_table_multi_spec_source;
mod alter_table_placement_policy_source;
mod alter_table_ttl_source;
mod alter_table_validation_source;
mod analyze;
mod analyze_incremental_source;
mod binding;
mod client_charset_source;
mod collation_source;
mod create_binding_with_dml_source;
mod create_table_planner_issue_source;
mod create_table_qualified_column_source;
mod create_table_split_source;
mod create_user_tls_source;
mod create_view_definer_source;
mod ctas_source;
mod cte_scalar_union_source;
mod ddl;
mod ddl_alter_check_current_user_source;
mod ddl_alter_table;
mod ddl_ast_source;
mod ddl_attributes_source;
mod ddl_check_time_source;
mod ddl_column_check_source;
mod ddl_column_options_source;
mod ddl_create_table;
mod ddl_default_source;
mod ddl_remaining_source;
mod ddl_table_parser_source;
mod differential_source;
mod dml;
mod dml_join_restore_source;
mod dml_restore_source;
mod drop_database_source;
mod exists_setopr_source;
mod explain_binary_source;
mod explain_plan_tree_source;
mod explain_values_source;
mod expr;
mod expr_typed_args;
mod expressions;
mod field_type_source;
mod flag;
mod flush;
mod format;
mod functions;
mod generated_source;
mod go_text_source;
mod grant_revoke_role_source;
mod grant_tls_source;
mod hints;
mod index;
mod index_parser_source;
mod index_source;
mod inline_key_source;
mod insert_binary_escape_source;
mod insert_with_table_for_update_source;
mod label;
mod lateral_recursive_cte_source;
mod load_data;
mod masking;
mod mview;
mod misc;
mod multi_statement_source;
mod named_table_constraints;
mod parenthesized_setopr_source;
mod partition_alter_add_empty_source;
mod partition_alter_attributes_source;
mod partition_alter_discard_source;
mod partition_alter_interval_source;
mod partition_alter_merge_first_source;
mod partition_alter_placement_policy_source;
mod partition_alter_repartition_source;
mod partition_alter_split_maxvalue_source;
mod partition_check_import_source;
mod partition_create_source;
mod partition_interval_source;
mod partition_key_algorithm_source;
mod placement;
mod privilege;
mod procedure;
mod resource_group;
mod restore_context;
mod revoke_all_grant_option_source;
mod revoke_dynamic_privilege_source;
mod select;
mod sequence;
mod set;
mod set_restore_mismatch_source;
mod set_transaction_snapshot_source;
mod show;
mod stmt;
mod table_option_charset_source;
mod table_option_source;
mod table_partition_source;
mod table_sample_source;
mod traffic;
mod update_default_source;
mod use_reserved_name_source;
mod user;
mod util;
mod view_source;
mod with_parenthesized_source;

pub(crate) fn assert_parser_case(sql: &str, expected: Option<&str>) {
    match expected {
        Some(expected) => assert_eq!(r(sql), expected, "source SQL: {sql}"),
        None => assert!(parse(sql).is_err(), "source SQL unexpectedly parsed: {sql}"),
    }
}

/// One row of a Go parser table: the SQL, whether it parses, the restored text.
pub(crate) type Case = (&'static str, bool, &'static str);

pub(crate) fn assert_cases(cases: &[Case]) {
    for (sql, accepted, expected) in cases {
        match (parse(sql), accepted) {
            (Ok(statement), true) => {
                assert_eq!(statement.restore(), *expected, "source SQL: {sql}")
            }
            (Err(_), false) => {}
            (Ok(statement), false) => {
                panic!(
                    "Go rejects but Rust accepted {sql}: {}",
                    statement.restore()
                )
            }
            (Err(error), true) => panic!("Go accepts but Rust rejected {sql}: {error:?}"),
        }
    }
}
