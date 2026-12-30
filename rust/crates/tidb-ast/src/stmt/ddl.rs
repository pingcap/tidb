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

//! Data-definition statements and their shared restore boundary.

use crate::util::{back_quote, restore_list};
use crate::CleanupTableLockStmt;
use crate::{
    AlterSequenceStmt, AlterTableStmt, CreateIndexStmt, CreateSequenceStmt,
    CreateTableStmt, CreateViewStmt, DropIndexStmt, DropSequenceStmt, DropTableStmt, Expr,
    RenameTableStmt, RestoreContext, TableLockType, UserSpec,
};

/// One `old_user TO new_user` pair in `RENAME USER`.
#[derive(Debug, Clone, PartialEq)]
pub struct RenameUserPair {
    /// Account identity before the rename.
    pub old_user: UserSpec,
    /// Account identity after the rename.
    pub new_user: UserSpec,
}

/// `FLASHBACK DATABASE name [TO new_name]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlashbackDatabaseStmt {
    /// Original database name.
    pub name: String,
    /// Optional restored database name.
    pub new_name: Option<String>,
}

/// `RECOVER TABLE table [job_num]` or `RECOVER TABLE BY JOB job_id`.
///
/// The optional table preserves Go's constructible partial AST: absence picks
/// the BY JOB branch, while a present table takes precedence over `job_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoverTableStmt {
    /// DDL job identifier used by the BY JOB form.
    pub job_id: i64,
    /// Table restored by name; `None` selects BY JOB.
    pub table: Option<crate::NamePath>,
    /// Optional historical job count following a table name.
    pub job_num: i64,
}

/// `FLASHBACK {TABLE ... | DATABASE ... | CLUSTER} TO {TIMESTAMP expr | TSO n}`.
///
/// Field precedence exactly follows Go restore: non-empty `tables`, then a
/// non-empty database name, otherwise CLUSTER. A nonzero TSO selects the TSO
/// branch; otherwise `flashback_ts` is required and restore panics if absent,
/// matching Go's nil-interface dereference for an invalid hand-built node.
#[derive(Debug, Clone, PartialEq)]
pub struct FlashbackToTimestampStmt {
    /// Timestamp expression used when `flashback_tso == 0`.
    pub flashback_ts: Option<Expr>,
    /// Numeric TSO; zero selects the timestamp-expression branch.
    pub flashback_tso: u64,
    /// Tables in source order; non-empty takes target precedence.
    pub tables: Vec<crate::NamePath>,
    /// Database target, or an empty string for CLUSTER.
    pub database_name: String,
}

/// `FLASHBACK TABLE table [TO new_name]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlashbackTableStmt {
    /// Table to restore. Invalid hand-built absence panics during restore,
    /// matching Go's required pointer dereference.
    pub table: Option<crate::NamePath>,
    /// New table name; empty means retain the original name.
    pub new_name: String,
}

/// `OPTIMIZE [NO_WRITE_TO_BINLOG] TABLE table [, ...]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptimizeTableStmt {
    /// Suppress binary-log recording (`LOCAL` is the input alias).
    pub no_write_to_binlog: bool,
    /// Tables in source order.
    pub tables: Vec<crate::NamePath>,
}

/// `ADMIN REPAIR TABLE table CREATE TABLE ...`.
#[derive(Debug, Clone, PartialEq)]
pub struct RepairTableStmt {
    /// Table being repaired.
    pub table: crate::NamePath,
    /// Replacement table definition.
    pub create: CreateTableStmt,
}

/// One `table_name lock_mode` entry in `LOCK TABLE[S]`.
///
/// A table lock is syntactically a DDL statement in Go, but the seed executor
/// cannot faithfully represent TiDB's session lock manager. It therefore
/// remains a typed parse/restore payload until a future executor owns the
/// lock lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLock {
    /// The target table name, including an optional schema component.
    pub table: crate::NamePath,
    /// The exact Go AST lock kind, including its visible `NONE` zero value.
    pub lock_type: TableLockType,
}

/// One option attached to `CREATE DATABASE`.
///
/// These are statement-owned rather than catalog-owned: Go's
/// `ast.CreateDatabaseStmt` keeps the source-order option list so its restore
/// path can make the option spelling canonical before the DDL executor sees
/// it. The seed executor does not model database namespaces, but retaining
/// the complete parser payload keeps that limitation explicit instead of
/// silently discarding SQL-visible metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseOption {
    /// `CHARACTER SET = name`.
    CharacterSet(String),
    /// `COLLATE = name`.
    Collate(String),
    /// `ENCRYPTION = 'Y' | 'N'`.
    Encryption(String),
    /// `PLACEMENT POLICY = name`.
    PlacementPolicy(String),
    /// Go `DatabaseOptionReadOnly`: `READ ONLY [=] {DEFAULT | 0 | 1}`, the
    /// value as Go keeps it (`"DEFAULT"`, `"0"` or `"1"`).
    ReadOnly(String),
    /// `SET TIFLASH REPLICA count [LOCATION LABELS 'label', ...]`.
    SetTiFlashReplica {
        /// Replica count.
        count: u64,
        /// Location-label strings in source order.
        labels: Vec<String>,
    },
}

impl DatabaseOption {
    fn restore_into(&self, out: &mut String) {
        match self {
            Self::CharacterSet(name) => {
                out.push_str("CHARACTER SET = ");
                out.push_str(name);
            }
            Self::Collate(name) => {
                out.push_str("COLLATE = ");
                out.push_str(name);
            }
            Self::Encryption(value) => {
                out.push_str("ENCRYPTION = '");
                out.push_str(&crate::util::double_quotes(value));
                out.push('\'');
            }
            Self::PlacementPolicy(name) => {
                out.push_str("PLACEMENT POLICY = ");
                out.push_str(&back_quote(name));
            }
            Self::ReadOnly(value) => {
                out.push_str("READ ONLY = ");
                out.push_str(value);
            }
            Self::SetTiFlashReplica { count, labels } => {
                out.push_str("SET TIFLASH REPLICA ");
                out.push_str(&count.to_string());
                if !labels.is_empty() {
                    out.push_str(" LOCATION LABELS ");
                    restore_list(out, labels.iter(), ", ", |out, label| {
                        out.push('\'');
                        out.push_str(&crate::util::double_quotes(label));
                        out.push('\'');
                    });
                }
            }
        }
    }
}

/// A statement that defines, alters, or removes schema objects.
#[derive(Debug, Clone, PartialEq)]
pub enum DdlStmt {
    /// A `CREATE TABLE` statement.
    CreateTable(Box<CreateTableStmt>),
    /// A `CREATE [OR REPLACE] VIEW` statement.
    CreateView(Box<CreateViewStmt>),
    /// An `ALTER VIEW` statement.
    AlterView(Box<crate::ddl::AlterViewStmt>),
    /// A standalone `CREATE [UNIQUE] INDEX` statement.
    CreateIndex(Box<CreateIndexStmt>),
    /// A standalone `DROP INDEX` statement.
    DropIndex(Box<DropIndexStmt>),
    /// A `CREATE DATABASE [IF NOT EXISTS] name [options]` statement.
    CreateDatabase {
        /// Whether duplicate-database errors are suppressed.
        if_not_exists: bool,
        /// The database name.
        name: String,
        /// Canonical database options, in their Go AST source order.
        options: Vec<DatabaseOption>,
    },
    /// An `ALTER DATABASE [name] option [, option ...]` statement.
    ///
    /// Go permits the name to be omitted, which means the current default
    /// database. The option list is nevertheless required and is kept in
    /// source order just like [`Self::CreateDatabase`].
    AlterDatabase {
        /// The named database, or `None` for the current default database.
        name: Option<String>,
        /// Canonical database options in Go AST source order.
        options: Vec<DatabaseOption>,
    },
    /// A `CREATE [OR REPLACE] PLACEMENT POLICY [IF NOT EXISTS]` statement.
    CreatePlacementPolicy(Box<crate::CreatePlacementPolicyStmt>),
    /// An `ALTER PLACEMENT POLICY [IF EXISTS] name` statement.
    AlterPlacementPolicy(Box<crate::AlterPlacementPolicyStmt>),
    /// An `ALTER TABLE` statement.
    AlterTable(Box<AlterTableStmt>),
    /// A `RENAME TABLE` statement.
    RenameTable(Box<RenameTableStmt>),
    /// A `LOCK TABLE[S] table_name [READ|WRITE [LOCAL]] [, ...]` statement.
    LockTables(Box<Vec<TableLock>>),
    /// An `UNLOCK TABLE[S]` statement.
    UnlockTables,
    /// A `DROP TABLE` statement.
    DropTable(Box<DropTableStmt>),
    /// A `DROP VIEW [IF EXISTS] name [, ...]` statement.
    DropView {
        /// Whether missing views are ignored.
        if_exists: bool,
        /// The view names in source order.
        names: Vec<crate::NamePath>,
    },
    /// A `DROP {DATABASE | SCHEMA} [IF EXISTS] name` statement.
    DropDatabase {
        /// Whether missing databases are ignored.
        if_exists: bool,
        /// The database name.
        name: String,
    },
    /// A `DROP PLACEMENT POLICY [IF EXISTS] name` statement.
    DropPlacementPolicy(Box<crate::DropPlacementPolicyStmt>),
    /// `CREATE AFFINITY TABLE GROUP`.
    CreateAffinityTableGroup(Box<crate::CreateAffinityTableGroupStmt>),
    /// `DROP AFFINITY TABLE GROUP`.
    DropAffinityTableGroup(Box<crate::DropAffinityTableGroupStmt>),
    /// A `DROP RESOURCE GROUP [IF EXISTS] name` statement.
    DropResourceGroup(Box<crate::DropResourceGroupStmt>),
    /// A `CREATE RESOURCE GROUP [IF NOT EXISTS] name option [, option ...]` statement.
    CreateResourceGroup(Box<crate::CreateResourceGroupStmt>),
    /// An `ALTER RESOURCE GROUP [IF EXISTS] name option [, option ...]` statement.
    AlterResourceGroup(Box<crate::AlterResourceGroupStmt>),
    /// A `CREATE [OR REPLACE] MASKING POLICY` statement.
    CreateMaskingPolicy(Box<crate::CreateMaskingPolicyStmt>),
    /// A Go master `CREATE MATERIALIZED VIEW` statement.
    CreateMaterializedView(Box<crate::CreateMaterializedViewStmt>),
    /// A Go master `CREATE MATERIALIZED VIEW LOG` statement.
    CreateMaterializedViewLog(Box<crate::CreateMaterializedViewLogStmt>),
    /// A Go master `ALTER MATERIALIZED VIEW` statement.
    AlterMaterializedView(Box<crate::AlterMaterializedViewStmt>),
    /// A Go master `ALTER MATERIALIZED VIEW LOG` statement.
    AlterMaterializedViewLog(Box<crate::AlterMaterializedViewLogStmt>),
    /// A Go master `DROP MATERIALIZED VIEW` statement.
    DropMaterializedView(Box<crate::DropMaterializedViewStmt>),
    /// A Go master `DROP MATERIALIZED VIEW LOG` statement.
    DropMaterializedViewLog(Box<crate::DropMaterializedViewLogStmt>),
    /// A `TRUNCATE [TABLE] name` statement.
    TruncateTable(Box<crate::NamePath>),
    /// A `CREATE SEQUENCE` statement.
    CreateSequence(Box<CreateSequenceStmt>),
    /// An `ALTER SEQUENCE` statement.
    AlterSequence(Box<AlterSequenceStmt>),
    /// A `DROP SEQUENCE` statement.
    DropSequence(Box<DropSequenceStmt>),
    /// Restore a dropped database under its original or a new name.
    FlashbackDatabase(Box<FlashbackDatabaseStmt>),
    /// Recover a dropped table by table name or DDL job identifier.
    RecoverTable(Box<RecoverTableStmt>),
    /// Restore tables, a database, or the cluster to a timestamp or TSO.
    FlashbackToTimestamp(Box<FlashbackToTimestampStmt>),
    /// Restore a dropped or truncated table, optionally under a new name.
    FlashbackTable(Box<FlashbackTableStmt>),
    /// Optimize one or more tables.
    OptimizeTable(Box<OptimizeTableStmt>),
    /// Repair a table using an explicit replacement definition.
    RepairTable(Box<RepairTableStmt>),
    /// `ADMIN CLEANUP TABLE LOCK table [, table ...]`.
    ///
    /// TiDB's cleanup operation releases stale metadata locks owned by the
    /// named tables. The parser/restore contract is kept separate from
    /// `ADMIN CLEANUP INDEX`: Go uses a distinct `CleanupTableLockStmt` AST
    /// payload and executor path.
    CleanupTableLock(Box<CleanupTableLockStmt>),
}

impl FlashbackDatabaseStmt {
    /// Go `FlashbackDatabaseStmt.Restore`.
    fn restore_into(&self, out: &mut String) {
        out.push_str("FLASHBACK DATABASE ");
        out.push_str(&back_quote(&self.name));
        if let Some(new_name) = &self.new_name {
            out.push_str(" TO ");
            out.push_str(&back_quote(new_name));
        }
    }
}

impl RecoverTableStmt {
    /// Go `RecoverTableStmt.Restore`.
    fn restore_into(&self, out: &mut String, context: &RestoreContext) {
        out.push_str("RECOVER TABLE ");
        if let Some(table) = &self.table {
            crate::select::restore_table_name(table, out, context);
            if self.job_num > 0 {
                out.push(' ');
                out.push_str(&self.job_num.to_string());
            }
        } else {
            out.push_str("BY JOB ");
            out.push_str(&self.job_id.to_string());
        }
    }
}

impl FlashbackToTimestampStmt {
    /// Go `FlashbackToTimestampStmt.Restore`.
    fn restore_into(&self, out: &mut String, context: &RestoreContext) {
        out.push_str("FLASHBACK ");
        if !self.tables.is_empty() {
            out.push_str("TABLE ");
            crate::select::restore_table_names(&self.tables, out, context);
        } else if !self.database_name.is_empty() {
            out.push_str("DATABASE ");
            out.push_str(&back_quote(&self.database_name));
        } else {
            out.push_str("CLUSTER");
        }
        if self.flashback_tso == 0 {
            out.push_str(" TO TIMESTAMP ");
            self
                .flashback_ts
                .as_ref()
                .expect("FLASHBACK TO TIMESTAMP requires an expression")
                .restore_into(out);
        } else {
            out.push_str(" TO TSO ");
            out.push_str(&self.flashback_tso.to_string());
        }
    }
}

impl FlashbackTableStmt {
    /// Go `FlashbackTableStmt.Restore`.
    fn restore_into(&self, out: &mut String, context: &RestoreContext) {
        out.push_str("FLASHBACK TABLE ");
        crate::select::restore_table_name(
            self
                .table
                .as_ref()
                .expect("FLASHBACK TABLE requires a table"),
            out,
            context,
        );
        if !self.new_name.is_empty() {
            out.push_str(" TO ");
            out.push_str(&back_quote(&self.new_name));
        }
    }
}

impl OptimizeTableStmt {
    /// Go `OptimizeTableStmt.Restore`.
    fn restore_into(&self, out: &mut String, context: &RestoreContext) {
        out.push_str("OPTIMIZE ");
        if self.no_write_to_binlog {
            out.push_str("NO_WRITE_TO_BINLOG ");
        }
        out.push_str("TABLE ");
        crate::select::restore_table_names(&self.tables, out, context);
    }
}

impl RepairTableStmt {
    /// Go `RepairTableStmt.Restore`.
    fn restore_into(&self, out: &mut String, context: &RestoreContext) {
        out.push_str("ADMIN REPAIR TABLE ");
        crate::select::restore_table_name(&self.table, out, context);
        out.push(' ');
        self.create.restore_into_with_context(out, context);
    }
}

/// Go `AlterDatabaseStmt.Restore`.
fn restore_alter_database(
    name: Option<&str>,
    options: &[DatabaseOption],
    out: &mut String,
    context: &RestoreContext,
) {
    let skip_placement = context.flags().has_skip_placement_rule_for_restore();
    let only_placement = !options.is_empty()
        && options
            .iter()
            .all(|option| matches!(option, DatabaseOption::PlacementPolicy(_)));
    if skip_placement && only_placement {
        return;
    }

    let restore = |out: &mut String| {
        out.push_str("ALTER DATABASE");
        if let Some(name) = name {
            out.push(' ');
            out.push_str(&back_quote(name));
        }
        for option in options {
            out.push(' ');
            if skip_placement && matches!(option, DatabaseOption::PlacementPolicy(_)) {
                continue;
            }
            if !only_placement && matches!(option, DatabaseOption::PlacementPolicy(_)) {
                context.write_with_tidb_special_comment(out, "placement", |out| {
                    option.restore_into(out);
                });
            } else {
                option.restore_into(out);
            }
        }
    };
    if only_placement && context.flags().has_tidb_special_comment() {
        context.write_with_tidb_special_comment(out, "placement", restore);
    } else {
        restore(out);
    }
}

impl DdlStmt {
    pub(crate) fn restore_into_bytes(&self, out: &mut Vec<u8>, context: &RestoreContext) {
        match self {
            Self::CreateTable(table) => table.restore_into_bytes(out, context),
            _ => {
                let mut text = String::new();
                self.restore_into_with_context(&mut text, context);
                out.extend_from_slice(text.as_bytes());
            }
        }
    }

    /// Appends this DDL statement using the shared AST restore context.
    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        match self {
            Self::CreateTable(table) => table.restore_into_with_context(out, context),
            Self::CreateView(view) => view.restore_into(out, context),
            Self::AlterView(view) => view.restore_into(out, context),
            Self::CreateIndex(index) => index.restore_into_with_context(out, context),
            Self::DropIndex(index) => index.restore_into_with_context(out, context),
            Self::CreateDatabase {
                if_not_exists,
                name,
                options,
            } => {
                out.push_str("CREATE DATABASE ");
                if *if_not_exists {
                    out.push_str("IF NOT EXISTS ");
                }
                out.push_str(&back_quote(name));
                for option in options {
                    out.push(' ');
                    option.restore_into(out);
                }
            }
            Self::AlterDatabase { name, options } => restore_alter_database(name.as_deref(), options, out, context),
            Self::CreatePlacementPolicy(statement) => {
                // Go's Restore consults `RestoreTiDBSpecialComment` itself;
                // `SkipPlacementRuleForRestore` suppresses only the options,
                // so the statement header stays visible here.
                if context.flags().has_tidb_special_comment() {
                    statement
                        .restore_into_with_mode(out, crate::PlacementRestoreMode::SpecialComment);
                } else {
                    statement.restore_into(out);
                }
            }
            Self::AlterPlacementPolicy(statement) => {
                let mode = if context.flags().has_skip_placement_rule_for_restore() {
                    crate::PlacementRestoreMode::Skip
                } else if context.flags().has_tidb_special_comment() {
                    crate::PlacementRestoreMode::SpecialComment
                } else {
                    crate::PlacementRestoreMode::Default
                };
                statement.restore_into_with_mode(out, mode);
            }
            Self::AlterTable(table) => table.restore_into_with_context(out, context),
            Self::RenameTable(table) => table.restore_into(out, context),
            Self::LockTables(locks) => {
                out.push_str("LOCK TABLES ");
                restore_list(out, locks.iter(), ", ", |out, lock| {
                    crate::select::restore_table_name(&lock.table, out, context);
                    out.push(' ');
                    out.push_str(lock.lock_type.sql());
                });
            }
            Self::UnlockTables => out.push_str("UNLOCK TABLES"),
            Self::DropTable(table) => table.restore_into(out, context),
            Self::DropView { if_exists, names } => {
                out.push_str("DROP VIEW ");
                if *if_exists {
                    out.push_str("IF EXISTS ");
                }
                crate::select::restore_table_names(names, out, context);
            }
            Self::DropDatabase { if_exists, name } => {
                out.push_str("DROP DATABASE ");
                if *if_exists {
                    out.push_str("IF EXISTS ");
                }
                out.push_str(&back_quote(name));
            }
            Self::DropPlacementPolicy(statement) => {
                if context.flags().has_tidb_special_comment()
                    && !context.flags().has_skip_placement_rule_for_restore()
                {
                    statement
                        .restore_into_with_mode(out, crate::PlacementRestoreMode::SpecialComment);
                } else {
                    statement.restore_into(out);
                }
            }
            Self::CreateAffinityTableGroup(statement) => statement.restore_into(out, context),
            Self::DropAffinityTableGroup(statement) => statement.restore_into(out, context),
            Self::DropResourceGroup(statement) => statement.restore_into(out),
            Self::CreateResourceGroup(statement) => statement.restore_into(out),
            Self::AlterResourceGroup(statement) => statement.restore_into(out),
            Self::CreateMaskingPolicy(statement) => statement.restore_into(out, context),
            Self::CreateMaterializedView(statement) => statement.restore_into(out, context),
            Self::CreateMaterializedViewLog(statement) => statement.restore_into(out, context),
            Self::AlterMaterializedView(statement) => statement.restore_into(out, context),
            Self::AlterMaterializedViewLog(statement) => statement.restore_into(out, context),
            Self::DropMaterializedView(statement) => statement.restore_into(out, context),
            Self::DropMaterializedViewLog(statement) => statement.restore_into(out, context),
            Self::TruncateTable(name) => {
                out.push_str("TRUNCATE TABLE ");
                crate::select::restore_table_name(name, out, context);
            }
            Self::CreateSequence(sequence) => sequence.restore_into(out, context),
            Self::AlterSequence(sequence) => sequence.restore_into(out, context),
            Self::DropSequence(sequence) => sequence.restore_into(out, context),
            Self::FlashbackDatabase(statement) => statement.restore_into(out),
            Self::RecoverTable(statement) => statement.restore_into(out, context),
            Self::FlashbackToTimestamp(statement) => statement.restore_into(out, context),
            Self::FlashbackTable(statement) => statement.restore_into(out, context),
            Self::OptimizeTable(statement) => statement.restore_into(out, context),
            Self::RepairTable(statement) => statement.restore_into(out, context),
            Self::CleanupTableLock(cleanup) => cleanup.restore_into(out, context),
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

crate::visitable!(struct RenameUserPair { old_user, new_user });
crate::visitable!(struct FlashbackDatabaseStmt { name: _, new_name: _ });
crate::visitable!(struct RecoverTableStmt { job_id: _, table: _, job_num: _ });

// Go reads `FlashbackTS` only without a `FlashbackTSO`; the parser sets one of them.
crate::visitable!(struct FlashbackToTimestampStmt { flashback_ts, flashback_tso: _, tables: _, database_name: _ });
crate::visitable!(struct FlashbackTableStmt { table: _, new_name: _ });
crate::visitable!(struct OptimizeTableStmt { no_write_to_binlog: _, tables: _ });
crate::visitable!(struct RepairTableStmt { table: _, create });
crate::visitable!(struct TableLock { table: _, lock_type });

crate::visitable!(enum DatabaseOption {
    CharacterSet(_),
    Collate(_),
    Encryption(_),
    PlacementPolicy(_),
    ReadOnly(_),
    SetTiFlashReplica { count: _, labels: _ },
});

crate::visitable!(enum DdlStmt {
    CreateTable(child),
    AlterView(child),
    CreateView(child),
    CreateIndex(child),
    DropIndex(child),
    CreateDatabase { if_not_exists: _, name: _, options },
    AlterDatabase { name: _, options },
    CreatePlacementPolicy(child),
    AlterPlacementPolicy(child),
    AlterTable(child),
    RenameTable(child),
    LockTables(child),
    UnlockTables,
    DropTable(child),
    DropView { if_exists: _, names: _ },
    DropDatabase { if_exists: _, name: _ },
    DropPlacementPolicy(child),
    CreateAffinityTableGroup(child),
    DropAffinityTableGroup(child),
    DropResourceGroup(child),
    CreateResourceGroup(child),
    AlterResourceGroup(child),
    CreateMaskingPolicy(child),
    CreateMaterializedView(child),
    CreateMaterializedViewLog(child),
    AlterMaterializedView(child),
    AlterMaterializedViewLog(child),
    DropMaterializedView(child),
    DropMaterializedViewLog(child),
    TruncateTable(_),
    CreateSequence(child),
    AlterSequence(child),
    DropSequence(child),
    FlashbackDatabase(child),
    RecoverTable(child),
    FlashbackToTimestamp(child),
    FlashbackTable(child),
    OptimizeTable(child),
    RepairTable(child),
    CleanupTableLock(child),
});
// END GENERATED AST VISITOR IMPLEMENTATIONS

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DdlStmt, Stmt};

    fn ddl(statement: DdlStmt) -> String {
        Stmt::Ddl(crate::NodeBox::new(statement)).restore()
    }

    #[test]
    fn recover_and_flashback_statements_preserve_go_field_precedence() {
        assert_eq!(
            ddl(DdlStmt::RecoverTable(Box::new(RecoverTableStmt {
                job_id: 99,
                table: Some(crate::name_path(["db", "t"])),
                job_num: 3,
            }))),
            "RECOVER TABLE `db`.`t` 3"
        );
        assert_eq!(
            ddl(DdlStmt::RecoverTable(Box::new(RecoverTableStmt {
                job_id: 99,
                table: None,
                job_num: 3,
            }))),
            "RECOVER TABLE BY JOB 99"
        );
        assert_eq!(
            ddl(DdlStmt::FlashbackToTimestamp(Box::new(
                FlashbackToTimestampStmt {
                    flashback_ts: Some(Expr::String("2026-07-23".into())),
                    flashback_tso: 0,
                    tables: vec![crate::name_path(["db", "t"]), crate::name_path(["t2"])],
                    database_name: "ignored".into(),
                },
            ))),
            "FLASHBACK TABLE `db`.`t`, `t2` TO TIMESTAMP _UTF8MB4'2026-07-23'"
        );
        assert_eq!(
            ddl(DdlStmt::FlashbackToTimestamp(Box::new(
                FlashbackToTimestampStmt {
                    flashback_ts: None,
                    flashback_tso: 123,
                    tables: Vec::new(),
                    database_name: "db".into(),
                },
            ))),
            "FLASHBACK DATABASE `db` TO TSO 123"
        );
        assert_eq!(
            ddl(DdlStmt::FlashbackToTimestamp(Box::new(
                FlashbackToTimestampStmt {
                    flashback_ts: None,
                    flashback_tso: 123,
                    tables: Vec::new(),
                    database_name: String::new(),
                },
            ))),
            "FLASHBACK CLUSTER TO TSO 123"
        );
        assert_eq!(
            ddl(DdlStmt::FlashbackTable(Box::new(FlashbackTableStmt {
                table: Some(crate::name_path(["old"])),
                new_name: "new".into(),
            }))),
            "FLASHBACK TABLE `old` TO `new`"
        );
    }
}
