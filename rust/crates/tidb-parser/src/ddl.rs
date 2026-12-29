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

//! `CREATE TABLE`, `ALTER TABLE`, and the standalone `RENAME TABLE` /
//! `DROP TABLE` statements. Called from `crate::Parser::parse_statement`.

use tidb_ast::{
    AdminStmt, AlterOrderItem, AlterPartitionAction, AlterTableAction,
    AlterTableStmt, AnalyzeTableStmt, ColumnOption, ColumnPosition, CompactReplicaKind,
    CreateTableTemporary, CreateViewStmt, DatabaseOption, DdlStmt, 
    DropIndexStmt, DropTableStmt, DropTemporary, Expr, FlashbackDatabaseStmt,
    FlashbackTableStmt, FlashbackToTimestampStmt, OptimizeTableStmt,
    RecoverTableStmt, RenameTableStmt, RepairTableStmt, SplitOption, SplitRegionStmt,
    Stmt, TableConstraint, TableLock, TableLockType, UserSpec, ViewAlgorithm, ViewCheckOption, ViewSecurity,
};
use tidb_lexer::kw;
use tidb_lexer::TokenKind;

use crate::{prec, PResult, Parser};

#[path = "ddl/alter.rs"]
pub(crate) mod alter;
#[path = "ddl/check.rs"]
mod check;
#[path = "ddl/column.rs"]
mod column;
#[path = "ddl/column/generated.rs"]
mod column_generated;
#[path = "ddl/column/options.rs"]
mod column_options;
#[path = "ddl/column/time.rs"]
mod column_time;
#[path = "ddl/create.rs"]
mod create;
#[path = "ddl/create_split.rs"]
mod create_split;
#[path = "ddl/field_type.rs"]
mod field_type;
pub(crate) use field_type::geometry_type_name;
#[path = "ddl/index.rs"]
mod index;
#[path = "ddl/column/inline_key.rs"]
mod inline_key;
#[path = "ddl_partition.rs"]
mod partition;
#[path = "ddl/table_option.rs"]
mod table_option;

fn is_affinity_policy(action: &AlterTableAction) -> bool {
    matches!(
        action,
        AlterTableAction::SetAffinityPolicy { .. }
            | AlterTableAction::Partition(AlterPartitionAction::SetAffinityPolicy { .. })
    )
}

impl<'sql> Parser<'sql> {
    /// Whether the word `MASKING` names the column of an ADD, MODIFY or DROP.
    /// It may start `MASKING POLICY` as well, so no `.` follows it; without a
    /// space, `masking.a` starts with a plain name instead.
    fn starts_masking_column(&self) -> PResult<bool> {
        let masking = self.is_kw(kw::MASKING);
        if masking && self.is_op_at(1, ".") {
            return Err(self.err_at(1, "expected a column type"));
        }
        Ok(masking)
    }

    pub(crate) fn parse_recover_table_stmt(&mut self) -> PResult<RecoverTableStmt> {
        self.expect_kw(kw::RECOVER)?;
        self.expect_kw(kw::TABLE)?;
        if self.is_kw(kw::BY) {
            self.advance();
            self.expect_kw(kw::JOB)?;
            return Ok(RecoverTableStmt {
                job_id: self.parse_int64_num()?,
                table: None,
                job_num: 0,
            });
        }
        let table = self.parse_table_name()?;
        let job_num = if self.peek().kind == TokenKind::IntLit {
            self.parse_int64_num()?
        } else {
            0
        };
        Ok(RecoverTableStmt {
            job_id: 0,
            table: Some(table),
            job_num,
        })
    }

    /// Go `FlashbackToTimestampStmt`, `FlashbackTableStmt` and
    /// `FlashbackDatabaseStmt`.
    pub(crate) fn parse_flashback_stmt(&mut self) -> PResult<DdlStmt> {
        self.expect_kw(kw::FLASHBACK)?;
        if self.is_kw(kw::CLUSTER) {
            self.advance();
            return self.parse_flashback_to_point(Vec::new(), String::new());
        }
        if self.is_kw(kw::TABLE) {
            self.advance();
            if self.starts_flashback_point() {
                return Err(self.err_at(1, "expected a table name"));
            }
            let mut tables = vec![self.parse_table_name()?];
            while self.is_op(",") {
                self.advance();
                tables.push(self.parse_table_name()?);
            }
            if tables.len() > 1 || self.starts_flashback_point() {
                return self.parse_flashback_to_point(tables, String::new());
            }
            return Ok(DdlStmt::FlashbackTable(Box::new(FlashbackTableStmt {
                table: tables.pop(),
                new_name: self.parse_flashback_new_name()?.unwrap_or_default(),
            })));
        }
        if self.is_kw(kw::DATABASE) || self.is_kw(kw::SCHEMA) {
            self.advance();
            if self.starts_flashback_point() {
                return Err(self.err_at(1, "expected a database name"));
            }
            let name = self.parse_identifier()?;
            if self.starts_flashback_point() {
                return self.parse_flashback_to_point(Vec::new(), name);
            }
            let new_name = self.parse_flashback_new_name()?;
            return Ok(DdlStmt::FlashbackDatabase(Box::new(FlashbackDatabaseStmt { name, new_name })));
        }
        Err(self.err_here("expected CLUSTER, TABLE, DATABASE, or SCHEMA"))
    }

    /// Go `FlashbackToNewName`.
    fn parse_flashback_new_name(&mut self) -> PResult<Option<String>> {
        if !self.is_kw(kw::TO) {
            return Ok(None);
        }
        self.advance();
        Ok(Some(self.parse_identifier()?).filter(|name| !name.is_empty()))
    }

    /// Whether Go's lexer joins the next words to `toTimestamp` or `toTSO`,
    /// which it does only before a string and an integer.
    pub(crate) fn starts_flashback_point(&self) -> bool {
        self.is_kw(kw::TO)
            && ((self.is_kw_at(1, kw::TIMESTAMP) && self.peek_n(2).kind == TokenKind::Str)
                || (self.is_kw_at(1, kw::TSO) && self.peek_n(2).kind == TokenKind::IntLit))
    }

    /// `TO TIMESTAMP 'time'` or `TO TSO number`.
    fn parse_flashback_to_point(&mut self, tables: Vec<tidb_ast::NamePath>, database_name: String) -> PResult<DdlStmt> {
        if !self.starts_flashback_point() {
            return Err(self.err_here("expected TO TIMESTAMP or TO TSO"));
        }
        self.advance();
        let timestamp = self.is_kw(kw::TIMESTAMP);
        self.advance();
        let (flashback_ts, flashback_tso) = if timestamp {
            (Some(Expr::RawString(self.bumped_string())), 0)
        } else {
            (None, self.parse_length_num()?)
        };
        if !timestamp && flashback_tso == 0 {
            return Err(self.err_action("Invalid TSO value provided: 0"));
        }
        Ok(DdlStmt::FlashbackToTimestamp(Box::new(FlashbackToTimestampStmt {
            flashback_ts,
            flashback_tso,
            tables,
            database_name,
        })))
    }

    pub(crate) fn parse_optimize_table_stmt(&mut self) -> PResult<OptimizeTableStmt> {
        self.expect_kw(kw::OPTIMIZE)?;
        let no_write_to_binlog = self.accept_no_write_to_binlog();
        if self.is_kw(kw::TABLE) || self.is_kw(kw::TABLES) {
            self.advance();
        } else {
            return Err(self.err_here("expected TABLE"));
        }
        let mut tables = vec![self.parse_table_name()?];
        while self.is_op(",") {
            self.advance();
            tables.push(self.parse_table_name()?);
        }
        Ok(OptimizeTableStmt {
            no_write_to_binlog,
            tables,
        })
    }

    pub(crate) fn parse_repair_table(&mut self) -> PResult<RepairTableStmt> {
        self.expect_kw(kw::ADMIN)?;
        self.expect_kw(kw::REPAIR)?;
        self.expect_kw(kw::TABLE)?;
        let table = self.parse_table_name()?;
        let create = self.parse_create_table_stmt()?;
        Ok(RepairTableStmt { table, create })
    }

    /// Parses Go's `parseCreateDatabaseStmt`, keeping its options as typed
    /// AST data rather than accepting them and then losing them before
    /// canonical restore. Go's parser test proves `CREATE SCHEMA` maps to the
    /// same `CreateDatabaseStmt` and restores as `CREATE DATABASE`.
    pub(crate) fn parse_create_database_stmt(&mut self) -> PResult<(bool, String, Vec<DatabaseOption>)> {
        self.expect_kw(kw::CREATE)?;
        if self.is_kw(kw::DATABASE) || self.is_kw(kw::SCHEMA) {
            self.advance();
        } else {
            return Err(self.err_here("expected DATABASE or SCHEMA"));
        }
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_identifier()?;
        let options = self.parse_database_options()?;
        Ok((if_not_exists, name, options))
    }

    /// Go `AlterDatabaseStmt`. Without a name it alters the current
    /// database. `CHARSET` and `ENCRYPTION` right after `DATABASE` are names.
    pub(crate) fn parse_alter_database_stmt(
        &mut self,
    ) -> PResult<(Option<String>, Vec<DatabaseOption>)> {
        self.expect_kw(kw::ALTER)?;
        if self.is_kw(kw::DATABASE) || self.is_kw(kw::SCHEMA) {
            self.advance();
        } else {
            return Err(self.err_here("expected DATABASE or SCHEMA"));
        }
        let named =
            self.is_kw(kw::CHARSET) || self.is_kw(kw::ENCRYPTION) || !self.starts_alter_database_option();
        let name = if named { Some(self.parse_identifier()?) } else { None };
        if self.is_kw(kw::READ) {
            self.advance();
            self.expect_kw(kw::ONLY)?;
            self.accept_eq();
            return Ok((name, vec![DatabaseOption::ReadOnly(self.parse_database_read_only()?)]));
        }
        let options = self.parse_database_options()?;
        if options.is_empty() {
            return Err(self.err_here("expected an ALTER DATABASE option"));
        }
        Ok((name, options))
    }

    /// Go `DatabaseReadOnlyOpt`: `DEFAULT`, 0 or 1.
    fn parse_database_read_only(&mut self) -> PResult<String> {
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            return Ok("DEFAULT".to_owned());
        }
        match self.parse_length_num()? {
            value @ 0..=1 => Ok(value.to_string()),
            _ => Err(self.err_coded(&crate::parser_errors::ERR_SYNTAX, SYNTAX_ERROR_TEXT)),
        }
    }

    fn starts_alter_database_option(&self) -> bool {
        self.starts_charset_kw()
            || self.is_kw(kw::READ)
            || self.is_kw(kw::COLLATE)
            || self.is_kw(kw::DEFAULT)
            || self.is_kw(kw::ENCRYPTION)
            || self.is_kw(kw::PLACEMENT)
            || self.is_kw(kw::SET)
    }

    /// Direct structural port of Go's `parseDatabaseOptions`. The shared DDL
    /// charset validator keeps this on TiDB's supported seven-name subset;
    /// recognized-but-unsupported MySQL names fail at the same parser boundary.
    fn parse_database_options(&mut self) -> PResult<Vec<DatabaseOption>> {
        let mut options = Vec::new();
        loop {
            let had_default = if self.is_kw(kw::DEFAULT) {
                self.advance();
                true
            } else {
                false
            };

            let option = if self.starts_charset_kw() {
                self.parse_charset_kw()?;
                self.accept_eq();
                DatabaseOption::CharacterSet(self.parse_charset_name()?)
            } else if self.is_kw(kw::COLLATE) {
                self.advance();
                self.accept_eq();
                DatabaseOption::Collate(self.parse_collation_name()?.to_owned())
            } else if self.is_kw(kw::ENCRYPTION) {
                self.advance();
                self.accept_eq();
                DatabaseOption::Encryption(self.parse_encryption_opt()?)
            } else if self.is_kw(kw::PLACEMENT) {
                DatabaseOption::PlacementPolicy(self.parse_placement_policy_option()?)
            } else if self.is_kw(kw::SET) && !had_default {
                self.advance();
                self.expect_kw(kw::TIFLASH)?;
                self.expect_kw(kw::REPLICA)?;
                let count = self.parse_length_num()?;
                let labels = self.parse_location_labels()?;
                DatabaseOption::SetTiFlashReplica { count, labels }
            } else if had_default {
                return Err(self.err_here(
                    "expected CHARACTER SET/CHARSET/COLLATE/ENCRYPTION/PLACEMENT POLICY after DEFAULT",
                ));
            } else {
                break;
            };
            options.push(option);
        }
        Ok(options)
    }

    /// Go `LocationLabelList`.
    fn parse_location_labels(&mut self) -> PResult<Vec<String>> {
        let mut labels = Vec::new();
        if self.is_kw(kw::LOCATION) {
            self.advance();
            self.expect_kw(kw::LABELS)?;
            labels.push(self.parse_string_lit()?);
            while self.is_op(",") {
                self.advance();
                labels.push(self.parse_string_lit()?);
            }
        }
        Ok(labels)
    }

    /// Go `LockTablesStmt`.
    pub(crate) fn parse_lock_tables_stmt(&mut self) -> PResult<Vec<TableLock>> {
        self.expect_kw(kw::LOCK)?;
        if self.is_kw(kw::TABLES) {
            self.advance();
        } else {
            self.expect_kw(kw::TABLE)?;
        }

        let mut locks = vec![self.parse_table_lock()?];
        while self.is_op(",") {
            self.advance();
            locks.push(self.parse_table_lock()?);
        }
        Ok(locks)
    }

    /// Go `TableLock`: a table name and `READ [LOCAL]` or `WRITE [LOCAL]`.
    fn parse_table_lock(&mut self) -> PResult<TableLock> {
        let table = self.parse_table_name()?;
        let read = self.is_kw(kw::READ);
        if !read && !self.is_kw(kw::WRITE) {
            return Err(self.err_here("expected READ or WRITE"));
        }
        self.advance();
        let local = self.is_kw(kw::LOCAL);
        if local {
            self.advance();
        }
        let lock_type = match (read, local) {
            (true, false) => TableLockType::READ,
            (true, true) => TableLockType::READ_LOCAL,
            (false, false) => TableLockType::WRITE,
            (false, true) => TableLockType::WRITE_LOCAL,
        };
        Ok(TableLock { table, lock_type })
    }

    /// Parses Go's `UNLOCK TABLE[S]` grammar from `admin_stmt_parser.go`.
    pub(crate) fn parse_unlock_tables_stmt(&mut self) -> PResult<()> {
        self.expect_kw(kw::UNLOCK)?;
        if self.is_kw(kw::TABLES) {
            self.advance();
            Ok(())
        } else {
            self.expect_kw(kw::TABLE)
        }
    }

    /// Go `DropIndexStmt`.
    pub(crate) fn parse_drop_index(&mut self) -> PResult<DropIndexStmt> {
        self.expect_kw(kw::DROP)?;
        let is_hypo = if self.is_kw(kw::HYPO) {
            self.advance();
            true
        } else {
            false
        };
        self.expect_kw(kw::INDEX)?;
        let if_exists = self.parse_if_exists()?;
        let name = self.parse_identifier()?;
        self.expect_kw(kw::ON)?;
        let table = self.parse_table_name()?;
        let online = if is_hypo {
            tidb_ast::IndexOnlineDdl::default()
        } else {
            self.parse_index_online_ddl()?
        };
        Ok(DropIndexStmt {
            is_hypo,
            if_exists,
            name,
            table,
            online,
        })
    }

    /// Parses Go's standalone region-management grammar:
    /// `SPLIT [REGION FOR] [PARTITION] TABLE name [PARTITION (...)] [INDEX name]`
    /// followed by either `BY` point tuples or `BETWEEN` bounds.
    pub(crate) fn parse_split_region_stmt(&mut self) -> PResult<SplitRegionStmt> {
        self.expect_kw(kw::SPLIT)?;
        let region_for = if self.is_kw(kw::REGION) {
            self.advance();
            self.expect_kw(kw::FOR)?;
            true
        } else {
            false
        };
        let partition_syntax = if self.is_kw(kw::PARTITION) {
            self.advance();
            true
        } else {
            false
        };
        self.expect_kw(kw::TABLE)?;
        let table = self.parse_table_name()?;
        let partitions = if self.is_kw(kw::PARTITION) {
            self.advance();
            self.parse_split_partition_names()?
        } else {
            Vec::new()
        };
        let index = if self.is_kw(kw::INDEX) {
            self.advance();
            Some(self.parse_identifier()?).filter(|name| !name.is_empty())
        } else {
            None
        };
        let option = self.parse_split_option()?;
        Ok(SplitRegionStmt {
            region_for,
            partition_syntax,
            table,
            partitions,
            index,
            option,
        })
    }

    fn parse_split_partition_names(&mut self) -> PResult<Vec<String>> {
        self.expect_op("(")?;
        let names = self.parse_identifier_list()?;
        self.expect_op(")")?;
        Ok(names)
    }

    /// Go `SplitOption`.
    fn parse_split_option(&mut self) -> PResult<SplitOption> {
        if !self.is_kw(kw::BY) {
            return self.parse_split_between();
        }
        self.advance();
        let mut points = vec![self.parse_row_value()?];
        while self.is_op(",") {
            self.advance();
            points.push(self.parse_row_value()?);
        }
        Ok(SplitOption::By(points))
    }

    /// Go `SplitOptionBetween`.
    fn parse_split_between(&mut self) -> PResult<SplitOption> {
        self.expect_kw(kw::BETWEEN)?;
        let lower = self.parse_row_value()?;
        self.expect_kw(kw::AND)?;
        let upper = self.parse_row_value()?;
        self.expect_kw(kw::REGIONS)?;
        let regions = self.parse_int64_num()?;
        Ok(SplitOption::Between {
            lower,
            upper,
            regions,
        })
    }

    /// Go `SplitIndexOption` after its `SPLIT`.
    fn parse_split_index_option(&mut self) -> PResult<(tidb_ast::SplitTarget, SplitOption)> {
        let target = if self.is_kw(kw::PRIMARY) {
            self.advance();
            self.expect_kw(kw::KEY)?;
            tidb_ast::SplitTarget::PrimaryKey
        } else if self.is_kw(kw::INDEX) {
            self.advance();
            tidb_ast::SplitTarget::Index(self.parse_identifier()?)
        } else {
            tidb_ast::SplitTarget::Table
        };
        Ok((target, self.parse_split_between()?))
    }

    /// Go `RowValue`: a parenthesized list of values, possibly empty.
    pub(crate) fn parse_row_value(&mut self) -> PResult<Vec<tidb_ast::Expr>> {
        self.expect_op("(")?;
        let mut values = Vec::new();
        if !self.is_op(")") {
            values.push(self.parse_expr_or_default()?);
            while self.is_op(",") {
                self.advance();
                values.push(self.parse_expr_or_default()?);
            }
        }
        self.expect_op(")")?;
        Ok(values)
    }

    /// Go `CreateViewSelectOpt`: the view query with its source text.
    pub(crate) fn parse_create_view_select(&mut self) -> PResult<tidb_ast::NodeBox<tidb_ast::QueryStmt>> {
        let query_start = self.peek().offset;
        // Go `parseCreateViewStmt`: `parseSubquery` then `maybeParseUnion`,
        // the path a statement-level query takes, so a parenthesized body
        // keeps its braces on the query itself (`IsInBraces`) and folds a
        // following `ORDER BY`/`LIMIT` the same way.
        let query = if self.is_kw(kw::WITH) {
            self.parse_with_select()?
        } else {
            self.parse_select_or_setopr()?
        };
        let query_end = self.peek().offset;
        let mut query = tidb_ast::NodeBox::new(query);
        if query_end > query_start {
            let (encoding, text) = self.source_text(self.source[query_start..query_end].trim());
            query.set_text(encoding, text);
        }
        Ok(query)
    }

    /// Parses Go's core `CREATE VIEW` production:
    ///
    /// `CREATE [OR REPLACE] [ALGORITHM = {UNDEFINED|MERGE|TEMPTABLE}]`
    /// `VIEW name [(columns)] AS [(] query [)] [WITH [LOCAL|CASCADED] CHECK OPTION]`.
    ///
    /// Go's view AST always carries and restores the default `CURRENT_USER`
    /// definer and `SQL SECURITY DEFINER`; explicit clauses replace those
    /// typed payloads. Execution still has an explicit unsupported boundary
    /// because the seed catalog has no privilege-aware view semantics.
    pub(crate) fn parse_create_view_stmt(&mut self) -> PResult<CreateViewStmt> {
        self.expect_kw(kw::CREATE)?;
        let or_replace = if self.is_kw(kw::OR) {
            self.advance();
            self.expect_kw(kw::REPLACE)?;
            true
        } else {
            false
        };
        let algorithm = if self.is_kw(kw::ALGORITHM) {
            self.advance();
            self.expect_op("=")?;
            if self.is_kw(kw::MERGE) {
                self.advance();
                ViewAlgorithm::MERGE
            } else if self.is_kw(kw::TEMPTABLE) {
                self.advance();
                ViewAlgorithm::TEMPTABLE
            } else {
                self.expect_kw(kw::UNDEFINED)?;
                ViewAlgorithm::UNDEFINED
            }
        } else {
            ViewAlgorithm::UNDEFINED
        };
        let definer = if self.is_kw(kw::DEFINER) {
            self.advance();
            self.expect_op("=")?;
            self.parse_user_spec()?
        } else {
            UserSpec {
                current_user: true,
                user: String::new(),
                host: String::new(),
            }
        };
        let security = if self.is_kw(kw::SQL) {
            self.advance();
            self.expect_kw(kw::SECURITY)?;
            if self.is_kw(kw::INVOKER) {
                self.advance();
                ViewSecurity::INVOKER
            } else {
                self.expect_kw(kw::DEFINER)?;
                ViewSecurity::DEFINER
            }
        } else {
            ViewSecurity::DEFINER
        };
        self.expect_kw(kw::VIEW)?;
        let name = self.parse_table_name()?;
        let mut columns = Vec::new();
        if self.is_op("(") {
            self.advance();
            loop {
                columns.push(self.parse_identifier()?);
                if self.is_op(",") {
                    self.advance();
                } else {
                    break;
                }
            }
            self.expect_op(")")?;
        }
        self.expect_kw(kw::AS)?;
        let query = self.parse_create_view_select()?;
        // Go `ViewCheckOption`, `CASCADED` without a word.
        let check_option = if self.is_kw(kw::WITH) {
            self.advance();
            let option = if self.is_kw(kw::LOCAL) {
                self.advance();
                ViewCheckOption::LOCAL
            } else {
                if self.is_kw(kw::CASCADED) {
                    self.advance();
                }
                ViewCheckOption::CASCADED
            };
            self.expect_kw(kw::CHECK)?;
            self.expect_kw(kw::OPTION)?;
            option
        } else {
            ViewCheckOption::CASCADED
        };
        // go's view grammar has no trailing `SQL SECURITY ...` either: the
        // yacc errors at the SQL token (`near "SQL SECURITY INVOKER"`,
        // column 40 on the captured statement).
        if self.is_kw(kw::SQL) {
            return Err(self.err_here(""));
        }
        Ok(CreateViewStmt {
            or_replace,
            algorithm,
            definer,
            security,
            name,
            columns,
            query,
            check_option,
        })
    }
    /// Go `OnCommitOpt`, which a table has just when it is global temporary:
    /// whether the rows go at commit.
    fn parse_global_temporary_on_commit(
        &mut self,
        temporary: CreateTableTemporary,
    ) -> PResult<bool> {
        let on_commit = if self.is_kw(kw::ON) {
            self.advance();
            self.expect_kw(kw::COMMIT)?;
            let delete = self.is_kw(kw::DELETE);
            if !delete && !self.is_kw(kw::PRESERVE) {
                return Err(self.err_here("expected DELETE or PRESERVE after ON COMMIT"));
            }
            self.advance();
            self.expect_kw(kw::ROWS)?;
            Some(delete)
        } else {
            None
        };
        if on_commit.is_some() != (temporary == CreateTableTemporary::Global) && self.at_statement_end() {
            return Err(self.err_action(
                "GLOBAL TEMPORARY and ON COMMIT DELETE ROWS must appear together",
            ));
        }
        Ok(on_commit.unwrap_or(false))
    }

    /// Parses `ALTER TABLE name` followed by an ordered list of actions:
    /// `ADD [COLUMN] col
    /// ... [FIRST|AFTER col]`, `DROP [COLUMN] name`, `DROP PARTITION [IF
    /// EXISTS] name [, name ...]`, `MODIFY [COLUMN] col
    /// ... [FIRST|AFTER col]`, `DROP {INDEX|KEY} [IF EXISTS] name`, `CHANGE [COLUMN] old_name col ...
    /// [FIRST|AFTER col]`, `RENAME [TO|AS] name`, `EXCHANGE PARTITION name
    /// WITH TABLE name [WITH|WITHOUT VALIDATION]`, `ADD [CONSTRAINT [name]]
    /// {INDEX|KEY} [name] (parts...) [COMMENT|GLOBAL|INVISIBLE|WHERE]`, `ADD [CONSTRAINT [name]] UNIQUE
    /// [INDEX|KEY] [name] (cols)`, or `ADD [CONSTRAINT [name]] CHECK (expr)
    /// [[NOT] ENFORCED]`, `SET [HYPO] TIFLASH REPLICA count [LOCATION LABELS
    /// 'label', ...]`, or `ADD PARTITION [IF NOT EXISTS] [NO_WRITE_TO_BINLOG]
    /// {PARTITIONS count | (typed definitions)}` — the only actions modelled; every other
    /// form (`ADD [CONSTRAINT] FOREIGN KEY`, ...) is an honest
    /// `ParseError`.

    pub(crate) fn parse_alter_table_stmt(&mut self) -> PResult<Stmt> {
        self.expect_kw(kw::ALTER)?;
        if self.is_kw(kw::IGNORE) {
            self.advance();
        }
        self.expect_kw(kw::TABLE)?;
        let name = self.parse_table_name()?;
        if self.is_kw(kw::ANALYZE) {
            return self.parse_alter_analyze_partition(name);
        }
        if self.is_kw(kw::COMPACT) {
            return self.parse_compact_table_stmt(name);
        }
        let alter = self.parse_alter_table_after_name(name)?;
        Ok(Stmt::Ddl(tidb_ast::NodeBox::new(
            tidb_ast::DdlStmt::AlterTable(Box::new(alter)),
        )))
    }

    fn parse_alter_analyze_partition(&mut self, table: tidb_ast::NamePath) -> PResult<Stmt> {
        self.expect_kw(kw::ANALYZE)?;
        self.expect_kw(kw::PARTITION)?;
        let partitions = self.parse_identifier_list()?;
        let target = if self.is_kw(kw::INDEX) {
            self.advance();
            tidb_ast::AnalyzeTarget::Index(self.parse_index_name_list()?)
        } else {
            tidb_ast::AnalyzeTarget::Default
        };
        let options = self.parse_analyze_options()?;
        Ok(Stmt::Admin(tidb_ast::NodeBox::new(
            AdminStmt::AnalyzeTable(Box::new(AnalyzeTableStmt {
                tables: vec![table],
                partitions,
                no_write_to_binlog: false,
                target,
                options,
            })),
        )))
    }

    /// `ALTER TABLE name COMPACT [PARTITION PartitionNameList] [TIFLASH
    /// REPLICA]`, a statement of its own.
    fn parse_compact_table_stmt(&mut self, name: tidb_ast::NamePath) -> PResult<Stmt> {
        self.expect_kw(kw::COMPACT)?;
        let partitions = if self.is_kw(kw::PARTITION) {
            self.advance();
            self.parse_identifier_list()?
        } else {
            Vec::new()
        };
        let replica_kind = if self.is_kw(kw::TIFLASH) {
            self.advance();
            self.expect_kw(kw::REPLICA)?;
            CompactReplicaKind::TiFlash
        } else {
            CompactReplicaKind::All
        };
        Ok(Stmt::Admin(tidb_ast::NodeBox::new(tidb_ast::AdminStmt::CompactTable(
            Box::new(tidb_ast::CompactTableStmt {
                table: name,
                partition_names: partitions,
                replica_kind,
            }),
        ))))
    }

    /// Go `AffinityPolicyLiteral`: an identifier, which must be the bare word
    /// `AFFINITY_POLICY`, and a string.
    pub(crate) fn parse_affinity_policy_literal(&mut self) -> PResult<String> {
        if self.peek().kind != TokenKind::Ident {
            return Err(self.err_here("expected AFFINITY_POLICY"));
        }
        let token = self.peek();
        let named = token.text.eq_ignore_ascii_case("AFFINITY_POLICY")
            && !matches!(self.source.as_bytes().get(token.offset), Some(b'`' | b'"'));
        self.advance();
        self.accept_eq();
        let policy = self.parse_table_option_string("AFFINITY_POLICY")?;
        if !named {
            return Err(self.err_action("expected AFFINITY_POLICY"));
        }
        Ok(policy)
    }

    /// Go `AlterTableSpecListOpt AlterTableSpecSingleOpt`: specifications
    /// separated by commas, then, without a comma, one that a statement holds
    /// at most once.
    fn parse_alter_table_after_name(&mut self, name: tidb_ast::NamePath) -> PResult<AlterTableStmt> {
        let mut actions = Vec::new();
        let mut expects_action = !self.at_statement_end() && !self.starts_alter_table_spec_single();
        while expects_action {
            if self.starts_alter_table_spec_single() {
                return Err(self.err_here("expected ALTER TABLE action after comma"));
            }
            let action = self
                .parse_alter_table_spec()?
                .ok_or_else(|| self.err_in_phrases(ALTER_TABLE_HEADS, "expected ALTER TABLE action"))?;
            actions.push(action);
            expects_action = self.is_op(",");
            if expects_action {
                self.advance();
            }
        }
        if self.starts_alter_table_spec_single() {
            let action = self
                .parse_alter_table_spec()?
                .ok_or_else(|| self.err_in_phrases(ALTER_TABLE_HEADS, "expected ALTER TABLE action"))?;
            if is_affinity_policy(&action)
                && !matches!(actions.as_slice(), [] | [AlterTableAction::Algorithm(_)])
            {
                return Err(self.err_action("AFFINITY_POLICY must be the only ALTER TABLE action"));
            }
            actions.push(action);
        }
        Ok(AlterTableStmt { name, actions })
    }

    /// Whether Go's `AlterTableSpecSingleOpt` starts here.
    fn starts_alter_table_spec_single(&self) -> bool {
        self.peek().kind == TokenKind::Ident
            || [kw::PARTITION, kw::REMOVE, kw::REORGANIZE, kw::SPLIT, kw::MERGE]
                .iter()
                .any(|&word| self.is_kw(word))
    }

    /// Go `parseAlterTableSpec`: `None` when no specification starts here.
    fn parse_alter_table_spec(&mut self) -> PResult<Option<AlterTableAction>> {
        if self.is_masking_policy_alter_action() {
            return self.parse_masking_policy_alter_action().map(Some);
        }
        if let Some(action) = partition::parse_alter_partition_action(self)? {
            return Ok(Some(AlterTableAction::Partition(action)));
        }
        let tiflash = 1 + usize::from(self.is_kw_at(1, kw::HYPO));
        match self.peek().keyword {
            kw::ADD if self.is_kw_at(1, kw::STATS_EXTENDED) => self.parse_alter_add_stats_extended(),
            kw::ADD => self.parse_alter_add(),
            kw::DROP => self.parse_alter_drop(),
            kw::MODIFY => self.parse_alter_modify(),
            kw::CHANGE => self.parse_alter_change(),
            kw::RENAME => self.parse_alter_rename(),
            kw::ORDER => self.parse_alter_order_by(),
            kw::ALTER => return self.parse_alter_alter(),
            kw::SPLIT => {
                self.advance();
                let (target, option) = self.parse_split_index_option()?;
                Ok(AlterTableAction::SplitRegion { target, option })
            }
            kw::SET if self.is_kw_at(tiflash, kw::TIFLASH) => self.parse_alter_set_tiflash_replica(),
            _ => return self.parse_alter_table_options(),
        }
        .map(Some)
    }

    /// Go `parseAlterAdd`, but for its partitions, which
    /// `parse_alter_partition_action` takes.
    fn parse_alter_add(&mut self) -> PResult<AlterTableAction> {
        self.advance();
        // Unlike in CREATE TABLE, VECTOR and COLUMNAR name no column here.
        if self.is_table_constraint_start() || self.is_kw(kw::VECTOR) || self.is_kw(kw::COLUMNAR) {
            return Ok(match self.parse_table_constraint()? {
                TableConstraint::Index(index) => AlterTableAction::AddIndexConstraint(index),
                TableConstraint::ForeignKey(key) => AlterTableAction::AddForeignKey(key),
                TableConstraint::Check(check) => AlterTableAction::AddCheck(check),
            });
        }
        let masking = self.starts_masking_column()?;
        if self.is_kw(kw::COLUMN) {
            self.advance();
        }
        let if_not_exists = self.parse_if_not_exists()?;
        if self.is_op("(") {
            self.advance();
            let (columns, constraints) = self.parse_table_element_list()?;
            self.expect_op(")")?;
            return Ok(AlterTableAction::AddColumns {
                if_not_exists,
                columns,
                constraints,
            });
        }
        let mut column = self.parse_column_def()?;
        if masking {
            // Go names the column of this form itself.
            column.name = "masking".into();
        }
        let position = self.parse_column_position()?;
        Ok(AlterTableAction::AddColumn {
            if_not_exists,
            column,
            position,
        })
    }

    fn parse_alter_add_stats_extended(&mut self) -> PResult<AlterTableAction> {
        self.advance();
        self.advance();
        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_identifier()?;
        let stats_type = self.parse_extended_stats_type()?;
        let columns = self.parse_parenthesized_column_names()?;
        Ok(AlterTableAction::AddStatistics {
            if_not_exists,
            name,
            stats_type,
            columns,
        })
    }

    /// Go `parseAlterDrop`, but for its partitions.
    fn parse_alter_drop(&mut self) -> PResult<AlterTableAction> {
        self.advance();
        if self.is_kw(kw::STATS_EXTENDED) {
            self.advance();
            return Ok(AlterTableAction::DropStatistics {
                if_exists: self.parse_if_exists()?,
                name: self.parse_identifier()?,
            });
        }
        if let Some(action) = alter::drop_foreign_key::parse(self)? {
            return Ok(action);
        }
        if let Some(action) = alter::drop_check::parse(self)? {
            return Ok(action);
        }
        if let Some(action) = alter::drop_primary_key::parse(self)? {
            return Ok(action);
        }
        if self.is_kw(kw::INDEX) || self.is_kw(kw::KEY) {
            self.advance();
            return Ok(AlterTableAction::DropIndex {
                if_exists: self.parse_if_exists()?,
                name: self.parse_identifier()?,
            });
        }
        let masking = self.starts_masking_column()?;
        if self.is_kw(kw::COLUMN) {
            self.advance();
        }
        let if_exists = self.parse_if_exists()?;
        let mut name = self.parse_column_name()?;
        if masking {
            name = tidb_ast::NamePath::from(["masking"]);
        }
        // MySQL's optional RESTRICT/CASCADE suffix is accepted by
        // Go and intentionally omitted by AlterTableSpec.Restore.
        if self.is_kw(kw::RESTRICT) || self.is_kw(kw::CASCADE) {
            self.advance();
        }
        Ok(AlterTableAction::DropColumn { if_exists, name })
    }

    fn parse_alter_modify(&mut self) -> PResult<AlterTableAction> {
        self.advance();
        let masking = self.starts_masking_column()?;
        if self.is_kw(kw::COLUMN) {
            self.advance();
        }
        let if_exists = self.parse_if_exists()?;
        let mut column = self.parse_column_def()?;
        if masking {
            // Go names the column of this form itself.
            column.name = "masking".into();
        }
        let position = self.parse_column_position()?;
        Ok(AlterTableAction::ModifyColumn {
            if_exists,
            column,
            position,
        })
    }

    fn parse_alter_change(&mut self) -> PResult<AlterTableAction> {
        self.advance();
        if self.is_kw(kw::COLUMN) {
            self.advance();
        }
        let if_exists = self.parse_if_exists()?;
        let old_name = self.parse_column_name()?;
        let column = self.parse_column_def()?;
        let position = self.parse_column_position()?;
        Ok(AlterTableAction::ChangeColumn {
            if_exists,
            old_name,
            column,
            position,
        })
    }

    /// Go `parseAlterAlter`.
    fn parse_alter_alter(&mut self) -> PResult<Option<AlterTableAction>> {
        if let Some(action) = alter::index_visibility::parse(self)? {
            return Ok(Some(action));
        }
        if let Some(action) = alter::check::parse(self)? {
            return Ok(Some(action));
        }
        alter::column_default::parse(self)
    }

    /// Go `parseAlterRename`.
    fn parse_alter_rename(&mut self) -> PResult<AlterTableAction> {
        if let Some(action) = alter::rename_column::parse(self)? {
            return Ok(action);
        }
        if let Some(action) = alter::rename_index::parse(self)? {
            return Ok(action);
        }
        self.advance();
        if (self.is_kw(kw::TO) && !self.starts_flashback_point()) || self.is_kw(kw::AS) || self.is_op("=") {
            self.advance();
        }
        Ok(AlterTableAction::RenameTable {
            new_name: self.parse_table_name()?,
        })
    }

    fn parse_alter_order_by(&mut self) -> PResult<AlterTableAction> {
        self.advance();
        self.expect_kw(kw::BY)?;
        let mut items = Vec::new();
        loop {
            let column = self.parse_column_name()?;
            let desc = if self.is_kw(kw::DESC) {
                self.advance();
                true
            } else {
                if self.is_kw(kw::ASC) {
                    self.advance();
                }
                false
            };
            items.push(AlterOrderItem { column, desc });
            if !self.is_op(",") {
                break;
            }
            self.advance();
        }
        Ok(AlterTableAction::OrderByColumns { items })
    }

    /// `SET [HYPO] TIFLASH REPLICA`: HYPO affects the AST payload, but Go
    /// restore intentionally omits it.
    fn parse_alter_set_tiflash_replica(&mut self) -> PResult<AlterTableAction> {
        self.advance(); // SET
        let hypo = if self.is_kw(kw::HYPO) {
            self.advance();
            true
        } else {
            false
        };
        self.expect_kw(kw::TIFLASH)?;
        self.expect_kw(kw::REPLICA)?;
        let count = self.parse_length_num()?;
        let labels = self.parse_location_labels()?;
        Ok(AlterTableAction::SetTiFlashReplica {
            hypo,
            count,
            labels,
        })
    }

    /// Go `parseAlterTableOptions`.
    fn parse_alter_table_options(&mut self) -> PResult<Option<AlterTableAction>> {
        if let Some(action) = alter::lock::parse(self)? {
            return Ok(Some(action));
        }
        if let Some(action) = alter::cache::parse(self)? {
            return Ok(Some(action));
        }
        if let Some(action) = alter::ttl::parse(self)? {
            return Ok(Some(action));
        }
        let keyword = self.peek().keyword;
        let action = match keyword {
            kw::ENABLE | kw::DISABLE => {
                self.advance();
                self.expect_kw(kw::KEYS)?;
                AlterTableAction::SetKeysEnabled(keyword == kw::ENABLE)
            }
            // A bare WITH/WITHOUT is not an ALTER action and must remain a
            // parse error.
            kw::WITH | kw::WITHOUT => {
                self.advance();
                self.expect_kw(kw::VALIDATION)?;
                if keyword == kw::WITH {
                    AlterTableAction::WithValidation
                } else {
                    AlterTableAction::WithoutValidation
                }
            }
            kw::FORCE if !self.starts_table_option() => {
                self.advance();
                AlterTableAction::Force
            }
            kw::ALGORITHM => AlterTableAction::Algorithm(self.parse_algorithm_clause()?),
            kw::READ => {
                self.advance();
                let read_only = self.is_kw(kw::ONLY);
                if read_only {
                    self.advance();
                } else {
                    self.expect_kw(kw::WRITE)?;
                }
                AlterTableAction::ReadOnly(read_only)
            }
            kw::SECONDARY_LOAD => {
                self.advance();
                self.warn_near_next("The SECONDARY_LOAD clause is parsed but not implement yet.");
                AlterTableAction::SecondaryLoad(true)
            }
            kw::SECONDARY_UNLOAD => {
                self.advance();
                self.warn_near_next("The SECONDARY_UNLOAD VALIDATION clause is parsed but not implement yet.");
                AlterTableAction::SecondaryLoad(false)
            }
            kw::IMPORT => {
                self.advance();
                self.expect_kw(kw::TABLESPACE)?;
                self.warn_near_next("The IMPORT TABLESPACE clause is parsed but ignored by all storage engines.");
                AlterTableAction::TablespaceImport(true)
            }
            kw::DISCARD => {
                self.advance();
                self.expect_kw(kw::TABLESPACE)?;
                self.warn_near_next("The DISCARD TABLESPACE clause is parsed but ignored by all storage engines.");
                AlterTableAction::TablespaceImport(false)
            }
            kw::CONVERT => AlterTableAction::ConvertCharacterSet {
                charset: self.parse_alter_convert_character_set()?,
                collation: self.parse_optional_alter_collation()?,
            },
            kw::ATTRIBUTES => {
                self.advance();
                let attributes =
                    self.parse_eq_default_or_string("expected ATTRIBUTES string literal or DEFAULT")?;
                AlterTableAction::SetAttributes(tidb_ast::AttributesSpec { attributes })
            }
            kw::STATS_OPTIONS => {
                self.advance();
                let options =
                    self.parse_eq_default_or_string("expected STATS_OPTIONS string literal or DEFAULT")?;
                AlterTableAction::SetStatsOptions(tidb_ast::StatsOptionsSpec { options })
            }
            _ if self.peek().kind == TokenKind::Ident => AlterTableAction::SetAffinityPolicy {
                policy: self.parse_affinity_policy_literal()?,
                no_backslash_escapes: self.no_backslash_escapes,
            },
            _ => {
                let mut options = Vec::new();
                while let Some(option) = self.parse_table_option()? {
                    options.push(option);
                }
                if options.is_empty() {
                    return Ok(None);
                }
                AlterTableAction::SetTableOptions { options }
            }
        };
        Ok(Some(action))
    }

    /// `[=] DEFAULT | 'text'`; `None` is the default.
    pub(crate) fn parse_eq_default_or_string(&mut self, expected: &str) -> PResult<Option<String>> {
        if self.is_op("=") {
            self.advance();
        }
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            return Ok(None);
        }
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here(expected));
        }
        Ok(Some(self.bumped_string()))
    }

    /// `CONVERT TO CharsetKw {CharsetName | DEFAULT}`; `None` is `DEFAULT`.
    fn parse_alter_convert_character_set(&mut self) -> PResult<Option<String>> {
        self.expect_kw(kw::CONVERT)?;
        self.expect_kw(kw::TO)?;
        self.parse_charset_kw()?;
        if self.is_kw(kw::DEFAULT) {
            self.advance();
            Ok(None)
        } else {
            self.parse_charset_name().map(Some)
        }
    }

    /// Go `OptCollate`.
    fn parse_optional_alter_collation(&mut self) -> PResult<Option<String>> {
        if !self.is_kw(kw::COLLATE) {
            return Ok(None);
        }
        self.advance();
        Ok(Some(self.parse_collation_name()?.to_owned()))
    }

    /// Parses `RENAME TABLE old1 TO new1 [, old2 TO new2 ...]` — a
    /// different top-level statement from `ALTER TABLE ... RENAME`, though
    /// both rename a table.
    pub(crate) fn parse_rename_table_stmt(&mut self) -> PResult<RenameTableStmt> {
        self.expect_kw(kw::RENAME)?;
        self.expect_kw(kw::TABLE)?;
        let mut pairs = Vec::new();
        loop {
            let old = self.parse_table_name()?;
            self.expect_kw(kw::TO)?;
            let new = self.parse_table_name()?;
            pairs.push((old, new));
            if self.is_op(",") {
                self.advance();
                continue;
            }
            break;
        }
        Ok(RenameTableStmt { pairs })
    }

    /// Parses `DROP TABLE[S] [IF EXISTS] name [, name2, ...] [RESTRICT |
    /// CASCADE]` — the plural spelling is a Go grammar alias that restores as
    /// singular; the trailing modifier is accepted and discarded (see
    /// [`tidb_ast::DropTableStmt`]'s own doc for why).
    pub(crate) fn parse_drop_table(&mut self) -> PResult<DropTableStmt> {
        self.expect_kw(kw::DROP)?;
        // Optional `[GLOBAL] TEMPORARY` modifier before `TABLE`.
        let temporary = if self.is_kw(kw::GLOBAL) {
            self.advance();
            self.expect_kw(kw::TEMPORARY)?;
            DropTemporary::Global
        } else if self.is_kw(kw::TEMPORARY) {
            self.advance();
            DropTemporary::Local
        } else {
            DropTemporary::None
        };
        if self.is_kw(kw::TABLE) || self.is_kw(kw::TABLES) {
            self.advance();
        } else {
            return Err(self.err_here("expected keyword TABLE"));
        }
        let if_exists = if self.is_kw(kw::IF) {
            self.advance();
            self.expect_kw(kw::EXISTS)?;
            true
        } else {
            false
        };
        let mut names = Vec::new();
        loop {
            names.push(self.parse_table_name()?);
            if self.is_op(",") {
                self.advance();
                continue;
            }
            break;
        }
        if self.is_kw(kw::RESTRICT) || self.is_kw(kw::CASCADE) {
            self.advance();
        }
        Ok(DropTableStmt {
            temporary,
            if_exists,
            names,
        })
    }

    /// Parses an optional `FIRST` / `AFTER col` column-position suffix,
    /// `Default` (leave/append at the current end) if neither is written.
    fn parse_column_position(&mut self) -> PResult<ColumnPosition> {
        if self.is_kw(kw::FIRST) {
            self.advance();
            Ok(ColumnPosition::First)
        } else if self.is_kw(kw::AFTER) {
            self.advance();
            Ok(ColumnPosition::After(self.parse_column_name()?))
        } else {
            Ok(ColumnPosition::Default)
        }
    }

    /// Mirrors Go `ast.ColumnDef.Validate`: generated columns cannot combine
    /// with `DEFAULT`, `ON UPDATE`, or `AUTO_INCREMENT`.
    fn validate_generated_column_options(&self, options: &[ColumnOption]) -> PResult<()> {
        let generated = options
            .iter()
            .any(|option| matches!(option, ColumnOption::Generated { .. }));
        if !generated {
            return Ok(());
        }
        let illegal = options.iter().rev().find_map(|option| match option {
            ColumnOption::AutoIncrement => Some("AUTO_INCREMENT"),
            ColumnOption::Default(_) => Some("DEFAULT"),
            ColumnOption::OnUpdate(_) => Some("ON UPDATE"),
            _ => None,
        });
        match illegal {
            // Go `ddl_table_parser.go`: the DEFAULT/AUTO_INCREMENT/ON UPDATE
            // conflict on a generated column is `[ddl:1221]` (ErrWrongUsage),
            // not a 1064 positional error.
            Some(option) => Err(self.err_coded(
                &tidb_ast::ast_errors::ERR_WRONG_USAGE,
                &format!("Incorrect usage of {option} and generated column"),
            )),
            None => Ok(()),
        }
    }
}

/// The text of Go `parser.ErrSyntax`, raised by a grammar action.
pub(crate) const SYNTAX_ERROR_TEXT: &str = "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use";

/// The leading words of the `ALTER TABLE` specifications whose first word
/// alone does not choose one.
const ALTER_TABLE_HEADS: &[&[tidb_lexer::KeywordId]] = &[
    &[kw::DATA, kw::DIRECTORY],
    &[kw::FORCE, kw::AUTO_INCREMENT],
    &[kw::INDEX, kw::DIRECTORY],
    &[kw::MERGE, kw::FIRST, kw::PARTITION],
    &[kw::MERGE, kw::PARTITIONS],
    &[kw::REMOVE, kw::PARTITIONING],
    &[kw::SET, kw::HYPO, kw::TIFLASH],
    &[kw::SET, kw::TIFLASH],
];
