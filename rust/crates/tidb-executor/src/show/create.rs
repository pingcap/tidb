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

//! SHOW CREATE table/view text and stored definition formatting.

use tidb_datatype::{Datum, STRICT_INTEGER_DISPLAY_WIDTH};

use super::columns::{literal_column_default_text, NOT_NULL_FLAG};
use crate::DriverError;

use tidb_hack::GoCaseCompare;

/// Go prints the column comment last, after AUTO_RANDOM and before the next
/// column's line, for every column that carries one.
fn push_column_comment(clause: &mut String, column: &tidb_table::column::Column) {
    if column.read().comment.is_empty() {
        return;
    }
    clause.push_str(" COMMENT '");
    clause.push_str(&tidb_format::output_format(&column.read().comment));
    clause.push('\'');
}

/// An adapter over `escape_identifier`: Go `stringutil.Escape`: double-quoted under `ANSI_QUOTES`, backtick-quoted
/// otherwise, with the quote character doubled inside.
pub fn escape_name(name: &str, ansi_quotes: bool) -> String {
    tidb_ddl_build::table_partition::escape_identifier(name, ansi_quotes)
}

/// Go `ConstructResultOfShowCreateView`.
///
/// Go always prints the full preamble, including the defaults the statement
/// never wrote, and always prints an explicit column list even when the
/// `CREATE VIEW` had none -- the names come from the stored definition.
///
/// The definer is whatever the statement recorded, which
/// [`crate::view`] settles at CREATE time: an explicit
/// `DEFINER = u@h` is kept verbatim, and `DEFINER = CURRENT_USER` (the
/// default) takes the connection's authenticated identity. It prints as
/// ``@`` only for a session with no authenticated identity at all, which
/// is an in-process session rather than a served connection -- a served
/// one prints its user, as the wire test in `tidb-server` captures
/// (`DEFINER=\`alice\`@\`%\``).
pub fn construct_result_of_show_create_view(view: &crate::ViewDef, ansi_quotes: bool) -> String {
    let mut out = format!(
        "CREATE ALGORITHM={} DEFINER={}@{} SQL SECURITY {} VIEW {} (",
        view.algorithm,
        escape_name(&view.definer_user, ansi_quotes),
        escape_name(&view.definer_host, ansi_quotes),
        view.security,
        escape_name(&view.name, ansi_quotes),
    );
    for (index, (name, _)) in view.columns.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        out.push_str(&escape_name(name, ansi_quotes));
    }
    out.push_str(") AS ");
    out.push_str(&view.select_sql);
    out
}

/// How one index key part prints: a visible column by name, a hidden column
/// as the parenthesized expression it was built from, and a declared PREFIX
/// as the `(n)` after the name.
///
/// Captured from Go: `create index idx on t((a+1))` prints
/// ``KEY `idx` ((`a` + 1))``, and a mixed index `index idxe ((a+1), a)`
/// prints ``KEY `idxe` ((`a` + 1),`a`)`` -- the hidden column's own name is
/// never printed anywhere. Captured for the prefix:
/// `create table t (a char(255), b int, unique key idx(a(2), b))` prints
/// ``UNIQUE KEY `idx` (`a`(2),`b`)``, and a prefix covering the whole column
/// prints no `(n)` at all because the DDL stored none.
/// Go `formatFullTextIndexField` (dcce6845eaa): an analyzer's SQL name and
/// its options.
fn format_full_text_index_field(
    field: &tidb_model::index::FullTextIndexFieldInfo,
    no_backslash_escapes: bool,
) -> String {
    use tidb_model::index::{full_text_parser_type, FullTextNgramOption};
    let option = &field.index_field_option;
    let parser_name = tidb_model::index::full_text_parser_sql_name(&option.analyzer_type);
    match option.analyzer_type.as_str() {
        full_text_parser_type::NGRAM_V1 => {
            let default = FullTextNgramOption {
                min_gram: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_MIN_GRAM,
                max_gram: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_MAX_GRAM,
                granularity: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_GRANULARITY.to_owned(),
                lower_case: tidb_model::index::DEFAULT_FULL_TEXT_NGRAM_LOWER_CASE,
            };
            let ngram = option.ngram.as_deref().unwrap_or(&default);
            let mut result = format!(
                "{parser_name}(MIN_GRAM = {}, MAX_GRAM = {}, GRANULARITY = '{}'",
                ngram.min_gram,
                ngram.max_gram,
                tidb_hack::go_to_lower(&ngram.granularity)
            );
            if !ngram.lower_case {
                result.push_str(", LOWER_CASE = FALSE");
            }
            result + ")"
        }
        full_text_parser_type::PATH_HIERARCHY_V1 => {
            let delimiter = option.path_hierarchy.as_ref().map_or(
                tidb_model::index::DEFAULT_FULL_TEXT_PATH_HIERARCHY_DELIMITER,
                |path| path.delimiter.as_str(),
            );
            format!(
                "{parser_name}(DELIMITER = '{}')",
                format_full_text_delimiter(delimiter, no_backslash_escapes)
            )
        }
        _ => parser_name.to_owned(),
    }
}

/// Go `formatFullTextDelimiter`: escapes a PATH_HIERARCHY delimiter
/// according to the session SQL mode so that the SHOW CREATE output can be
/// replayed.
fn format_full_text_delimiter(delimiter: &str, no_backslash_escapes: bool) -> String {
    if no_backslash_escapes {
        return delimiter.replace('\'', "''");
    }
    tidb_format::output_format(delimiter)
}

fn index_part_text(
    table: &crate::TableCommon,
    offset: usize,
    prefix_length: i64,
    ansi_quotes: bool,
) -> String {
    let column = &table.columns()[offset];
    match column
        .generated
        .as_ref()
        .filter(|_| table.is_hidden(offset))
    {
        Some(generated) => format!("({})", generated.expr_text),
        None if prefix_length == tidb_datatype::UNSPECIFIED_LENGTH => {
            escape_name(column.read().name.original(), ansi_quotes)
        }
        None => format!(
            "{}({prefix_length})",
            escape_name(column.read().name.original(), ansi_quotes)
        ),
    }
}

/// Go `constructResultOfShowCreateTable`, over the metadata this seed keeps.
///
/// The shape is Go's line for line: the header, two-space-indented column
/// clauses separated by ",\n", the clustered primary key when the handle is
/// one, then the indexes, then the closing paren with the engine and charset.
///
/// A column prints its own charset/collation only where it differs from the
/// table's, which is Go's rule and what the capture shows: a column whose
/// charset differs prints `CHARACTER SET <cs> COLLATE <coll>`, one that only
/// differs in collation prints `COLLATE <coll>`, and a binary-charset column
/// (`varbinary`, `blob`) prints neither because its type name already says so.
///
/// `with_allocators` is Go's `allocators` being the table's: `false` is Go's
/// empty `autoid.Allocators{}` (BR's restored DDL query), which prints
/// neither `AUTO_INCREMENT` nor `AUTO_RANDOM_BASE`.
pub fn construct_result_of_show_create_table(
    database: &str,
    name: &str,
    table: &crate::TableCommon,
    ctx: &crate::StmtContext,
    with_allocators: bool,
) -> Result<String, DriverError> {
    let ansi_quotes = ctx.sql_mode().ansi_quotes;
    // Go `ConstructResultOfShowCreateTable` (`executor/show.go:1073`): the
    // header names the table's kind, and the two temporary spellings are NOT
    // symmetric -- a global one prints `GLOBAL TEMPORARY` while a local one
    // prints plain `TEMPORARY`, which is the syntax each was created with.
    let mut out = match table.temp_table_type() {
        tidb_model::TempTableType::GLOBAL => {
            format!(
                "CREATE GLOBAL TEMPORARY TABLE {} (\n",
                escape_name(name, ansi_quotes)
            )
        }
        tidb_model::TempTableType::LOCAL => {
            format!(
                "CREATE TEMPORARY TABLE {} (\n",
                escape_name(name, ansi_quotes)
            )
        }
        _ => format!("CREATE TABLE {} (\n", escape_name(name, ansi_quotes)),
    };
    let mut clauses: Vec<String> = Vec::with_capacity(table.columns().len() + 1);

    let table_charset = table.charset();
    // Only the VISIBLE columns get a definition line: the hidden column an
    // expression index was rewritten into is printed as the index's
    // expression instead, below.
    for (offset, column) in table.visible_columns() {
        let mut clause = format!(
            "  {} {}",
            escape_name(column.read().name.original(), ansi_quotes),
            column
                .read()
                .field_type
                .type_desc(STRICT_INTEGER_DISPLAY_WIDTH)
        );
        clause.push_str(&column_charset_clause(
            &column.read().field_type,
            table_charset,
        ));
        let not_null = column.read().field_type.flags() & NOT_NULL_FLAG != 0;
        if table.auto_increment_offset() == Some(offset) {
            // Go writes the pair together for an auto column and prints no
            // default for it.
            clause.push_str(" NOT NULL AUTO_INCREMENT");
            // Go does NOT stop here: its column loop falls through to the
            // comment, which an auto-increment column can carry like any
            // other. Everything between is inapplicable to one -- it has no
            // DEFAULT, no generation expression, and no ON UPDATE.
            push_column_comment(&mut clause, column);
            clauses.push(clause);
            continue;
        }
        // A generated column prints its expression where an ordinary column
        // prints its DEFAULT, and never prints a DEFAULT of its own -- its
        // value has one source. Captured from Go: `` `b` int(11) GENERATED
        // ALWAYS AS (`a` + 1) VIRTUAL`` , with `NOT NULL` still trailing it.
        if let Some(generated) = &column.generated {
            clause.push_str(&format!(
                " GENERATED ALWAYS AS ({}) {}",
                generated.expr_text,
                if generated.stored {
                    "STORED"
                } else {
                    "VIRTUAL"
                }
            ));
            if not_null {
                clause.push_str(" NOT NULL");
            }
            clauses.push(clause);
            continue;
        }
        if not_null {
            clause.push_str(" NOT NULL");
        }
        // Go prints nothing for a column carrying NoDefaultValueFlag; absent
        // that flag, a nullable column with no stored default reports NULL.
        if !column
            .read()
            .field_type
            .has_flag(tidb_datatype::FieldTypeFlags::NO_DEFAULT_VALUE)
        {
            match &column.default_value {
                Some(tidb_table::column_default::ColumnDefault::Value(Datum::Null)) => {
                    if column.read().field_type.code() == tidb_datatype::FieldTypeCode::Timestamp {
                        clause.push_str(" NULL");
                    }
                    clause.push_str(" DEFAULT NULL")
                }
                Some(default) => {
                    // Go quotes every non-bit LITERAL default, integers included,
                    // and prints the computed forms unquoted -- see
                    // `crate::show::show_create_default_clause` for which
                    // is which.
                    let literal = match default {
                        tidb_table::column_default::ColumnDefault::Value(value) => {
                            literal_column_default_text(
                                value,
                                column,
                                ctx.show_default_conversion_flags(),
                                &ctx.session_zone(),
                            )
                            .map_err(|_| {
                                DriverError::from(
                                    tidb_table::table_errors::ERR_GET_DEFAULT_FAILED
                                        .gen_with_stack_by_args(&[column
                                            .read()
                                            .name
                                            .original()
                                            .to_owned()
                                            .into()]),
                                )
                            })?
                            .unwrap_or_default()
                        }
                        _ => String::new(),
                    };
                    clause.push_str(&format!(
                        " DEFAULT {}",
                        crate::show::show_create_default_clause(
                            default,
                            &column.read().field_type,
                            &literal,
                        )
                    ));
                }
                None if !not_null => {
                    if column.read().field_type.code() == tidb_datatype::FieldTypeCode::Timestamp {
                        clause.push_str(" NULL");
                    }
                    clause.push_str(" DEFAULT NULL");
                }
                None => {}
            }
        }
        if column
            .read()
            .field_type
            .has_flag(tidb_datatype::FieldTypeFlags::ON_UPDATE_NOW)
        {
            clause.push_str(" ON UPDATE CURRENT_TIMESTAMP");
            let fsp = column.read().field_type.decimal();
            if fsp > 0 {
                clause.push('(');
                clause.push_str(&fsp.to_string());
                clause.push(')');
            }
        }
        if let Some(spec) = table.auto_random().filter(|spec| spec.offset == offset) {
            if spec.range_bits == 64 {
                clause.push_str(&format!(
                    " /*T![auto_rand] AUTO_RANDOM({}) */",
                    spec.shard_bits
                ));
            } else {
                clause.push_str(&format!(
                    " /*T![auto_rand] AUTO_RANDOM({}, {}) */",
                    spec.shard_bits, spec.range_bits
                ));
            }
        }
        push_column_comment(&mut clause, column);
        clauses.push(clause);
    }

    // Go `ShowCreateTable` (`show.go:1193`) emits the primary key from the
    // COLUMN only when `PKIsHandle`, because that key alone is absent from
    // `tb.Indices()`; every other primary key is printed once by the index
    // loop below.
    //
    // A common handle reaches this function from two tiers that disagree
    // about where it lives: a table loaded from a stored `TableInfo` keeps
    // a PRIMARY entry in its index list, while one configured in-process
    // records only the handle offsets. Emitting from the handle offsets
    // unconditionally therefore printed the key TWICE for the first tier --
    // a `SHOW CREATE TABLE` that is not valid SQL. Print it here only when
    // the index list does not already carry it.
    let index_carries_primary = table.indexes().iter().any(|index| index.read().primary);
    let handle_columns: Vec<usize> = match table.pk_handle_offset() {
        Some(offset) => vec![offset],
        None if index_carries_primary => Vec::new(),
        None => table.common_handle_offsets().to_vec(),
    };
    let primary_emitted_from_handles = !handle_columns.is_empty();
    if primary_emitted_from_handles {
        let columns = handle_columns
            .iter()
            .map(|offset| {
                escape_name(
                    &table.columns()[*offset].read().name.original(),
                    ansi_quotes,
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        clauses.push(format!(
            "  PRIMARY KEY ({columns}) /*T![clustered_index] CLUSTERED */"
        ));
    }

    // Go `ConstructResultOfShowCreateTable` appends the session's
    // hypothetical indexes after the public ones, sorted by name, over
    // `GetHypoIndexTableInfo`'s table: an expression part names a hidden
    // column the stored table does not hold (c09f6278deb).
    let hypo_indexes = ctx
        .hypo_indexes()
        .map(|hypo| tidb_table::tables::hypo_kv_indexes(hypo, database, table))
        .unwrap_or_default();
    let hypo_table = ctx
        .hypo_indexes()
        .and_then(|hypo| tidb_table::tables::hypo_table(hypo, database, table));
    let indexes = table
        .indexes()
        .iter()
        .map(|index| (index, false))
        .chain(hypo_indexes.iter().map(|index| (index, true)));
    for (index, is_hypo) in indexes {
        // The PRIMARY is emitted ONCE, and the block above decided which of
        // the two places does it: it prints from the handle offsets only when
        // the index list carries no PRIMARY, and otherwise leaves it to this
        // loop. So the loop skips the PRIMARY exactly when that block already
        // printed it -- and no longer on its own separate test.
        //
        // The two guards used to be written against each other rather than
        // against one fact: the block deferred whenever the index list held a
        // PRIMARY, while this loop skipped whenever the index's columns were
        // the common handle's. For a cluster-loaded common-handle table BOTH
        // were true, so neither printed and `SHOW CREATE TABLE` lost the key
        // altogether. A `pk_is_handle` table whose index list also held a
        // PRIMARY was the mirror case: neither test fired and it printed
        // TWICE.
        if index.read().primary && primary_emitted_from_handles {
            continue;
        }
        // Go `show.go`: a partial index prints its stored condition
        // (`ConditionExprString`) after the key parts.
        let condition = if is_hypo {
            None
        } else {
            table.partial_index_condition_string(index.read().id)
        };
        // Go (dcce6845eaa): a FULLTEXT index with per-column analyzers
        // prints them after each key part.
        let full_text_column_syntax = index.read().full_text_info.as_ref().is_some_and(|info| {
            let info = info.read();
            info.parser_type.is_empty()
                && info
                    .index_fields
                    .as_ref()
                    .is_some_and(|fields| !fields.is_empty())
        });
        let no_backslash_escapes = ctx.sql_mode().no_backslash_escapes;
        let table = if is_hypo {
            hypo_table.as_ref().unwrap_or(table)
        } else {
            table
        };
        let columns = index
            .column_offsets
            .iter()
            .enumerate()
            .map(|(position, offset)| {
                let mut text =
                    index_part_text(table, *offset, index.prefix_length(position), ansi_quotes);
                if full_text_column_syntax {
                    let column_id = table.columns()[*offset].read().id;
                    let full_text_info =
                        index.read().full_text_info.clone().expect("checked above");
                    let parser_specs = full_text_info
                        .read()
                        .index_fields_for_column(column_id)
                        .iter()
                        .map(|field| format_full_text_index_field(field, no_backslash_escapes))
                        .collect::<Vec<_>>();
                    text = format!("{text} WITH ({})", parser_specs.join(", "));
                }
                text
            })
            .collect::<Vec<_>>()
            .join(",");
        // Go `if idxInfo.Primary`.
        let primary = index.read().primary;
        let name = escape_name(index.read().name.original(), ansi_quotes);
        let vector_info = index.read().vector_info.clone();
        let full_text_info = index.read().full_text_info.clone();
        let inverted_info = index.read().inverted_info.is_some();
        let mut clause = if primary {
            "  PRIMARY KEY ".to_owned()
        } else if index.read().unique {
            format!("  UNIQUE KEY {name} ")
        } else if vector_info.is_some() {
            format!("  VECTOR INDEX {name}")
        } else if full_text_info.is_some() {
            format!("  FULLTEXT INDEX {name}")
        } else if inverted_info {
            format!("  COLUMNAR INDEX {name}")
        } else {
            format!("  KEY {name} ")
        };
        match &vector_info {
            Some(vector_info) => {
                let func_name = tidb_model::index::indexable_distance_metric_to_fn_name(
                    &vector_info.read().distance_metric,
                )
                .unwrap_or_default();
                clause.push_str(&format!("(({}({columns})))", func_name.to_uppercase()));
            }
            None => clause.push_str(&format!("({columns})")),
        }
        if inverted_info {
            clause.push_str(" USING INVERTED");
        }
        if let Some(full_text_info) = full_text_info.as_ref().filter(|_| !full_text_column_syntax) {
            let column_id = index
                .column_offsets
                .first()
                .map_or(0, |offset| table.columns()[*offset].read().id);
            if let Some(field) = full_text_info
                .read()
                .primary_index_field_for_column(column_id)
            {
                clause.push_str(" WITH PARSER ");
                clause.push_str(&format_full_text_index_field(&field, no_backslash_escapes));
            }
        }
        // Go `show.go`: a partial index prints its stored condition right
        // after the key parts, before the visibility and comment suffixes.
        if let Some(restored) = condition.as_deref() {
            clause.push_str(&format!(" WHERE {restored}"));
        }
        if index.read().invisible {
            clause.push_str(" /*!80000 INVISIBLE */");
        }
        if !index.read().comment.is_empty() {
            clause.push_str(" COMMENT '");
            clause.push_str(&tidb_format::output_format(&index.read().comment));
            clause.push('\'');
        }
        if is_hypo {
            clause.push_str(" /* HYPO INDEX */");
        }
        // Go `idxInfo.Primary`: the marker follows every other suffix and
        // `tableInfo.HasClusteredIndex()` decides it, which a common handle
        // satisfies; a global index's marker comes last.
        if primary {
            if table.common_handle_offsets().is_empty() {
                clause.push_str(" /*T![clustered_index] NONCLUSTERED */");
            } else {
                clause.push_str(" /*T![clustered_index] CLUSTERED */");
            }
        }
        if index.read().global {
            clause.push_str(" /*T![global_index] GLOBAL */");
        }
        clauses.push(clause);
    }

    // Go prints the referential constraints after every key, each on its own
    // line, with the `ON DELETE`/`ON UPDATE` clause only when one was
    // written. `RESTRICT` is the stored form of NO ACTION/SET DEFAULT/no
    // clause, so the three are indistinguishable here -- the one place this
    // engine's collapse of them is visible.
    for foreign_key in table.meta().read().foreign_keys.iter_deref() {
        let foreign_key = foreign_key.read();
        if foreign_key.state != tidb_model::SchemaState::PUBLIC {
            continue;
        }
        let columns = foreign_key
            .cols
            .snapshot()
            .iter()
            .map(|name| escape_name(name.original(), ansi_quotes))
            .collect::<Vec<_>>()
            .join(",");
        let referenced = foreign_key
            .ref_cols
            .snapshot()
            .iter()
            .map(|name| escape_name(name.original(), ansi_quotes))
            .collect::<Vec<_>>()
            .join(",");
        // Go `pkg/executor/show.go`: the referenced table is qualified with
        // its SCHEMA only when that schema differs from the one holding this
        // table (`fk.RefSchema.L != "" && fk.RefSchema.L != dbName.L`).
        // Without this a cross-schema constraint printed back as a
        // same-schema one, which is a `SHOW CREATE TABLE` output no server
        // could replay into the table it came from.
        let target = if foreign_key.ref_schema.original().is_empty()
            || foreign_key.ref_schema.original().go_lower_eq(database)
        {
            escape_name(foreign_key.ref_table.original(), ansi_quotes)
        } else {
            format!(
                "{}.{}",
                escape_name(foreign_key.ref_schema.original(), ansi_quotes),
                escape_name(foreign_key.ref_table.original(), ansi_quotes)
            )
        };
        let mut clause = format!(
            "  CONSTRAINT {} FOREIGN KEY ({columns}) REFERENCES {target} ({referenced})",
            escape_name(foreign_key.name.original(), ansi_quotes),
        );
        if foreign_key.on_delete != 0 {
            clause.push_str(&format!(
                " ON DELETE {}",
                tidb_ast::ReferOptionType::from(foreign_key.on_delete).sql()
            ));
        }
        if foreign_key.on_update != 0 {
            clause.push_str(&format!(
                " ON UPDATE {}",
                tidb_ast::ReferOptionType::from(foreign_key.on_update).sql()
            ));
        }
        if foreign_key.version < tidb_model::table::FK_VERSION1 {
            clause.push_str(" /* FOREIGN KEY INVALID */");
        }
        clauses.push(clause);
    }

    // Go emits public CHECK constraints after every foreign key. The stored
    // expression is already normalized by DDL; SHOW adds one parenthesis
    // pair for CHECK and another around the expression itself.
    for constraint in table
        .constraints()
        .iter()
        .filter(|constraint| constraint.state == tidb_model::SchemaState::PUBLIC)
    {
        let mut clause = format!(
            "  CONSTRAINT {} CHECK (({}))",
            escape_name(constraint.name.original(), ansi_quotes),
            constraint.expr_string
        );
        if !constraint.enforced {
            clause.push_str(" /*!80016 NOT ENFORCED */");
        }
        clauses.push(clause);
    }

    out.push_str(&clauses.join(",\n"));
    // Go `ConstructResultOfShowCreateTable` (`executor/show.go:1407-1413`):
    // when no default collation was found for the charset, or the collation
    // is `binary` (MySQL-5.7 compatibility, upstream #15633), the COLLATE
    // part is omitted entirely.
    out.push_str("\n) ENGINE=InnoDB");
    // Go prints the attribute between ENGINE and the charset, as the
    // `STORAGE_CLASS` sugar when that loses nothing.
    let engine_attribute = table.engine_attribute();
    if !engine_attribute.is_empty() {
        match tidb_ddl_build::storage_class::get_simple_table_storage_class_for_show_create(
            &engine_attribute,
        )? {
            Some(tier) => out.push_str(&format!(" STORAGE_CLASS='{tier}'")),
            None => out.push_str(&format!(
                " ENGINE_ATTRIBUTE='{}'",
                tidb_format::output_format(&engine_attribute)
            )),
        }
    }
    if table_charset.collation.name() == "binary" {
        out.push_str(&format!(
            " DEFAULT CHARSET={}",
            table_charset.charset.name(),
        ));
    } else {
        out.push_str(&format!(
            " DEFAULT CHARSET={} COLLATE={}",
            table_charset.charset.name(),
            table_charset.collation.name()
        ));
    }
    // Go `ShowCreateTable` (`executor/show.go:1373-1375`): the compression
    // setting, printed before the auto-increment option when non-empty.
    if !table.compression().is_empty() {
        out.push_str(&format!(" COMPRESSION='{}'", table.compression()));
    }
    // Go `ShowCreateTable` (`executor/show.go:1383-1387`): the MySQL-compatible
    // ungated `AUTO_INCREMENT=%d`, printed when the table has an auto-increment
    // column and the allocator's next value exceeds 1 (fresh tables with no
    // inserts print nothing).
    if let Some(next) = with_allocators
        .then(|| table.next_auto_increment_for_show(Some(ctx as &dyn tidb_tblctx::MutateContext)))
        .transpose()
        .map_err(|e| DriverError::from(tidb_terror::MysqlError::unknown(e.0)))?
        .flatten()
        .filter(|next| *next > 1)
    {
        out.push_str(&format!(" AUTO_INCREMENT={next}"));
    }
    // Go `ShowCreateTable`: printed only when the table set one.
    if table.auto_id_cache() != 0 {
        out.push_str(&format!(
            " /*T![auto_id_cache] AUTO_ID_CACHE={} */",
            table.auto_id_cache()
        ));
    }
    if let Some(base) = with_allocators
        .then(|| table.next_auto_random_for_show())
        .transpose()
        .map_err(|e| DriverError::from(tidb_terror::MysqlError::unknown(e.0)))?
        .flatten()
        .filter(|base| *base > 1)
    {
        out.push_str(&format!(" /*T![auto_rand_base] AUTO_RANDOM_BASE={base} */"));
    }
    // Go `ShowCreateTable` (`executor/show.go:1405`), in this position:
    // after `AUTO_RANDOM_BASE` and before the placement policy.
    // `PRE_SPLIT_REGIONS` shares the ONE comment rather than opening a second
    // -- it gets its own only for an `AUTO_RANDOM` table, which has no shard
    // clause to join.
    if table.shard_row_id_bits() > 0 {
        out.push_str(&format!(
            " /*T! SHARD_ROW_ID_BITS={} ",
            table.shard_row_id_bits()
        ));
        if table.pre_split_regions() > 0 {
            out.push_str(&format!("PRE_SPLIT_REGIONS={} ", table.pre_split_regions()));
        }
        out.push_str("*/");
    }
    // Go `ConstructResultOfShowCreateTable` (`executor/show.go:1452-1454`):
    // an AUTO_RANDOM table (no SHARD_ROW_ID_BITS clause to join) still prints
    // its own comment when the DDL pre-split regions.
    if table.auto_random().is_some() && table.pre_split_regions() > 0 {
        out.push_str(&format!(
            " /*T! PRE_SPLIT_REGIONS={} */",
            table.pre_split_regions()
        ));
    }
    // Go `ShowCreateTable` (`executor/show.go:1417`): the comment follows
    // the auto-id and shard options.
    if !table.comment().is_empty() {
        out.push_str(&format!(
            " COMMENT='{}'",
            tidb_format::output_format(table.comment())
        ));
    }
    // Go `ConstructResultOfShowCreateTable` (`executor/show.go:1421`) prints
    // the clause for every GLOBAL temporary table UNCONDITIONALLY, after the
    // comment and before the placement policy. It is unconditional because
    // nothing stores the mode: `TableInfo` has no `OnCommitDelete` field, and
    // `ON COMMIT PRESERVE ROWS` is refused at CREATE, so a global temporary
    // table in the catalog can only be a DELETE ROWS one. A local temporary
    // table prints no ON COMMIT clause at all.
    if table.temp_table_type() == tidb_model::TempTableType::GLOBAL {
        out.push_str(" ON COMMIT DELETE ROWS");
    }
    // Go `ShowCreateTable` (`executor/show.go:1425`) prints the table's own
    // policy after the comment and BEFORE the cached marker, under the same
    // `/*T![placement] ... */` feature gate a partition's uses -- so a dump
    // carrying placement still loads on a parser that does not know it.
    out.push_str(&tidb_ddl_build::table_partition::partition_placement_text(
        table.placement_policy().as_ref(),
        ansi_quotes,
    ));
    if table.is_cached() {
        out.push_str(" /* CACHED ON */");
    }
    out.push_str(&ttl_clause_text(table));
    // Go prints the affinity level after the TTL block and before the
    // partition clause.
    if let Some(affinity) = table.affinity() {
        out.push_str(&format!(" /*T![affinity] AFFINITY='{}' */", affinity.level));
    }
    out.push_str(&partition_clause_text(table, ansi_quotes));
    // Go `appendRegionSplitPolicies`: "Region split policies follow the
    // partition clause in the CREATE TABLE grammar".
    out.push_str(&region_split_text(table, ansi_quotes));
    Ok(out)
}

/// Go `appendRegionSplitPolicies` (`executor/show.go`):
/// the table's own, then each index's in index order, each on its own line
/// behind the `region_split` feature comment.
fn region_split_text(table: &crate::TableCommon, ansi_quotes: bool) -> String {
    fn bounds(policy: &tidb_model::RegionSplitPolicy) -> String {
        let values = |values: &[String]| {
            values
                .iter()
                .map(|value| split_value_text(value))
                .collect::<Vec<_>>()
                .join(", ")
        };
        format!(
            "BETWEEN ({}) AND ({}) REGIONS {}",
            policy.lower.with_visible(values),
            policy.upper.with_visible(values),
            policy.regions,
        )
    }
    let mut text = String::new();
    if let Some(policy) = table.table_split_policy() {
        text.push_str(&format!(
            "\n/*T![region_split] SPLIT {} */",
            bounds(&policy)
        ));
    }
    for index in table.indexes() {
        let Some(policy) = table.index_split_policy(index.read().id) else {
            continue;
        };
        // "the primary key branch of the region split policy grammar does
        // not accept an index name".
        let target = if index.read().name.original() == "PRIMARY" {
            "PRIMARY KEY".to_owned()
        } else {
            format!(
                "INDEX {}",
                escape_name(index.read().name.original(), ansi_quotes)
            )
        };
        text.push_str(&format!(
            "\n/*T![region_split] SPLIT {target} {} */",
            bounds(&policy),
        ));
    }
    text
}

/// Go `formatSplitValue`: re-parses the stored bound as `select <value>` and
/// prints the field through the server parser driver's `ExprNode.Format`,
/// whose string literal is single-quoted (`WrapInSingleQuotes`) with no
/// charset introducer -- the restored `_UTF8MB4'a'` prints `'a'`.
fn split_value_text(value: &str) -> String {
    fn format(expr: &tidb_ast::Expr) -> String {
        match expr {
            tidb_ast::Expr::String(value) | tidb_ast::Expr::CharsetString { value, .. } => {
                String::from_utf8_lossy(&tidb_datatype::wrap_in_single_quotes(value.as_bytes()))
                    .into_owned()
            }
            tidb_ast::Expr::Unary(tidb_ast::UnaryOp::Minus, inner) => format!("-{}", format(inner)),
            other => other.format(),
        }
    }
    let Ok(tidb_ast::Stmt::Query(query)) = tidb_parser::parse(&format!("select {value}")) else {
        return value.to_owned();
    };
    let tidb_ast::QueryStmt::Select(select) = query.as_ref() else {
        return value.to_owned();
    };
    match select.fields.fields().first() {
        Some(tidb_ast::SelectField::Expr { expr, .. }) => format(expr),
        _ => value.to_owned(),
    }
}

/// Go `ShowCreateTable`'s `TTLInfo` block (`executor/show.go:1510`): three
/// separately gated clauses, each behind the `ttl` feature comment so a
/// dumped definition still loads on a parser that does not know the syntax.
///
/// The three are always printed together and always all three -- Go writes
/// `TTL_ENABLE` and `TTL_JOB_INTERVAL` unconditionally once there is a
/// `TTLInfo`, rather than only when they were written -- which is why a table
/// created with `TTL=` alone prints `TTL_ENABLE='ON'` and the default job
/// interval back.
fn ttl_clause_text(table: &crate::TableCommon) -> String {
    let Some(info) = table.ttl_info() else {
        return String::new();
    };
    let unit = tidb_model::time_unit_type_keyword(info.interval_time_unit).unwrap_or_default();
    // Go's "this only happens for a table created in 6.5" fallback, where the
    // job interval had not been introduced yet.
    let job_interval = if info.job_interval.is_empty() {
        tidb_model::OLD_DEFAULT_TTL_JOB_INTERVAL
    } else {
        info.job_interval.as_str()
    };
    let mut text = format!(
        " /*T![ttl] TTL=`{}` + INTERVAL {} {} */",
        info.column_name.original().replace('`', "``"),
        info.interval_expr_str,
        unit,
    );
    text.push_str(&format!(
        " /*T![ttl] TTL_ENABLE='{}' */",
        if info.enable { "ON" } else { "OFF" }
    ));
    text.push_str(&format!(" /*T![ttl] TTL_JOB_INTERVAL='{job_interval}' */"));
    text
}

/// Go `ddl.AppendPartitionInfo`: the `PARTITION BY ...` tail, or the empty
/// string for an unpartitioned table.
///
/// The tail starts with a NEWLINE and no comma -- it follows the closing
/// paren's `COLLATE=...`, not the column list. For HASH, Go prints the
/// partition COUNT rather than the definitions whenever every partition still
/// carries its default name `p{i}` and no comment or placement policy, which
/// is the only HASH shape this tier can build. RANGE always prints the
/// DEFINITION LIST instead, because its bounds ARE the partitioning. Both
/// captured verbatim:
///
/// ```text
/// PARTITION BY HASH (`a`) PARTITIONS 4
/// ```
///
/// ```text
/// PARTITION BY RANGE (`a`)
/// (PARTITION `p0` VALUES LESS THAN (10),
///  PARTITION `p1` VALUES LESS THAN (20),
///  PARTITION `pm` VALUES LESS THAN (MAXVALUE))
/// ```
/// Go `AppendPartitionInfo`'s `defaultPartitionDefinitions`
/// (`ddl/partition.go:5147-5159`): whether a HASH/KEY table's partitions are
/// still exactly the ones `PARTITIONS n` would generate.
fn hash_definitions_are_default(
    definitions: &[tidb_model::partition::PartitionDefinition],
) -> bool {
    definitions.iter().enumerate().all(|(ordinal, definition)| {
        definition.name.original() == format!("p{ordinal}")
            && definition.comment.is_empty()
            // Go's third condition: a partition carrying a PLACEMENT POLICY
            // is not default-shaped either (`AppendPartitionInfo`), so the
            // compact `PARTITIONS n` form would lose the policy.
            && definition.placement_policy_ref.is_none()
    })
}

fn partition_clause_text(table: &crate::TableCommon, ansi_quotes: bool) -> String {
    let Some(partition) = table.partition() else {
        return String::new();
    };
    let pi = table
        .meta()
        .read()
        .get_partition_info()
        .expect("a partitioned table carries its PartitionInfo");
    let pi = pi.read();
    let definitions = pi.definitions.snapshot();
    let head = format!("\nPARTITION BY {} ({})", partition.kind.sql(), pi.expr);
    let defs = || {
        tidb_ddl_build::table_partition::append_partition_defs(
            &definitions,
            &partition.kind,
            ansi_quotes,
        )
    };
    // Go `writeColumnListToBuffer` escapes each partition column by the
    // session's sql_mode.
    let column_list = || {
        partition
            .dependencies
            .iter()
            .map(|name| escape_name(name, ansi_quotes))
            .collect::<Vec<_>>()
            .join(",")
    };
    match &partition.kind {
        // Go `AppendPartitionInfo` (`ddl/partition.go:5147-5171`): HASH and
        // KEY print the COMPACT `PARTITIONS n` form only when every partition
        // is still the one Go would have generated -- named `p<i>`, with no
        // comment and no placement ref. As soon as one partition was named or
        // commented, the whole definition list is printed instead, because the
        // compact form cannot express it.
        //
        // Printing `PARTITIONS n` unconditionally lost the written names and
        // any comments from `SHOW CREATE TABLE`, so the DDL it produced built
        // a DIFFERENT table from the one it described.
        crate::PartitionKind::Hash | crate::PartitionKind::Key => {
            let head = if matches!(partition.kind, crate::PartitionKind::Key) {
                // Go `writeColumnListToBuffer` (`ddl/partition.go:5125`)
                // emits NOTHING when the column list was filled in from the
                // primary key, so `PARTITION BY KEY ()` reads back as
                // written and re-creating it resolves the key again.
                let columns = if pi.is_empty_columns {
                    String::new()
                } else {
                    column_list()
                };
                format!("\nPARTITION BY KEY ({columns})")
            } else {
                head.clone()
            };
            if hash_definitions_are_default(&definitions) {
                format!("{head} PARTITIONS {}", definitions.len())
            } else {
                format!("{head}{}", defs())
            }
        }
        crate::PartitionKind::Range { .. } | crate::PartitionKind::List { .. } => {
            format!("{head}{}", defs())
        }
        // Go prints ` COLUMNS(` for the typed forms, with MySQL's two spaces
        // after LIST (`ddl/partition.go:5185`).
        crate::PartitionKind::RangeColumns { .. } | crate::PartitionKind::ListColumns { .. } => {
            format!(
                "\nPARTITION BY {} COLUMNS({}){}",
                partition.kind.sql(),
                column_list(),
                defs()
            )
        }
        // Go `AppendPartitionInfo` has no NONE special case: `Columns` is
        // empty, so it takes the `else` branch and prints
        // `PARTITION BY NONE (<Expr>)` with the definition list.
        crate::PartitionKind::None => format!("{head}{}", defs()),
    }
}

/// The ` CHARACTER SET x COLLATE y` tail a column clause carries when its own
/// charset/collation differs from the table's default.
///
/// Matching the table is not on its own enough to omit the collation. Go
/// `pkg/executor/show.go` has a second reason to print it, in the `else` of
/// the table comparison: when the column collation equals the table's but is
/// NOT the charset's own default (`charset.GetDefaultCollation`), the name is
/// printed anyway, because re-reading the clause without it would resolve to
/// that default and give a DIFFERENT column. `utf8mb4` defaults to
/// `utf8mb4_bin` here, so every `COLLATE=utf8mb4_general_ci` table used to
/// print columns whose comparison semantics the printed statement did not
/// reproduce.
fn column_charset_clause(
    field_type: &tidb_datatype::FieldType,
    table: crate::TableCharset,
) -> String {
    if !field_type.has_charset() {
        return String::new();
    }
    let charset = field_type.charset_name();
    let collation = field_type.collation_name();
    if charset != table.charset.name() {
        format!(" CHARACTER SET {charset} COLLATE {collation}")
    } else if collation != table.collation.name()
        || collation != field_type.charset().default_collation().name()
    {
        format!(" COLLATE {collation}")
    } else {
        String::new()
    }
}

/// Go `formatFullTextIndexField` / `formatFullTextDelimiter` (dcce6845eaa),
/// pinned by `index_full_text_ddl_test.go`'s SHOW CREATE text.
#[cfg(test)]
mod full_text_index_field_tests {
    use super::format_full_text_index_field;
    use tidb_model::index::{
        full_text_parser_type, FullTextIndexFieldInfo, FullTextIndexFieldOption,
        FullTextNgramOption, FullTextPathHierarchyOption,
    };

    fn field(analyzer_type: &str) -> FullTextIndexFieldInfo {
        FullTextIndexFieldInfo {
            column_id: 1,
            index_field_option: FullTextIndexFieldOption {
                analyzer_type: analyzer_type.to_owned(),
                enable_bm25: true,
                ..FullTextIndexFieldOption::default()
            },
        }
    }

    #[test]
    fn formats_each_analyzer_like_go() {
        assert_eq!(
            format_full_text_index_field(&field(full_text_parser_type::STANDARD_V1), false),
            "STANDARD"
        );
        assert_eq!(
            format_full_text_index_field(&field(full_text_parser_type::EXACT_VALUE_V1), false),
            "EXACT"
        );
        assert_eq!(
            format_full_text_index_field(&field("BOGUS"), false),
            "INVALID"
        );

        let mut ngram = field(full_text_parser_type::NGRAM_V1);
        // Without stored options, the defaults print.
        assert_eq!(
            format_full_text_index_field(&ngram, false),
            "NGRAM(MIN_GRAM = 3, MAX_GRAM = 3, GRANULARITY = 'word')"
        );
        ngram.index_field_option.ngram = Some(Box::new(FullTextNgramOption {
            min_gram: 2,
            max_gram: 4,
            granularity: "WORD".to_owned(),
            lower_case: true,
        }));
        assert_eq!(
            format_full_text_index_field(&ngram, false),
            "NGRAM(MIN_GRAM = 2, MAX_GRAM = 4, GRANULARITY = 'word')"
        );
        ngram.index_field_option.ngram.as_mut().unwrap().granularity = "CHAR".to_owned();
        ngram.index_field_option.ngram.as_mut().unwrap().lower_case = false;
        assert_eq!(
            format_full_text_index_field(&ngram, false),
            "NGRAM(MIN_GRAM = 2, MAX_GRAM = 4, GRANULARITY = 'char', LOWER_CASE = FALSE)"
        );

        let mut path = field(full_text_parser_type::PATH_HIERARCHY_V1);
        assert_eq!(
            format_full_text_index_field(&path, false),
            "PATH_HIERARCHY(DELIMITER = '/')"
        );
        path.index_field_option.path_hierarchy = Some(Box::new(FullTextPathHierarchyOption {
            delimiter: ".".to_owned(),
        }));
        assert_eq!(
            format_full_text_index_field(&path, false),
            "PATH_HIERARCHY(DELIMITER = '.')"
        );
        // Go `format.OutputFormat` doubles a quote and escapes a newline;
        // NO_BACKSLASH_ESCAPES only doubles the quote.
        path.index_field_option
            .path_hierarchy
            .as_mut()
            .unwrap()
            .delimiter = "'\n".to_owned();
        assert_eq!(
            format_full_text_index_field(&path, false),
            "PATH_HIERARCHY(DELIMITER = '''\\n')"
        );
        assert_eq!(
            format_full_text_index_field(&path, true),
            "PATH_HIERARCHY(DELIMITER = '''\n')"
        );
    }
}
