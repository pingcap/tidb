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

//! Typed partition fragments shared by CREATE TABLE and ALTER TABLE.

use super::*;
use tidb_lexer::kw;
use tidb_ast::{
    AddPartitionSpec, AlterPartitionAction, Expr, NodeBox, PartitionDefinition,
    PartitionDefinitionClause, PartitionIndexUpdate, PartitionInterval, PartitionMaintenanceOp,
    PartitionMethod, PartitionType, PartitionValue, SubPartitionDefinition, TablePartitioning,
};

/// Direct source-shaped translation of Go's `parsePartitionOptions`.  CREATE
/// TABLE owns this construction payload; ALTER actions only reuse individual
/// definitions below.
pub(super) fn parse_partition_options(parser: &mut Parser) -> PResult<TablePartitioning> {
    parser.expect_kw(kw::PARTITION)?;
    parser.expect_kw(kw::BY)?;
    let method = parse_partition_method(parser, false)?;

    let mut method = method;
    let mut partitions_written = false;
    if parser.is_kw(kw::PARTITIONS) {
        parser.bump();
        method.count = parse_partition_count(parser, "partitions")?;
        partitions_written = true;
    }

    let mut subpartition = if parser.is_kw(kw::SUBPARTITION) {
        parser.bump();
        parser.expect_kw(kw::BY)?;
        let mut method = parse_partition_method(parser, true)?;
        if parser.is_kw(kw::SUBPARTITIONS) {
            parser.bump();
            method.count = parse_partition_count(parser, "subpartitions")?;
        }
        Some(method)
    } else {
        None
    };

    let mut definitions = Vec::new();
    if parser.is_op("(") {
        parser.bump();
        if parser.is_op(")") {
            return Err(parser.err_here("partition definitions list cannot be empty"));
        }
        definitions.push(parse_partition_definition(parser, true)?);
        while parser.is_op(",") {
            parser.bump();
            definitions.push(parse_partition_definition(parser, true)?);
        }
        parser.expect_op(")")?;
    }

    let mut update_indexes = Vec::new();
    if parser.is_kw(kw::UPDATE) {
        parser.bump();
        parser.expect_kw(kw::INDEXES)?;
        parser.expect_op("(")?;
        loop {
            let name = parser.parse_ident_like_name()?;
            let global = if parser.is_kw(kw::GLOBAL) {
                parser.bump();
                true
            } else {
                parser.expect_kw(kw::LOCAL)?;
                false
            };
            update_indexes.push(PartitionIndexUpdate { name, global });
            if !parser.is_op(",") {
                break;
            }
            parser.bump();
        }
        parser.expect_op(")")?;
    }

    validate_partitioning(
        &mut method,
        &mut subpartition,
        &definitions,
        partitions_written,
        parser,
    )?;
    Ok(TablePartitioning {
        method,
        subpartition,
        definitions,
        update_indexes,
    })
}

fn parse_partition_method(parser: &mut Parser, subpartition: bool) -> PResult<PartitionMethod> {
    let linear = if parser.is_kw(kw::LINEAR) {
        parser.bump();
        true
    } else {
        false
    };
    let kind = if parser.is_kw(kw::HASH) {
        parser.bump();
        PartitionType::HASH
    } else if parser.is_kw(kw::KEY) {
        parser.bump();
        PartitionType::KEY
    } else if !subpartition && parser.is_kw(kw::RANGE) {
        parser.bump();
        PartitionType::RANGE
    } else if !subpartition && parser.is_kw(kw::LIST) {
        parser.bump();
        PartitionType::LIST
    } else if !subpartition && parser.is_kw(kw::SYSTEM_TIME) {
        parser.bump();
        PartitionType::SYSTEM_TIME
    } else if subpartition {
        return Err(parser.err_here("only HASH/KEY partitions are supported for subpartitions"));
    } else {
        return Err(parser.err_here("expected partition method"));
    };
    let mut method = PartitionMethod {
        kind,
        linear,
        expr: None,
        columns: Vec::new(),
        key_algorithm: None,
        unit: None,
        limit: 0,
        count: 0,
        interval: None,
    };
    match kind {
        PartitionType::HASH => method.expr = Some(parse_partition_expr(parser)?),
        PartitionType::KEY => {
            if parser.is_kw(kw::ALGORITHM) {
                parser.bump();
                if parser.is_op("=") || parser.is_op(":=") {
                    parser.bump();
                } else {
                    return Err(parser.err_here("expected '=' or ':=' after KEY ALGORITHM"));
                }
                let algorithm = parse_partition_count(parser, "KEY ALGORITHM")?;
                if !(1..=2).contains(&algorithm) {
                    // Go `p.syntaxError(0)`: ErrSyntax (1149).
                    return Err(parser.err_coded(&crate::parser_errors::ERR_SYNTAX, "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use"));
                }
                method.key_algorithm = Some(algorithm);
            }
            method.columns = parse_partition_columns(parser, false)?;
        }
        PartitionType::RANGE | PartitionType::LIST => {
            if parser.is_kw(kw::COLUMNS) || parser.is_kw(kw::FIELDS) {
                parser.bump();
                method.columns = parse_partition_columns(parser, true)?;
            } else {
                method.expr = Some(parse_partition_expr(parser)?);
            }
            if kind == PartitionType::RANGE && parser.is_kw(kw::INTERVAL) {
                let interval_start = parser.peek().offset;
                parser.bump();
                parser.expect_op("(")?;
                let expr = parser.parse_expr(prec::NONE)?;
                let unit = if !parser.is_op(")") {
                    Some(parser.parse_bare_time_unit()?)
                } else {
                    None
                };
                parser.expect_op(")")?;
                let first_range_end = if parser.is_kw(kw::FIRST) {
                    Some(parse_partition_less_than_bound(parser, "FIRST")?)
                } else {
                    None
                };
                let last_range_end = if parser.is_kw(kw::LAST) {
                    Some(parse_partition_less_than_bound(parser, "LAST")?)
                } else {
                    None
                };
                if first_range_end.is_some() && last_range_end.is_none() {
                    return Err(
                        parser.err_here("FIRST PARTITION must be followed by LAST PARTITION")
                    );
                }
                let null_partition = if parser.is_kw(kw::NULL) {
                    parser.bump();
                    parser.expect_kw(kw::PARTITION)?;
                    true
                } else {
                    false
                };
                let maxvalue_partition = if parser.is_kw(kw::MAXVALUE) {
                    parser.bump();
                    parser.expect_kw(kw::PARTITION)?;
                    true
                } else {
                    false
                };
                let interval_end = parser.peek().offset;
                let mut interval = tidb_ast::NodeBox::new(PartitionInterval {
                    expr,
                    unit,
                    first_range_end,
                    last_range_end,
                    null_partition,
                    maxvalue_partition,
                });
                if interval_end > interval_start {
                    let (encoding, text) =
                        parser.source_text(&parser.source[interval_start..interval_end]);
                    interval.set_text(encoding, text);
                }
                interval.set_origin_text_position(interval_start);
                method.interval = Some(interval);
            }
        }
        PartitionType::SYSTEM_TIME => {
            if parser.is_kw(kw::INTERVAL) {
                parser.bump();
                method.expr = Some(parser.parse_expr(prec::NONE)?);
                method.unit = Some(parser.parse_bare_time_unit()?);
            }
            if parser.is_kw(kw::LIMIT) {
                parser.bump();
                // Go uses `parseUint64` here rather than the `PARTITIONS`
                // non-zero validator, so zero remains a representable source
                // value even though it restores as absence.
                method.limit = parse_partition_uint(parser, "SYSTEM_TIME LIMIT")?;
            }
            if method.expr.is_some() && method.limit > 0 {
                return Err(
                    parser.err_here("SYSTEM_TIME partition cannot have both INTERVAL and LIMIT")
                );
            }
        }
        // `kind` was just produced from the keyword vocabulary above, so no
        // other value reaches here; `PartitionTypeNone` in particular is not a
        // method any source text can spell.
        _ => return Err(parser.err_here("expected partition method")),
    }
    Ok(method)
}

fn parse_partition_expr(parser: &mut Parser) -> PResult<Expr> {
    parser.expect_op("(")?;
    if parser.is_op(")") {
        return Err(parser.err_here("invalid empty partition expression"));
    }
    let expr = parser.parse_expr(prec::NONE)?;
    if !is_valid_partition_expr(&expr) {
        return Err(parser.err_here("invalid partition expression"));
    }
    parser.expect_op(")")?;
    Ok(expr)
}

fn parse_partition_columns(parser: &mut Parser, non_empty: bool) -> PResult<Vec<tidb_ast::NamePath>> {
    parser.expect_op("(")?;
    let mut columns = Vec::new();
    if !parser.is_op(")") {
        columns.push(parser.parse_column_name_path()?);
        while parser.is_op(",") {
            parser.bump();
            columns.push(parser.parse_column_name_path()?);
        }
    }
    parser.expect_op(")")?;
    if non_empty && columns.is_empty() {
        return Err(parser.err_here("COLUMNS partition requires at least one column"));
    }
    Ok(columns)
}

fn parse_partition_count(parser: &mut Parser, what: &str) -> PResult<u64> {
    let count = parse_partition_uint(parser, what)?;
    // Go's parser rejects a written zero itself with `ast.ErrNoParts`
    // (`ddl_partition_parser.go`), for PARTITIONS and SUBPARTITIONS alike;
    // the DDL layer's own `checkNoHashPartitions` remains only as a
    // defensive check no SQL text can reach.
    if count == 0 {
        // Go `ast.ErrNoParts`: [ddl:1504], raised by the grammar action.
        return Err(parser.err_coded(
            &tidb_ast::ast_errors::ERR_NO_PARTS,
            &format!("Number of {what} = 0 is not an allowed value"),
        ));
    }
    Ok(count)
}

fn parse_partition_uint(parser: &mut Parser, what: &str) -> PResult<u64> {
    let token = parser.peek().clone();
    if token.kind != TokenKind::IntLit {
        return Err(parser.err_here(&format!("expected {what} count")));
    }
    parser.bump();
    token
        .text
        .parse::<u64>()
        .map_err(|_| parser.err_here(&format!("{what} count out of range")))
}

fn parse_partition_less_than_bound(parser: &mut Parser, position: &str) -> PResult<Expr> {
    parser.expect_kw(position)?;
    parser.expect_kw(kw::PARTITION)?;
    parser.expect_kw(kw::LESS)?;
    parser.expect_kw(kw::THAN)?;
    parse_parenthesized_partition_bound(parser)
}

fn parse_partition_less_than_bound_with_source(
    parser: &mut Parser,
    position: &str,
    start: usize,
) -> PResult<NodeBox<Expr>> {
    parser.expect_kw(position)?;
    parser.expect_kw(kw::PARTITION)?;
    parser.expect_kw(kw::LESS)?;
    parser.expect_kw(kw::THAN)?;
    let expr = parse_parenthesized_partition_bound(parser)?;
    let end = parser.peek().offset;
    let mut bound = NodeBox::new(expr);
    if end > start && end <= parser.source.len() {
        bound.set_text(None, &parser.source.as_bytes()[start..end]);
    }
    bound.set_origin_text_position(start);
    Ok(bound)
}

fn parse_parenthesized_partition_bound(parser: &mut Parser) -> PResult<Expr> {
    parser.expect_op("(")?;
    let expr = parser.parse_expr(prec::NONE)?;
    parser.expect_op(")")?;
    Ok(expr)
}

fn validate_partitioning(
    method: &mut PartitionMethod,
    subpartition: &mut Option<PartitionMethod>,
    definitions: &[PartitionDefinition],
    partitions_written: bool,
    parser: &Parser<'_>,
) -> PResult<()> {
    if !definitions.is_empty() {
        if method.count != 0 && method.count != definitions.len() as u64 {
            return Err(parser.err_here("partition count does not match definitions"));
        }
        method.count = definitions.len() as u64;
    }
    match method.kind {
        // An OMITTED `PARTITIONS` means one partition; a WRITTEN zero is a
        // parse error above, so this arm only ever sees the omitted form.
        PartitionType::HASH | PartitionType::KEY if method.count == 0 && !partitions_written => {
            method.count = 1;
        }
        PartitionType::RANGE | PartitionType::LIST
            if method.interval.is_none() && definitions.is_empty() =>
        {
            let kind = match method.kind {
                PartitionType::RANGE => "RANGE",
                PartitionType::LIST => "LIST",
                _ => unreachable!(),
            };
            return Err(parser.err_here(&format!(
                "[ddl:1492]For {kind} partitions each partition must be defined"
            )));
        }
        PartitionType::SYSTEM_TIME if definitions.len() < 2 => {
            return Err(parser.err_here("SYSTEM_TIME requires HISTORY and CURRENT partitions"));
        }
        _ => {}
    }
    for definition in definitions {
        validate_definition(method, definition, parser)?;
    }
    let sub_counts: Vec<usize> = definitions
        .iter()
        .map(|definition| definition.sub_partitions.len())
        .collect();
    if let Some(subpartition) = subpartition {
        if let Some(first) = sub_counts.first() {
            if sub_counts.iter().any(|count| count != first) {
                return Err(parser.err_here("subpartition counts differ"));
            }
            if *first != 0 && subpartition.count != 0 && subpartition.count != *first as u64 {
                return Err(parser.err_here("subpartition count does not match definitions"));
            }
            if *first != 0 {
                subpartition.count = *first as u64;
            }
        }
    } else if sub_counts.iter().any(|count| *count != 0) {
        return Err(parser.err_here("subpartition definitions require SUBPARTITION BY"));
    }
    Ok(())
}

fn validate_definition(
    method: &PartitionMethod,
    definition: &PartitionDefinition,
    parser: &Parser<'_>,
) -> PResult<()> {
    // `PartitionType` is a value-preserving newtype, so its named constants
    // are ordinary constant patterns: they need the kind by value, not by
    // reference.
    match (method.kind, &definition.clause) {
        (PartitionType::HASH | PartitionType::KEY, PartitionDefinitionClause::None) => Ok(()),
        (PartitionType::RANGE, PartitionDefinitionClause::LessThan(values)) => {
            // Go `PartitionDefinitionClauseLessThan.Validate` (ast/ddl.go):
            // the grammar action calls `opt.Validate()` inside
            // `parsePartitionOptions`, so arity mismatches are PARSE errors
            // carrying the coded DDL errno, not deferred DDL-later checks.
            let columns = method.columns.len();
            if columns == 0 && values.len() != 1 {
                // Go `ErrTooManyValues.GenWithStackByArgs("RANGE")`:
                // [ddl:1657], template "%-.64s" -> "RANGE".
                return Err(parser.err_coded(
                    &tidb_ast::ast_errors::ERR_TOO_MANY_VALUES,
                    "Cannot have more than one value for this type of RANGE partitioning",
                ));
            }
            if columns > 0 && values.len() != columns {
                // Go `ErrPartitionColumnList`: [ddl:1653].
                return Err(parser.err_coded(
                    &tidb_ast::ast_errors::ERR_PARTITION_COLUMN_LIST,
                    "Inconsistency in usage of column lists for partitioning",
                ));
            }
            Ok(())
        }
        (PartitionType::LIST, PartitionDefinitionClause::In(values)) => {
            // Go rejects MAXVALUE inside VALUES IN at the parse level
            // (`rejectMaxValue` in `parsePartitionDef`), for every method.
            for value in values {
                if matches!(value, PartitionValue::MaxValue) {
                    return Err(parser.err_here("MAXVALUE is not valid in VALUES IN"));
                }
            }
            // Go `PartitionDefinitionClauseIn.Validate` (ast/ddl.go): every
            // VALUES IN entry maps to a row (scalar -> single-element row,
            // DEFAULT -> single-element row of DefaultExpr); shape checks run
            // here at parse time with the coded errnos.
            if values.is_empty() {
                return Ok(());
            }
            let value_len = |value: &PartitionValue| match value {
                PartitionValue::Tuple(tuple) => tuple.len(),
                _ => 1,
            };
            let is_default = |value: &PartitionValue| matches!(value, PartitionValue::Default);
            let mut expected = value_len(&values[0]);
            let mut next_index = 1;
            // OK if one of the values is DEFAULT as the only value.
            if expected == 1 && is_default(&values[0]) && values.len() > 1 {
                expected = value_len(&values[1]);
                next_index += 1;
            }
            for value in &values[next_index..] {
                if value_len(value) != expected {
                    if value_len(value) == 1 && is_default(value) {
                        continue;
                    }
                    // Go `ErrPartitionColumnList`: [ddl:1653].
                    return Err(parser.err_coded(
                        &tidb_ast::ast_errors::ERR_PARTITION_COLUMN_LIST,
                        "Inconsistency in usage of column lists for partitioning",
                    ));
                }
            }
            let columns = method.columns.len();
            if columns == 0 && expected != 1 {
                // Go `ErrRowSinglePartitionField`: [ddl:1658].
                return Err(parser.err_coded(
                    &tidb_ast::ast_errors::ERR_ROW_SINGLE_PARTITION_FIELD,
                    "Row expressions in VALUES IN only allowed for multi-field column partitioning",
                ));
            }
            if columns > 0 && expected != columns {
                if values.len() == 1 && expected == 1 && is_default(&values[0]) {
                    // Only one value, which is DEFAULT, which is OK.
                    return Ok(());
                }
                // Go `ErrPartitionColumnList`: [ddl:1653].
                return Err(parser.err_coded(
                    &tidb_ast::ast_errors::ERR_PARTITION_COLUMN_LIST,
                    "Inconsistency in usage of column lists for partitioning",
                ));
            }
            Ok(())
        }
        (PartitionType::LIST, PartitionDefinitionClause::Default) => Ok(()),
        (PartitionType::SYSTEM_TIME, PartitionDefinitionClause::History { .. }) => Ok(()),
        // The rest of Go's `Validate` matrix (ast/ddl.go), each a coded DDL
        // terror the grammar action appends.
        (_, PartitionDefinitionClause::LessThan(_)) => Err(parser.err_coded(
            &tidb_ast::ast_errors::ERR_PARTITION_WRONG_VALUES,
            "Only RANGE PARTITIONING can use VALUES LESS THAN in partition definition",
        )),
        (_, PartitionDefinitionClause::In(_) | PartitionDefinitionClause::Default) => {
            Err(parser.err_coded(
                &tidb_ast::ast_errors::ERR_PARTITION_WRONG_VALUES,
                "Only LIST PARTITIONING can use VALUES IN in partition definition",
            ))
        }
        (_, PartitionDefinitionClause::History { .. }) => Err(parser.err_coded(
            &tidb_ast::ast_errors::ERR_WRONG_PARTITION_TYPE_EXPECTED_SYSTEM_TIME,
            "Wrong partitioning type, expected type: `SYSTEM_TIME`",
        )),
        (PartitionType::RANGE, PartitionDefinitionClause::None) => Err(parser.err_coded(
            &tidb_ast::ast_errors::ERR_PARTITION_REQUIRES_VALUES,
            "Syntax : RANGE PARTITIONING requires definition of VALUES LESS THAN for each partition",
        )),
        (PartitionType::LIST, PartitionDefinitionClause::None) => Err(parser.err_coded(
            &tidb_ast::ast_errors::ERR_PARTITION_REQUIRES_VALUES,
            "Syntax : LIST PARTITIONING requires definition of VALUES IN for each partition",
        )),
        (PartitionType::SYSTEM_TIME, PartitionDefinitionClause::None) => Err(parser.err_coded(
            &tidb_ast::ast_errors::ERR_SYSTEM_VERSIONING_WRONG_PARTITIONS,
            "Wrong Partitions: must have at least one HISTORY and exactly one last CURRENT",
        )),
        _ => Err(parser.err_here("partition definition clause does not match partition method")),
    }
}

/// Recognizes every partition-owned `ALTER TABLE` action before consuming a
/// token. `None` is therefore a strict no-op for the outer DDL dispatcher.
pub(super) fn parse_alter_partition_action(
    parser: &mut Parser,
) -> PResult<Option<AlterPartitionAction>> {
    if let Some(action) = super::alter::repartition::parse(parser)? {
        return Ok(Some(action));
    }
    if parser.is_kw(kw::DROP) && parser.is_kw_at(1, kw::FIRST) {
        parser.bump();
        let start = parser.peek().offset;
        let expr = parse_partition_less_than_bound_with_source(parser, "FIRST", start)?;
        let if_exists = if parser.is_kw(kw::IF) {
            parser.bump();
            parser.expect_kw(kw::EXISTS)?;
            true
        } else {
            false
        };
        if parser.is_kw(kw::FIRST) {
            let start = parser.peek().offset;
            let expr = parse_partition_less_than_bound_with_source(parser, "FIRST", start)?;
            return Ok(Some(AlterPartitionAction::MergeFirstPartitionLessThan {
                expr,
            }));
        }
        return Ok(Some(AlterPartitionAction::FirstPartitionLessThan {
            expr,
            if_exists,
        }));
    }
    if parser.is_kw(kw::FIRST) {
        let start = parser.peek().offset;
        let expr = parse_partition_less_than_bound_with_source(parser, "FIRST", start)?;
        let if_exists = if parser.is_kw(kw::IF) {
            parser.bump();
            parser.expect_kw(kw::EXISTS)?;
            true
        } else {
            false
        };
        return Ok(Some(AlterPartitionAction::FirstPartitionLessThan {
            expr,
            if_exists,
        }));
    }
    if parser.is_kw(kw::LAST) {
        let start = parser.peek().offset;
        let expr = parse_partition_less_than_bound_with_source(parser, "LAST", start)?;
        let no_write_to_binlog = parse_no_write_to_binlog(parser);
        warn_no_write_to_binlog(parser, no_write_to_binlog);
        return Ok(Some(AlterPartitionAction::LastPartitionLessThan {
            expr,
            no_write_to_binlog,
        }));
    }
    if parser.is_kw(kw::MERGE) && parser.is_kw_at(1, kw::FIRST) {
        let start = parser.peek().offset;
        parser.bump();
        let expr = parse_partition_less_than_bound_with_source(parser, "FIRST", start)?;
        return Ok(Some(AlterPartitionAction::MergeFirstPartitionLessThan {
            expr,
        }));
    }
    // Direct Go `parseAlterPartition` transition. ATTRIBUTES and placement
    // policy have distinct Go spec kinds but both carry a partition target;
    // generic root table options must not claim this branch.
    if parser.is_kw(kw::PARTITION) {
        parser.bump();
        // Go master: PARTITION Identifier AffinityPolicyLiteral. In this
        // production @p0 and 'p0' must never resolve to partition p0.
        if parser.is_word_at(1, "AFFINITY_POLICY") {
            let partition = parser.parse_name_or_keyword()?;
            let policy = parser.parse_affinity_policy_literal()?;
            return Ok(Some(AlterPartitionAction::SetAffinityPolicy {
                partition,
                policy,
                no_backslash_escapes: parser.no_backslash_escapes,
            }));
        }
        let partition = parser.parse_ident_like_name()?;
        if parser.is_kw(kw::ATTRIBUTES) {
            parser.bump();
            if parser.is_op("=") {
                parser.bump();
            }
            let attributes = if parser.is_kw(kw::DEFAULT) {
                parser.bump();
                None
            } else {
                let token = parser.peek().clone();
                if token.kind != TokenKind::Str {
                    return Err(
                        parser.err_here("expected partition ATTRIBUTES string literal or DEFAULT")
                    );
                }
                parser.bump();
                Some(parser.decode_string(&token.text))
            };
            return Ok(Some(AlterPartitionAction::SetAttributes {
                partition,
                attributes,
            }));
        }
        let Some(first_option) = parser.parse_table_option()? else {
            return Err(parser.err_here("expected partition ATTRIBUTES or table option"));
        };
        let mut options = vec![first_option];
        while let Some(option) = parser.parse_table_option()? {
            options.push(option);
        }
        return Ok(Some(AlterPartitionAction::SetOptions {
            partition,
            options,
        }));
    }
    if parser.is_kw(kw::ADD) && parser.is_kw_at(1, kw::PARTITION) {
        parser.bump();
        parser.bump();
        let if_not_exists = if parser.is_kw(kw::IF) {
            parser.bump();
            parser.expect_kw(kw::NOT)?;
            parser.expect_kw(kw::EXISTS)?;
            true
        } else {
            false
        };
        let no_write_to_binlog = parse_no_write_to_binlog(parser);
        warn_no_write_to_binlog(parser, no_write_to_binlog);
        let spec = if parser.is_kw(kw::PARTITIONS) {
            parser.bump();
            let token = parser.peek().clone();
            if token.kind != TokenKind::IntLit {
                return Err(parser.err_here("expected partition count"));
            }
            parser.bump();
            AddPartitionSpec::Count(
                token
                    .text
                    .parse::<u64>()
                    .map_err(|_| parser.err_here("partition count out of range"))?,
            )
        } else if parser.is_op("(") {
            parser.bump();
            let mut definitions = vec![parse_partition_definition(parser, false)?];
            while parser.is_op(",") {
                parser.bump();
                definitions.push(parse_partition_definition(parser, false)?);
            }
            parser.expect_op(")")?;
            AddPartitionSpec::Definitions(definitions)
        } else {
            // Go's `parseAlterAdd` accepts the empty payload.  It leaves both
            // `Num` and `PartDefinitions` at their zero values, and the AST
            // restore consequently emits the bare `ADD PARTITION` action.
            AddPartitionSpec::Count(0)
        };
        return Ok(Some(AlterPartitionAction::Add {
            if_not_exists,
            no_write_to_binlog,
            spec,
        }));
    }
    if parser.is_kw(kw::DROP) && parser.is_kw_at(1, kw::PARTITION) {
        parser.bump();
        parser.bump();
        let if_exists = if parser.is_kw(kw::IF) {
            parser.bump();
            parser.expect_kw(kw::EXISTS)?;
            true
        } else {
            false
        };
        return Ok(Some(AlterPartitionAction::Drop {
            if_exists,
            names: parse_partition_name_list(parser)?,
        }));
    }
    if parser.is_kw(kw::EXCHANGE) {
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let partition = parser.parse_ident_like_name()?;
        parser.expect_kw(kw::WITH)?;
        parser.expect_kw(kw::TABLE)?;
        let table = parser.parse_table_name()?;
        let with_validation = if parser.is_kw(kw::WITHOUT) {
            parser.bump();
            parser.expect_kw(kw::VALIDATION)?;
            false
        } else {
            if parser.is_kw(kw::WITH) {
                parser.bump();
                parser.expect_kw(kw::VALIDATION)?;
            }
            true
        };
        return Ok(Some(AlterPartitionAction::Exchange {
            partition,
            table,
            with_validation,
        }));
    }
    if parser.is_kw(kw::REORGANIZE) {
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let no_write_to_binlog = parse_no_write_to_binlog(parser);
        if is_action_end(parser) {
            return Ok(Some(AlterPartitionAction::Reorganize {
                no_write_to_binlog,
                names: Vec::new(),
                definitions: Vec::new(),
            }));
        }
        let names = parse_partition_name_list(parser)?;
        parser.expect_kw(kw::INTO)?;
        parser.expect_op("(")?;
        let mut definitions = vec![parse_partition_definition(parser, false)?];
        while parser.is_op(",") {
            parser.bump();
            definitions.push(parse_partition_definition(parser, false)?);
        }
        parser.expect_op(")")?;
        return Ok(Some(AlterPartitionAction::Reorganize {
            no_write_to_binlog,
            names,
            definitions,
        }));
    }
    if parser.is_kw(kw::COALESCE) {
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let no_write_to_binlog = parse_no_write_to_binlog(parser);
        warn_no_write_to_binlog(parser, no_write_to_binlog);
        let token = parser.peek().clone();
        if token.kind != TokenKind::IntLit {
            return Err(parser.err_here("expected partition count"));
        }
        parser.bump();
        return Ok(Some(AlterPartitionAction::Coalesce {
            no_write_to_binlog,
            count: token
                .text
                .parse::<u64>()
                .map_err(|_| parser.err_here("partition count out of range"))?,
        }));
    }
    if parser.is_kw(kw::TRUNCATE) {
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let all = parser.is_kw(kw::ALL);
        let names = if all {
            parser.bump();
            Vec::new()
        } else {
            parse_partition_name_list(parser)?
        };
        return Ok(Some(AlterPartitionAction::Truncate { all, names }));
    }
    if parser.is_kw(kw::CHECK) {
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let all = parser.is_kw(kw::ALL);
        let names = if all {
            parser.bump();
            Vec::new()
        } else {
            parse_partition_name_list(parser)?
        };
        parser.warn_near_next("The CHECK PARTITIONING clause is parsed but not implement yet.");
        return Ok(Some(AlterPartitionAction::Check { all, names }));
    }
    if parser.is_kw(kw::IMPORT) && parser.is_kw_at(1, kw::PARTITION) {
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let all = parser.is_kw(kw::ALL);
        let names = if all {
            parser.bump();
            Vec::new()
        } else {
            parse_partition_name_list(parser)?
        };
        parser.expect_kw(kw::TABLESPACE)?;
        parser.warn_near_next(
            "The IMPORT PARTITION TABLESPACE clause is parsed but ignored by all storage engines.",
        );
        return Ok(Some(AlterPartitionAction::ImportTablespace { all, names }));
    }
    if parser.is_kw(kw::DISCARD) && parser.is_kw_at(1, kw::PARTITION) {
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let all = parser.is_kw(kw::ALL);
        let names = if all {
            parser.bump();
            Vec::new()
        } else {
            parse_partition_name_list(parser)?
        };
        parser.expect_kw(kw::TABLESPACE)?;
        parser.warn_near_next(
            "The DISCARD PARTITION TABLESPACE clause is parsed but ignored by all storage engines.",
        );
        return Ok(Some(AlterPartitionAction::DiscardTablespace { all, names }));
    }
    // `SPLIT PRIMARY KEY|INDEX ...` belongs to the region-splitting parser
    // outside this partition-action envelope. Claim only the Go
    // `SPLIT MAXVALUE PARTITION` production here; consuming every `SPLIT`
    // token would steal those unrelated ALTER statements.
    if parser.is_kw(kw::SPLIT) && parser.is_kw_at(1, kw::MAXVALUE) {
        parser.bump();
        parser.expect_kw(kw::MAXVALUE)?;
        let start = parser.peek().offset;
        parser.expect_kw(kw::PARTITION)?;
        parser.expect_kw(kw::LESS)?;
        parser.expect_kw(kw::THAN)?;
        let mut expr = NodeBox::new(parse_partition_expr(parser)?);
        let end = parser.peek().offset;
        if end > start && end <= parser.source.len() {
            expr.set_text(None, &parser.source.as_bytes()[start..end]);
        }
        expr.set_origin_text_position(start);
        return Ok(Some(AlterPartitionAction::SplitMaxValuePartition { expr }));
    }
    if parser.is_kw(kw::REMOVE) && parser.is_kw_at(1, kw::PARTITIONING) {
        parser.bump();
        parser.expect_kw(kw::PARTITIONING)?;
        return Ok(Some(AlterPartitionAction::RemovePartitioning));
    }
    if parser.is_kw(kw::REBUILD) || parser.is_kw(kw::OPTIMIZE) || parser.is_kw(kw::REPAIR) {
        let operation = if parser.is_kw(kw::REBUILD) {
            PartitionMaintenanceOp::Rebuild
        } else if parser.is_kw(kw::OPTIMIZE) {
            PartitionMaintenanceOp::Optimize
        } else {
            PartitionMaintenanceOp::Repair
        };
        parser.bump();
        parser.expect_kw(kw::PARTITION)?;
        let no_write_to_binlog = parse_no_write_to_binlog(parser);
        let all = parser.is_kw(kw::ALL);
        let names = if all {
            parser.bump();
            Vec::new()
        } else {
            parse_partition_name_list(parser)?
        };
        return Ok(Some(AlterPartitionAction::Maintain {
            operation,
            no_write_to_binlog,
            all,
            names,
        }));
    }
    Ok(None)
}

fn parse_partition_definition(
    parser: &mut Parser,
    validate_partition_expr: bool,
) -> PResult<PartitionDefinition> {
    parser.expect_kw(kw::PARTITION)?;
    let name = parser.parse_non_string_ident_like_name()?;
    let clause = if parser.is_kw(kw::VALUES) {
        parser.bump();
        if parser.is_kw(kw::LESS) {
            parser.bump();
            parser.expect_kw(kw::THAN)?;
            let values = if parser.is_kw(kw::MAXVALUE) {
                parser.bump();
                vec![PartitionValue::MaxValue]
            } else {
                parser.expect_op("(")?;
                let mut values = vec![parse_partition_less_than_value(
                    parser,
                    validate_partition_expr,
                )?];
                while parser.is_op(",") {
                    parser.bump();
                    values.push(parse_partition_less_than_value(
                        parser,
                        validate_partition_expr,
                    )?);
                }
                parser.expect_op(")")?;
                values
            };
            PartitionDefinitionClause::LessThan(values)
        } else if parser.is_kw(kw::IN) {
            parser.bump();
            parser.expect_op("(")?;
            let mut values = vec![parse_partition_value(parser, true)?];
            while parser.is_op(",") {
                parser.bump();
                values.push(parse_partition_value(parser, true)?);
            }
            parser.expect_op(")")?;
            if matches!(values.as_slice(), [PartitionValue::Default]) {
                PartitionDefinitionClause::Default
            } else {
                PartitionDefinitionClause::In(values)
            }
        } else {
            return Err(parser.err_here("expected LESS THAN or IN after partition VALUES"));
        }
    } else if parser.is_kw(kw::DEFAULT) {
        parser.bump();
        PartitionDefinitionClause::Default
    } else if parser.is_kw(kw::HISTORY) || parser.is_kw(kw::CURRENT) {
        let current = parser.is_kw(kw::CURRENT);
        parser.bump();
        PartitionDefinitionClause::History { current }
    } else {
        PartitionDefinitionClause::None
    };

    let mut options = Vec::new();
    while let Some(option) = parser.parse_table_option()? {
        options.push(option);
    }
    let mut sub_partitions = Vec::new();
    if parser.is_op("(") && parser.is_kw_at(1, kw::SUBPARTITION) {
        parser.bump();
        loop {
            parser.expect_kw(kw::SUBPARTITION)?;
            let name = parser.parse_ident_like_name()?;
            let mut options = Vec::new();
            while let Some(option) = parser.parse_table_option()? {
                options.push(option);
            }
            sub_partitions.push(SubPartitionDefinition { name, options });
            if !parser.is_op(",") {
                break;
            }
            parser.bump();
        }
        parser.expect_op(")")?;
    }
    Ok(PartitionDefinition {
        name,
        clause,
        options,
        sub_partitions,
    })
}

fn parse_partition_less_than_value(
    parser: &mut Parser,
    validate_partition_expr: bool,
) -> PResult<PartitionValue> {
    if parser.is_kw(kw::MAXVALUE) {
        parser.bump();
        return Ok(PartitionValue::MaxValue);
    }
    if parser.is_kw(kw::DEFAULT) {
        return Err(parser.err_here("DEFAULT is not valid in VALUES LESS THAN"));
    }
    let expr = parser.parse_expr(prec::NONE)?;
    if validate_partition_expr && !is_valid_partition_expr(&expr) {
        Err(parser.err_here("invalid expression in VALUES LESS THAN"))
    } else {
        Ok(PartitionValue::Expr(expr))
    }
}

fn is_valid_partition_expr(expr: &Expr) -> bool {
    !matches!(
        expr,
        Expr::Unary(tidb_ast::UnaryOp::Not | tidb_ast::UnaryOp::NotKeyword, _)
            | Expr::Binary(
                tidb_ast::BinaryOp::LogicAnd
                    | tidb_ast::BinaryOp::LogicOr
                    | tidb_ast::BinaryOp::LogicXor,
                _,
                _
            )
            | Expr::In { .. }
            | Expr::Is { .. }
    )
}

pub(super) fn parse_partition_value(
    parser: &mut Parser,
    allow_default: bool,
) -> PResult<PartitionValue> {
    if parser.is_kw(kw::MAXVALUE) {
        return Err(parser.err_here("MAXVALUE is not valid in VALUES IN"));
    }
    if parser.is_kw(kw::DEFAULT) {
        if !allow_default {
            return Err(parser.err_here("DEFAULT is not valid in VALUES LESS THAN"));
        }
        parser.bump();
        return Ok(PartitionValue::Default);
    }
    if parser.is_op("(") {
        parser.bump();
        let mut values = vec![parser.parse_expr(prec::NONE)?];
        while parser.is_op(",") {
            parser.bump();
            values.push(parser.parse_expr(prec::NONE)?);
        }
        parser.expect_op(")")?;
        return Ok(PartitionValue::Tuple(values));
    }
    Ok(PartitionValue::Expr(parser.parse_expr(prec::NONE)?))
}

pub(super) fn parse_partition_name_list(parser: &mut Parser) -> PResult<Vec<String>> {
    parser.parse_ident_like_name_list()
}

pub(super) fn parse_no_write_to_binlog(parser: &mut Parser) -> bool {
    if parser.is_kw(kw::NO_WRITE_TO_BINLOG) || parser.is_kw(kw::LOCAL) {
        parser.bump();
        true
    } else {
        false
    }
}

fn warn_no_write_to_binlog(parser: &mut Parser, present: bool) {
    if present {
        parser.warn_near_next("The NO_WRITE_TO_BINLOG option is parsed but ignored for now.");
    }
}

pub(super) fn is_action_end(parser: &Parser) -> bool {
    parser.peek().kind == TokenKind::Eof || parser.is_op(";") || parser.is_op(",")
}
