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


//! Go `ddl/create_table.go`: a CREATE TABLE statement's columns, constraints
//! and options built into its `TableInfo`.

use std::borrow::Cow;
use std::collections::HashSet;

use tidb_ast::{
    CheckConstraintDefinition, CiString, ColumnDef, ColumnOption, CreateTableStmt, Expr, IndexConstraintKind,
    IndexKind, IndexOption, IndexPart, IndexType, ReferenceDef, TableConstraint, TableOption,
};
use tidb_context::WarnErr;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_hack::{GoCaseCompare, GoToLower};
use tidb_model::column::ColumnInfo;
use tidb_model::index::ColumnarIndexType;
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::{TableInfo, TABLE_INFO_VERSION5};
use tidb_model::{GoShared, GoSharedPointerSlice, PolicyRefInfo, TempTableType};
use tidb_terror::MysqlError;

use crate::table_info_build::{
    build_column_and_constraint, check_index_grammar, err_check_constraint_is_off,
    should_build_clustered_index, warn_deprecated_integer_display_width,
};

/// Go `autoid.AutoRandomIncBitsMin`.
const AUTO_RANDOM_INC_BITS_MIN: u64 = 27;

/// Go `ast.ConstraintType`, as far as [`build_table_info`] tells them apart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConstraintType {
    /// `ConstraintPrimaryKey`.
    PrimaryKey,
    /// `ConstraintKey`, and `ConstraintIndex`.
    Key,
    /// `ConstraintUniq`, `ConstraintUniqKey` and `ConstraintUniqIndex`.
    Unique,
    /// `ConstraintForeignKey`.
    ForeignKey,
    /// `ConstraintColumnar`.
    Columnar,
    /// `ConstraintCheck`.
    Check,
}

/// Go `ast.Constraint`: a table's constraint, or the one an option of a
/// column stands for.
#[derive(Clone, Debug)]
pub struct Constraint<'a> {
    /// Go `Tp`.
    pub tp: ConstraintType,
    /// Go `Name`, empty until it is chosen.
    pub name: Cow<'a, str>,
    /// Go `Keys`; owned once an expression part names its hidden column.
    pub keys: Cow<'a, [IndexPart]>,
    /// Go `Option`.
    pub option: Option<IndexOption>,
    /// Go `Option.Condition`: a partial index's WHERE.
    pub condition: Option<&'a Expr>,
    /// Go `Refer`, of a foreign key.
    pub refer: Option<&'a ReferenceDef>,
    /// Go `Expr`, of a CHECK.
    pub expr: Option<&'a Expr>,
    /// Go `Enforced`, of a CHECK.
    pub enforced: bool,
    /// Go `InColumn` and `InColumnName`.
    pub in_column_name: Option<&'a str>,
}

impl<'a> Constraint<'a> {
    /// A constraint of nothing but its keys.
    pub(crate) fn new(tp: ConstraintType, name: Option<&'a str>, keys: Cow<'a, [IndexPart]>) -> Self {
        Self {
            tp,
            name: name.unwrap_or_default().into(),
            keys,
            option: None,
            condition: None,
            refer: None,
            expr: None,
            enforced: false,
            in_column_name: None,
        }
    }

    /// A CHECK, declared by the column `in_column_name` if any.
    pub(crate) fn check(definition: &'a CheckConstraintDefinition, in_column_name: Option<&'a str>) -> Self {
        Self {
            expr: Some(&definition.expression),
            enforced: definition.enforced,
            in_column_name,
            ..Self::new(ConstraintType::Check, definition.name.as_deref(), Cow::default())
        }
    }

    fn table(constraint: &'a TableConstraint) -> Result<Self, MysqlError> {
        Ok(match constraint {
            TableConstraint::Index(definition) => {
                let kind = match definition.kind {
                    IndexConstraintKind::Fulltext => IndexKind::Fulltext,
                    IndexConstraintKind::Vector => IndexKind::Vector,
                    IndexConstraintKind::Columnar => IndexKind::Columnar,
                    _ => IndexKind::Ordinary,
                };
                let (is_columnar, index_tp) = check_index_grammar(kind, &definition.options, &definition.parts)?;
                let tp = match definition.kind {
                    _ if is_columnar => ConstraintType::Columnar,
                    IndexConstraintKind::PrimaryKey => ConstraintType::PrimaryKey,
                    IndexConstraintKind::Unique | IndexConstraintKind::UniqueKey | IndexConstraintKind::UniqueIndex => {
                        ConstraintType::Unique
                    }
                    _ => ConstraintType::Key,
                };
                Self {
                    option: Some(IndexOption {
                        tp: index_tp.0,
                        ..IndexOption::from(&definition.options)
                    }),
                    condition: definition.options.condition.as_ref(),
                    ..Self::new(tp, definition.name.as_deref(), Cow::Borrowed(&definition.parts))
                }
            }
            TableConstraint::ForeignKey(definition) => Self {
                refer: Some(&definition.reference),
                ..Self::new(
                    ConstraintType::ForeignKey,
                    definition.name.as_deref(),
                    Cow::Borrowed(&definition.parts),
                )
            },
            TableConstraint::Check(definition) => Self::check(definition, None),
        })
    }
}

/// Go `BuildTableInfoWithStmt`: the statement's `TableInfo`, without the
/// validity checks Go runs after it
/// ([`crate::table_info_build::check_table_info_valid_with_stmt`],
/// [`crate::table_info_build::check_table_info_valid_extra`]). `schema` is
/// the child's resolved schema, which an unqualified `REFERENCES` inherits.
///
/// A live session must build under its own context
/// (`NewMetaBuildContextWithSctx`): literal temporal defaults are admitted
/// under its mode bits, a literal `TIMESTAMP` is persisted as the UTC
/// projection of its session wall clock, and a utf8mb4 table without a
/// collation takes `@@default_collation_for_utf8mb4`.
///
/// `field_types[i]`, when given, is the type of `create.columns[i]` already
/// built (`ast.ColumnDef.Tp`), as Go's internal callers build one
/// (`BuildMaterializedViewLogTableInfo`); the declared `ty` is not read then.
///
/// `enable_check_constraint` is Go's `vardef.EnableCheckConstraint.Load()`,
/// a value this port keeps per node (`GlobalSysvars::enable_check_constraint`).
///
/// `placement_policy_ref` is the database's: a non-temporary table that names
/// no policy takes it.
///
/// # Panics
///
/// `field_types` does not have one type per column.
#[allow(clippy::too_many_arguments)]
pub fn build_table_info_with_stmt(
    ctx: &tidb_metabuild::Context,
    create: &CreateTableStmt,
    field_types: Option<&[FieldType]>,
    schema: &str,
    db_charset: &str,
    db_collate: &str,
    placement_policy_ref: Option<&GoShared<PolicyRefInfo>>,
    enable_check_constraint: bool,
) -> Result<TableInfo, MysqlError> {
    if create.like_table.is_some() {
        return Err(MysqlError::unknown("CREATE TABLE ... LIKE is not supported by this node"));
    }
    if create.ctas.is_some() {
        return Err(MysqlError::unknown("CREATE TABLE ... AS <query> is not supported by this node"));
    }
    if create.columns.is_empty() {
        return Err(MysqlError::unknown("CREATE TABLE declares no columns"));
    }
    let table_name = create
        .name
        .last()
        .ok_or_else(|| MysqlError::unknown("CREATE TABLE names no table"))?;
    let table_name = CiString::from(table_name.as_str());

    let default_utf8mb4_coll = ctx.get_default_collation_for_utf8mb4();
    let (table_charset, table_collate) = crate::column_types::get_charset_and_collate_in_table_option_ref(
        0,
        &create.table_options,
        default_utf8mb4_coll,
    )?;
    let (table_charset, table_collate) = crate::column_types::resolve_charset_collation(
        &[(&table_charset, &table_collate), (db_charset, db_collate)],
        default_utf8mb4_coll,
    )?;
    // The column charset has been resolved to the table's here.
    let (cols, mut constraints) = build_columns_and_constraints(
        ctx,
        create,
        field_types,
        &table_charset,
        &table_collate,
        enable_check_constraint,
    )?;
    check_constraint_names(&table_name, &mut constraints)?;

    let mut tb_info = build_table_info(
        ctx,
        &table_name,
        cols,
        &mut constraints,
        schema,
        table_charset.to_string(),
        table_collate.to_string(),
        enable_check_constraint,
    )?;
    tb_info.temp_table_type = crate::set_temporary_type(create.temporary, create.on_commit_delete)?;
    let temporary = tb_info.temp_table_type != TempTableType::NONE;
    set_table_auto_random_bits(ctx, &mut tb_info, &create.columns)?;
    if !tb_info.has_clustered_index() && !temporary {
        tb_info.shard_row_id_bits = ctx.get_shard_row_id_bits();
        tb_info.max_shard_row_id_bits = tb_info.shard_row_id_bits;
        tb_info.pre_split_regions = ctx.get_pre_split_regions();
    }
    handle_table_options(&create.table_options, &mut tb_info)?;
    tb_info.comment = crate::validate_comment_length(
        &tb_info.comment,
        tb_info.name.lowercase(),
        crate::CommentOwner::Table,
        ctx,
    )?;
    // The database's default. Note: they are mutually exclusive.
    if tb_info.placement_policy_ref.is_none() && !temporary {
        tb_info.placement_policy_ref = placement_policy_ref.cloned();
    }
    crate::partition::build_table_partition_info(ctx, create.partitioning.as_ref(), &mut tb_info)?;
    crate::validate_table_affinity(
        temporary,
        tb_info.get_partition_info().is_some(),
        tb_info.affinity.as_ref().map(|affinity| affinity.read().clone()).as_ref(),
    )?;
    Ok(tb_info)
}

/// Go `buildColumnsAndConstraints`: the columns, and the table's constraints
/// followed by those the columns' options stand for.
fn build_columns_and_constraints<'a>(
    ctx: &tidb_metabuild::Context,
    create: &'a CreateTableStmt,
    field_types: Option<&[FieldType]>,
    tbl_charset: &str,
    tbl_collate: &str,
    enable_check_constraint: bool,
) -> Result<(Vec<ColumnInfo>, Vec<Constraint<'a>>), MysqlError> {
    if let Some(field_types) = field_types {
        assert_eq!(field_types.len(), create.columns.len(), "one field type per column");
    }
    let mut constraints = create.table_constraints.iter().map(Constraint::table).collect::<Result<Vec<_>, MysqlError>>()?;
    let out_pri_key_constraint =
        constraints.iter().find(|constraint| constraint.tp == ConstraintType::PrimaryKey).cloned();
    let mut cols = Vec::with_capacity(create.columns.len());
    for (offset, col_def) in create.columns.iter().enumerate() {
        let field_type = field_types.map(|types| &types[offset]);
        warn_deprecated_integer_display_width(col_def, field_type, ctx);
        let (col, col_constraints) = build_column_and_constraint(
            ctx,
            offset,
            col_def,
            field_type,
            out_pri_key_constraint.as_ref(),
            tbl_charset,
            tbl_collate,
            enable_check_constraint,
        )?;
        // Go's YEAR type is always ZEROFILL (`defaultTypeForYear`).
        let zerofill = field_type.map_or(col_def.ty.zerofill, |built| built.has_flag(FieldTypeFlags::ZEROFILL));
        if zerofill || col.field_type.code() == FieldTypeCode::Year {
            ctx.append_warning(WarnErr::Terror(tidb_dbterror::ERR_WARN_DEPRECATED_ZEROFILL.clone()));
        }
        constraints.extend(col_constraints);
        cols.push(col);
    }
    for constraint in &constraints {
        set_column_flag_with_constraint(&mut cols, constraint);
    }
    Ok((cols, constraints))
}

/// Go `setColumnFlagWithConstraint`; a name two columns have means the last.
fn set_column_flag_with_constraint(cols: &mut [ColumnInfo], constraint: &Constraint<'_>) {
    match constraint.tp {
        ConstraintType::PrimaryKey => {
            for key in constraint.keys.iter() {
                let Some(col) = column_of_key(cols, key) else { continue };
                // Primary key can not be NULL.
                col.field_type.add_flags(FieldTypeFlags::PRI_KEY | FieldTypeFlags::NOT_NULL);
                let has_default = !col.default_value.is_nil();
                crate::table_info_build::set_no_default_value_flag(&mut col.field_type, has_default);
            }
        }
        // Only the first column can be set. If a unique index has multiple
        // columns, the flag is MultipleKeyFlag.
        // See https://dev.mysql.com/doc/refman/5.7/en/show-columns.html
        ConstraintType::Unique | ConstraintType::Key => {
            if let Some(col) = constraint.keys.first().and_then(|key| column_of_key(cols, key)) {
                let unique = constraint.tp == ConstraintType::Unique && constraint.keys.len() == 1;
                col.field_type.add_flags(if unique {
                    FieldTypeFlags::UNIQUE_KEY
                } else {
                    FieldTypeFlags::MULTIPLE_KEY
                });
            }
        }
        ConstraintType::ForeignKey | ConstraintType::Columnar | ConstraintType::Check => {}
    }
}

/// The column a key part names, `None` for an expression.
fn column_of_key<'c>(cols: &'c mut [ColumnInfo], key: &IndexPart) -> Option<&'c mut ColumnInfo> {
    match key {
        IndexPart::Column { name, .. } => cols.iter_mut().rev().find(|col| col.name.original().go_lower_eq(name)),
        IndexPart::Expr { .. } => None,
    }
}

/// Go `checkConstraintNames`: refuses a name written twice and names the
/// constraints that have none. Foreign keys have names of their own.
fn check_constraint_names(table_name: &CiString, constraints: &mut [Constraint<'_>]) -> Result<(), MysqlError> {
    let mut constr_names = HashSet::new();
    let mut fk_names = HashSet::new();
    for constraint in constraints.iter() {
        let names = if constraint.tp == ConstraintType::ForeignKey { &mut fk_names } else { &mut constr_names };
        check_duplicate_constraint(names, &constraint.name, constraint.tp)?;
    }
    for constraint in constraints.iter_mut() {
        if !matches!(constraint.tp, ConstraintType::ForeignKey | ConstraintType::Check) {
            set_empty_constraint_name(&mut constr_names, constraint);
        }
    }
    let checks = constraints.iter_mut().filter(|constraint| constraint.tp == ConstraintType::Check);
    set_empty_check_constraint_name(table_name.lowercase(), &mut constr_names, checks.map(|check| &mut check.name));
    Ok(())
}

/// Go `checkDuplicateConstraint`.
fn check_duplicate_constraint(names: &mut HashSet<String>, name: &str, tp: ConstraintType) -> Result<(), MysqlError> {
    if name.is_empty() || names.insert(name.go_to_lower()) {
        return Ok(());
    }
    let error = match tp {
        ConstraintType::ForeignKey => &tidb_dbterror::ERR_FK_DUP_NAME,
        ConstraintType::Check => &tidb_dbterror::ERR_CHECK_CONSTRAINT_DUP_NAME,
        _ => &tidb_dbterror::ERR_DUP_KEY_NAME,
    };
    Err(MysqlError::from_terror(&error.gen_with_stack_by_args(&[name.into()])))
}

/// Go `setEmptyConstraintName`: an unnamed index takes its first column's
/// name, made unique.
fn set_empty_constraint_name(names: &mut HashSet<String>, constraint: &mut Constraint<'_>) {
    if !constraint.name.is_empty() || constraint.keys.is_empty() {
        return;
    }
    let is_vector = constraint
        .option
        .as_ref()
        .is_some_and(|option| [IndexType::VECTOR.0, IndexType::HNSW.0].contains(&option.tp));
    let has_expr = constraint.keys.iter().any(|key| matches!(key, IndexPart::Expr { .. }));
    let prefix = match &constraint.keys[0] {
        IndexPart::Column { name, .. } if !has_expr => name.clone(),
        _ if is_vector => "vector_index".to_owned(),
        _ => "expression_index".to_owned(),
    };
    let mut name = prefix.clone();
    let mut i = 2;
    if tidb_mysql::equal_fold(&name, tidb_mysql::consts::PrimaryKeyName) {
        name = format!("{prefix}_2");
        i = 3;
    }
    while names.contains(&name.go_to_lower()) {
        name = format!("{prefix}_{i}");
        i += 1;
    }
    names.insert(name.go_to_lower());
    constraint.name = name.into();
}

/// Go `setEmptyCheckConstraintName`: an unnamed CHECK is
/// `<table>_chk_<number>`, the first number that is free. `names` are the
/// lower-case names already taken.
pub fn set_empty_check_constraint_name<'n, 'a: 'n>(
    table_lower: &str,
    names: &mut HashSet<String>,
    checks: impl Iterator<Item = &'n mut Cow<'a, str>>,
) {
    let mut cnt = 1;
    for name in checks.filter(|name| name.is_empty()) {
        let mut constr_name = format!("{table_lower}_chk_{cnt}");
        while !names.insert(constr_name.go_to_lower()) {
            cnt += 1;
            constr_name = format!("{table_lower}_chk_{cnt}");
        }
        *name = constr_name.into();
    }
}

/// Go `isSingleIntPKFromTableInfo`.
fn is_single_int_pk_from_table_info(constraint: &Constraint<'_>, tb_info: &TableInfo) -> bool {
    let [IndexPart::Column { name, .. }] = &*constraint.keys else {
        return false;
    };
    tidb_model::column::find_column_info(&tb_info.columns, &name.go_to_lower())
        .is_some_and(|col| crate::column_types::is_int_column_type(col.read().field_type.code()))
}

/// Go `BuildTableInfo`: the constraints, in the order they are written, built
/// into the table's hidden columns, indexes, foreign keys and checks.
#[allow(clippy::too_many_arguments)]
fn build_table_info(
    ctx: &tidb_metabuild::Context,
    table_name: &CiString,
    cols: Vec<ColumnInfo>,
    constraints: &mut [Constraint<'_>],
    schema: &str,
    charset: String,
    collate: String,
    enable_check_constraint: bool,
) -> Result<TableInfo, MysqlError> {
    let mut tb_info = TableInfo {
        name: table_name.clone(),
        version: TABLE_INFO_VERSION5,
        charset: charset.into(),
        collate: collate.into(),
        state: SchemaState::PUBLIC,
        ..TableInfo::default()
    };
    for mut col in cols {
        tb_info.max_column_id += 1;
        col.id = tb_info.max_column_id;
        tb_info.columns.push_go(col);
    }
    // Go's `cols` and `existedColsMap`: the columns the statement declares.
    let declared = tb_info.columns.clone();

    // The indexes built below ask whether the table has a clustered index
    // before the loop reaches its PRIMARY KEY.
    if let Some(constraint) = constraints.iter().find(|constraint| constraint.tp == ConstraintType::PrimaryKey) {
        let is_single_int_pk = is_single_int_pk_from_table_info(constraint, &tb_info);
        let primary_key_tp = constraint.option.as_ref().map_or(0, |option| option.primary_key_tp);
        if should_build_clustered_index(ctx.get_clustered_index_def_mode(), primary_key_tp, is_single_int_pk) {
            if is_single_int_pk {
                tb_info.pk_is_handle = true;
            } else {
                tb_info.is_common_handle = true;
                tb_info.common_handle_version = 1;
            }
        }
    }

    let mut foreign_key_id = tb_info.max_foreign_key_id;
    for at in 0..constraints.len() {
        let first_hidden = tb_info.columns.len();
        if constraints[at].tp != ConstraintType::Columnar {
            let index_name = CiString::from(&*constraints[at].name);
            let hidden_cols = crate::expression_index::build_hidden_column_info_with_check(
                ctx,
                &mut constraints[at].keys,
                &index_name,
                &tb_info,
            )?;
            for mut hidden_col in hidden_cols {
                tb_info.max_column_id += 1;
                hidden_col.state = SchemaState::PUBLIC;
                hidden_col.id = tb_info.max_column_id;
                hidden_col.offset = tb_info.columns.len() as i64;
                tb_info.columns.push_go(hidden_col);
            }
        }
        let constraint = &constraints[at];
        let option = constraint.option.as_ref();
        // Check clustered on non-primary key.
        if constraint.tp != ConstraintType::PrimaryKey && option.is_some_and(|option| option.primary_key_tp != 0) {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_CLUSTERED_SECONDARY_KEY.gen_with_stack_by_args(&[]),
            ));
        }
        let (index_name, primary, unique, columnar_index_type) = match constraint.tp {
            ConstraintType::ForeignKey => {
                foreign_key_id += 1;
                let refer = constraint.refer.expect("a FOREIGN KEY has a REFERENCES clause");
                let fk_name = if constraint.name.is_empty() {
                    CiString::new(format!("fk_{foreign_key_id}"))
                } else {
                    CiString::from(&*constraint.name)
                };
                if tidb_model::find_fk_info_by_name(&tb_info.foreign_keys, fk_name.lowercase()).is_some() {
                    return Err(crate::foreign_key::cannot_add());
                }
                let ref_schema = match refer.table.as_deref() {
                    Some([ref_schema, _]) => ref_schema.as_str(),
                    _ => schema,
                };
                let fk = crate::foreign_key::build_fk_info(
                    fk_name.original(),
                    &constraint.keys,
                    refer,
                    ref_schema,
                    &declared,
                )?;
                tb_info.foreign_keys.push_go(fk);
                continue;
            }
            ConstraintType::PrimaryKey => {
                crate::index::check_pk_on_generated_column(&tb_info, &constraint.keys)?;
                if constraint.condition.is_some() {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX.gen_with_stack_by_args(&[
                            "create an primary key with partial index is not supported".into(),
                        ]),
                    ));
                }
                if let Some(option) = option.filter(|_| tb_info.has_clustered_index()) {
                    // Primary key cannot be invisible.
                    if option.visibility == IndexOption::INVISIBLE {
                        return Err(MysqlError::from_terror(
                            &tidb_dbterror::ERR_PK_INDEX_CANT_BE_INVISIBLE.gen_with_stack_by_args(&[]),
                        ));
                    }
                    // A clustered index cannot be a global index.
                    if option.global {
                        return Err(crate::ddl_executor::general_unsupported_ddl(
                            "create an index that is both a global index and a clustered index",
                        ));
                    }
                }
                if tb_info.pk_is_handle {
                    continue;
                }
                (tidb_mysql::consts::PrimaryKeyName, true, true, ColumnarIndexType::NA)
            }
            ConstraintType::Check => {
                if enable_check_constraint {
                    build_check_constraint(ctx, &mut tb_info, constraints, constraint, &declared)?;
                } else {
                    ctx.append_warning(err_check_constraint_is_off());
                }
                continue;
            }
            ConstraintType::Columnar => {
                let tp = IndexType(option.map_or(0, |option| option.tp));
                (&*constraint.name, false, false, crate::index::columnar_index_type_of(tp)?)
            }
            ConstraintType::Unique => (&*constraint.name, false, true, ColumnarIndexType::NA),
            ConstraintType::Key => (&*constraint.name, false, false, ColumnarIndexType::NA),
        };

        let mut idx_info = crate::index::build_index_info(
            Some(ctx),
            &tb_info,
            &CiString::from(index_name),
            primary,
            unique,
            columnar_index_type,
            &constraint.keys,
            option,
            constraint.condition,
            SchemaState::PUBLIC,
        )?;
        if tb_info.columns.len() > first_hidden {
            crate::index::add_index_column_flag(&tb_info, &idx_info);
        }
        idx_info.comment = crate::validate_comment_length(
            &idx_info.comment,
            idx_info.name.original(),
            crate::CommentOwner::Index,
            ctx,
        )?;
        tb_info.max_index_id += 1;
        idx_info.id = tb_info.max_index_id;
        tb_info.indices.push_go(idx_info);
    }
    crate::foreign_key::add_index_for_foreign_key(ctx, &mut tb_info)?;
    Ok(tb_info)
}

/// The CHECK arm of Go `BuildTableInfo`.
fn build_check_constraint(
    ctx: &tidb_metabuild::Context,
    tb_info: &mut TableInfo,
    constraints: &[Constraint<'_>],
    constraint: &Constraint<'_>,
    declared: &GoSharedPointerSlice<ColumnInfo>,
) -> Result<(), MysqlError> {
    use crate::check_constraint as check;
    let name = &*constraint.name;
    let expr = constraint.expr.expect("a CHECK constraint has an expression");
    check::is_supported_expr(name, expr)?;
    let depended_cols = check::find_dependent_cols_in_expr(expr);
    if let Some(column) = constraint.in_column_name {
        check::check_column_dependencies(name, column, &depended_cols, expr)?;
    } else if let Some(unknown) =
        depended_cols.iter().find(|dep| !declared.iter_deref().any(|col| col.read().name.lowercase() == dep.as_str()))
    {
        // The table constraint depended on a non-existed column.
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_TABLE_CHECK_CONSTRAINT_REFER_UNKNOWN
                .gen_with_stack_by_args(&[name.into(), unknown.as_str().into()]),
        ));
    }
    if check::contains_auto_increment_col(&depended_cols, tb_info) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_CHECK_CONSTRAINT_REFERS_AUTO_INCREMENT_COLUMN.gen_with_stack_by_args(&[name.into()]),
        ));
    }
    check::has_foreign_key_ref_action(&tb_info.foreign_keys, constraints, name, &depended_cols)?;
    let mut info = check::build_constraint_info(
        ctx,
        tb_info,
        &depended_cols,
        name,
        expr,
        constraint.enforced,
        constraint.in_column_name.is_some(),
        SchemaState::PUBLIC,
    )?;
    check::if_check_constraint_expr_bool_type(ctx, &info, expr, tb_info)?;
    tb_info.max_constraint_id += 1;
    info.id = tb_info.max_constraint_id;
    tb_info.constraints.push_go(info);
    Ok(())
}

/// Go `setTableAutoRandomBits`.
fn set_table_auto_random_bits(
    ctx: &tidb_metabuild::Context,
    tb_info: &mut TableInfo,
    col_defs: &[ColumnDef],
) -> Result<(), MysqlError> {
    let invalid = |message: String| {
        MysqlError::from_terror(&tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[message.into()]))
    };
    for (offset, col) in col_defs.iter().enumerate() {
        let has_option = |wanted: fn(&ColumnOption) -> bool| col.options.iter().any(wanted);
        if !has_option(|option| matches!(option, ColumnOption::AutoRandom(_))) {
            continue;
        }
        let field_type =
            tb_info.columns.get(offset).expect("a declared column keeps its offset").read().field_type.clone();
        if field_type.code() != FieldTypeCode::LongLong {
            return Err(invalid(format!(
                "auto_random option must be defined on `bigint` column, but not on `{}` column",
                tidb_datatype::type_str(field_type.code())
            )));
        }
        let first_pk_column = if tb_info.pk_is_handle {
            Some(tb_info.get_pk_name().lowercase().to_owned())
        } else if tb_info.is_common_handle {
            tb_info.indices.iter_deref().find(|index| index.read().primary).and_then(|index| {
                let index = index.read();
                index.columns.get(0).map(|part| part.read().name.lowercase().to_owned())
            })
        } else {
            None
        };
        match first_pk_column {
            None => {
                return Err(invalid(
                    "auto_random is only supported on the tables with clustered primary key".to_owned(),
                ))
            }
            Some(first) if !first.go_lower_eq(&col.name) => {
                return Err(invalid(format!("column '{}' must be the first column in primary key", col.name)))
            }
            Some(_) => {}
        }
        if has_option(|option| matches!(option, ColumnOption::AutoIncrement)) {
            return Err(invalid("auto_random is incompatible with auto_increment".to_owned()));
        }
        if has_option(|option| matches!(option, ColumnOption::Default(_))) {
            return Err(invalid("auto_random is incompatible with default".to_owned()));
        }
        let (shard_bits, range_bits) = crate::auto_random::extract_auto_random_bits_from_col_def(col)?;
        tb_info.auto_random_bits = shard_bits;
        tb_info.auto_random_range_bits = range_bits;
        let shard_fmt = tidb_autoid::shard_id_format::ShardIdFormat::new(field_type.is_unsigned(), shard_bits, range_bits);
        if shard_fmt.incremental_bits < AUTO_RANDOM_INC_BITS_MIN {
            return Err(invalid(
                "auto_random ID space is too small, please decrease the shard bits or increase the range bits"
                    .to_owned(),
            ));
        }
        ctx.append_note(WarnErr::Message(format!(
            "Available implicit allocation times: {}",
            shard_fmt.incremental_mask()
        )));
    }
    Ok(())
}

/// Go `handleTableOptions`: the options, in the order they are written, set
/// on the table.
fn handle_table_options(options: &[TableOption], tb_info: &mut TableInfo) -> Result<(), MysqlError> {
    let number = |value: &str, message: &dyn Fn() -> String| {
        value.parse::<u64>().map_err(|_| MysqlError::unknown(message()))
    };
    let engine_attribute = crate::storage_class::get_engine_attribute_from_storage_class_table_options(options)?;
    let mut ttl_options_handled = false;
    for option in options {
        match option {
            // `FORCE` has a meaning in ALTER TABLE only. A value past
            // i64::MAX wraps, as Go's conversion does.
            TableOption::AutoIncrement(value) | TableOption::ForceAutoIncrement(value) => {
                tb_info.auto_inc_id = number(value, &|| {
                    format!("CREATE TABLE AUTO_INCREMENT = {value} is not an integer this node can store")
                })? as i64;
            }
            TableOption::AutoIdCache(value) => {
                let cache = number(value, &|| "AUTO_ID_CACHE needs an integer value".to_owned())?;
                tb_info.auto_id_cache = i64::try_from(cache)
                    .map_err(|_| MysqlError::unknown("table option auto_id_cache overflows int64"))?;
            }
            TableOption::AutoRandomBase(value) | TableOption::ForceAutoRandomBase(value) => {
                tb_info.auto_rand_id = number(value, &|| {
                    format!("CREATE TABLE AUTO_RANDOM_BASE = {value} is not an integer this node can store")
                })? as i64;
            }
            TableOption::Comment(text) => tb_info.comment.clone_from(text),
            TableOption::Compression(value) => tb_info.compression.clone_from(value),
            TableOption::ShardRowIdBits(value) => {
                let bits = number(value, &|| "SHARD_ROW_ID_BITS needs an integer value".to_owned())?;
                if bits > 0 && tb_info.has_clustered_index() {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_UNSUPPORTED_SHARD_ROW_ID_BITS.gen_with_stack_by_args(&[]),
                    ));
                }
                tb_info.shard_row_id_bits = bits.min(tidb_vardef::tidb_vars::MAX_SHARD_ROW_ID_BITS);
                tb_info.max_shard_row_id_bits = tb_info.shard_row_id_bits;
            }
            TableOption::PreSplitRegions(value) => {
                if tb_info.temp_table_type != TempTableType::NONE {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE
                            .gen_with_stack_by_args(&["pre split regions".into()]),
                    ));
                }
                tb_info.pre_split_regions =
                    number(value, &|| "PRE_SPLIT_REGIONS needs an integer value".to_owned())?;
            }
            TableOption::PlacementPolicy(name) => {
                tb_info.placement_policy_ref = Some(GoShared::new(PolicyRefInfo {
                    id: 0,
                    name: CiString::new(name.to_string()),
                }));
            }
            TableOption::Ttl { .. } | TableOption::TtlEnable(_) | TableOption::TtlJobInterval(_) => {
                if !ttl_options_handled {
                    tb_info.ttl_info = crate::create_table_ttl_info(options)?.map(GoShared::new);
                    ttl_options_handled = true;
                }
            }
            TableOption::Affinity(level) => {
                tb_info.affinity = crate::table_affinity(level)?.map(GoShared::new);
            }
            // CHARSET and COLLATE are settled in
            // `get_charset_and_collate_in_table_option`, ENGINE_ATTRIBUTE and
            // STORAGE_CLASS below. The rest is MySQL's, recorded nowhere.
            _ => {}
        }
    }
    if let Some(engine_attribute) = engine_attribute {
        handle_engine_attribute_for_create_table(engine_attribute, tb_info)?;
    }
    tb_info.pre_split_regions = tb_info.pre_split_regions.min(sharding_bits(tb_info));
    Ok(())
}

/// Go `handleEngineAttributeForCreateTable`.
fn handle_engine_attribute_for_create_table(attribute: String, tb_info: &mut TableInfo) -> Result<(), MysqlError> {
    if let Some(settings) = crate::storage_class::get_storage_class_settings_from_table_info(&attribute)? {
        tidb_logutil::bg_logger().info(
            "storage class: create table with settings",
            &[
                tidb_log::Field::new("tableID", tidb_log::Value::I64(tb_info.id)),
                crate::storage_class::settings_field(&settings),
            ],
        );
        crate::storage_class::build_storage_class_for_table(tb_info, &settings);
    }
    tb_info.engine_attribute = attribute;
    Ok(())
}

/// Go `shardingBits`.
#[must_use]
pub fn sharding_bits(tb_info: &TableInfo) -> u64 {
    if tb_info.shard_row_id_bits > 0 {
        tb_info.shard_row_id_bits
    } else {
        tb_info.auto_random_bits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names `BuildTableInfoWithStmt` settles: the table's constraints,
    /// then those of the columns' options.
    fn settle(sql: &str) -> Result<Vec<String>, MysqlError> {
        let stmt = tidb_parser::parse(sql).expect("parses");
        let tidb_ast::Stmt::Ddl(ddl) = &stmt else {
            panic!("not DDL: {sql}");
        };
        let tidb_ast::DdlStmt::CreateTable(create) = &**ddl else {
            panic!("not CREATE TABLE: {sql}");
        };
        let ctx = tidb_metabuild::Context::new([]);
        let table_name = CiString::from(create.name.last().unwrap().as_str());
        let (_, mut constraints) =
            build_columns_and_constraints(&ctx, create, None, "utf8mb4", "utf8mb4_bin", true)
                .map_err(|error| error.to_mysql_error())?;
        check_constraint_names(&table_name, &mut constraints).map_err(|error| error.to_mysql_error())?;
        Ok(constraints.into_iter().map(|constraint| constraint.name.into_owned()).collect())
    }

    fn names(sql: &str) -> Vec<String> {
        settle(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
    }

    fn refusal(sql: &str) -> (u16, String) {
        let error = settle(sql).unwrap_err();
        (error.code, error.message.to_string())
    }

    /// Go names an anonymous PRIMARY KEY too, so the key after it on the same
    /// column is `k_2` (`expression/charset_and_collation`,
    /// `TestCollationPrefixClusteredIndex`).
    #[test]
    fn an_anonymous_primary_key_spends_its_columns_name() {
        assert_eq!(
            names(
                "create table t (k char(20), v int, primary key (k(4)) clustered, key (k))"
            ),
            ["k", "k_2"]
        );
    }

    /// Explicit names are reserved before any anonymous one is chosen.
    #[test]
    fn explicit_names_are_reserved_first() {
        assert_eq!(
            names("create table n4 (a int, b int, key a_2(b), unique(a), key(a))"),
            ["a_2", "a", "a_3"]
        );
        // `KEY b (...), PRIMARY KEY (b(...))`: the PRIMARY KEY takes `b_2`, so
        // both indexes are built.
        assert_eq!(
            names("create table d9 (b varchar(10), key b (b), primary key (b(3)))"),
            ["b", "b_2"]
        );
    }

    /// An explicit CHECK name is in the same pool as the key names.
    #[test]
    fn a_check_name_is_reserved_against_keys() {
        assert_eq!(
            names("create table t (a int, constraint a check (a > 0), key (a))"),
            ["a", "a_2"]
        );
        assert_eq!(
            refusal("create table t (a int, key c (a), constraint c check (a > 0))"),
            (3822, "Duplicate check constraint name 'c'.".to_owned())
        );
        assert_eq!(
            refusal("create table t (a int, constraint c check (a > 0), key c (a))"),
            (1061, "Duplicate key name 'c'".to_owned())
        );
    }

    /// Inline keys follow every table-level constraint; a repeated inline
    /// UNIQUE is a second constraint, a repeated inline PRIMARY KEY is not.
    #[test]
    fn inline_keys_are_named_after_table_constraints() {
        assert_eq!(names("create table p1 (a int primary key unique unique, key (a))"), ["a", "a_2", "a_3", "a_4"]);
        assert_eq!(names("create table p2 (a int primary key primary key)"), ["a"]);
    }

    /// An anonymous key's name is looked up without its case (Go oracle:
    /// `KEY \`a\` (\`A\`), KEY \`A_2\` (\`A\`)`).
    #[test]
    fn anonymous_names_are_looked_up_without_case() {
        assert_eq!(
            names("create table t7 (A int, key a (A), key (A))"),
            ["a", "A_2"]
        );
    }

    /// Expression parts name the index `expression_index`, or `vector_index`
    /// for a vector index; a column called `primary` starts at `primary_2`.
    #[test]
    fn expression_and_primary_prefixes() {
        assert_eq!(
            names("create table e (a int, key ((a + 1)), key ((a + 2)))"),
            ["expression_index", "expression_index_2"]
        );
        assert_eq!(
            names("create table e (`primary` int, key (`primary`))"),
            ["primary_2"]
        );
    }

    /// Foreign keys keep a pool of their own and are never named here.
    #[test]
    fn foreign_keys_have_their_own_pool() {
        assert_eq!(
            names(
                "create table f (a int, key fk (a), constraint fk foreign key (a) references p (a))"
            ),
            ["fk", "fk"]
        );
        assert_eq!(
            refusal(
                "create table f (a int, constraint fk foreign key (a) references p (a), \
                 constraint fk foreign key (a) references q (a))"
            )
            .0,
            1826
        );
    }

    /// The refusal of a duplicate CHECK spells the name as written.
    #[test]
    fn a_duplicate_check_name_is_spelled_as_written() {
        assert_eq!(
            refusal("create table t (a int, constraint Cafe check (a > 0), constraint CAFE check (a > 1))"),
            (3822, "Duplicate check constraint name 'CAFE'.".to_owned())
        );
    }
}
