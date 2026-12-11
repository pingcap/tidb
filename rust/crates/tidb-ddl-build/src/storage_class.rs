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

//! Go `pkg/ddl/storage_class.go` and the metadata half of
//! `pkg/ddl/engine_attribute.go`: a table's `ENGINE_ATTRIBUTE` JSON, its
//! `STORAGE_CLASS = tier` sugar, and the storage-class tier they resolve to
//! for the table and for each partition.

use serde_json::{Map, Value};
use tidb_ast::TableOption;
use tidb_datatype::{Datum, FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_model::engine_attribute::{
    STORAGE_CLASS_TIER_DEFAULT, STORAGE_CLASS_TIER_IA, STORAGE_CLASS_TIER_STANDARD,
};
use tidb_model::serde_helpers::go_json_field_matches;
use tidb_model::StorageClassTransitRule;

use tidb_model::partition::PartitionDefinition;
use tidb_table::partition_routing::{PartitionExpr, PartitionKind};
use tidb_terror::MysqlError;

use tidb_table::partition_routing::StorageClass;

/// Go `model.StorageClassDef`, decoded from the written JSON.
#[derive(Clone, Debug, Default)]
pub struct StorageClassDef {
    pub(crate) tier: String,
    pub(crate) names_in: Vec<String>,
    pub(crate) less_than: Option<String>,
    pub(crate) values_in: Vec<String>,
    pub(crate) transitions: Vec<StorageClassTransitRule>,
}

impl StorageClassDef {
    fn has_no_scope_def(&self) -> bool {
        self.names_in.is_empty() && self.less_than.is_none() && self.values_in.is_empty()
    }

    /// Go `Tier`.
    #[must_use]
    pub fn tier(&self) -> &str {
        &self.tier
    }

    /// Go `LessThan`.
    #[must_use]
    pub fn less_than(&self) -> Option<&str> {
        self.less_than.as_deref()
    }

    /// Go `Transitions`.
    #[must_use]
    pub fn transitions(&self) -> &[StorageClassTransitRule] {
        &self.transitions
    }
}

/// What Go's storage class code reads from `tbInfo.Partition`: the method
/// with its bound types (`kind`, from `Type`, `Columns` and the columns'
/// types) and the expression text (`Expr`).
#[derive(Clone, Copy)]
pub struct StorageClassPartitionKey<'a> {
    /// The method and the bound types.
    pub kind: &'a PartitionKind,
    /// Go `PartitionInfo.Expr`.
    pub expr: &'a str,
}

/// Go `model.ParseEngineAttributeFromString` wrapped in
/// `ErrEngineAttributeInvalidFormat`, which every DDL caller does.
fn parse_engine_attribute(input: &str) -> Result<tidb_model::EngineAttribute, MysqlError> {
    tidb_model::parse_engine_attribute_from_string(input).map_err(|error| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_ENGINE_ATTRIBUTE_INVALID_FORMAT.gen_with_stack_by_args(&[format!(
                "'{}'",
                (&error)
            )
            .into()]),
        )
    })
}

/// Go `checkStorageClassAdmission`: gates new SQL requests, not metadata
/// parsing or execution of already accepted jobs. CREATE checks built
/// metadata to cover LIKE; ALTER checks only its requested attribute so
/// unrelated changes remain available.
///
/// # Errors
/// `ErrEngineAttributeInvalidFormat` for an unparsable attribute, else
/// `ErrGeneralUnsupportedDDL` when storage class is disabled and requested.
pub fn check_storage_class_admission(
    engine_attribute: &str,
    tb_info: Option<&tidb_model::TableInfo>,
) -> Result<(), MysqlError> {
    if tidb_config::config_tree::config::get_global_config().enable_storage_class {
        return Ok(());
    }
    let mut has_storage_class = false;
    if !engine_attribute.is_empty() {
        has_storage_class = parse_engine_attribute(engine_attribute)?
            .storage_class
            .is_some();
    }
    if let Some(tb_info) = tb_info {
        has_storage_class = has_storage_class
            || !tb_info.storage_class_tier.is_empty()
            || !tb_info.storage_class_transitions.is_empty();
        if let Some(partition) = tb_info.partition.as_ref() {
            for part in &partition.read().definitions.snapshot() {
                has_storage_class = has_storage_class
                    || !part.storage_class_tier.is_empty()
                    || !part.storage_class_transitions.is_empty();
            }
        }
    }
    if has_storage_class {
        return Err(MysqlError::from_terror(&tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack(
            "Storage class is disabled; set enable-storage-class = true in the TiDB configuration",
        )));
    }
    Ok(())
}

/// Go `BuildStorageClassSettingsFromJSON`; `None` is a nil `json.RawMessage`.
///
/// Go tries the value as a tier string, then as one definition object, then
/// as a list of definitions. Every decoding failure of the two object forms
/// ends in the same `invalid storage class def` message, so the attempts
/// collapse into one match on the JSON value's kind here.
pub fn build_storage_class_settings_from_json(
    input: Option<&[u8]>,
) -> Result<Vec<StorageClassDef>, MysqlError> {
    let Some(input) = input else {
        return Ok(vec![StorageClassDef {
            tier: STORAGE_CLASS_TIER_DEFAULT.to_owned(),
            ..StorageClassDef::default()
        }]);
    };
    let invalid_def = || {
        // `%-.192s` keeps the first 192 runes.
        let text = String::from_utf8_lossy(input)
            .chars()
            .take(192)
            .collect::<String>();
        MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[(format!(
                "invalid storage class def: '{text}'"
            ))
            .to_string()
            .into()]),
        )
    };
    let Ok(value) = serde_json::from_slice::<Value>(input) else {
        return Err(invalid_def());
    };
    let tier_only = |tier: &str| {
        let tier = tidb_hack::go_to_upper(tier);
        check_tier(&tier)?;
        Ok(vec![StorageClassDef {
            tier,
            ..StorageClassDef::default()
        }])
    };
    match value {
        // `json.Unmarshal` into a string accepts a JSON string, and `null`
        // leaves the string empty.
        Value::String(tier) => tier_only(&tier),
        Value::Null => tier_only(""),
        Value::Object(fields) => {
            let mut def = decode_def(&fields).ok_or_else(invalid_def)?;
            normalize_storage_class_def(&mut def);
            check_storage_class_def(&def)?;
            Ok(vec![def])
        }
        Value::Array(items) => {
            // A `null` element decodes to a nil `*StorageClassDef`, which
            // `normalizeStorageClassDefs` refuses in list order.
            let defs = items
                .iter()
                .map(|item| match item {
                    Value::Null => Some(None),
                    Value::Object(fields) => decode_def(fields).map(Some),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
                .ok_or_else(invalid_def)?;
            defs.into_iter()
                .map(|def| {
                    let mut def = def.ok_or_else(|| {
                        MysqlError::from_terror(
                            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(
                                &["storage class def must not be null".into()],
                            ),
                        )
                    })?;
                    normalize_storage_class_def(&mut def);
                    check_storage_class_def(&def)?;
                    Ok(def)
                })
                .collect()
        }
        Value::Bool(_) | Value::Number(_) => Err(invalid_def()),
    }
}

/// Go `decodeStorageClassDef`: `encoding/json` with `DisallowUnknownFields`,
/// so an unknown member or a value of the wrong JSON kind fails the decode.
fn decode_def(fields: &Map<String, Value>) -> Option<StorageClassDef> {
    let mut def = StorageClassDef::default();
    for (key, value) in fields {
        if go_json_field_matches(key, "tier") {
            decode_string(value, &mut def.tier)?;
        } else if go_json_field_matches(key, "names_in") {
            def.names_in = decode_strings(value)?;
        } else if go_json_field_matches(key, "less_than") {
            def.less_than = match value {
                Value::Null => None,
                Value::String(text) => Some(text.clone()),
                _ => return None,
            };
        } else if go_json_field_matches(key, "values_in") {
            def.values_in = decode_strings(value)?;
        } else if go_json_field_matches(key, "transitions") {
            def.transitions = match value {
                Value::Null => Vec::new(),
                Value::Array(items) => {
                    items.iter().map(decode_transition).collect::<Option<_>>()?
                }
                _ => return None,
            };
        } else {
            return None;
        }
    }
    Some(def)
}

/// A JSON `null` leaves a Go string untouched.
fn decode_string(value: &Value, destination: &mut String) -> Option<()> {
    match value {
        Value::Null => {}
        Value::String(text) => text.clone_into(destination),
        _ => return None,
    }
    Some(())
}

fn decode_strings(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::Null => Some(Vec::new()),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                let mut text = String::new();
                decode_string(item, &mut text).map(|()| text)
            })
            .collect(),
        _ => None,
    }
}

fn decode_transition(value: &Value) -> Option<StorageClassTransitRule> {
    let mut rule = StorageClassTransitRule::default();
    let fields = match value {
        Value::Null => return Some(rule),
        Value::Object(fields) => fields,
        _ => return None,
    };
    // A Go `uint` takes only an unsigned integer literal.
    let decode_uint = |value: &Value, destination: &mut u64| -> Option<()> {
        match value {
            Value::Null => {}
            Value::Number(number) => *destination = number.as_u64()?,
            _ => return None,
        }
        Some(())
    };
    for (key, value) in fields {
        if go_json_field_matches(key, "tier") {
            decode_string(value, &mut rule.tier)?;
        } else if go_json_field_matches(key, "after_days") {
            decode_uint(value, &mut rule.after_days)?;
        } else if go_json_field_matches(key, "after_seconds") {
            decode_uint(value, &mut rule.after_seconds)?;
        } else {
            return None;
        }
    }
    Some(rule)
}

/// Go `normalizeStorageClassDef`.
fn normalize_storage_class_def(def: &mut StorageClassDef) {
    def.tier = tidb_hack::go_to_upper(&def.tier);
    for name in &mut def.names_in {
        *name = tidb_hack::go_to_lower(&*name);
    }
    for rule in &mut def.transitions {
        rule.tier = tidb_hack::go_to_upper(&rule.tier);
    }
}

/// Go `normalizeStorageClassTier`.
fn normalize_storage_class_tier(tier: &str) -> Result<String, MysqlError> {
    let tier = tidb_hack::go_to_upper(tier);
    check_tier(&tier)?;
    Ok(tier)
}

/// Go `checkTier`.
fn check_tier(tier: &str) -> Result<(), MysqlError> {
    if tier == STORAGE_CLASS_TIER_STANDARD || tier == STORAGE_CLASS_TIER_IA {
        return Ok(());
    }
    Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[(format!(
            "invalid storage class tier: {tier}"
        ))
        .to_string()
        .into()]),
    ))
}

/// Go `checkTransitions`: only one `STANDARD` -> `IA` step after a positive
/// delay.
fn check_transitions(
    default_tier: &str,
    rules: &[StorageClassTransitRule],
) -> Result<(), MysqlError> {
    let allowed = default_tier == STORAGE_CLASS_TIER_STANDARD
        && rules.len() == 1
        && rules[0].tier == STORAGE_CLASS_TIER_IA
        && rules[0].total_seconds() > 0;
    if !allowed {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                "only transition from 'STANDARD' to 'IA' is allowed".into(),
            ]),
        ));
    }
    Ok(())
}

/// Go `checkStorageClassDef`.
fn check_storage_class_def(def: &StorageClassDef) -> Result<(), MysqlError> {
    check_tier(&def.tier)?;
    if !def.transitions.is_empty() {
        check_transitions(&def.tier, &def.transitions)?;
    }
    let scopes = usize::from(!def.names_in.is_empty())
        + usize::from(def.less_than.is_some())
        + usize::from(!def.values_in.is_empty());
    if scopes > 1 {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                "can not specify 'names_in', 'less_than', or 'values_in' together".into(),
            ]),
        ));
    }
    Ok(())
}

fn engine_attribute_and_storage_class_conflict() -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
            "can not specify 'ENGINE_ATTRIBUTE' and 'STORAGE_CLASS' together".into(),
        ]),
    )
}

/// Go `GetEngineAttributeFromStorageClassTableOptions`: the effective
/// `ENGINE_ATTRIBUTE` of one option list, with `STORAGE_CLASS = tier`
/// rewritten into its JSON form. Every written value is validated, not only
/// the last one, which is the one that takes effect.
pub fn get_engine_attribute_from_storage_class_table_options(
    options: &[TableOption],
) -> Result<Option<String>, MysqlError> {
    let mut last = None;
    let (mut has_engine_attribute, mut has_storage_class) = (false, false);
    for option in options {
        match option {
            TableOption::EngineAttribute(_) => {
                has_engine_attribute = true;
                last = Some(option);
            }
            TableOption::StorageClass(_) => {
                has_storage_class = true;
                last = Some(option);
            }
            _ => {}
        }
    }
    let Some(last) = last else {
        return Ok(None);
    };
    if has_engine_attribute && has_storage_class {
        return Err(engine_attribute_and_storage_class_conflict());
    }
    for option in options {
        match option {
            TableOption::EngineAttribute(input) => validate_engine_attribute_table_option(input)?,
            TableOption::StorageClass(tier) => {
                normalize_storage_class_tier(tier)?;
            }
            _ => {}
        }
    }
    match last {
        TableOption::EngineAttribute(input) => Ok(Some(input.clone())),
        // Go `buildEngineAttributeFromStorageClassTier`: `json.Marshal` of
        // an `EngineAttribute` holding the tier as a JSON string. A checked
        // tier is plain ASCII, so it needs no escaping.
        TableOption::StorageClass(tier) => Ok(Some(format!(
            r#"{{"storage_class":"{}"}}"#,
            normalize_storage_class_tier(tier)?
        ))),
        _ => unreachable!("only the two storage-class options are recorded"),
    }
}

/// Go `validateEngineAttributeTableOption`.
fn validate_engine_attribute_table_option(input: &str) -> Result<(), MysqlError> {
    let attribute = parse_engine_attribute(input)?;
    let Some(storage_class) = attribute.storage_class else {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ENGINE_ATTRIBUTE.gen_with_stack_by_args(&[]),
        ));
    };
    build_storage_class_settings_from_json(Some(&storage_class.bytes()))?;
    Ok(())
}

/// Go `CheckStorageClassConflictInAlterTableSpecs`: one ALTER may not mix
/// `ENGINE_ATTRIBUTE` and `STORAGE_CLASS` across its specifications.
pub fn check_storage_class_conflict_in_alter_table_specs<'a>(
    options: impl IntoIterator<Item = &'a TableOption>,
) -> Result<(), MysqlError> {
    let (mut has_engine_attribute, mut has_storage_class) = (false, false);
    for option in options {
        match option {
            TableOption::EngineAttribute(_) => has_engine_attribute = true,
            TableOption::StorageClass(_) => has_storage_class = true,
            _ => {}
        }
    }
    if has_engine_attribute && has_storage_class {
        return Err(engine_attribute_and_storage_class_conflict());
    }
    Ok(())
}

/// Go `getStorageClassSettingsFromTableInfo`: `None` when the attribute
/// names no storage class.
pub fn get_storage_class_settings_from_table_info(
    engine_attribute: &str,
) -> Result<Option<Vec<StorageClassDef>>, MysqlError> {
    let attribute = parse_engine_attribute(engine_attribute)?;
    let Some(storage_class) = attribute.storage_class else {
        return Ok(None);
    };
    build_storage_class_settings_from_json(Some(&storage_class.bytes())).map(Some)
}

/// Go `GetSimpleTableStorageClassForShowCreate`: the table-level tier when
/// `SHOW CREATE TABLE` can print the attribute as `STORAGE_CLASS='tier'`
/// without losing anything.
pub fn get_simple_table_storage_class_for_show_create(
    engine_attribute: &str,
) -> Result<Option<String>, MysqlError> {
    if engine_attribute.is_empty() {
        return Ok(None);
    }
    // Go `getOnlyStorageClassEngineAttribute`: a map of raw members, so the
    // attribute qualifies only when `storage_class` is its single key.
    let fields =
        serde_json::from_str::<Map<String, Value>>(engine_attribute).map_err(|error| {
            MysqlError::from_terror(
                &tidb_dbterror::ERR_ENGINE_ATTRIBUTE_INVALID_FORMAT
                    .gen_with_stack_by_args(&[format!("'{}'", (&error.to_string())).into()]),
            )
        })?;
    let Some(storage_class) = fields.get("storage_class").filter(|_| fields.len() == 1) else {
        return Ok(None);
    };
    let raw = serde_json::to_vec(storage_class).unwrap_or_default();
    let defs = build_storage_class_settings_from_json(Some(&raw))?;
    let [def] = defs.as_slice() else {
        return Ok(None);
    };
    if !def.has_no_scope_def() || !def.transitions.is_empty() {
        return Ok(None);
    }
    normalize_storage_class_tier(&def.tier).map(Some)
}

/// Go `BuildStorageClassForTable`: the first definition without a scope,
/// else the default tier.
pub fn build_storage_class_for_table(defs: &[StorageClassDef]) -> StorageClass {
    defs.iter().find(|def| def.has_no_scope_def()).map_or_else(
        || (STORAGE_CLASS_TIER_DEFAULT.to_owned(), Vec::new()),
        |def| (def.tier.clone(), def.transitions.clone()),
    )
}

/// Go `rebuildStorageClassForPartitions` over every definition in
/// `definitions`. An attribute that names no storage class leaves them unset.
pub fn rebuild_storage_class_for_partitions(
    engine_attribute: &str,
    spec: &PartitionExpr,
    expr: &str,
    definitions: &mut [PartitionDefinition],
    ctx: &tidb_metabuild::Context,
) -> Result<(), MysqlError> {
    if let Some(classes) =
        partition_storage_classes(engine_attribute, spec, expr, definitions, ctx)?
    {
        for (definition, (tier, transitions)) in definitions.iter_mut().zip(classes) {
            definition.storage_class_tier = tier;
            definition.storage_class_transitions = transitions.into();
        }
    }
    Ok(())
}

/// The classes [`rebuild_storage_class_for_partitions`] assigns, one per
/// definition, or `None` when the attribute names no storage class. `expr`
/// is Go `PartitionInfo.Expr` of the key `spec` was built from.
pub fn partition_storage_classes(
    engine_attribute: &str,
    spec: &PartitionExpr,
    expr: &str,
    definitions: &[PartitionDefinition],
    ctx: &tidb_metabuild::Context,
) -> Result<Option<Vec<StorageClass>>, MysqlError> {
    let Some(settings) = get_storage_class_settings_from_table_info(engine_attribute)? else {
        return Ok(None);
    };
    let definitions = definitions.iter().collect::<Vec<_>>();
    build_storage_class_for_partitions(
        &settings,
        StorageClassPartitionKey {
            kind: &spec.kind,
            expr,
        },
        &definitions,
        ctx,
    )
    .map(Some)
}

/// The partition method as `checkStorageClassPartitionScope` reads it from
/// `tbInfo.Partition.Type`, which does not tell the COLUMNS forms apart.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PartitionMethod {
    HashOrKey,
    Range,
    List,
    None,
}

fn partition_method(kind: &PartitionKind) -> PartitionMethod {
    match kind {
        PartitionKind::Hash | PartitionKind::Key => PartitionMethod::HashOrKey,
        PartitionKind::Range { .. } | PartitionKind::RangeColumns { .. } => PartitionMethod::Range,
        PartitionKind::List { .. } | PartitionKind::ListColumns { .. } => PartitionMethod::List,
        PartitionKind::None => PartitionMethod::None,
    }
}

/// Go `BuildStorageClassForPartitions`: the class of every definition in
/// `partitions`, in order. `key` supplies the method and, for `less_than`,
/// the RANGE expression's signedness or the RANGE COLUMNS column type.
pub fn build_storage_class_for_partitions(
    defs: &[StorageClassDef],
    key: StorageClassPartitionKey<'_>,
    partitions: &[&PartitionDefinition],
    ctx: &tidb_metabuild::Context,
) -> Result<Vec<StorageClass>, MysqlError> {
    let evaluator = StorageClassPartitionEvaluator::new(
        key,
        partitions,
        defs,
        crate::storage_class_interval::storage_class_interval_now(),
        ctx,
    )?;
    let mut classes = Vec::with_capacity(partitions.len());
    for partition in partitions {
        classes.push(evaluator.matching_def(partition)?.map_or_else(
            || (STORAGE_CLASS_TIER_DEFAULT.to_owned(), Vec::new()),
            |def| (def.tier.clone(), def.transitions.clone()),
        ));
    }
    Ok(classes)
}

/// Go `storageClassPartitionEvaluator`: decides partition storage classes
/// without modifying table metadata. Interval `less_than` times are computed
/// once per table.
pub struct StorageClassPartitionEvaluator<'a> {
    kind: &'a PartitionKind,
    defs: &'a [StorageClassDef],
    default_def: Option<&'a StorageClassDef>,
    /// `less_than_literals[i]` is the `less_than` literal of `defs[i]`; an
    /// interval is converted to the literal it stands for at the evaluation
    /// time.
    less_than_literals: Vec<String>,
    /// `less_than_errs[i]` is the error of an interval in `defs[i]` that
    /// cannot be converted. Like a literal that does not parse, it is
    /// reported only when a partition reaches the rule, as older versions do.
    less_than_errs: Vec<Option<MysqlError>>,
    has_interval: bool,
    ctx: &'a tidb_metabuild::Context,
}

impl<'a> StorageClassPartitionEvaluator<'a> {
    /// Go `newStorageClassPartitionEvaluator`.
    ///
    /// # Errors
    /// A definition whose scope does not fit the partition method.
    pub fn new(
        key: StorageClassPartitionKey<'a>,
        partitions: &[&PartitionDefinition],
        defs: &'a [StorageClassDef],
        now: chrono::DateTime<chrono::Utc>,
        ctx: &'a tidb_metabuild::Context,
    ) -> Result<Self, MysqlError> {
        let mut evaluator = Self {
            kind: key.kind,
            defs,
            default_def: defs.iter().find(|def| def.has_no_scope_def()),
            less_than_literals: vec![String::new(); defs.len()],
            less_than_errs: vec![None; defs.len()],
            has_interval: false,
            ctx,
        };
        for (i, def) in defs.iter().enumerate() {
            check_storage_class_partition_scope(key.kind, partitions, def)?;
            let Some(less_than) = &def.less_than else {
                continue;
            };
            evaluator.less_than_literals[i].clone_from(less_than);
            let parsed = crate::storage_class_interval::parse_storage_class_interval(less_than);
            // On a string key a value starting with INTERVAL is a boundary
            // literal, as in older versions. New rules are checked on admission
            // by checkStorageClassLessThanPartitionKey, and so is a key change by
            // ALTER TABLE ... PARTITION BY.
            if !matches!(parsed, Ok(None))
                && crate::storage_class_interval::is_storage_class_string_range_key_for(key)
            {
                continue;
            }
            let interval = match parsed {
                Err(error) => {
                    evaluator.less_than_errs[i] = Some(error);
                    continue;
                }
                Ok(None) => continue,
                Ok(Some(interval)) => interval,
            };
            match crate::storage_class_interval::convert_storage_class_interval_to_less_than(
                key, interval, now,
            ) {
                Ok(literal) => {
                    evaluator.less_than_literals[i] = literal;
                    evaluator.has_interval = true;
                }
                Err(error) => evaluator.less_than_errs[i] = Some(error),
            }
        }
        Ok(evaluator)
    }

    /// Go `hasInterval`: some definition is an interval the key evaluates.
    #[must_use]
    pub fn has_interval(&self) -> bool {
        self.has_interval
    }

    /// Go `matchingDef`: the first `names_in` definition naming the
    /// partition, else the first `less_than` or `values_in` definition
    /// matching it, else the table-level default definition, or `None` for
    /// the default tier.
    ///
    /// # Errors
    /// The reached rule's unconvertible interval or unparsable literal.
    pub fn matching_def(
        &self,
        partition: &PartitionDefinition,
    ) -> Result<Option<&'a StorageClassDef>, MysqlError> {
        let name = tidb_hack::go_to_lower(partition.name.original());
        // Naming a partition explicitly wins over a range match regardless of
        // rule order.
        if let Some(def) = self.defs.iter().find(|def| def.names_in.contains(&name)) {
            return Ok(Some(def));
        }
        for (i, def) in self.defs.iter().enumerate() {
            if def.has_no_scope_def() {
                continue;
            }
            if def.less_than.is_some() {
                if let Some(error) = &self.less_than_errs[i] {
                    return Err(error.clone());
                }
                if is_partition_match_less_than(
                    self.kind,
                    partition,
                    &self.less_than_literals[i],
                    self.ctx,
                )? {
                    return Ok(Some(def));
                }
            }
            if !def.values_in.is_empty() && is_partition_match_values_in(partition, &def.values_in)
            {
                return Ok(Some(def));
            }
        }
        Ok(self.default_def)
    }
}

/// Go `checkStorageClassPartitionScope`.
fn check_storage_class_partition_scope(
    kind: &PartitionKind,
    partitions: &[&PartitionDefinition],
    def: &StorageClassDef,
) -> Result<(), MysqlError> {
    let method = partition_method(kind);
    if !def.has_no_scope_def() && method == PartitionMethod::HashOrKey {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                "partition-scoped storage_class does not support HASH or KEY partitions".into(),
            ]),
        ));
    }
    if def.less_than.is_some() {
        if method != PartitionMethod::Range {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC
                    .gen_with_stack_by_args(&["'less_than' only supports RANGE partitions".into()]),
            ));
        }
        if partitions
            .iter()
            .any(|partition| partition.less_than.len() != 1)
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                    "'less_than' only supports single-column RANGE partitions".into(),
                ]),
            ));
        }
    }
    if !def.values_in.is_empty() {
        if method != PartitionMethod::List {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC
                    .gen_with_stack_by_args(&["'values_in' only supports LIST partitions".into()]),
            ));
        }
        if partitions.iter().any(|partition| {
            partition
                .in_values
                .snapshot()
                .iter()
                .any(|values| values.len() != 1)
        }) {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                    "'values_in' only supports single-column LIST partitions".into(),
                ]),
            ));
        }
    }
    Ok(())
}

/// Go `checkStorageClassLessThanValue`: `less_than` can be compared with
/// the RANGE partition key. It compares `less_than` with 0 on an integer key,
/// or with itself on a RANGE COLUMNS key quoted the way matching quotes it,
/// so that a parse error can only come from `less_than`.
pub(crate) fn check_storage_class_less_than_value(
    kind: &PartitionKind,
    less_than: &str,
    ctx: &tidb_metabuild::Context,
) -> Result<(), MysqlError> {
    let mut left = "0".to_owned();
    if matches!(kind, PartitionKind::RangeColumns { .. }) {
        left = less_than.to_owned();
        if !is_single_quoted_partition_value(&left)
            && !left.eq_ignore_ascii_case(tidb_table::partition_metadata::PARTITION_MAX_VALUE)
        {
            left = wrap_in_single_quotes(&left);
        }
    }
    compare_range_partition_values(kind, &left, less_than, ctx).map(|_| ())
}

/// Go `isSingleQuotedPartitionValue`.
fn is_single_quoted_partition_value(value: &str) -> bool {
    value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'')
}

/// Go `driver.WrapInSingleQuotes`.
fn wrap_in_single_quotes(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

/// Go `isPartitionMatchLessThan`: the partition's upper bound is at most the
/// written `less_than`.
fn is_partition_match_less_than(
    kind: &PartitionKind,
    partition: &PartitionDefinition,
    less_than: &str,
    ctx: &tidb_metabuild::Context,
) -> Result<bool, MysqlError> {
    let bounds = partition.less_than.snapshot();
    let [bound] = bounds.as_slice() else {
        return Ok(false);
    };
    Ok(compare_range_partition_values(kind, bound, less_than, ctx)? <= 0)
}

/// Go `isPartitionMatchValuesIn`.
fn is_partition_match_values_in(partition: &PartitionDefinition, values_in: &[String]) -> bool {
    partition
        .in_values
        .snapshot()
        .into_iter()
        .map(|values| values.snapshot())
        .filter_map(|values| match <[String; 1]>::try_from(values) {
            Ok([value]) => Some(value),
            Err(_) => None,
        })
        .any(|value| {
            values_in
                .iter()
                .any(|candidate| partition_value_equals(&value, candidate))
        })
}

/// Go `isPartitionValueKeyword`.
fn is_partition_value_keyword(value: &str) -> bool {
    value.eq_ignore_ascii_case(tidb_table::partition_metadata::PARTITION_MAX_VALUE)
        || value.eq_ignore_ascii_case("DEFAULT")
}

/// Go `partitionValueEquals`: the stored value text against a written one,
/// keywords case-insensitively and literals with their quotes removed.
fn partition_value_equals(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    let (left_keyword, right_keyword) = (
        is_partition_value_keyword(left),
        is_partition_value_keyword(right),
    );
    if left_keyword || right_keyword {
        return left_keyword && right_keyword && left.eq_ignore_ascii_case(right);
    }
    tidb_datatype::unwrap_from_single_quotes_ref(left.as_bytes())
        == tidb_datatype::unwrap_from_single_quotes_ref(right.as_bytes())
}

/// Go `compareRangePartitionValues`, which only ever answers whether
/// `left` is above `right`: `MAXVALUE` is above everything else, and the
/// value comparisons report 1 for above and 0 otherwise.
fn compare_range_partition_values(
    kind: &PartitionKind,
    left: &str,
    right: &str,
    ctx: &tidb_metabuild::Context,
) -> Result<i32, MysqlError> {
    let max_value = tidb_table::partition_metadata::PARTITION_MAX_VALUE;
    match (
        left.eq_ignore_ascii_case(max_value),
        right.eq_ignore_ascii_case(max_value),
    ) {
        (true, true) => return Ok(0),
        (true, false) => return Ok(1),
        (false, true) => return Ok(-1),
        (false, false) => {}
    }
    match kind {
        PartitionKind::RangeColumns { field_types, .. } => {
            let Some(column) = field_types.first() else {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                        "'less_than' can not find RANGE COLUMNS partition column".into(),
                    ]),
                ));
            };
            compare_range_columns_partition_values(column, left, right, ctx)
        }
        PartitionKind::Range { unsigned, .. } => {
            compare_numeric_range_partition_values(*unsigned, left, right, ctx)
        }
        _ => compare_numeric_range_partition_values(false, left, right, ctx),
    }
}

/// Go `compareRangeColumnsPartitionValues` through `parseAndEvalBoolExpr`:
/// both texts cast to the partition column's type and compared with `>` under
/// its collation. A NULL comparison evaluates to 0.
fn compare_range_columns_partition_values(
    column: &FieldType,
    left: &str,
    right: &str,
    ctx: &tidb_metabuild::Context,
) -> Result<i32, MysqlError> {
    let right = if is_single_quoted_partition_value(right) {
        right.to_owned()
    } else {
        wrap_in_single_quotes(right)
    };
    let invalid = || {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[(format!(
                "invalid 'less_than' value: {right}"
            ))
            .to_string()
            .into()]),
        )
    };
    let cast = |text: &str| -> Option<Datum> {
        let expr = tidb_model::generated_expr::parse_expression(text).ok()?;
        let value = tidb_table::partition_fold::eval_column_value(&expr, ctx).ok()?;
        // Go casts with `WithCastExprTo`; a lossy cast only warns.
        let zone = ctx.get_expr_ctx().get_eval_ctx().time_zone();
        value
            .convert_to_in_context(
                column,
                &tidb_datatype::ConversionContext::new(
                    ctx.get_expr_ctx().get_eval_ctx().type_ctx_flags(),
                    tidb_datatype::ConversionLocation::from_time_zone(&zone),
                    &tidb_context::IGNORE_CONVERSION_WARNINGS,
                ),
                &zone,
            )
            .ok()
            .filter(|converted| converted.error.is_none())
            .map(|converted| converted.value)
    };
    let (Some(left), Some(right_value)) = (cast(left), cast(&right)) else {
        return Err(invalid());
    };
    if matches!(left, Datum::Null) || matches!(right_value, Datum::Null) {
        return Ok(0);
    }
    let order = tidb_expr::compare_datums_with_collation(&left, &right_value, column.collation())
        .map_err(|_| invalid())?;
    Ok(i32::from(order == std::cmp::Ordering::Greater))
}

/// Go `compareNumericRangePartitionValues` with `getRangeValue`: each text
/// is an integer literal, or else a constant expression evaluated as an
/// integer.
fn compare_numeric_range_partition_values(
    unsigned: bool,
    left: &str,
    right: &str,
    ctx: &tidb_metabuild::Context,
) -> Result<i32, MysqlError> {
    let left_value = get_range_value(left, unsigned, ctx).ok_or_else(|| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[(format!(
                "invalid RANGE partition value: {left}"
            ))
            .to_string()
            .into()]),
        )
    })?;
    let right_value = get_range_value(right, unsigned, ctx).ok_or_else(|| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[(format!(
                "invalid 'less_than' value: {right}"
            ))
            .to_string()
            .into()]),
        )
    })?;
    let order = if unsigned {
        (left_value as u64).cmp(&(right_value as u64))
    } else {
        left_value.cmp(&right_value)
    };
    Ok(order as i32)
}

/// Go `getRangeValue`, as the 64-bit pattern its caller compares signed or
/// unsigned.
fn get_range_value(text: &str, unsigned: bool, ctx: &tidb_metabuild::Context) -> Option<i64> {
    if unsigned {
        if let Ok(value) = text.parse::<u64>() {
            return Some(value as i64);
        }
    } else if let Ok(value) = text.parse::<i64>() {
        return Some(value);
    }
    let expr = tidb_model::generated_expr::parse_expression(text).ok()?;
    let value = tidb_table::partition_fold::eval_column_value(&expr, ctx).ok()?;
    let mut target = FieldType::new(FieldTypeCode::LongLong);
    if unsigned {
        target.add_flags(FieldTypeFlags::UNSIGNED);
    }
    // Go `EvalInt`: a NULL result is not a range value.
    let zone = ctx.get_expr_ctx().get_eval_ctx().time_zone();
    match value
        .convert_to_in_context(
            &target,
            &tidb_datatype::ConversionContext::new(
                ctx.get_expr_ctx().get_eval_ctx().type_ctx_flags(),
                tidb_datatype::ConversionLocation::from_time_zone(&zone),
                &tidb_context::IGNORE_CONVERSION_WARNINGS,
            ),
            &zone,
        )
        .ok()
        .filter(|converted| converted.error.is_none())?
        .value
    {
        Datum::Int(value) => Some(value),
        Datum::UInt(value) => Some(value as i64),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(input: &str) -> Result<Vec<StorageClassDef>, String> {
        build_storage_class_settings_from_json(Some(input.as_bytes()))
            .map_err(|error| error.message)
    }

    #[test]
    fn settings_follow_go_decoding() {
        assert_eq!(settings(r#""ia""#).unwrap()[0].tier, "IA");
        assert_eq!(
            settings(r#""AI""#).unwrap_err(),
            "Invalid storage class: invalid storage class tier: AI"
        );
        assert_eq!(
            settings("null").unwrap_err(),
            "Invalid storage class: invalid storage class tier: "
        );
        assert_eq!(
            settings(r#"{"tier":"IA","bogus":1}"#).unwrap_err(),
            r#"Invalid storage class: invalid storage class def: '{"tier":"IA","bogus":1}'"#
        );
        assert_eq!(
            settings(r#"[{"tier":"IA"}, null]"#).unwrap_err(),
            "Invalid storage class: storage class def must not be null"
        );
        assert_eq!(
            settings(r#"{"tier":"IA","transitions":[{"tier":"IA","after_days":30}]}"#).unwrap_err(),
            "Invalid storage class: only transition from 'STANDARD' to 'IA' is allowed"
        );
        assert_eq!(
            settings(r#"{"tier":"IA","names_in":["p0"],"values_in":["1"]}"#).unwrap_err(),
            "Invalid storage class: can not specify 'names_in', 'less_than', or 'values_in' together"
        );
        let defs = settings(r#"{"TIER":"standard","names_in":["P0"]}"#).unwrap();
        assert_eq!(
            (defs[0].tier.as_str(), defs[0].names_in.clone()),
            ("STANDARD", vec!["p0".to_owned()])
        );
    }

    #[test]
    fn options_and_show_create_follow_go() {
        let attribute = |options: Vec<TableOption>| {
            get_engine_attribute_from_storage_class_table_options(&options)
                .map_err(|error| error.message)
        };
        assert_eq!(
            attribute(vec![TableOption::StorageClass("ia".into())]).unwrap(),
            Some(r#"{"storage_class":"IA"}"#.to_owned())
        );
        assert_eq!(
            attribute(vec![
                TableOption::EngineAttribute("{".into()),
                TableOption::EngineAttribute(r#"{"storage_class": "IA"}"#.into()),
            ])
            .unwrap_err(),
            "Invalid engine attribute format: 'unexpected end of JSON input'"
        );
        assert_eq!(
            attribute(vec![TableOption::EngineAttribute("{}".into())]).unwrap_err(),
            "Storage engine does not support ENGINE_ATTRIBUTE."
        );
        assert_eq!(
            get_simple_table_storage_class_for_show_create(r#"{"storage_class": "ia"}"#).unwrap(),
            Some("IA".to_owned())
        );
        assert_eq!(
            get_simple_table_storage_class_for_show_create(
                r#"{"storage_class": {"tier":"STANDARD", "transitions":[{"tier":"IA", "after_days":30}]}}"#
            )
            .unwrap(),
            None
        );
    }
}
