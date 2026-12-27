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

use serde_json::value::RawValue;
use serde_json::Value;
use tidb_ast::TableOption;
use tidb_datatype::{Datum, FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_model::engine_attribute::{
    STORAGE_CLASS_TIER_DEFAULT, STORAGE_CLASS_TIER_IA, STORAGE_CLASS_TIER_STANDARD,
};
use tidb_model::serde_helpers::{go_json_field_matches, RawObjectMembers};
use tidb_model::{StorageClassDef, StorageClassTransitRule, TableInfo};

use tidb_model::partition::PartitionDefinition;
use tidb_table::partition_routing::PartitionKind;
use tidb_terror::MysqlError;

use tidb_table::partition_routing::StorageClass;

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
            &tidb_dbterror::ERR_ENGINE_ATTRIBUTE_INVALID_FORMAT
                .gen_with_stack_by_args(&[format!("'{}'", (&error)).into()]),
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
        has_storage_class = parse_engine_attribute(engine_attribute)?.storage_class.is_some();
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
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                (format!("invalid storage class def: '{text}'"))
                    .to_string()
                    .into(),
            ]),
        )
    };
    let Some(raw) = std::str::from_utf8(input).ok().and_then(|text| serde_json::from_str::<&RawValue>(text).ok()) else {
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
    // `json.Unmarshal` into a string accepts a JSON string, and `null` leaves
    // the string empty.
    let mut tier = String::new();
    if decode_string(raw, &mut tier).is_some() {
        return tier_only(&tier);
    }
    match raw.get().as_bytes().first() {
        Some(b'{') => {
            let mut def = decode_storage_class_def(raw).ok_or_else(invalid_def)?;
            normalize_storage_class_def(&mut def);
            check_storage_class_def(&def)?;
            Ok(vec![def])
        }
        Some(b'[') => {
            // A `null` element decodes to a nil `*StorageClassDef`, which
            // `normalizeStorageClassDefs` refuses in list order.
            let defs = serde_json::from_str::<Vec<&RawValue>>(raw.get())
                .map_err(|_| invalid_def())?
                .into_iter()
                .map(|item| if item.get() == "null" { Some(None) } else { decode_storage_class_def(item).map(Some) })
                .collect::<Option<Vec<_>>>()
                .ok_or_else(invalid_def)?;
            defs.into_iter()
                .map(|def| {
                    let mut def = def.ok_or_else(|| {
                        MysqlError::from_terror(
                            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC
                                .gen_with_stack_by_args(&[
                                    "storage class def must not be null".into(),
                                ]),
                        )
                    })?;
                    normalize_storage_class_def(&mut def);
                    check_storage_class_def(&def)?;
                    Ok(def)
                })
                .collect()
        }
        _ => Err(invalid_def()),
    }
}

/// Go `decodeStorageClassDef`: `encoding/json` with `DisallowUnknownFields`,
/// so an unknown member or a value of the wrong JSON kind fails the decode.
/// Of two members that name one field, the later in the text wins.
fn decode_storage_class_def(raw: &RawValue) -> Option<StorageClassDef> {
    let mut def = StorageClassDef::default();
    for (key, value) in object_members(raw)? {
        if go_json_field_matches(&key, "tier") {
            decode_string(value, &mut def.tier)?;
        } else if go_json_field_matches(&key, "names_in") {
            def.names_in = decode_strings(value)?;
        } else if go_json_field_matches(&key, "less_than") {
            def.less_than = serde_json::from_str(value.get()).ok()?;
        } else if go_json_field_matches(&key, "values_in") {
            def.values_in = decode_strings(value)?;
        } else if go_json_field_matches(&key, "transitions") {
            let rules: Option<Vec<&RawValue>> = serde_json::from_str(value.get()).ok()?;
            def.transitions = rules.unwrap_or_default().into_iter().map(decode_transition).collect::<Option<_>>()?;
        } else {
            return None;
        }
    }
    Some(def)
}

fn object_members(raw: &RawValue) -> Option<Vec<(String, &RawValue)>> {
    serde_json::from_str::<RawObjectMembers<'_>>(raw.get()).ok().map(|members| members.0)
}

/// A JSON `null` leaves a Go string untouched.
fn decode_string(value: &RawValue, destination: &mut String) -> Option<()> {
    if let Some(text) = serde_json::from_str::<Option<String>>(value.get()).ok()? {
        *destination = text;
    }
    Some(())
}

fn decode_strings(value: &RawValue) -> Option<Vec<String>> {
    let texts: Option<Vec<Option<String>>> = serde_json::from_str(value.get()).ok()?;
    Some(texts.unwrap_or_default().into_iter().map(Option::unwrap_or_default).collect())
}

fn decode_transition(raw: &RawValue) -> Option<StorageClassTransitRule> {
    let mut rule = StorageClassTransitRule::default();
    if raw.get() == "null" {
        return Some(rule);
    }
    // A Go `uint` takes only an unsigned integer literal.
    let decode_uint = |value: &RawValue, destination: &mut u64| -> Option<()> {
        match serde_json::from_str::<Value>(value.get()).ok()? {
            Value::Null => {}
            Value::Number(number) => *destination = number.as_u64()?,
            _ => return None,
        }
        Some(())
    };
    for (key, value) in object_members(raw)? {
        if go_json_field_matches(&key, "tier") {
            decode_string(value, &mut rule.tier)?;
        } else if go_json_field_matches(&key, "after_days") {
            decode_uint(value, &mut rule.after_days)?;
        } else if go_json_field_matches(&key, "after_seconds") {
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
        &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
            (format!("invalid storage class tier: {tier}"))
                .to_string()
                .into(),
        ]),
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
    let fields = serde_json::from_str::<serde_json::Map<String, Value>>(engine_attribute).map_err(|error| {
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

/// Go `*model.StorageClassSettings` as the log lines carry it.
#[must_use]
pub fn settings_field(defs: &[StorageClassDef]) -> tidb_log::Field {
    #[derive(serde::Serialize)]
    struct StorageClassSettings<'a> {
        defs: &'a [StorageClassDef],
    }
    json_field("settings", &StorageClassSettings { defs })
}

/// `zap.Any` of a value that `encoding/json` writes.
fn json_field(key: &str, value: &impl serde::Serialize) -> tidb_log::Field {
    tidb_log::Field::new(key, tidb_log::Value::Reflect(serde_json::to_string(value).unwrap_or_default()))
}

/// Go `setStorageClassForTable`.
fn set_storage_class_for_table(info: &mut TableInfo, tier: &str, transitions: &[StorageClassTransitRule]) {
    info.storage_class_tier = tier.to_owned();
    info.storage_class_transitions = transitions.to_vec().into();
    tidb_logutil::bg_logger().info(
        "storage class: set table storage class",
        &[
            tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id)),
            tidb_log::Field::string("tier", tier),
            json_field("transitions", &(!transitions.is_empty()).then_some(transitions)),
        ],
    );
}

/// Go `BuildStorageClassForTable`: the first definition without a scope,
/// else the default tier.
pub fn build_storage_class_for_table(info: &mut TableInfo, defs: &[StorageClassDef]) {
    match defs.iter().find(|def| def.has_no_scope_def()) {
        Some(def) => set_storage_class_for_table(info, &def.tier, &def.transitions),
        None => set_storage_class_for_table(info, STORAGE_CLASS_TIER_DEFAULT, &[]),
    }
}

/// Go `rebuildStorageClassForPartitions` over every definition in
/// `definitions`. An attribute that names no storage class leaves them unset.
/// `expr` is Go `PartitionInfo.Expr` of the key `kind` was built from.
pub fn rebuild_storage_class_for_partitions(
    engine_attribute: &str,
    kind: &PartitionKind,
    expr: &str,
    definitions: &mut [PartitionDefinition],
    ctx: &tidb_metabuild::Context,
) -> Result<(), MysqlError> {
    let Some(settings) = get_storage_class_settings_from_table_info(engine_attribute)? else {
        return Ok(());
    };
    let classes = build_storage_class_for_partitions(
        &settings,
        StorageClassPartitionKey { kind, expr },
        &definitions.iter().collect::<Vec<_>>(),
        ctx,
    )?;
    for (definition, (tier, transitions)) in definitions.iter_mut().zip(classes) {
        definition.storage_class_tier = tier;
        definition.storage_class_transitions = transitions.into();
    }
    Ok(())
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
            match crate::storage_class_interval::convert_storage_class_interval_to_less_than(key, interval, now) {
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
    pub fn matching_def(&self, partition: &PartitionDefinition) -> Result<Option<&'a StorageClassDef>, MysqlError> {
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
                if is_partition_match_less_than(self.kind, partition, &self.less_than_literals[i], self.ctx)? {
                    return Ok(Some(def));
                }
            }
            if !def.values_in.is_empty() && is_partition_match_values_in(partition, &def.values_in) {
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
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(
                    &["'less_than' only supports RANGE partitions".into()],
                ),
            ));
        }
        if partitions
            .iter()
            .any(|partition| partition.less_than.len() != 1)
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(
                    &["'less_than' only supports single-column RANGE partitions".into()],
                ),
            ));
        }
    }
    if !def.values_in.is_empty() {
        if method != PartitionMethod::List {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(
                    &["'values_in' only supports LIST partitions".into()],
                ),
            ));
        }
        if partitions
            .iter()
            .any(|partition| {
                partition
                    .in_values
                    .snapshot()
                    .iter()
                    .any(|values| values.len() != 1)
            })
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(
                    &["'values_in' only supports single-column LIST partitions".into()],
                ),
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
            left = tidb_datatype::wrap_str_in_single_quotes(&left);
        }
    }
    compare_range_partition_values(kind, &left, less_than, ctx).map(|_| ())
}

/// Go `isSingleQuotedPartitionValue`.
fn is_single_quoted_partition_value(value: &str) -> bool {
    value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'')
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
                    &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC
                        .gen_with_stack_by_args(&[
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
        tidb_datatype::wrap_str_in_single_quotes(right)
    };
    let invalid = || {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                (format!("invalid 'less_than' value: {right}"))
                    .to_string()
                    .into(),
            ]),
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
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                (format!("invalid RANGE partition value: {left}"))
                    .to_string()
                    .into(),
            ]),
        )
    })?;
    let right_value = get_range_value(right, unsigned, ctx).ok_or_else(|| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC.gen_with_stack_by_args(&[
                (format!("invalid 'less_than' value: {right}"))
                    .to_string()
                    .into(),
            ]),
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
    value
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
        .int_bits()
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

    /// Of two members that name one field Go keeps the later in the text; a
    /// `null` leaves the field, and an unknown member is refused.
    #[test]
    fn a_later_member_of_one_field_wins() {
        let defs = |json: &str| {
            build_storage_class_settings_from_json(Some(json.as_bytes())).map_err(|error| error.message)
        };
        assert_eq!(defs(r#"{"tier":"IA","Tier":"STANDARD"}"#).unwrap()[0].tier, "STANDARD");
        assert_eq!(defs(r#"{"Tier":"STANDARD","tier":"IA"}"#).unwrap()[0].tier, "IA");
        let def = &defs(r#"[{"tier":"IA","tier":null,"names_in":["P0",null],"transitions":null}]"#).unwrap()[0];
        assert_eq!((def.tier.as_str(), def.names_in.as_slice()), ("IA", &["p0".to_owned(), String::new()][..]));
        assert!(defs(r#"{"tier":"IA","other":1}"#).unwrap_err().contains("invalid storage class def"));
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
