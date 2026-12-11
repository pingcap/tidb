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

//! Go master `pkg/ddl/storage_class_interval.go` (74567244061): the
//! `INTERVAL <n> <unit>` form of a storage class `less_than` selector, which
//! stands for the boundary literal `now - interval` in the partition key's
//! domain.

use chrono::{DateTime, NaiveDateTime, Timelike, Utc};
use tidb_datatype::{CoreTime, FieldTypeCode, Time, TimeType};
use tidb_model::partition::PartitionInfo;
use tidb_model::TableInfo;
use tidb_table::partition_routing::PartitionKind;
use tidb_terror::MysqlError;

use crate::storage_class::{StorageClassDef, StorageClassPartitionKey};

/// Go `storageClassInterval`: a parsed `INTERVAL <n> <unit>` value of
/// `less_than`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageClassInterval {
    count: i64,
    unit: StorageClassIntervalUnit,
}

/// The units of Go `storageClassIntervalUnits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StorageClassIntervalUnit {
    Year,
    Quarter,
    Month,
    Week,
    Day,
}

fn storage_class_interval_unit(unit: &str) -> Option<StorageClassIntervalUnit> {
    Some(match unit.to_uppercase().as_str() {
        "YEAR" => StorageClassIntervalUnit::Year,
        "QUARTER" => StorageClassIntervalUnit::Quarter,
        "MONTH" => StorageClassIntervalUnit::Month,
        "WEEK" => StorageClassIntervalUnit::Week,
        "DAY" => StorageClassIntervalUnit::Day,
        _ => return None,
    })
}

fn invalid_spec(message: impl Into<String>) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_STORAGE_CLASS_INVALID_SPEC
            .gen_with_stack_by_args(&[message.into().into()]),
    )
}

/// Go `%-.64s`: at most 64 characters of `value`.
fn truncate_64(value: &str) -> String {
    value.chars().take(64).collect()
}

/// Go `parseStorageClassInterval`. `Ok(None)` is a boundary literal rather
/// than an interval; Go's `isInterval` is true for `Ok(Some(_))` and for
/// every error.
///
/// # Errors
/// `ErrStorageClassInvalidSpec` for a value starting with `INTERVAL` that is
/// not `INTERVAL <n> YEAR|QUARTER|MONTH|WEEK|DAY` with a positive `<n>`.
pub fn parse_storage_class_interval(
    value: &str,
) -> Result<Option<StorageClassInterval>, MysqlError> {
    let fields = value.split_whitespace().collect::<Vec<_>>();
    if fields
        .first()
        .is_none_or(|first| !first.eq_ignore_ascii_case("INTERVAL"))
    {
        return Ok(None);
    }
    let invalid = || {
        invalid_spec(format!(
            "invalid 'less_than' interval: '{}', expected 'INTERVAL <n> YEAR|QUARTER|MONTH|WEEK|DAY' with a positive integer <n>",
            truncate_64(value)
        ))
    };
    let [_, count, unit] = fields.as_slice() else {
        return Err(invalid());
    };
    if !count.bytes().all(|c| c.is_ascii_digit()) {
        return Err(invalid());
    }
    let count = match count.parse::<i64>() {
        Ok(count) if count > 0 => count,
        _ => return Err(invalid()),
    };
    let unit = storage_class_interval_unit(unit).ok_or_else(invalid)?;
    Ok(Some(StorageClassInterval { count, unit }))
}

/// The longest whole-second span a Go `time.Duration` measures without
/// saturating (`math.MaxInt64` nanoseconds is 9223372036.85 s).
const MAX_DURATION_SECONDS: i64 = i64::MAX / 1_000_000_000;

impl StorageClassInterval {
    /// Go `lessThanTime`: `now` minus the interval in UTC, truncated to the
    /// second, with the MySQL month-end semantics of `DATE_SUB`.
    ///
    /// # Errors
    /// `ErrStorageClassInvalidSpec` when the result is before year 1 or the
    /// span is longer than a Go `time.Duration` holds (about 292 years).
    pub fn less_than_time(self, now: DateTime<Utc>) -> Result<NaiveDateTime, MysqlError> {
        let out_of_range = || invalid_spec("'less_than' interval is out of range");
        let (mut years, mut months, mut days) = (0, 0, 0);
        match self.unit {
            StorageClassIntervalUnit::Year => years = self.count,
            StorageClassIntervalUnit::Quarter => {
                if self.count > i64::MAX / 3 {
                    return Err(out_of_range());
                }
                months = self.count * 3;
            }
            StorageClassIntervalUnit::Month => months = self.count,
            StorageClassIntervalUnit::Week => {
                if self.count > i64::MAX / 7 {
                    return Err(out_of_range());
                }
                days = self.count * 7;
            }
            StorageClassIntervalUnit::Day => days = self.count,
        }
        let now = now
            .naive_utc()
            .with_nanosecond(0)
            .expect("zero nanoseconds is valid");
        let core = core_time_from_naive(now);
        let less_than = core
            .add_date(-years, -months, -days)
            .map_err(|_| out_of_range())?;
        if less_than.year() < 1 {
            return Err(out_of_range());
        }
        let less_than = naive_from_core_time(less_than).ok_or_else(out_of_range)?;
        // Keep intervals within what a time.Duration measures, about 292 years.
        if now.signed_duration_since(less_than).num_seconds() > MAX_DURATION_SECONDS {
            return Err(out_of_range());
        }
        Ok(less_than)
    }
}

fn core_time_from_naive(time: NaiveDateTime) -> CoreTime {
    use chrono::Datelike;
    CoreTime::from_date(
        u16::try_from(time.year()).expect("a chrono UTC year since 1 fits in u16"),
        u8::try_from(time.month()).expect("a month fits in u8"),
        u8::try_from(time.day()).expect("a day fits in u8"),
        u8::try_from(time.hour()).expect("an hour fits in u8"),
        u8::try_from(time.minute()).expect("a minute fits in u8"),
        u8::try_from(time.second()).expect("a second fits in u8"),
        time.nanosecond() / 1_000,
    )
}

fn naive_from_core_time(time: CoreTime) -> Option<NaiveDateTime> {
    chrono::NaiveDate::from_ymd_opt(
        i32::from(time.year()),
        u32::from(time.month()),
        u32::from(time.day()),
    )?
    .and_hms_micro_opt(
        u32::from(time.hour()),
        u32::from(time.minute()),
        u32::from(time.second()),
        time.microsecond(),
    )
}

/// Go `storageClassIntervalNow`: the time interval selectors are evaluated
/// at, which the `mockStorageClassIntervalNow` failpoint replaces.
#[must_use]
pub fn storage_class_interval_now() -> DateTime<Utc> {
    let mut now = Utc::now();
    tidb_failpoint::inject_call(
        "github.com/pingcap/tidb/pkg/ddl/mockStorageClassIntervalNow",
        &mut now,
    );
    now
}

/// Go `storageClassIntervalKeyKind`: how a `less_than` time maps onto the
/// partition key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageClassIntervalKeyKind {
    /// RANGE COLUMNS over one DATE or DATETIME column.
    ColumnTime,
    /// RANGE (TO_DAYS(col)).
    ToDays,
    /// RANGE (TO_SECONDS(col)).
    ToSeconds,
    /// RANGE (YEAR(col)).
    Year,
    /// RANGE (UNIX_TIMESTAMP(col)).
    UnixTimestamp,
}

fn err_storage_class_interval_unsupported_partition() -> MysqlError {
    invalid_spec(
        "'less_than' interval only supports RANGE COLUMNS(DATE/DATETIME), RANGE(TO_DAYS(col)), RANGE(TO_SECONDS(col)), RANGE(YEAR(col)) or RANGE(UNIX_TIMESTAMP(col)) partitions",
    )
}

/// Go `unwrapParentheses`: `expr` without the parentheses around it, so that
/// `RANGE ((TO_DAYS(d)))` is read as `RANGE (TO_DAYS(d))`.
fn unwrap_parentheses(mut expr: &tidb_ast::Expr) -> &tidb_ast::Expr {
    while let tidb_ast::Expr::Paren(inner) = expr {
        expr = inner;
    }
    expr
}

/// Go `getStorageClassIntervalKeyKind`.
///
/// # Errors
/// `ErrStorageClassInvalidSpec` when interval selectors do not support the
/// partition key.
pub fn get_storage_class_interval_key_kind(
    key: StorageClassPartitionKey<'_>,
) -> Result<StorageClassIntervalKeyKind, MysqlError> {
    match key.kind {
        PartitionKind::RangeColumns { field_types, .. } => match field_types.as_slice() {
            [column] if matches!(column.code(), FieldTypeCode::Date | FieldTypeCode::Datetime) => {
                Ok(StorageClassIntervalKeyKind::ColumnTime)
            }
            _ => Err(err_storage_class_interval_unsupported_partition()),
        },
        PartitionKind::Range { .. } => {
            let expr = tidb_model::generated_expr::parse_expression(key.expr)
                .map_err(|_| err_storage_class_interval_unsupported_partition())?;
            let (name, args) = match unwrap_parentheses(&expr) {
                tidb_ast::Expr::Func { name, args, .. }
                | tidb_ast::Expr::GenericFuncCall { name, args, .. } => (name, args),
                _ => return Err(err_storage_class_interval_unsupported_partition()),
            };
            if !matches!(args.as_slice(), [tidb_ast::Expr::Column(_)]) {
                return Err(err_storage_class_interval_unsupported_partition());
            }
            match name.to_lowercase().as_str() {
                "to_days" => Ok(StorageClassIntervalKeyKind::ToDays),
                "to_seconds" => Ok(StorageClassIntervalKeyKind::ToSeconds),
                "year" => Ok(StorageClassIntervalKeyKind::Year),
                "unix_timestamp" => Ok(StorageClassIntervalKeyKind::UnixTimestamp),
                _ => Err(err_storage_class_interval_unsupported_partition()),
            }
        }
        _ => Err(err_storage_class_interval_unsupported_partition()),
    }
}

/// Go `checkStorageClassRulesForNewPartitionKey`: when `ALTER TABLE ...
/// PARTITION BY` gives the table a new partition key, its storage class
/// rules are checked as new ones, including the interval capability gate.
/// A key that does not change and a move between string keys are skipped.
///
/// # Errors
/// The errors of [`check_storage_class_less_than_partition_key`] and
/// [`check_storage_class_interval_compatibility`].
pub fn check_storage_class_rules_for_new_partition_key(
    old_tb_info: &TableInfo,
    new_tb_info: &TableInfo,
) -> Result<(), MysqlError> {
    let old_partition = old_tb_info
        .partition
        .as_ref()
        .map(|partition| partition.read().clone());
    let new_partition = new_tb_info
        .partition
        .as_ref()
        .map(|partition| partition.read().clone());
    if !storage_class_partition_key_changed(old_partition.as_ref(), new_partition.as_ref())
        || (is_storage_class_string_range_key(old_tb_info)
            && is_storage_class_string_range_key(new_tb_info))
    {
        return Ok(());
    }
    check_storage_class_less_than_partition_key(&new_tb_info.engine_attribute, new_tb_info)?;
    // The new key can turn a stored value into an active interval, so it is
    // gated like a new interval rule.
    check_storage_class_interval_compatibility(&new_tb_info.engine_attribute)
}

/// Go `storageClassPartitionKeyChanged`.
#[must_use]
pub fn storage_class_partition_key_changed(
    old: Option<&PartitionInfo>,
    new: Option<&PartitionInfo>,
) -> bool {
    let (Some(old), Some(new)) = (old, new) else {
        return true;
    };
    if old.partition_type == tidb_ast::PartitionType::NONE {
        return true;
    }
    if old.partition_type != new.partition_type
        || !tidb_hack::GoCaseCompare::go_equal_fold(old.expr.as_str(), &new.expr)
        || old.columns.len() != new.columns.len()
    {
        return true;
    }
    let (old_columns, new_columns) = (old.columns.snapshot(), new.columns.snapshot());
    old_columns
        .iter()
        .zip(&new_columns)
        .any(|(old, new)| old.lowercase() != new.lowercase())
}

/// Go `isStorageClassStringRangeKey`: `tb_info` is partitioned by RANGE
/// COLUMNS on a single string column.
#[must_use]
pub fn is_storage_class_string_range_key(tb_info: &TableInfo) -> bool {
    let Some(partition) = tb_info.partition.as_ref() else {
        return false;
    };
    let partition = partition.read();
    if partition.partition_type != tidb_ast::PartitionType::RANGE || partition.columns.len() != 1 {
        return false;
    }
    let column_name = partition.columns.snapshot()[0].lowercase().to_owned();
    tb_info
        .columns
        .iter_deref()
        .find(|column| column.read().name.lowercase() == column_name)
        .is_some_and(|column| column.read().field_type.code().is_string())
}

/// [`is_storage_class_string_range_key`] over a partition key: RANGE COLUMNS
/// on a single string column.
pub(crate) fn is_storage_class_string_range_key_for(key: StorageClassPartitionKey<'_>) -> bool {
    matches!(key.kind, PartitionKind::RangeColumns { field_types, .. }
        if field_types.len() == 1 && field_types[0].code().is_string())
}

/// Go `convertStorageClassIntervalToLessThan`: the `less_than` literal the
/// interval stands for at `now`, in the partition key's domain, so that
/// partitions match exactly as for a literal selector.
///
/// # Errors
/// An unsupported partition key or an out-of-range interval.
pub fn convert_storage_class_interval_to_less_than(
    key: StorageClassPartitionKey<'_>,
    interval: StorageClassInterval,
    now: DateTime<Utc>,
) -> Result<String, MysqlError> {
    let kind = get_storage_class_interval_key_kind(key)?;
    let less_than = interval.less_than_time(now)?;
    let less_than_datetime = Time::new(core_time_from_naive(less_than), TimeType::DateTime, 6)
        .expect("a DATETIME(6) built from a calendar time is valid");
    let zero_date =
        Time::new(CoreTime::default(), TimeType::Date, 0).expect("the zero date is valid");
    // Each key function rounds the less_than time down, the same way it maps a
    // row, so a partition matches only if all its values are before that time.
    Ok(match kind {
        StorageClassIntervalKeyKind::ToDays => {
            tidb_datatype::timestamp_diff("DAY", zero_date, less_than_datetime)
                .expect("DAY is a TIMESTAMPDIFF unit")
                .to_string()
        }
        StorageClassIntervalKeyKind::ToSeconds => {
            tidb_datatype::timestamp_diff("SECOND", zero_date, less_than_datetime)
                .expect("SECOND is a TIMESTAMPDIFF unit")
                .to_string()
        }
        StorageClassIntervalKeyKind::Year => {
            use chrono::Datelike;
            less_than.year().to_string()
        }
        StorageClassIntervalKeyKind::UnixTimestamp => less_than.and_utc().timestamp().to_string(),
        StorageClassIntervalKeyKind::ColumnTime => less_than_datetime.to_string(),
    })
}

/// Go `checkStorageClassIntervalDef`: the rule-level restrictions of an
/// interval selector.
///
/// # Errors
/// An invalid interval, a tier other than IA, or transitions beside it.
pub fn check_storage_class_interval_def(def: &StorageClassDef) -> Result<(), MysqlError> {
    let Some(less_than) = def.less_than() else {
        return Ok(());
    };
    if parse_storage_class_interval(less_than)?.is_none() {
        return Ok(());
    }
    if def.tier() != tidb_model::engine_attribute::STORAGE_CLASS_TIER_IA {
        return Err(invalid_spec("'less_than' interval only supports tier 'IA'"));
    }
    if !def.transitions().is_empty() {
        return Err(invalid_spec(
            "can not specify 'less_than' interval and 'transitions' together",
        ));
    }
    Ok(())
}

/// Go `storageClassDateLiteralPattern`: a `less_than` literal written as a
/// date or datetime, optionally single-quoted.
fn is_storage_class_date_literal(value: &str) -> bool {
    static PATTERN: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        tidb_go_regexp::compile(
            r"^'?\d{4}[-/.]\d{1,2}[-/.]\d{1,2}([ T]\d{1,2}:\d{1,2}(:\d{1,2}(\.\d*)?)?)?'?$",
            true,
        )
        .expect("the date literal pattern compiles")
    });
    PATTERN.is_match(value)
}

/// Go `checkStorageClassLessThanPartitionKey`: rejects a `less_than`
/// selector that cannot be compared with the partition key of `tb_info`:
/// an interval on a key it cannot map a time onto, or a date literal on an
/// integer RANGE key, which would be evaluated as arithmetic
/// (2023-02-01 = 2020) and silently match no partition. Only new CREATE and
/// ALTER requests are checked; a nonpartitioned table ignores partition
/// selectors.
///
/// # Errors
/// `ErrEngineAttributeInvalidFormat` for an unparsable attribute, else
/// `ErrStorageClassInvalidSpec`.
pub fn check_storage_class_less_than_partition_key(
    engine_attribute: &str,
    tb_info: &TableInfo,
) -> Result<(), MysqlError> {
    let Some(partition) = tb_info.partition.as_ref() else {
        return Ok(());
    };
    if engine_attribute.is_empty() {
        return Ok(());
    }
    let Some(defs) =
        crate::storage_class::get_storage_class_settings_from_table_info(engine_attribute)?
    else {
        return Ok(());
    };
    let partition = partition.read().clone();
    let range_key = partition.partition_type == tidb_ast::PartitionType::RANGE;
    let integer_range_key = range_key && partition.columns.is_empty();
    // Go reads the key from `tbInfo` only where a rule needs it.
    let mut spec = None;
    let mut spec = || -> Result<tidb_table::partition_routing::PartitionExpr, MysqlError> {
        if let Some(spec) = &spec {
            return Ok(Clone::clone(spec));
        }
        let columns = tb_info.columns.iter_deref().collect::<Vec<_>>();
        let built = tidb_table::table_from_meta::partition_spec_for(&columns, &partition)?;
        spec = Some(built.clone());
        Ok(built)
    };
    for def in &defs {
        let Some(less_than) = def.less_than() else {
            continue;
        };
        let Some(interval) = parse_storage_class_interval(less_than)? else {
            if integer_range_key && is_storage_class_date_literal(less_than.trim()) {
                return Err(invalid_spec(format!(
                    "'less_than' value '{}' is a date, but the RANGE partition key is an integer; use 'INTERVAL <n> <unit>' or an integer value",
                    truncate_64(less_than)
                )));
            }
            // Parse every literal, even one that no partition reaches, such as
            // when names_in names every partition.
            if range_key {
                let spec = spec()?;
                // Go compares under a fresh `exprstatic.NewExprContext()`.
                crate::storage_class::check_storage_class_less_than_value(
                    &spec.kind,
                    less_than,
                    &tidb_metabuild::Context::new([]),
                )?;
            }
            continue;
        };
        check_storage_class_interval_def(def)?;
        let spec = spec()?;
        get_storage_class_interval_key_kind(StorageClassPartitionKey {
            kind: &spec.kind,
            expr: &partition.expr,
        })?;
        // An out-of-range interval does not depend on the time, so reject it
        // now rather than when a partition first reaches the rule.
        interval.less_than_time(storage_class_interval_now())?;
    }
    Ok(())
}

/// Go `checkStorageClassIntervalCompatibility`: a new rule with an interval
/// selector is rejected until every TiDB node evaluates intervals, since
/// older nodes would fail partition DDL on the table.
///
/// # Errors
/// The server-info read error, or `ErrGeneralUnsupportedDDL` while a node
/// does not advertise `StorageClassInterval`.
pub fn check_storage_class_interval_compatibility(
    engine_attribute: &str,
) -> Result<(), MysqlError> {
    if engine_attribute.is_empty() {
        return Ok(());
    }
    // A malformed rule is reported by the other admission checks or the job.
    let Ok(Some(defs)) =
        crate::storage_class::get_storage_class_settings_from_table_info(engine_attribute)
    else {
        return Ok(());
    };
    let has_interval = defs.iter().any(|def| {
        def.less_than()
            .is_some_and(|less_than| !matches!(parse_storage_class_interval(less_than), Ok(None)))
    });
    if !has_interval {
        return Ok(());
    }
    let servers = tidb_domain_serverinfo::serverinfo_syncer::get_all_server_info_global()
        .map_err(MysqlError::unknown)?;
    let unsupported = |message: &str| {
        MysqlError::from_terror(&tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack(message))
    };
    if servers.is_empty() {
        return Err(unsupported(
            "cannot determine whether all TiDB nodes support storage class interval selectors",
        ));
    }
    if servers
        .values()
        .any(|server| !server.static_info.storage_class_interval)
    {
        return Err(unsupported(
            "some TiDB nodes do not support storage class interval selectors; finish upgrading all nodes before using them",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_class::StorageClassPartitionEvaluator;
    use chrono::TimeZone;
    use std::collections::BTreeMap;

    fn interval(value: &str) -> StorageClassInterval {
        parse_storage_class_interval(value).unwrap().unwrap()
    }

    fn utc(text: &str) -> DateTime<Utc> {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
    }

    /// Go `buildStorageClassTableInfo`.
    fn table_info(sql: &str) -> TableInfo {
        let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(sql).unwrap() else {
            panic!("{sql} is DDL")
        };
        let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
            panic!("{sql} creates a table")
        };
        let ctx = tidb_metabuild::Context::new([]);
        let mut info = crate::table_info_build::build_table_info_from_ast(
            create,
            "utf8mb4",
            "utf8mb4_bin",
            &ctx,
            false,
        )
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        // Go `BuildTableInfoFromAST` resolves the partitions' storage classes.
        if let Some(partition) = info.partition.clone() {
            let partition = partition.read().clone();
            let columns = info.columns.iter_deref().collect::<Vec<_>>();
            let spec =
                tidb_table::table_from_meta::partition_spec_for(&columns, &partition).unwrap();
            let mut definitions = partition.definitions.snapshot();
            crate::storage_class::rebuild_storage_class_for_partitions(
                &info.engine_attribute,
                &spec,
                &partition.expr,
                &mut definitions,
                &ctx,
            )
            .unwrap();
            let mut partition = partition;
            partition.definitions = definitions.into();
            info.partition = Some(tidb_model::GoShared::new(partition));
        }
        info
    }

    fn with_key<T>(info: &TableInfo, f: impl FnOnce(StorageClassPartitionKey<'_>) -> T) -> T {
        let Some(partition) = info.partition.as_ref() else {
            return f(StorageClassPartitionKey {
                kind: &PartitionKind::None,
                expr: "",
            });
        };
        let partition = partition.read().clone();
        let columns = info.columns.iter_deref().collect::<Vec<_>>();
        let spec = tidb_table::table_from_meta::partition_spec_for(&columns, &partition).unwrap();
        f(StorageClassPartitionKey {
            kind: &spec.kind,
            expr: &partition.expr,
        })
    }

    /// Go `evalStorageClassTiers`.
    fn eval_tiers(
        info: &TableInfo,
        storage_class: &str,
        now: DateTime<Utc>,
    ) -> BTreeMap<String, String> {
        let defs = crate::storage_class::build_storage_class_settings_from_json(Some(
            storage_class.as_bytes(),
        ))
        .unwrap();
        let definitions = info
            .partition
            .as_ref()
            .unwrap()
            .read()
            .definitions
            .snapshot();
        let refs = definitions.iter().collect::<Vec<_>>();
        let ctx = tidb_metabuild::Context::new([]);
        with_key(info, |key| {
            let evaluator =
                StorageClassPartitionEvaluator::new(key, &refs, &defs, now, &ctx).unwrap();
            definitions
                .iter()
                .map(|definition| {
                    let tier = evaluator.matching_def(definition).unwrap().map_or(
                        tidb_model::engine_attribute::STORAGE_CLASS_TIER_DEFAULT,
                        |def| def.tier(),
                    );
                    (definition.name.lowercase().to_owned(), tier.to_owned())
                })
                .collect()
        })
    }

    /// Go `TestParseStorageClassInterval`.
    #[test]
    fn parse_storage_class_interval_follows_go() {
        for (value, count, unit) in [
            ("INTERVAL 3 YEAR", 3, StorageClassIntervalUnit::Year),
            ("interval 1 quarter", 1, StorageClassIntervalUnit::Quarter),
            (
                "  Interval   12  Month ",
                12,
                StorageClassIntervalUnit::Month,
            ),
            ("INTERVAL 2 WEEK", 2, StorageClassIntervalUnit::Week),
            ("INTERVAL 90 DAY", 90, StorageClassIntervalUnit::Day),
            (
                "INTERVAL 3650000 DAY",
                3_650_000,
                StorageClassIntervalUnit::Day,
            ),
        ] {
            assert_eq!(
                interval(value),
                StorageClassInterval { count, unit },
                "{value}"
            );
        }
        for literal in [
            "2023-01-01",
            "'2023-01-01'",
            "100",
            "MAXVALUE",
            "",
            "INTERVALS 3 YEAR",
            "TO_DAYS('2023-01-01')",
        ] {
            assert_eq!(
                parse_storage_class_interval(literal).unwrap(),
                None,
                "{literal}"
            );
        }
        for invalid in [
            "INTERVAL",
            "INTERVAL 3",
            "INTERVAL YEAR",
            "INTERVAL 0 DAY",
            "INTERVAL -1 DAY",
            "INTERVAL +1 DAY",
            "INTERVAL 1.5 DAY",
            "INTERVAL 1 HOUR",
            "INTERVAL 1 SECOND",
            "INTERVAL 1 DAYS",
            "INTERVAL 1 DAY + 1",
            "INTERVAL 1 DAY 1",
            "INTERVAL @n DAY",
            "INTERVAL (SELECT 1) DAY",
            "INTERVAL a DAY",
            "INTERVAL 99999999999999999999 DAY",
            "INTERVAL '3' YEAR",
        ] {
            let error = parse_storage_class_interval(invalid).unwrap_err();
            assert!(
                error.message.contains("invalid 'less_than' interval"),
                "{invalid}: {}",
                error.message
            );
        }
    }

    /// Go `TestStorageClassIntervalLessThanTime`.
    #[test]
    fn less_than_time_follows_go() {
        for (now, value, expected) in [
            (
                utc("2026-10-31 18:00:00"),
                "INTERVAL 3 YEAR",
                "2023-10-31 18:00:00",
            ),
            // MySQL month-end semantics: clamp to the last day of the month.
            (
                utc("2024-03-31 00:00:00"),
                "INTERVAL 1 MONTH",
                "2024-02-29 00:00:00",
            ),
            (
                utc("2023-03-31 00:00:00"),
                "INTERVAL 1 MONTH",
                "2023-02-28 00:00:00",
            ),
            (
                utc("2024-02-29 12:00:00"),
                "INTERVAL 1 YEAR",
                "2023-02-28 12:00:00",
            ),
            (
                utc("2026-05-31 00:00:00"),
                "INTERVAL 1 QUARTER",
                "2026-02-28 00:00:00",
            ),
            (
                utc("2026-01-07 00:00:00"),
                "INTERVAL 2 WEEK",
                "2025-12-24 00:00:00",
            ),
            (
                utc("2026-03-01 00:00:00"),
                "INTERVAL 1 DAY",
                "2026-02-28 00:00:00",
            ),
            // The less_than time is always computed in UTC.
            (
                chrono::FixedOffset::east_opt(8 * 3600)
                    .unwrap()
                    .with_ymd_and_hms(2026, 11, 1, 2, 0, 0)
                    .unwrap()
                    .with_timezone(&Utc),
                "INTERVAL 3 YEAR",
                "2023-10-31 18:00:00",
            ),
        ] {
            assert_eq!(
                interval(value).less_than_time(now).unwrap(),
                utc(expected).naive_utc(),
                "{now} - {value}"
            );
        }
        // Truncated to the second, as a TTL expire time.
        assert_eq!(
            interval("INTERVAL 1 DAY")
                .less_than_time(utc("2026-03-02 10:00:00") + chrono::Duration::milliseconds(1500))
                .unwrap(),
            utc("2026-03-01 10:00:01").naive_utc()
        );
        for out_of_range in [
            "INTERVAL 2027 YEAR",
            "INTERVAL 3650001 DAY",
            "INTERVAL 9000000000000000000 WEEK",
            "INTERVAL 99999999999 YEAR",
            // Longer than a time.Duration can hold, and WEEK or QUARTER counts whose product overflows.
            "INTERVAL 400 YEAR",
            "INTERVAL 2635249153387078803 WEEK",
            "INTERVAL 3074457345618258603 QUARTER",
        ] {
            let error = interval(out_of_range)
                .less_than_time(utc("2026-01-01 00:00:00"))
                .unwrap_err();
            assert!(
                error.message.contains("out of range"),
                "{out_of_range}: {}",
                error.message
            );
        }
    }

    /// Go `TestStorageClassIntervalPartitionKeys`.
    #[test]
    fn interval_partition_keys_follow_go() {
        for sql in [
            "create table t (dt date) partition by range columns (dt) (partition p0 values less than ('2023-01-01'))",
            "create table t (dt datetime) partition by range columns (dt) (partition p0 values less than ('2023-01-01 00:00:00'))",
            "create table t (dt date) partition by range (to_days(dt)) (partition p0 values less than (to_days('2023-01-01')))",
            "create table t (dt datetime) partition by range (TO_DAYS(dt)) (partition p0 values less than (738886))",
            "create table t (ts timestamp) partition by range (unix_timestamp(ts)) (partition p0 values less than (unix_timestamp('2023-01-01 00:00:00')))",
            "create table t (dt datetime) partition by range (to_seconds(dt)) (partition p0 values less than (to_seconds('2023-01-01 00:00:00')))",
            "create table t (dt date) partition by range (year(dt)) (partition p0 values less than (2023))",
            "create table t (dt date) partition by range ((to_days(dt))) (partition p0 values less than (to_days('2023-01-01')))",
        ] {
            let info = table_info(sql);
            with_key(&info, |key| get_storage_class_interval_key_kind(key)).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        for sql in [
            "create table t (id int)",
            "create table t (id int) partition by range columns (id) (partition p0 values less than (10))",
            "create table t (s varchar(10)) partition by range columns (s) (partition p0 values less than ('2023-01-01'))",
            "create table t (dt date, id int) partition by range columns (dt, id) (partition p0 values less than ('2023-01-01', 1))",
            "create table t (id int) partition by range (id) (partition p0 values less than (10))",
            "create table t (dt date) partition by range (month(dt)) (partition p0 values less than (6))",
            "create table t (dt date) partition by range (dayofyear(dt)) (partition p0 values less than (100))",
            "create table t (dt date) partition by list (to_days(dt)) (partition p0 values in (10))",
            "create table t (dt date) partition by hash (to_days(dt)) partitions 2",
        ] {
            let info = table_info(sql);
            let error = with_key(&info, |key| get_storage_class_interval_key_kind(key)).unwrap_err();
            assert!(error.message.contains("'less_than' interval only supports"), "{sql}: {}", error.message);
        }
    }

    /// Go `TestStorageClassIntervalMatchesPartitions`.
    #[test]
    fn interval_matches_partitions_follow_go() {
        // Evaluated at UTC 2026-10-31 18:00, so the less_than time is
        // 2023-10-31 18:00 and p202311 does not match.
        let now = utc("2026-10-31 18:00:00");
        let rule = r#"{"tier":"IA","less_than":"INTERVAL 3 YEAR"}"#;
        let tiers = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(name, tier)| ((*name).to_owned(), (*tier).to_owned()))
                .collect::<BTreeMap<_, _>>()
        };
        let cases = [
            (
                "create table t (dt date) partition by range columns (dt) (
partition p202310 values less than ('2023-10-01'), partition p20231031 values less than ('2023-10-31'),
partition p202311 values less than ('2023-11-01'), partition pmax values less than (maxvalue))",
                tiers(&[("p202310", "IA"), ("p20231031", "IA"), ("p202311", "STANDARD"), ("pmax", "STANDARD")]),
            ),
            (
                "create table t (dt datetime) partition by range columns (dt) (
partition p0 values less than ('2023-10-31 18:00:00'), partition p1 values less than ('2023-10-31 18:00:01'),
partition pmax values less than (maxvalue))",
                tiers(&[("p0", "IA"), ("p1", "STANDARD"), ("pmax", "STANDARD")]),
            ),
            (
                "create table t (dt date) partition by range (to_days(dt)) (
partition p202310 values less than (to_days('2023-10-31')), partition p202311 values less than (to_days('2023-11-01')),
partition pmax values less than maxvalue)",
                tiers(&[("p202310", "IA"), ("p202311", "STANDARD"), ("pmax", "STANDARD")]),
            ),
            (
                "create table t (ts timestamp) partition by range (unix_timestamp(ts)) (
partition p0 values less than (unix_timestamp('2023-10-31 18:00:00')), partition p1 values less than (unix_timestamp('2023-10-31 18:00:01')),
partition pmax values less than maxvalue)",
                tiers(&[("p0", "IA"), ("p1", "STANDARD"), ("pmax", "STANDARD")]),
            ),
            (
                "create table t (dt datetime) partition by range (to_seconds(dt)) (
partition p0 values less than (to_seconds('2023-10-31 18:00:00')), partition p1 values less than (to_seconds('2023-10-31 18:00:01')),
partition pmax values less than maxvalue)",
                tiers(&[("p0", "IA"), ("p1", "STANDARD"), ("pmax", "STANDARD")]),
            ),
            (
                // Rows of p2023 run until 2024-01-01, after the less_than time.
                "create table t (dt date) partition by range (year(dt)) (
partition p2022 values less than (2023), partition p2023 values less than (2024),
partition pmax values less than maxvalue)",
                tiers(&[("p2022", "IA"), ("p2023", "STANDARD"), ("pmax", "STANDARD")]),
            ),
        ];
        for (create, expected) in &cases {
            assert_eq!(
                &eval_tiers(&table_info(create), rule, now),
                expected,
                "{create}"
            );
        }
        // names_in wins over an interval rule wherever it is listed; a literal
        // less_than keeps its position in the rule order.
        let info = table_info(cases[0].0);
        for rule in [
            r#"[{"tier":"STANDARD","names_in":["p202310"]},{"tier":"IA","less_than":"INTERVAL 3 YEAR"},{"tier":"IA","less_than":"maxvalue"}]"#,
            r#"[{"tier":"IA","less_than":"INTERVAL 3 YEAR"},{"tier":"IA","less_than":"maxvalue"},{"tier":"STANDARD","names_in":["p202310"]}]"#,
        ] {
            assert_eq!(
                eval_tiers(&info, rule, now),
                tiers(&[
                    ("p202310", "STANDARD"),
                    ("p20231031", "IA"),
                    ("p202311", "IA"),
                    ("pmax", "IA")
                ]),
                "{rule}"
            );
        }
    }

    /// Go `TestCheckStorageClassIntervalDef`.
    #[test]
    fn check_storage_class_interval_def_follows_go() {
        // Interval rules are checked on admission, where the partition key is known.
        let info = table_info(
            "create table t (d date) partition by range columns (d) (
partition p0 values less than ('2020-01-01'))",
        );
        let admit = |storage_class: &str| {
            check_storage_class_less_than_partition_key(
                &format!(r#"{{"storage_class": {storage_class}}}"#),
                &info,
            )
        };
        for storage_class in [
            r#"{"tier":"STANDARD","less_than":"INTERVAL 1 YEAR"}"#,
            r#"[{"tier":"IA"},{"tier":"STANDARD","less_than":"INTERVAL 1 YEAR"}]"#,
        ] {
            let error = admit(storage_class).unwrap_err();
            assert!(
                error.message.contains("only supports tier 'IA'"),
                "{storage_class}: {}",
                error.message
            );
        }
        admit(r#"{"tier":"IA","less_than":"INTERVAL 1 YEAR","transitions":[{"tier":"IA","after_days":1}]}"#).unwrap_err();
        let transitions = vec![tidb_model::StorageClassTransitRule {
            tier: "IA".to_owned(),
            after_days: 1,
            ..tidb_model::StorageClassTransitRule::default()
        }];
        check_storage_class_interval_def(&StorageClassDef {
            tier: "IA".to_owned(),
            less_than: Some(String::new()),
            transitions: transitions.clone(),
            ..StorageClassDef::default()
        })
        .unwrap();
        let error = check_storage_class_interval_def(&StorageClassDef {
            tier: "IA".to_owned(),
            less_than: Some("INTERVAL 1 YEAR".to_owned()),
            transitions,
            ..StorageClassDef::default()
        })
        .unwrap_err();
        assert!(
            error.message.contains("'transitions' together"),
            "{}",
            error.message
        );
        admit(r#"{"tier":"ia","less_than":"interval 1 year"}"#).unwrap();
        let error = admit(r#"{"tier":"IA","less_than":"INTERVAL 1 HOUR"}"#).unwrap_err();
        assert!(
            error.message.contains("invalid 'less_than' interval"),
            "{}",
            error.message
        );
        // Stored rules are parsed without the key, so they keep any less_than.
        crate::storage_class::build_storage_class_settings_from_json(Some(
            br#"{"tier":"STANDARD","less_than":"INTERVAL 1 HOUR"}"#,
        ))
        .unwrap();
    }

    /// Go `TestCheckStorageClassLessThanPartitionKey`.
    #[test]
    fn check_storage_class_less_than_partition_key_follows_go() {
        let to_days = table_info(
            "create table t (dt date) partition by range (to_days(dt)) (
partition p0 values less than (to_days('2023-02-01')))",
        );
        let range_columns = table_info(
            "create table t (dt date) partition by range columns (dt) (
partition p0 values less than ('2023-02-01'))",
        );
        let non_partitioned = table_info("create table t (dt date)");
        let attr = |less_than: &str| {
            format!(
                r#"{{"storage_class":{{"tier":"IA","less_than":{}}}}}"#,
                serde_json::to_string(less_than).unwrap()
            )
        };
        for less_than in [
            "744913",
            "'744913'",
            "TO_DAYS('2023-02-01')",
            "MAXVALUE",
            "INTERVAL 3 YEAR",
        ] {
            check_storage_class_less_than_partition_key(&attr(less_than), &to_days)
                .unwrap_or_else(|error| panic!("{less_than}: {}", error.message));
        }
        check_storage_class_less_than_partition_key(&attr("2023-02-01"), &range_columns).unwrap();
        // A date literal on an integer RANGE key would be evaluated as 2023-2-1 = 2020.
        let range_int = table_info(
            "create table t (id int) partition by range (id) (partition p0 values less than (100))",
        );
        for info in [&to_days, &range_int] {
            for less_than in [
                "2023-02-01",
                "'2023-02-01'",
                " 2023-2-1 ",
                "2023-02-01 10:00:00",
                "'2023-02-01 10:00:00.5'",
                "'2023/02/01'",
                "'2023.02.01'",
            ] {
                let error = check_storage_class_less_than_partition_key(&attr(less_than), info)
                    .unwrap_err();
                assert!(
                    error.message.contains("is a date"),
                    "{less_than}: {}",
                    error.message
                );
            }
            let error = check_storage_class_less_than_partition_key(
                r#"{"storage_class":[{"tier":"IA","names_in":["p0"]},{"tier":"IA","less_than":"2023-02-01"}]}"#,
                info,
            )
            .unwrap_err();
            assert!(error.message.contains("is a date"), "{}", error.message);
        }
        check_storage_class_less_than_partition_key(&attr("20230201"), &range_int).unwrap();
        // A nonpartitioned table ignores partition selectors, for example after REMOVE PARTITIONING.
        check_storage_class_less_than_partition_key(&attr("INTERVAL 3 YEAR"), &non_partitioned)
            .unwrap();
        check_storage_class_less_than_partition_key(r#"{"storage_class":"IA"}"#, &non_partitioned)
            .unwrap();
        check_storage_class_less_than_partition_key("", &to_days).unwrap();
    }

    fn def(
        tier: &str,
        less_than: Option<&str>,
        names_in: &[&str],
        values_in: &[&str],
    ) -> StorageClassDef {
        StorageClassDef {
            tier: tier.to_owned(),
            less_than: less_than.map(str::to_owned),
            names_in: names_in.iter().map(|name| (*name).to_owned()).collect(),
            values_in: values_in.iter().map(|value| (*value).to_owned()).collect(),
            transitions: Vec::new(),
        }
    }

    /// Go `BuildStorageClassForPartitions` over `info`'s definitions, as tiers
    /// by partition.
    fn build_tiers(
        info: &TableInfo,
        defs: &[StorageClassDef],
    ) -> Result<BTreeMap<String, String>, MysqlError> {
        let definitions = info
            .partition
            .as_ref()
            .unwrap()
            .read()
            .definitions
            .snapshot();
        let refs = definitions.iter().collect::<Vec<_>>();
        let ctx = tidb_metabuild::Context::new([]);
        let classes = with_key(info, |key| {
            crate::storage_class::build_storage_class_for_partitions(defs, key, &refs, &ctx)
        })?;
        Ok(definitions
            .iter()
            .zip(classes)
            .map(|(definition, (tier, _))| (definition.name.lowercase().to_owned(), tier))
            .collect())
    }

    /// Go `TestStorageClassNamesInOverridesRangeSelectors`.
    #[test]
    fn names_in_overrides_range_selectors() {
        let tiers = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(name, tier)| ((*name).to_owned(), (*tier).to_owned()))
                .collect::<BTreeMap<_, _>>()
        };
        let (ia, std) = ("IA", "STANDARD");
        let range_table = table_info(
            "create table t (id int) partition by range (id) (
partition part1 values less than (100), partition part2 values less than (200), partition part3 values less than (1000))",
        );
        assert_eq!(
            build_tiers(
                &range_table,
                &[
                    def(ia, Some("200"), &[], &[]),
                    def(std, None, &["part1"], &[])
                ]
            )
            .unwrap(),
            tiers(&[("part1", std), ("part2", ia), ("part3", std)])
        );
        assert_eq!(
            build_tiers(
                &range_table,
                &[
                    def(std, None, &["part1"], &[]),
                    def(ia, Some("200"), &[], &[])
                ]
            )
            .unwrap(),
            tiers(&[("part1", std), ("part2", ia), ("part3", std)])
        );
        let list_table = table_info(
            "create table t (id int) partition by list (id) (
partition p0 values in (1, 2), partition p1 values in (3, 4))",
        );
        assert_eq!(
            build_tiers(
                &list_table,
                &[
                    def(ia, None, &[], &["2", "4"]),
                    def(std, None, &["p0"], &[])
                ]
            )
            .unwrap(),
            tiers(&[("p0", std), ("p1", ia)])
        );

        // A new rule with an invalid less_than is rejected even when no
        // partition reaches it, but a stored one does not fail partition
        // maintenance.
        let one_range = table_info(
            "create table t (id int) partition by range (id) (partition p0 values less than (100))",
        );
        assert_eq!(
            build_tiers(
                &one_range,
                &[
                    def(std, Some("MAXVALUE"), &[], &[]),
                    def(ia, Some("abc"), &[], &[])
                ]
            )
            .unwrap(),
            tiers(&[("p0", std)])
        );
        let error = check_storage_class_less_than_partition_key(
            r#"{"storage_class": [{"tier": "STANDARD", "less_than": "MAXVALUE"}, {"tier": "IA", "less_than": "abc"}]}"#,
            &one_range,
        )
        .unwrap_err();
        assert!(
            error.message.contains("invalid 'less_than' value"),
            "{}",
            error.message
        );
        let date_table =
            table_info("create table t (d date) partition by range columns (d) (partition p0 values less than ('2020-01-01'))");
        assert_eq!(
            build_tiers(
                &date_table,
                &[def(std, None, &["p0"], &[]), def(ia, Some("abc"), &[], &[])]
            )
            .unwrap(),
            tiers(&[("p0", std)])
        );
        let error = check_storage_class_less_than_partition_key(
            r#"{"storage_class": [{"tier": "STANDARD", "names_in": ["p0"]}, {"tier": "IA", "less_than": "abc"}]}"#,
            &date_table,
        )
        .unwrap_err();
        assert!(
            error.message.contains("invalid 'less_than' value"),
            "{}",
            error.message
        );
        // DEFAULT is a plain string on a string RANGE COLUMNS key.
        let string_table = table_info(
            "create table t (c varchar(20)) partition by range columns (c) (
partition p0 values less than ('A'), partition p1 values less than ('Z'))",
        );
        assert_eq!(
            build_tiers(&string_table, &[def(ia, Some("DEFAULT"), &[], &[])]).unwrap(),
            tiers(&[("p0", ia), ("p1", std)])
        );
        // A stored value that starts with INTERVAL is a plain string on a
        // string key, as in older versions, but a new rule with it is rejected.
        assert_eq!(
            build_tiers(&string_table, &[def(ia, Some("INTERVAL Z"), &[], &[])]).unwrap(),
            tiers(&[("p0", ia), ("p1", std)])
        );
        check_storage_class_less_than_partition_key(
            r#"{"storage_class": {"tier": "IA", "less_than": "INTERVAL Z"}}"#,
            &string_table,
        )
        .unwrap_err();
        check_storage_class_less_than_partition_key(
            r#"{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}"#,
            &string_table,
        )
        .unwrap_err();
        // ALTER TABLE ... PARTITION BY checks the rules only when the key
        // changes, so re-splitting a table with a rule an older version
        // stored keeps working.
        let mut resplit = table_info(
            "create table t (id int) partition by range (id) (
partition p0 values less than (100), partition p1 values less than (200))",
        );
        resplit.engine_attribute =
            r#"{"storage_class": [{"tier": "STANDARD", "less_than": "MAXVALUE"}, {"tier": "IA", "less_than": "abc"}]}"#.to_owned();
        check_storage_class_rules_for_new_partition_key(&one_range, &resplit).unwrap();
        let mut plain = resplit.clone_like_go();
        plain.partition = None;
        let error = check_storage_class_rules_for_new_partition_key(&plain, &resplit).unwrap_err();
        assert!(
            error.message.contains("invalid 'less_than' value"),
            "{}",
            error.message
        );
        // A valid interval stored on a string key is a string boundary too.
        assert_eq!(
            build_tiers(&string_table, &[def(ia, Some("INTERVAL 3 YEAR"), &[], &[])]).unwrap(),
            tiers(&[("p0", ia), ("p1", std)])
        );
        // An interval the key cannot use fails only when a partition reaches
        // it, as a literal does, so a stored rule that names_in masks keeps
        // working.
        assert_eq!(
            build_tiers(
                &range_table,
                &[
                    def(std, None, &["part1", "part2", "part3"], &[]),
                    def(ia, Some("INTERVAL 3 YEAR"), &[], &[])
                ]
            )
            .unwrap(),
            tiers(&[("part1", std), ("part2", std), ("part3", std)])
        );
        let error =
            build_tiers(&range_table, &[def(ia, Some("INTERVAL 3 YEAR"), &[], &[])]).unwrap_err();
        assert!(
            error.message.contains("interval only supports"),
            "{}",
            error.message
        );
    }
}
