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

//! Go `mock.Context`, for the tests of expressions.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_datatype::{DateModes, Datum, SessionTimeZone};
use tidb_exprctx::{BlockEncryptionMode, Columns, DynOptionalEvalPropProvider, EvalError, Level, Name, NoColumns, OptionalEvalPropKey};
use tidb_goruntime::sync::Mutex;
use tidb_infoschema_context::MetaOnlyInfoSchema;
use tidb_parser::auth::{RoleIdentity, UserIdentity};

use crate::{KvStorage, SessionVars, SqlExecutor};

/// Go `SessionVars.SetUserVarVal` over a test's variable map.
#[derive(Clone, Default)]
pub struct VarMap(Arc<Mutex<BTreeMap<String, Datum>>>);

impl From<BTreeMap<String, Datum>> for VarMap {
    fn from(values: BTreeMap<String, Datum>) -> Self {
        Self(Arc::new(Mutex::new(values)))
    }
}

impl crate::SessionVars for VarMap {
    fn set_user_var_val(&self, name: &str, value: Datum) {
        self.0.lock().unwrap().insert(name.to_owned(), value);
    }
}

impl crate::SessionVarsProvider for VarMap {
    fn get_session_vars(&self) -> Arc<dyn crate::SessionVars> {
        Arc::new(self.clone())
    }
}

impl Columns for VarMap {
    fn get(&self, _: &[Name]) -> Option<Datum> {
        None
    }

    fn get_user_var_val(&self, name: &str) -> Option<Datum> {
        VarMap::get(self, &name.to_ascii_lowercase())
    }

    fn get_optional_prop_provider(&self, key: OptionalEvalPropKey) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
        self.provider(key)
    }
}

impl VarMap {
    /// The variable's value.
    pub fn get(&self, name: &str) -> Option<Datum> {
        self.0.lock().unwrap().get(name).cloned()
    }

    /// Go `sessionexpr`'s session-vars provider over the map.
    pub fn provider(&self, key: OptionalEvalPropKey) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
        (key == OptionalEvalPropKey::SessionVars).then(|| {
            Arc::new(crate::new_session_vars_provider(Arc::new(self.clone())))
                as Arc<dyn DynOptionalEvalPropProvider>
        })
    }
}

/// A statement a test sets up by hand: what it reads is what the test says,
/// and the test reads its warnings back. The setters are named as the options
/// of Go's `exprstatic.EvalContext`.
#[derive(Clone, Debug)]
pub struct Context {
    /// Go `ErrCtx`'s level for truncation.
    pub level: Level,
    /// The code and the text of every warning.
    pub warnings: RefCell<Vec<(u16, String)>>,
    clock: Option<(i64, u32, i32)>,
    location: SessionTimeZone,
    date_modes: DateModes,
    max_allowed_packet: u64,
    div_precision_increment: u32,
    default_week_format: i64,
    block_encryption_mode: BlockEncryptionMode,
    params: Vec<Datum>,
    props: crate::OptionalEvalPropProviders,
    cast_time_to_year_through_concat: bool,
    bad_null_level: Level,
    current_database: Option<String>,
}

impl Context {
    /// A statement that treats a truncation as `level` says.
    pub fn new(level: Level) -> Self {
        Self {
            level,
            warnings: RefCell::default(),
            clock: None,
            location: NoColumns.time_zone(),
            date_modes: NoColumns.date_modes(),
            max_allowed_packet: NoColumns.max_allowed_packet(),
            div_precision_increment: NoColumns.div_precision_increment(),
            default_week_format: NoColumns.default_week_format(),
            block_encryption_mode: NoColumns.block_encryption_mode(),
            params: Vec::new(),
            props: crate::OptionalEvalPropProviders::new(),
            cast_time_to_year_through_concat: false,
            bad_null_level: NoColumns.bad_null_level(),
            current_database: None,
        }
    }

    /// The statement's clock: the UTC seconds, the nanoseconds and the zone's
    /// offset in seconds.
    #[must_use]
    pub fn with_current_time(self, secs: i64, nanos: u32, offset_secs: i32) -> Self {
        Self { clock: Some((secs, nanos, offset_secs)), ..self }
    }

    /// The session's time zone.
    #[must_use]
    pub fn with_location(self, location: SessionTimeZone) -> Self {
        Self { location, ..self }
    }

    /// The date bits of the SQL mode.
    #[must_use]
    pub fn with_date_modes(self, date_modes: DateModes) -> Self {
        Self { date_modes, ..self }
    }

    /// `max_allowed_packet`.
    #[must_use]
    pub fn with_max_allowed_packet(self, max_allowed_packet: u64) -> Self {
        Self { max_allowed_packet, ..self }
    }

    /// `div_precision_increment`.
    #[must_use]
    pub fn with_div_precision_increment(self, div_precision_increment: u32) -> Self {
        Self { div_precision_increment, ..self }
    }

    /// `default_week_format`.
    #[must_use]
    pub fn with_default_week_format(self, default_week_format: i64) -> Self {
        Self { default_week_format, ..self }
    }

    /// `block_encryption_mode`.
    #[must_use]
    pub fn with_block_encryption_mode(self, block_encryption_mode: BlockEncryptionMode) -> Self {
        Self { block_encryption_mode, ..self }
    }

    /// The values of a prepared statement's parameters.
    #[must_use]
    pub fn with_param_list(self, params: Vec<Datum>) -> Self {
        Self { params, ..self }
    }

    /// The optional properties, such as the session's variables.
    #[must_use]
    pub fn with_optional_property(self, props: crate::OptionalEvalPropProviders) -> Self {
        Self { props, ..self }
    }

    /// The connection's advisory locks.
    #[must_use]
    pub fn with_advisory_locks(mut self, locks: impl crate::AdvisoryLockContext + 'static) -> Self {
        self.props.add(Arc::new(crate::AdvisoryLockPropProvider::new(Arc::new(locks))));
        self
    }

    /// Go `types.Flags.CastTimeToYearThroughConcat`.
    #[must_use]
    pub fn with_cast_time_to_year_through_concat(self, cast_time_to_year_through_concat: bool) -> Self {
        Self { cast_time_to_year_through_concat, ..self }
    }

    /// Go `errctx.ErrGroupBadNull`'s level.
    #[must_use]
    pub fn with_bad_null_level(self, bad_null_level: Level) -> Self {
        Self { bad_null_level, ..self }
    }

    /// The current database.
    #[must_use]
    pub fn with_current_db(self, current_database: Option<String>) -> Self {
        Self { current_database, ..self }
    }

    /// The codes of the warnings.
    pub fn codes(&self) -> Vec<u16> {
        self.warnings.borrow().iter().map(|(code, _)| *code).collect()
    }

    /// The warnings as `code text`.
    pub fn texts(&self) -> Vec<String> {
        self.warnings.borrow().iter().map(|(code, text)| format!("{code} {text}")).collect()
    }
}

impl Default for Context {
    fn default() -> Self {
        Self::new(Level::Warn)
    }
}

impl Columns for Context {
    fn get(&self, _: &[Name]) -> Option<Datum> {
        None
    }

    fn truncate_level(&self) -> Level {
        self.level
    }

    fn append_warning(&self, code: u16, message: &str) {
        self.warnings.borrow_mut().push((code, message.to_owned()));
    }

    fn warning_count(&self) -> usize {
        self.warnings.borrow().len()
    }

    fn truncate_warnings(&self, bookmark: usize) {
        self.warnings.borrow_mut().truncate(bookmark);
    }

    fn now(&self) -> Option<(i64, u32, i32)> {
        self.clock
    }

    fn time_zone(&self) -> SessionTimeZone {
        self.location.clone()
    }

    fn date_modes(&self) -> DateModes {
        self.date_modes
    }

    fn max_allowed_packet(&self) -> u64 {
        self.max_allowed_packet
    }

    fn div_precision_increment(&self) -> u32 {
        self.div_precision_increment
    }

    fn default_week_format(&self) -> i64 {
        self.default_week_format
    }

    fn block_encryption_mode(&self) -> BlockEncryptionMode {
        self.block_encryption_mode
    }

    fn get_optional_prop_provider(&self, key: OptionalEvalPropKey) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
        self.props.get(key)
    }

    fn bad_null_level(&self) -> Level {
        self.bad_null_level
    }

    fn current_database(&self) -> Option<String> {
        self.current_database.clone()
    }

    fn cast_time_to_year_through_concat(&self) -> bool {
        self.cast_time_to_year_through_concat
    }

    fn get_param_value(&self, order: usize) -> Result<Datum, EvalError> {
        self.params.get(order).cloned().ok_or(EvalError::ParamIndexExceedParamCounts)
    }
}

/// An information schema of which only the version is known.
pub struct MockInfoSchema(pub i64);

impl MetaOnlyInfoSchema for MockInfoSchema {
    fn schema_meta_version(&self) -> i64 {
        self.0
    }
}

/// Go `mock.Store`.
#[derive(Default)]
pub struct MockKvStore;
impl KvStorage for MockKvStore {}

/// An executor that answers every statement with no rows.
#[derive(Default)]
pub struct MockSqlExecutor;
impl SqlExecutor for MockSqlExecutor {
    fn parse_with_params(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        _sql: &str,
        _arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<tidb_ast::Stmt> {
        unreachable!("the mock session parses no SQL")
    }

    fn exec_restricted_stmt(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        _statement: &tidb_ast::Stmt,
        _options: &[tidb_sqlexec::OptionFuncAlias],
    ) -> tidb_sqlexec::Result<(
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    )> {
        Ok((Vec::new(), Vec::new()))
    }

    fn exec_restricted_sql(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        _options: &[tidb_sqlexec::OptionFuncAlias],
        _sql: &str,
        _arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<(
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    )> {
        Ok((Vec::new(), Vec::new()))
    }
}

/// The variables of a session that has run nothing yet.
#[derive(Default)]
pub struct MockSessionVars {
    /// Go `SessionVars.User`.
    pub user: Mutex<Option<Arc<UserIdentity>>>,
    /// Go `SessionVars.ActiveRoles`.
    pub active_roles: Mutex<Vec<Arc<RoleIdentity>>>,
}

impl SessionVars for MockSessionVars {
    fn user(&self) -> Option<Arc<UserIdentity>> {
        self.user.lock().unwrap().clone()
    }

    fn active_roles(&self) -> Vec<Arc<RoleIdentity>> {
        self.active_roles.lock().unwrap().clone()
    }

    fn connection_id(&self) -> u64 {
        0
    }

    fn last_found_rows(&self) -> u64 {
        0
    }

    fn prev_affected_rows(&self) -> i64 {
        0
    }

    fn prev_last_insert_id(&self) -> u64 {
        0
    }

    fn set_last_insert_id(&self, _: u64) {}

    fn get_hint_resource_group_name(&self) -> String {
        String::new()
    }
}
