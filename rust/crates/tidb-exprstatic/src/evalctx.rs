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

//! Go `pkg/expression/exprstatic/evalctx.go`: the static evaluation context.
//!
//! See the module header of [`super`] for the package's boundaries and the
//! structural adaptations (`CurrentTime` returns an instant).

use std::fmt;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use chrono::{DateTime, Utc};
use tidb_datatype::{ConversionContext, ConversionFlags, ConversionLocation, Datum, STRICT_FLAGS};
use tidb_errctx::{new_context_with_levels, Context as ErrCtxContext, LevelMap};
use tidb_mysql::consts::{get_sql_mode, DefaultSQLMode, SqlMode};
use tidb_context::WarnHandler;
use tidb_context::{gen_context_id, SqlWarn, StaticWarnHandler, WarnErr};
use tidb_timeutil::{zone_name, SessionTimeZone};
use tidb_vardef::defaults::{DEF_DEFAULT_WEEK_FORMAT, DEF_DIV_PRECISION_INCREMENT, DEF_TIDB_REDACT_LOG};

use tidb_exprctx::{
    OptionalEvalPropKey, OptionalEvalPropKeySet, ERR_PARAM_INDEX_EXCEED_PARAM_COUNTS,
};
use tidb_expropt::{DynOptionalEvalPropProvider, EvalPropContext, OptionalEvalPropProviders};
use tidb_variable::user_vars::{UserVars, UserVarsReader};

/// boundary: Go `vardef.DefMaxAllowedPacket`, which is
/// `config.DefMaxAllowedPacket` (`64 << 20`). `tidb-vardef` ports only
/// `vardef/tidb_vars.go`, and `tidb-config` — where the ported constant lives
/// as `DEF_MAX_ALLOWED_PACKET` — is not a dependency of this crate.
pub const DEF_MAX_ALLOWED_PACKET: u64 = 64 << 20;


pub use tidb_vardef::option_values::{tidb_opt_on_off_warn, OFF_INT, ON_INT, WARN_INT};

/// The error carried by the fallible paths of this package: a current-time
/// function's failure and `LoadSystemVars`'s parse failures.
///
/// Go returns a bare `error` from both; the message is the whole contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvalCtxError(String);

impl EvalCtxError {
    /// Builds an error from its message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        EvalCtxError(message.into())
    }

    /// The error message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EvalCtxError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for EvalCtxError {}

/// The Go closure `func() (time.Time, error)` that supplies the context's
/// "current time". The instant is UTC; see the [`super`] header.
pub type CurrentTimeFn = Arc<dyn Fn() -> Result<DateTime<Utc>, EvalCtxError> + Send + Sync>;

/// Go `timeOnce`: evaluates the current time at most once, successfully.
///
/// Go pairs an `atomic.Pointer` fast path with a `sync.Mutex` slow path; one
/// mutex reaches the same contract, because a failed call caches nothing and
/// is retried exactly as Go retries it.
struct TimeOnce {
    time: Mutex<Option<DateTime<Utc>>>,
    time_fn: Option<CurrentTimeFn>,
}

impl TimeOnce {
    fn new(time_fn: Option<CurrentTimeFn>) -> Self {
        TimeOnce {
            time: Mutex::new(None),
            time_fn,
        }
    }

    /// Go `timeOnce.getTime`. Go's `tm.In(loc)` is dropped: it rebinds the
    /// location without moving the instant, and the location is the context's.
    fn get_time(&self) -> Result<DateTime<Utc>, EvalCtxError> {
        let mut cached = self
            .time
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(time) = *cached {
            return Ok(time);
        }

        let time = match &self.time_fn {
            Some(time_fn) => time_fn()?,
            None => Utc::now(),
        };
        *cached = Some(time);
        Ok(time)
    }
}

/// Go `evalCtxState`: the internal state of an [`EvalContext`], kept separate
/// so that an [`EvalCtxOption`] can only run inside a constructor.
///
/// Go's `typeCtx`/`errCtx` fields are replaced by the three values they carry
/// beyond the shared warning sink — flags, location and the error level map —
/// because both contexts are derived on access here.
#[derive(Clone)]
struct EvalCtxState {
    warn_handler: Arc<dyn WarnHandler + Send + Sync>,
    sql_mode: SqlMode,
    flags: ConversionFlags,
    location: SessionTimeZone,
    level_map: LevelMap,
    current_db: String,
    current_time: Arc<TimeOnce>,
    max_allowed_packet: u64,
    enable_redact_log: String,
    default_week_format_mode: String,
    div_precision_increment: i64,
    param_list: Vec<Datum>,
    user_vars: Arc<dyn UserVarsReader + Send + Sync>,
    props: OptionalEvalPropProviders,
}

/// Go `EvalCtxOption`: one option of an [`EvalContext`].
pub struct EvalCtxOption(Box<dyn FnOnce(&mut EvalCtxState)>);

impl EvalCtxOption {
    fn new(f: impl FnOnce(&mut EvalCtxState) + 'static) -> Self {
        EvalCtxOption(Box::new(f))
    }
}

/// Go `WithWarnHandler`. Go's `intest.AssertNotNil(h)` plus its nil fallback
/// to `contextutil.IgnoreWarn` are dropped: `Arc` is non-nullable.
#[must_use]
pub fn with_warn_handler(handler: Arc<dyn WarnHandler + Send + Sync>) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.warn_handler = handler)
}

/// Go `WithSQLMode`.
#[must_use]
pub fn with_sql_mode(sql_mode: SqlMode) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.sql_mode = sql_mode)
}

/// Go `WithTypeFlags`, which is `typeCtx.WithFlags(flags)`.
#[must_use]
pub fn with_type_flags(flags: ConversionFlags) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.flags = flags)
}

/// Go `WithLocation`, which is `typeCtx.WithLocation(loc)`. Go's
/// `intest.AssertNotNil(loc)` and its UTC fallback are dropped as
/// unrepresentable.
#[must_use]
pub fn with_location(location: SessionTimeZone) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.location = location)
}

/// Go `WithErrLevelMap`, which is `errCtx.WithErrGroupLevels(level)`.
#[must_use]
pub fn with_err_level_map(level_map: LevelMap) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.level_map = level_map)
}

/// Go `WithCurrentDB`.
#[must_use]
pub fn with_current_db(db: impl Into<String>) -> EvalCtxOption {
    let db = db.into();
    EvalCtxOption::new(move |state| state.current_db = db)
}

/// Go `WithCurrentTime`.
#[must_use]
pub fn with_current_time(time_fn: CurrentTimeFn) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.current_time = Arc::new(TimeOnce::new(Some(time_fn))))
}

/// Go `WithMaxAllowedPacket`: the value of `max_allowed_packet`.
#[must_use]
pub fn with_max_allowed_packet(size: u64) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.max_allowed_packet = size)
}

/// Go `WithDefaultWeekFormatMode`: the value of `default_week_format`.
#[must_use]
pub fn with_default_week_format_mode(mode: impl Into<String>) -> EvalCtxOption {
    let mode = mode.into();
    EvalCtxOption::new(move |state| state.default_week_format_mode = mode)
}

/// Go `WithDivPrecisionIncrement`: the value of `div_precision_increment`.
#[must_use]
pub fn with_div_precision_increment(increment: i64) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.div_precision_increment = increment)
}

/// Go `WithOptionalProperty`: replaces *all* optional property providers.
#[must_use]
pub fn with_optional_property(
    providers: Vec<Arc<dyn DynOptionalEvalPropProvider>>,
) -> EvalCtxOption {
    EvalCtxOption::new(move |state| {
        let mut props = OptionalEvalPropProviders::new();
        for provider in providers {
            props.add(provider);
        }
        state.props = props;
    })
}

/// Go `WithParamList`.
///
/// boundary: Go takes a `*variable.PlanCacheParamList` and copies
/// `AllParamValues()` out of it; the copy is what the context keeps, so the
/// slice is the whole input. See the [`super`] header.
#[must_use]
pub fn with_param_list(params: &[Datum]) -> EvalCtxOption {
    let params = params.to_vec();
    EvalCtxOption::new(move |state| state.param_list = params)
}

/// Go `WithEnableRedactLog`: the value of `tidb_redact_log`.
#[must_use]
pub fn with_enable_redact_log(enable_redact_log: impl Into<String>) -> EvalCtxOption {
    let enable_redact_log = enable_redact_log.into();
    EvalCtxOption::new(move |state| state.enable_redact_log = enable_redact_log)
}

/// Go `WithUserVarsReader`.
#[must_use]
pub fn with_user_vars_reader(vars: Arc<dyn UserVarsReader + Send + Sync>) -> EvalCtxOption {
    EvalCtxOption::new(move |state| state.user_vars = vars)
}

/// Go's package-level `defaultSQLMode`, `mysql.GetSQLMode(mysql.DefaultSQLMode)`.
/// Go panics on a parse failure at init; the expectation below is the same
/// contract at first use.
#[must_use]
pub fn default_sql_mode() -> SqlMode {
    get_sql_mode(DefaultSQLMode).expect("mysql.DefaultSQLMode always parses")
}

/// Go `EvalContext`: a static context for expression evaluation. "Static"
/// means, as upstream puts it, that its internal state does not rely on the
/// session and stays immutable for most fields.
pub struct EvalContext {
    id: u64,
    state: EvalCtxState,
}

impl fmt::Debug for EvalContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EvalContext")
            .field("id", &self.id)
            .field("sql_mode", &self.state.sql_mode)
            .field("location", &self.state.location)
            .field("current_db", &self.state.current_db)
            .finish_non_exhaustive()
    }
}

impl EvalContext {
    /// Go `NewEvalContext`.
    ///
    /// Go fills the warning handler and the user variables only if no option
    /// supplied them; installing the same defaults up front and letting an
    /// option overwrite them is observably identical.
    #[must_use]
    pub fn new(opts: impl IntoIterator<Item = EvalCtxOption>) -> EvalContext {
        let mut state = EvalCtxState {
            warn_handler: Arc::new(StaticWarnHandler::new(0)),
            sql_mode: default_sql_mode(),
            flags: STRICT_FLAGS,
            location: SessionTimeZone::Named(tidb_go_zoneinfo::Location::UTC),
            level_map: LevelMap::strict(),
            current_db: String::new(),
            current_time: Arc::new(TimeOnce::new(None)),
            max_allowed_packet: DEF_MAX_ALLOWED_PACKET,
            enable_redact_log: DEF_TIDB_REDACT_LOG.to_owned(),
            default_week_format_mode: DEF_DEFAULT_WEEK_FORMAT.to_owned(),
            div_precision_increment: DEF_DIV_PRECISION_INCREMENT,
            param_list: Vec::new(),
            user_vars: Arc::new(UserVars::new()),
            props: OptionalEvalPropProviders::new(),
        };

        for opt in opts {
            (opt.0)(&mut state);
        }

        EvalContext::seal(gen_context_id(), state)
    }

    fn seal(id: u64, state: EvalCtxState) -> EvalContext {
        EvalContext { id, state }
    }

    /// Go `CtxID`.
    #[must_use]
    pub fn ctx_id(&self) -> u64 {
        self.id
    }

    /// Go `SQLMode`.
    #[must_use]
    pub fn sql_mode(&self) -> SqlMode {
        self.state.sql_mode
    }

    /// Go `TypeCtx`.
    #[must_use]
    pub fn type_ctx(&self) -> ConversionContext<'_> {
        ConversionContext::new(
            self.state.flags,
            ConversionLocation::named(zone_name(&self.state.location)),
            &*self.state.warn_handler,
        )
    }

    /// The flags of [`EvalContext::type_ctx`], Go `TypeCtx().Flags()`.
    #[must_use]
    pub fn type_flags(&self) -> ConversionFlags {
        self.state.flags
    }

    /// Go `ErrCtx`.
    #[must_use]
    pub fn err_ctx(&self) -> ErrCtxContext {
        new_context_with_levels(self.state.level_map, Arc::clone(&self.state.warn_handler) as _)
    }

    /// The level map of [`EvalContext::err_ctx`], Go `ErrCtx().LevelMap()`.
    #[must_use]
    pub fn err_level_map(&self) -> LevelMap {
        self.state.level_map
    }

    /// Go `Location`.
    #[must_use]
    pub fn location(&self) -> &SessionTimeZone {
        &self.state.location
    }

    /// Go `AppendWarning`.
    pub fn append_warning(&self, err: WarnErr) {
        self.state.warn_handler.append_warning(err);
    }

    /// Go `AppendNote`.
    pub fn append_note(&self, err: WarnErr) {
        self.state.warn_handler.append_note(err);
    }

    /// Go `WarningCount`.
    #[must_use]
    pub fn warning_count(&self) -> usize {
        self.state.warn_handler.warning_count()
    }

    /// Go `TruncateWarnings`.
    #[must_use]
    pub fn truncate_warnings(&self, start: usize) -> Vec<SqlWarn> {
        self.state.warn_handler.truncate_warnings(start)
    }

    /// Go `CopyWarnings`. Go appends into the caller's slice; ownership makes
    /// the returned vector the same result without the aliasing contract.
    #[must_use]
    pub fn copy_warnings(&self) -> Vec<SqlWarn> {
        self.state.warn_handler.copy_warnings()
    }

    /// Go `CurrentDB`.
    #[must_use]
    pub fn current_db(&self) -> &str {
        &self.state.current_db
    }

    /// Go `CurrentTime`, as the instant only; see the [`super`] header.
    pub fn current_time(&self) -> Result<DateTime<Utc>, EvalCtxError> {
        self.state.current_time.get_time()
    }

    /// Go `GetMaxAllowedPacket`.
    #[must_use]
    pub fn get_max_allowed_packet(&self) -> u64 {
        self.state.max_allowed_packet
    }

    /// Go `GetTiDBRedactLog`.
    #[must_use]
    pub fn get_tidb_redact_log(&self) -> &str {
        &self.state.enable_redact_log
    }

    /// Go `GetDefaultWeekFormatMode`.
    #[must_use]
    pub fn get_default_week_format_mode(&self) -> &str {
        &self.state.default_week_format_mode
    }

    /// Go `GetDivPrecisionIncrement`.
    #[must_use]
    pub fn get_div_precision_increment(&self) -> i64 {
        self.state.div_precision_increment
    }

    /// Go `GetUserVarsReader`.
    #[must_use]
    pub fn get_user_vars_reader(&self) -> &Arc<dyn UserVarsReader + Send + Sync> {
        &self.state.user_vars
    }

    /// Go `GetOptionalPropSet`.
    #[must_use]
    pub fn get_optional_prop_set(&self) -> OptionalEvalPropKeySet {
        self.state.props.prop_key_set()
    }

    /// Go `GetOptionalPropProvider`.
    #[must_use]
    pub fn get_optional_prop_provider(
        &self,
        key: OptionalEvalPropKey,
    ) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
        self.state.props.get(key)
    }

    /// Go `Apply`: a new context with the options applied on top of this one.
    #[must_use]
    pub fn apply(&self, opts: impl IntoIterator<Item = EvalCtxOption>) -> EvalContext {
        let mut state = self.state.clone();

        // Go: "current time should use the previous one by default".
        let previous = Arc::clone(&self.state.current_time);
        state.current_time = Arc::new(TimeOnce::new(Some(Arc::new(move || previous.get_time()))));

        for opt in opts {
            (opt.0)(&mut state);
        }

        EvalContext::seal(gen_context_id(), state)
    }

    /// Go `GetParamValue`.
    pub fn get_param_value(&self, idx: usize) -> Result<Datum, EvalCtxError> {
        self.state
            .param_list
            .get(idx)
            .cloned()
            .ok_or_else(|| EvalCtxError::new(ERR_PARAM_INDEX_EXCEED_PARAM_COUNTS))
    }

    /// Go `AllParamValues`, implementing `StaticConvertibleEvalContext`.
    #[must_use]
    pub fn all_param_values(&self) -> &[Datum] {
        &self.state.param_list
    }

    /// Go `GetWarnHandler`, implementing `StaticConvertibleEvalContext`.
    #[must_use]
    pub fn get_warn_handler(&self) -> &Arc<dyn WarnHandler + Send + Sync> {
        &self.state.warn_handler
    }
}

impl tidb_exprctx::ParamValues for EvalContext {
    type Error = EvalCtxError;

    fn get_param_value(&self, idx: usize) -> Result<Datum, Self::Error> {
        EvalContext::get_param_value(self, idx)
    }
}

impl EvalPropContext for EvalContext {
    fn get_optional_prop_provider(
        &self,
        key: OptionalEvalPropKey,
    ) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
        EvalContext::get_optional_prop_provider(self, key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_context::WarnAppender;
    use tidb_expropt::{
        CurrentUserPropProvider, CurrentUserPropReader, DdlOwnerInfoProvider, DdlOwnerPropReader,
        InfoSchemaPropProvider,
    };
    use tidb_infoschema_context::MetaOnlyInfoSchema;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tidb_errctx::{ErrGroup, Level, SharedError};
    use tidb_terror::{TerrorCode, TerrorError};
    use tidb_mysql::consts::{
        ModeNoZeroDate, ModeStrictTransTables,
    };
    use tidb_parser::auth::{RoleIdentity, UserIdentity};

    struct MockInfoSchema;

    impl MetaOnlyInfoSchema for MockInfoSchema {
        fn schema_meta_version(&self) -> i64 {
            0
        }
    }

    fn warn_texts(warnings: &[SqlWarn]) -> Vec<(String, String)> {
        warnings
            .iter()
            .map(|w| (w.level.to_string(), w.err.to_string()))
            .collect()
    }

    fn tz(name: &str) -> SessionTimeZone {
        tidb_timeutil::load_location(name).unwrap()
    }

    // Go `checkDefaultStaticEvalCtx`.
    fn check_default_static_eval_ctx(ctx: &EvalContext) {
        assert_eq!(ctx.sql_mode(), get_sql_mode(DefaultSQLMode).unwrap());
        assert_eq!(*ctx.location(), SessionTimeZone::Named(tidb_go_zoneinfo::Location::UTC));
        assert_eq!(ctx.type_flags(), STRICT_FLAGS);
        assert_eq!(ctx.type_ctx().flags(), STRICT_FLAGS);
        assert_eq!(ctx.type_ctx().location().name(), "UTC");
        assert_eq!(ctx.err_level_map(), LevelMap::strict());
        assert_eq!(ctx.err_ctx().level_map(), LevelMap::strict());
        assert_eq!(ctx.current_db(), "");
        assert_eq!(ctx.get_max_allowed_packet(), DEF_MAX_ALLOWED_PACKET);
        assert_eq!(ctx.get_default_week_format_mode(), DEF_DEFAULT_WEEK_FORMAT);
        assert_eq!(
            ctx.get_div_precision_increment(),
            DEF_DIV_PRECISION_INCREMENT
        );
        assert!(ctx.all_param_values().is_empty());
        assert!(ctx.get_user_vars_reader().get_user_var_val("a").is_none());
        assert!(ctx.get_optional_prop_set().is_empty());
        assert!(ctx
            .get_optional_prop_provider(OptionalEvalPropKey::AdvisoryLock)
            .is_none());

        let now = ctx.current_time().unwrap();
        assert!((now.timestamp() - Utc::now().timestamp()).abs() <= 5);

        // Go asserts the default handler is a `*StaticWarnHandler`; the
        // observable half of that is its empty, countable warning store.
        assert_eq!(ctx.warning_count(), 0);
    }

    // Go `evalCtxOptionsTestState`.
    struct EvalCtxOptionsTestState {
        now: DateTime<Utc>,
        loc: SessionTimeZone,
        warn_handler: Arc<StaticWarnHandler>,
        user_vars: Arc<UserVars>,
        ddl_owner: Arc<AtomicBool>,
    }

    // Go `getEvalCtxOptionsForTest`.
    fn eval_ctx_options_for_test() -> (Vec<EvalCtxOption>, EvalCtxOptionsTestState) {
        let state = EvalCtxOptionsTestState {
            now: Utc::now(),
            loc: tz("America/New_York"),
            warn_handler: Arc::new(StaticWarnHandler::new(8)),
            user_vars: Arc::new(UserVars::new()),
            ddl_owner: Arc::new(AtomicBool::new(false)),
        };

        let provider1 = CurrentUserPropProvider::new(|| {
            (
                Some(Arc::new(UserIdentity {
                    username: "user1".to_owned(),
                    hostname: "host1".to_owned(),
                    ..UserIdentity::default()
                })),
                vec![Arc::new(RoleIdentity {
                    username: "role1".to_owned(),
                    hostname: "host2".to_owned(),
                })],
            )
        });

        let ddl_owner = Arc::clone(&state.ddl_owner);
        let provider2 = DdlOwnerInfoProvider::new(move || ddl_owner.load(Ordering::SeqCst));

        let now = state.now;
        let opts = vec![
            with_warn_handler(Arc::clone(&state.warn_handler) as _),
            with_sql_mode(ModeNoZeroDate | ModeStrictTransTables),
            with_type_flags(
                STRICT_FLAGS
                    .with_allow_negative_to_unsigned(true)
                    .with_skip_ascii_check(true),
            ),
            with_err_level_map(
                LevelMap::strict()
                    .with_err_group_level(ErrGroup::BadNull, Level::Error)
                    .with_err_group_level(ErrGroup::NoDefault, Level::Error)
                    .with_err_group_level(ErrGroup::DividedByZero, Level::Warn),
            ),
            with_location(state.loc.clone()),
            with_current_db("db1"),
            with_current_time(Arc::new(move || Ok(now))),
            with_max_allowed_packet(12345),
            with_default_week_format_mode("3"),
            with_div_precision_increment(5),
            with_user_vars_reader(Arc::clone(&state.user_vars) as _),
            with_optional_property(vec![Arc::new(provider1), Arc::new(provider2)]),
        ];
        (opts, state)
    }

    // Go `checkOptionsStaticEvalCtx`.
    fn check_options_static_eval_ctx(ctx: &EvalContext, state: &EvalCtxOptionsTestState) {
        assert!(Arc::ptr_eq(
            ctx.get_warn_handler(),
            &(Arc::clone(&state.warn_handler) as Arc<dyn WarnHandler + Send + Sync>)
        ));
        assert_eq!(ctx.sql_mode(), ModeNoZeroDate | ModeStrictTransTables);
        assert_eq!(
            ctx.type_flags(),
            STRICT_FLAGS
                .with_allow_negative_to_unsigned(true)
                .with_skip_ascii_check(true)
        );
        assert_eq!(
            ctx.err_level_map(),
            LevelMap::strict()
                .with_err_group_level(ErrGroup::BadNull, Level::Error)
                .with_err_group_level(ErrGroup::NoDefault, Level::Error)
                .with_err_group_level(ErrGroup::DividedByZero, Level::Warn)
        );
        assert_eq!(*ctx.location(), state.loc);
        assert_eq!(ctx.current_db(), "db1");
        let current = ctx.current_time().unwrap();
        assert_eq!(
            current.timestamp_nanos_opt(),
            state.now.timestamp_nanos_opt()
        );
        assert_eq!(ctx.get_max_allowed_packet(), 12345);
        assert_eq!(ctx.get_default_week_format_mode(), "3");
        assert_eq!(ctx.get_div_precision_increment(), 5);
        assert!(Arc::ptr_eq(
            ctx.get_user_vars_reader(),
            &(Arc::clone(&state.user_vars) as Arc<dyn UserVarsReader + Send + Sync>)
        ));

        let opt_set = OptionalEvalPropKeySet::default()
            .add(OptionalEvalPropKey::CurrentUser)
            .add(OptionalEvalPropKey::DdlOwnerInfo);
        assert_eq!(ctx.get_optional_prop_set(), opt_set);

        let user = CurrentUserPropReader.current_user(ctx).unwrap().unwrap();
        assert_eq!(user.username, "user1");
        assert_eq!(user.hostname, "host1");
        let roles = CurrentUserPropReader.active_roles(ctx).unwrap();
        assert_eq!(roles.len(), 1);
        assert_eq!(roles[0].username, "role1");
        assert_eq!(roles[0].hostname, "host2");

        state.ddl_owner.store(true, Ordering::SeqCst);
        assert!(DdlOwnerPropReader.is_ddl_owner(ctx).unwrap());
        state.ddl_owner.store(false, Ordering::SeqCst);
        assert!(!DdlOwnerPropReader.is_ddl_owner(ctx).unwrap());

        assert!(ctx
            .get_optional_prop_provider(OptionalEvalPropKey::InfoSchema)
            .is_none());
    }

    // Go `TestNewStaticEvalCtx`.
    #[test]
    fn new_static_eval_ctx() {
        // Go asserts each id is exactly `prev+1`; the counter is process-wide
        // and Rust runs tests in parallel threads, so the assertion here is
        // that each new context took a LATER id.
        let prev_id = gen_context_id();
        let ctx = EvalContext::new([]);
        assert!(ctx.ctx_id() > prev_id);
        check_default_static_eval_ctx(&ctx);

        let prev_id = ctx.ctx_id();
        let (options, state) = eval_ctx_options_for_test();
        let ctx = EvalContext::new(options);
        assert!(ctx.ctx_id() > prev_id);
        check_options_static_eval_ctx(&ctx, &state);
    }

    // Go `TestStaticEvalCtxCurrentTime`.
    #[test]
    fn static_eval_ctx_current_time() {
        let loc1 = tz("America/New_York");
        let time = DateTime::from_timestamp_micros(123_456_789).unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_in_fn = Arc::clone(&calls);
        let get_time: CurrentTimeFn = Arc::new(move || {
            let call = calls_in_fn.fetch_add(1, Ordering::SeqCst);
            match call {
                0 | 1 => Err(EvalCtxError::new(format!("err{call}"))),
                2 => Ok(time),
                _ => Err(EvalCtxError::new("should not reach here")),
            }
        });

        let ctx = EvalContext::new([with_current_time(get_time)]);

        // The first two calls fail.
        assert_eq!(ctx.current_time().unwrap_err(), EvalCtxError::new("err0"));
        assert_eq!(ctx.current_time().unwrap_err(), EvalCtxError::new("err1"));

        // The third succeeds.
        let got = ctx.current_time().unwrap();
        assert_eq!(got.timestamp_nanos_opt(), time.timestamp_nanos_opt());
        assert_eq!(*ctx.location(), SessionTimeZone::Named(tidb_go_zoneinfo::Location::UTC));
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // And is cached: the inner function is not called again.
        let got = ctx.current_time().unwrap();
        assert_eq!(got.timestamp_nanos_opt(), time.timestamp_nanos_opt());
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // The current time is reported in the context's own location.
        let loc2 = tz("Australia/Sydney");
        let ctx = EvalContext::new([
            with_location(loc2.clone()),
            with_current_time(Arc::new(move || Ok(time))),
        ]);
        let got = ctx.current_time().unwrap();
        assert_eq!(got.timestamp_nanos_opt(), time.timestamp_nanos_opt());
        assert_eq!(*ctx.location(), loc2);

        // Apply copies the current time.
        let ctx2 = ctx.apply([]);
        let got = ctx2.current_time().unwrap();
        assert_eq!(got.timestamp_nanos_opt(), time.timestamp_nanos_opt());
        assert_eq!(*ctx2.location(), loc2);

        // Apply with a location changes where that same instant is reported.
        let ctx2 = ctx.apply([with_location(loc1.clone())]);
        let got = ctx2.current_time().unwrap();
        assert_eq!(got.timestamp_nanos_opt(), time.timestamp_nanos_opt());
        assert_eq!(*ctx2.location(), loc1);

        // Apply does not affect the previous context.
        let got = ctx.current_time().unwrap();
        assert_eq!(got.timestamp_nanos_opt(), time.timestamp_nanos_opt());
        assert_eq!(*ctx.location(), loc2);

        // Apply with a different current-time function.
        let other = DateTime::from_timestamp_micros(987_654_321).unwrap();
        let ctx2 = ctx.apply([with_current_time(Arc::new(move || Ok(other)))]);
        let got = ctx2.current_time().unwrap();
        assert_eq!(got.timestamp_micros(), 987_654_321);
        assert_eq!(*ctx2.location(), loc2);

        let got = ctx.current_time().unwrap();
        assert_eq!(got.timestamp_nanos_opt(), time.timestamp_nanos_opt());
    }

    // Go `TestStaticEvalCtxWarnings`.
    #[test]
    fn static_eval_ctx_warnings() {
        use tidb_context::{WARN_LEVEL_NOTE, WARN_LEVEL_WARNING};

        // The default context has an empty static warning handler.
        let ctx = EvalContext::new([]);
        assert_eq!(ctx.warning_count(), 0);

        // `with_warn_handler` installs the given handler.
        let ignore: Arc<dyn WarnHandler + Send + Sync> = Arc::new(tidb_context::IGNORE_WARN);
        let ctx = EvalContext::new([with_warn_handler(Arc::clone(&ignore))]);
        assert!(Arc::ptr_eq(ctx.get_warn_handler(), &ignore));

        // Every context derived from one handler reaches that one handler.
        let handler = Arc::new(StaticWarnHandler::new(8));
        let ctx = EvalContext::new([with_warn_handler(Arc::clone(&handler) as _)]);
        let type_ctx = ctx.type_ctx();
        let err_ctx = ctx.err_ctx();
        handler.append_warning(WarnErr::from("warn0"));
        ctx.append_warning(WarnErr::from("warn1"));
        ctx.append_note(WarnErr::from("note1"));
        type_ctx.append_warning(terror("warn2"));
        err_ctx.append_warning(shared_error("warn3"));
        assert_eq!(handler.warning_count(), 5);
        assert_eq!(ctx.warning_count(), handler.warning_count());

        let warnings = ctx.copy_warnings();
        assert_eq!(
            warn_texts(&warnings),
            vec![
                (WARN_LEVEL_WARNING.to_owned(), "warn0".to_owned()),
                (WARN_LEVEL_WARNING.to_owned(), "warn1".to_owned()),
                (WARN_LEVEL_NOTE.to_owned(), "note1".to_owned()),
                (WARN_LEVEL_WARNING.to_owned(), terror("warn2").to_string()),
                (WARN_LEVEL_WARNING.to_owned(), "warn3".to_owned()),
            ]
        );
        assert_eq!(handler.warning_count(), 5);

        let warnings = ctx.truncate_warnings(2);
        assert_eq!(
            warn_texts(&warnings),
            vec![
                (WARN_LEVEL_NOTE.to_owned(), "note1".to_owned()),
                (WARN_LEVEL_WARNING.to_owned(), terror("warn2").to_string()),
                (WARN_LEVEL_WARNING.to_owned(), "warn3".to_owned()),
            ]
        );
        assert_eq!(handler.warning_count(), 2);
        assert_eq!(ctx.warning_count(), 2);
        assert_eq!(
            warn_texts(&ctx.copy_warnings()),
            vec![
                (WARN_LEVEL_WARNING.to_owned(), "warn0".to_owned()),
                (WARN_LEVEL_WARNING.to_owned(), "warn1".to_owned()),
            ]
        );

        // Apply keeps the old handler by default.
        let ctx2 = ctx.apply([]);
        assert!(Arc::ptr_eq(ctx.get_warn_handler(), ctx2.get_warn_handler()));

        // Apply with `with_warn_handler` replaces it for the new context only.
        let handler2 = Arc::new(StaticWarnHandler::new(16));
        let ctx2 = ctx.apply([with_warn_handler(Arc::clone(&handler2) as _)]);
        assert!(Arc::ptr_eq(
            ctx2.get_warn_handler(),
            &(Arc::clone(&handler2) as Arc<dyn WarnHandler + Send + Sync>)
        ));
        assert!(Arc::ptr_eq(
            ctx.get_warn_handler(),
            &(Arc::clone(&handler) as Arc<dyn WarnHandler + Send + Sync>)
        ));

        // The type and error contexts of each use their own handler.
        let _ = ctx.truncate_warnings(0);
        let (type_ctx, err_ctx) = (ctx.type_ctx(), ctx.err_ctx());
        let (type_ctx2, err_ctx2) = (ctx2.type_ctx(), ctx2.err_ctx());
        type_ctx2.append_warning(terror("warn4"));
        err_ctx2.append_warning(shared_error("warn5"));
        type_ctx.append_warning(terror("warn6"));
        err_ctx.append_warning(shared_error("warn7"));
        assert_eq!(
            warn_texts(&ctx2.copy_warnings()),
            vec![
                (WARN_LEVEL_WARNING.to_owned(), terror("warn4").to_string()),
                (WARN_LEVEL_WARNING.to_owned(), "warn5".to_owned()),
            ]
        );
        assert_eq!(
            warn_texts(&ctx.copy_warnings()),
            vec![
                (WARN_LEVEL_WARNING.to_owned(), terror("warn6").to_string()),
                (WARN_LEVEL_WARNING.to_owned(), "warn7".to_owned()),
            ]
        );
    }

    /// A warning raised through the *type* context, which carries a typed
    /// terror rather than Go's open `error`; its rendered text is
    /// `[0]<message>`.
    fn terror(message: &str) -> TerrorError {
        TerrorError::compatible(TerrorCode::new(0), message)
    }

    fn shared_error(message: &str) -> SharedError {
        Arc::new(EvalCtxError::new(message))
    }

    // Go `TestStaticEvalContextOptionalProps`.
    #[test]
    fn static_eval_context_optional_props() {
        let ctx = EvalContext::new([]);
        assert!(ctx.get_optional_prop_set().is_empty());

        let ctx2 = ctx.apply([with_optional_property(vec![Arc::new(
            CurrentUserPropProvider::new(|| (None, Vec::new())),
        )])]);
        let empty = OptionalEvalPropKeySet::default();
        assert_eq!(ctx.get_optional_prop_set(), empty);
        assert_eq!(
            ctx2.get_optional_prop_set(),
            empty.add(OptionalEvalPropKey::CurrentUser)
        );

        // Apply overrides all optional properties.
        let ctx3 = ctx2.apply([with_optional_property(vec![
            Arc::new(DdlOwnerInfoProvider::new(|| true)),
            Arc::new(InfoSchemaPropProvider::new(|_is_domain| {
                Arc::new(MockInfoSchema) as Arc<dyn MetaOnlyInfoSchema + Send + Sync>
            })),
        ])]);
        assert_eq!(
            ctx3.get_optional_prop_set(),
            empty
                .add(OptionalEvalPropKey::DdlOwnerInfo)
                .add(OptionalEvalPropKey::InfoSchema)
        );
        assert_eq!(ctx.get_optional_prop_set(), empty);
        assert_eq!(
            ctx2.get_optional_prop_set(),
            empty.add(OptionalEvalPropKey::CurrentUser)
        );
    }

    // Go `TestUpdateStaticEvalContext`. Go's reflection walk
    // (`deeptest`'s `assertDeepClonedEqual`) over
    // `evalCtxState` has no Rust counterpart; the fields it compares are
    // asserted directly.
    #[test]
    fn update_static_eval_context() {
        let old_ctx = EvalContext::new([]);
        let ctx = old_ctx.apply([]);

        // A different context, with a greater id.
        assert!(ctx.ctx_id() > old_ctx.ctx_id());

        // Every field except the ones `Apply` rebuilds is carried over.
        assert_eq!(ctx.sql_mode(), old_ctx.sql_mode());
        assert_eq!(ctx.type_flags(), old_ctx.type_flags());
        assert_eq!(ctx.location(), old_ctx.location());
        assert_eq!(ctx.err_level_map(), old_ctx.err_level_map());
        assert_eq!(ctx.current_db(), old_ctx.current_db());
        assert_eq!(
            ctx.get_max_allowed_packet(),
            old_ctx.get_max_allowed_packet()
        );
        assert_eq!(ctx.get_tidb_redact_log(), old_ctx.get_tidb_redact_log());
        assert_eq!(
            ctx.get_default_week_format_mode(),
            old_ctx.get_default_week_format_mode()
        );
        assert_eq!(
            ctx.get_div_precision_increment(),
            old_ctx.get_div_precision_increment()
        );
        assert_eq!(ctx.all_param_values(), old_ctx.all_param_values());
        assert!(Arc::ptr_eq(
            ctx.get_warn_handler(),
            old_ctx.get_warn_handler()
        ));
        assert!(Arc::ptr_eq(
            ctx.get_user_vars_reader(),
            old_ctx.get_user_vars_reader()
        ));
        assert_eq!(ctx.get_optional_prop_set(), old_ctx.get_optional_prop_set());

        check_default_static_eval_ctx(&ctx);

        // Apply options.
        let (opts, opt_state) = eval_ctx_options_for_test();
        let ctx2 = old_ctx.apply(opts);
        assert!(ctx2.ctx_id() > ctx.ctx_id());
        check_options_static_eval_ctx(&ctx2, &opt_state);

        // The old context is unaffected.
        check_default_static_eval_ctx(&old_ctx);

        // The same options through the constructor.
        let (opts, opt_state) = eval_ctx_options_for_test();
        let ctx3 = EvalContext::new(opts);
        assert!(ctx3.ctx_id() > ctx2.ctx_id());
        check_options_static_eval_ctx(&ctx3, &opt_state);
    }

    /// The evaluator reads each value the context holds, not a default.
    #[test]
    fn the_evaluator_sees_what_the_context_holds() {
        let time = DateTime::from_timestamp(1_000_000_000, 7).unwrap();
        let ctx = EvalContext::new([
            with_current_time(Arc::new(move || Ok(time))),
            with_location(tz("Asia/Shanghai")),
            with_param_list(&[Datum::Int(5)]),
            with_enable_redact_log("MARKER"),
            with_sql_mode(tidb_mysql::consts::ModeNoUnsignedSubtraction),
            with_type_flags(STRICT_FLAGS.with_cast_time_to_year_through_concat(true)),
            with_err_level_map(LevelMap::strict().with_err_group_level(tidb_errctx::ErrGroup::BadNull, tidb_exprctx::Level::Warn)),
        ]);
        let columns: &dyn tidb_exprctx::Columns = &ctx;
        assert_eq!(columns.context_id(), ctx.ctx_id());
        assert_eq!(columns.now(), Some((1_000_000_000, 7, 8 * 3600)));
        assert_eq!(columns.get_param_value(0), Ok(Datum::Int(5)));
        assert_eq!(columns.get_param_value(1), Err(tidb_exprctx::EvalError::ParamIndexExceedParamCounts));
        assert_eq!((columns.tidb_redact_log().as_str(), &*columns.tidb_redact_log_ref()), ("MARKER", "MARKER"));
        assert!(columns.no_unsigned_subtraction());
        assert!(columns.cast_time_to_year_through_concat());
        assert_eq!(columns.bad_null_level(), tidb_exprctx::Level::Warn);
    }

    // Go `TestParamList`. Go's `variable.PlanCacheParamList` is the boundary
    // named in the module header; the datum slice it hands over is the input
    // here, and mutating the slice afterwards stands for `Reset`/`Append`.
    #[test]
    fn param_list() {
        let mut params = vec![Datum::Int(1), Datum::Int(2), Datum::Int(3)];
        let ctx = EvalContext::new([with_param_list(&params)]);
        for i in 0..3 {
            assert_eq!(ctx.get_param_value(i).unwrap(), Datum::Int(i as i64 + 1));
        }

        // After resetting the source list, the context still holds its copy.
        params.clear();
        params.push(Datum::Int(4));
        for i in 0..3 {
            assert_eq!(ctx.get_param_value(i).unwrap(), Datum::Int(i as i64 + 1));
        }

        assert_eq!(
            ctx.get_param_value(3).unwrap_err().message(),
            ERR_PARAM_INDEX_EXCEED_PARAM_COUNTS
        );
    }
}

/// Go's `EvalContext` interface over a static context: what the evaluator
/// reads from it. Go's `exprstatic.EvalContext` implements
/// `exprctx.EvalContext`, which this crate's evaluator reads as
/// [`tidb_exprctx::Columns`]; a static context is what Go's
/// `metabuild.NewNonStrictContext` evaluates DDL defaults in.
impl tidb_exprctx::Columns for EvalContext {
    fn get(&self, _path: &[tidb_exprctx::Name]) -> Option<Datum> {
        None
    }

    fn context_id(&self) -> u64 {
        self.ctx_id()
    }

    fn now(&self) -> Option<(i64, u32, i32)> {
        let now = self.current_time().ok()?;
        let offset = chrono::Offset::fix(&chrono::TimeZone::offset_from_utc_datetime(self.location(), &now.naive_utc()));
        Some((now.timestamp(), now.timestamp_subsec_nanos(), offset.local_minus_utc()))
    }

    fn get_param_value(&self, idx: usize) -> Result<Datum, tidb_exprctx::EvalError> {
        self.state.param_list.get(idx).cloned().ok_or(tidb_exprctx::EvalError::ParamIndexExceedParamCounts)
    }

    fn tidb_redact_log(&self) -> String {
        self.get_tidb_redact_log().to_owned()
    }

    fn tidb_redact_log_ref(&self) -> std::borrow::Cow<'_, str> {
        self.get_tidb_redact_log().into()
    }

    fn no_unsigned_subtraction(&self) -> bool {
        self.sql_mode().has_no_unsigned_subtraction_mode()
    }

    fn cast_time_to_year_through_concat(&self) -> bool {
        self.type_flags().cast_time_to_year_through_concat()
    }

    fn get_optional_prop_provider(&self, key: OptionalEvalPropKey) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
        EvalContext::get_optional_prop_provider(self, key)
    }

    fn bad_null_level(&self) -> tidb_exprctx::Level {
        self.err_level_map().get(tidb_errctx::ErrGroup::BadNull)
    }

    fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.location().clone().into()
    }

    fn type_flags(&self) -> ConversionFlags {
        EvalContext::type_flags(self)
    }

    fn strict_sql_mode(&self) -> bool {
        self.sql_mode().has_strict_mode()
    }

    fn date_modes(&self) -> tidb_datatype::DateModes {
        self.sql_mode().into()
    }

    fn truncate_level(&self) -> tidb_exprctx::Level {
        self.err_level_map().get(tidb_errctx::ErrGroup::Truncate)
    }

    fn division_by_zero_level(&self) -> tidb_exprctx::Level {
        self.err_level_map().get(tidb_errctx::ErrGroup::DividedByZero)
    }

    fn append_warning(&self, code: u16, message: &str) {
        EvalContext::append_warning(self, columns_warning(code, message));
    }

    fn append_error_warning(&self, error: &tidb_mysql::errors::SqlError) {
        let warning = SqlWarn::of_sql_error(tidb_context::WarningLevel::Warning, error);
        EvalContext::append_warning(self, warning.err);
    }

    fn append_note(&self, code: u16, message: &str) {
        EvalContext::append_note(self, columns_warning(code, message));
    }

    fn warning_count(&self) -> usize {
        EvalContext::warning_count(self)
    }

    fn truncate_warnings(&self, bookmark: usize) {
        let _ = EvalContext::truncate_warnings(self, bookmark);
    }

    fn take_warnings_since(&self, bookmark: usize) -> Vec<SqlWarn> {
        EvalContext::truncate_warnings(self, bookmark)
    }

    fn current_database(&self) -> Option<String> {
        Some(self.current_db().to_owned()).filter(|db| !db.is_empty())
    }

    fn max_allowed_packet(&self) -> u64 {
        self.get_max_allowed_packet()
    }

    fn div_precision_increment(&self) -> u32 {
        u32::try_from(self.get_div_precision_increment()).unwrap_or_default()
    }

    fn default_week_format(&self) -> i64 {
        self.get_default_week_format_mode().parse().unwrap_or_default()
    }
}

/// A warning the evaluator raised through [`tidb_exprctx::Columns`], which carries
/// only its code and text: the `pingcap/errors` compatibility form keeps both
/// without claiming an error class the evaluator never named. A warning with
/// its own identity reaches this context through `AppendWarning` directly
/// (`tidb_metabuild::EvalContext`).
fn columns_warning(code: u16, message: &str) -> WarnErr {
    SqlWarn::with_code(tidb_context::WarningLevel::Warning, code, message).err
}
