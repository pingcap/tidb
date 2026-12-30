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

//! Go `pkg/expression/exprstatic/exprctx.go`: the static expression context.
//!
//! See the module header of [`super`] for the package's boundaries.

use tidb_exprctx::TruncateFlags as _;
use std::fmt;
use std::sync::Arc;

use tidb_errctx::{ErrGroup, Level};
use tidb_context::PlanCacheTracker;
use tidb_mathutil::MysqlRng;
use tidb_vardef::defaults::{
    DEF_BLOCK_ENCRYPTION_MODE, DEF_GROUP_CONCAT_MAX_LEN, DEF_SYSDATE_IS_NOW,
    DEF_TIDB_ENABLE_NOOP_FUNCS,
};

use super::evalctx::{
    tidb_opt_on_off_warn, with_err_level_map, with_type_flags, EvalContext, OFF_INT, ON_INT,
    WARN_INT,
};
use tidb_exprctx::{PlanColumnIdAllocator, SimplePlanColumnIdAllocator};

/// Go `exprCtxState`: the internal state of an [`ExprContext`], kept separate
/// so that an [`ExprCtxOption`] can only run inside a constructor.
#[derive(Clone)]
struct ExprCtxState {
    /// Always `Some` after a constructor returns; `Option` exists only so the
    /// option closures can run before Go's nil fallbacks fill it in.
    eval_ctx: Option<Arc<EvalContext>>,
    charset: String,
    collation: String,
    default_collation_for_utf8mb4: String,
    block_encryption_mode: String,
    sysdate_is_now: bool,
    noop_funcs_mode: i64,
    rng: Arc<MysqlRng>,
    /// Always `Some` after a constructor returns; see `eval_ctx`.
    plan_cache_tracker: Option<Arc<PlanCacheTracker>>,
    column_id_allocator: Arc<dyn PlanColumnIdAllocator + Send + Sync>,
    connection_id: u64,
    windowing_use_high_precision: bool,
    group_concat_max_len: u64,
    new_collation_enabled: bool,
}

/// Go `ExprCtxOption`: one option of an [`ExprContext`].
pub struct ExprCtxOption(Box<dyn FnOnce(&mut ExprCtxState)>);

impl ExprCtxOption {
    fn new(f: impl FnOnce(&mut ExprCtxState) + 'static) -> Self {
        ExprCtxOption(Box::new(f))
    }
}

/// Go `WithEvalCtx`. Go's `intest.AssertNotNil(ctx)` is dropped: `Arc` is
/// non-nullable.
#[must_use]
pub fn with_eval_ctx(ctx: Arc<EvalContext>) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.eval_ctx = Some(ctx))
}

/// Go `WithCharset`: sets the charset *and* its collation.
#[must_use]
pub fn with_charset(charset: impl Into<String>, collation: impl Into<String>) -> ExprCtxOption {
    let (charset, collation) = (charset.into(), collation.into());
    ExprCtxOption::new(move |state| {
        state.charset = charset;
        state.collation = collation;
    })
}

/// Go `WithDefaultCollationForUTF8MB4`.
#[must_use]
pub fn with_default_collation_for_utf_8_mb_4(collation: impl Into<String>) -> ExprCtxOption {
    let collation = collation.into();
    ExprCtxOption::new(move |state| state.default_collation_for_utf8mb4 = collation)
}

/// Go `WithBlockEncryptionMode`.
#[must_use]
pub fn with_block_encryption_mode(mode: impl Into<String>) -> ExprCtxOption {
    let mode = mode.into();
    ExprCtxOption::new(move |state| state.block_encryption_mode = mode)
}

/// Go `WithSysDateIsNow`.
#[must_use]
pub fn with_sys_date_is_now(now: bool) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.sysdate_is_now = now)
}

/// Go `WithNoopFuncsMode`. Go's `intest.Assert` that the mode is one of
/// `OnInt`/`OffInt`/`WarnInt` is kept as a `debug_assert`.
#[must_use]
pub fn with_noop_funcs_mode(mode: i64) -> ExprCtxOption {
    debug_assert!(
        mode == ON_INT || mode == OFF_INT || mode == WARN_INT,
        "noop funcs mode must be one of OnInt/OffInt/WarnInt"
    );
    ExprCtxOption::new(move |state| state.noop_funcs_mode = mode)
}

/// Go `WithRng`.
#[must_use]
pub fn with_rng(rng: Arc<MysqlRng>) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.rng = rng)
}

/// Go `WithPlanCacheTracker`.
#[must_use]
pub fn with_plan_cache_tracker(tracker: Arc<PlanCacheTracker>) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.plan_cache_tracker = Some(tracker))
}

/// Go `WithColumnIDAllocator`.
#[must_use]
pub fn with_column_id_allocator(
    allocator: Arc<dyn PlanColumnIdAllocator + Send + Sync>,
) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.column_id_allocator = allocator)
}

/// Go `WithConnectionID`.
#[must_use]
pub fn with_connection_id(id: u64) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.connection_id = id)
}

/// Go `WithWindowingUseHighPrecision`.
#[must_use]
pub fn with_windowing_use_high_precision(use_high_precision: bool) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.windowing_use_high_precision = use_high_precision)
}

/// Go `WithGroupConcatMaxLen`.
#[must_use]
pub fn with_group_concat_max_len(max_len: u64) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.group_concat_max_len = max_len)
}

/// Go `WithNewCollationEnabled`.
#[must_use]
pub fn with_new_collation_enabled(enabled: bool) -> ExprCtxOption {
    ExprCtxOption::new(move |state| state.new_collation_enabled = enabled)
}

/// Go `ExprContext`: a static expression-building context, whose state does
/// not rely on the session.
pub struct ExprContext {
    state: ExprCtxState,
}

/// Go `exprctx.CtxWithHandleTruncateErrLevel`: return an expression-building
/// context whose type flags and truncate error-group level both represent the
/// requested handling policy. All other evaluation state is shared with the
/// input context, including warning storage, location, current time, and
/// connection metadata. Rust's context is an owned value, so the no-op case
/// returns a value clone that retains the exact original evaluation-context
/// allocation; callers that need identity can compare `Arc::ptr_eq` on
/// [`ExprContext::get_eval_ctx`].
#[must_use]
pub fn ctx_with_handle_truncate_err_level(ctx: &ExprContext, level: Level) -> ExprContext {
    let eval_ctx = ctx.get_eval_ctx();
    let original_flags = eval_ctx.type_flags();
    let flags = original_flags
        .with_truncate_level(level);
    let original_levels = eval_ctx.err_level_map();
    if flags == original_flags && original_levels.get(ErrGroup::Truncate) == level {
        return ctx.apply([]);
    }

    let overridden = eval_ctx.apply([
        with_type_flags(flags),
        with_err_level_map(original_levels.with_err_group_level(ErrGroup::Truncate, level)),
    ]);
    ctx.apply([with_eval_ctx(Arc::new(overridden))])
}

impl fmt::Debug for ExprContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExprContext")
            .field("charset", &self.state.charset)
            .field("collation", &self.state.collation)
            .field("connection_id", &self.state.connection_id)
            .finish_non_exhaustive()
    }
}

impl Default for ExprContext {
    fn default() -> Self {
        ExprContext::new([])
    }
}

impl ExprContext {
    /// Go `NewExprContext`.
    #[must_use]
    pub fn new(opts: impl IntoIterator<Item = ExprCtxOption>) -> ExprContext {
        let charset_info = tidb_charset::get_charset_info(tidb_mysql::charset::DefaultCharset)
            .expect("mysql.DefaultCharset is always registered");

        let mut state = ExprCtxState {
            eval_ctx: None,
            charset: charset_info.name,
            collation: charset_info.default_collation,
            default_collation_for_utf8mb4: tidb_mysql::charset::DefaultCollationName.to_owned(),
            block_encryption_mode: DEF_BLOCK_ENCRYPTION_MODE.to_owned(),
            sysdate_is_now: DEF_SYSDATE_IS_NOW,
            noop_funcs_mode: tidb_opt_on_off_warn(DEF_TIDB_ENABLE_NOOP_FUNCS),
            // Go leaves `rng` nil and falls back to `mathutil.NewWithTime()`
            // after the options ran; seeding it up front and letting an option
            // overwrite it is observably identical, and the same holds for the
            // column-ID allocator below.
            rng: Arc::new(MysqlRng::new_with_time()),
            plan_cache_tracker: None,
            column_id_allocator: Arc::new(SimplePlanColumnIdAllocator::new(0)),
            connection_id: 0,
            windowing_use_high_precision: true,
            group_concat_max_len: DEF_GROUP_CONCAT_MAX_LEN,
            new_collation_enabled: tidb_datatype::new_collation_enabled(),
        };

        for opt in opts {
            (opt.0)(&mut state);
        }

        let eval_ctx = state
            .eval_ctx
            .get_or_insert_with(|| Arc::new(EvalContext::new([])));

        if state.plan_cache_tracker.is_none() {
            // Go `contextutil.NewPlanCacheTracker(ctx.evalCtx)` followed by
            // `EnablePlanCache()`; the eval context's warning handler is the
            // sink it appends through.
            let tracker = PlanCacheTracker::new(Arc::new(EvalCtxWarnSink(Arc::clone(eval_ctx))));
            tracker.enable_plan_cache();
            state.plan_cache_tracker = Some(Arc::new(tracker));
        }

        ExprContext { state }
    }

    /// Go `Apply`: a new context with the options applied on top of this one.
    #[must_use]
    pub fn apply(&self, opts: impl IntoIterator<Item = ExprCtxOption>) -> ExprContext {
        let mut state = self.state.clone();
        for opt in opts {
            (opt.0)(&mut state);
        }
        ExprContext { state }
    }

    /// Go `GetEvalCtx` / `GetStaticEvalCtx`, which return the same value under
    /// two static types Rust does not need to distinguish.
    #[must_use]
    pub fn get_eval_ctx(&self) -> &Arc<EvalContext> {
        self.state
            .eval_ctx
            .as_ref()
            .expect("a constructor always fills the evaluation context")
    }

    /// Go `GetCharsetInfo`.
    #[must_use]
    pub fn get_charset_info(&self) -> (&str, &str) {
        (&self.state.charset, &self.state.collation)
    }

    /// Go `GetDefaultCollationForUTF8MB4`.
    #[must_use]
    pub fn get_default_collation_for_utf8mb4(&self) -> &str {
        &self.state.default_collation_for_utf8mb4
    }

    /// Go `GetBlockEncryptionMode`.
    #[must_use]
    pub fn get_block_encryption_mode(&self) -> &str {
        &self.state.block_encryption_mode
    }

    /// Go `GetSysdateIsNow`.
    #[must_use]
    pub fn get_sysdate_is_now(&self) -> bool {
        self.state.sysdate_is_now
    }

    /// Go `GetNoopFuncsMode`.
    #[must_use]
    pub fn get_noop_funcs_mode(&self) -> i64 {
        self.state.noop_funcs_mode
    }

    /// Go `Rng`.
    #[must_use]
    pub fn rng(&self) -> &Arc<MysqlRng> {
        &self.state.rng
    }

    /// Go `IsUseCache`.
    #[must_use]
    pub fn is_use_cache(&self) -> bool {
        self.get_plan_cache_tracker().use_cache()
    }

    /// Go `SetSkipPlanCache`.
    pub fn set_skip_plan_cache(&self, reason: &str) {
        self.get_plan_cache_tracker().set_skip_plan_cache(reason);
    }

    /// Go `AllocPlanColumnID`.
    #[must_use]
    pub fn alloc_plan_column_id(&self) -> i64 {
        self.state.column_id_allocator.alloc_plan_column_id()
    }

    /// Go `IsInNullRejectCheck`, which always returns false.
    #[must_use]
    pub fn is_in_null_reject_check(&self) -> bool {
        false
    }

    /// Go `IsConstantPropagateCheck`, which always returns false.
    #[must_use]
    pub fn is_constant_propagate_check(&self) -> bool {
        false
    }

    /// Go `ConnectionID`.
    #[must_use]
    pub fn connection_id(&self) -> u64 {
        self.state.connection_id
    }

    /// Go `GetWindowingUseHighPrecision`.
    #[must_use]
    pub fn get_windowing_use_high_precision(&self) -> bool {
        self.state.windowing_use_high_precision
    }

    /// Go `GetGroupConcatMaxLen`.
    #[must_use]
    pub fn get_group_concat_max_len(&self) -> u64 {
        self.state.group_concat_max_len
    }

    /// Go `NewCollationEnabled`.
    #[must_use]
    pub fn new_collation_enabled(&self) -> bool {
        self.state.new_collation_enabled
    }

    /// Go `GetLastPlanColumnID`, implementing `StaticConvertibleExprContext`.
    #[must_use]
    pub fn get_last_plan_column_id(&self) -> i64 {
        self.state.column_id_allocator.get_last_plan_column_id()
    }

    /// Go `GetPlanCacheTracker`, implementing `StaticConvertibleExprContext`.
    #[must_use]
    pub fn get_plan_cache_tracker(&self) -> &Arc<PlanCacheTracker> {
        self.state
            .plan_cache_tracker
            .as_ref()
            .expect("a constructor always fills the plan cache tracker")
    }

    /// Go `IsReadonlyUserVar`, which always returns false "for simplicity,
    /// ensuring the safest behavior across all scenarios".
    #[must_use]
    pub fn is_readonly_user_var(&self, _name: &str) -> bool {
        false
    }
}

/// The warning sink Go reaches by passing the `EvalContext` itself to
/// `contextutil.NewPlanCacheTracker`.
struct EvalCtxWarnSink(Arc<EvalContext>);

impl tidb_context::WarnAppender for EvalCtxWarnSink {
    fn append_warning(&self, err: tidb_context::WarnErr) {
        self.0.append_warning(err);
    }

    fn append_note(&self, err: tidb_context::WarnErr) {
        self.0.append_note(err);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evalctx::with_location;
    use tidb_context::{gen_context_id, StaticWarnHandler};
    use tidb_timeutil::SessionTimeZone;

    // Go `checkDefaultStaticExprCtx`.
    fn check_default_static_expr_ctx(ctx: &ExprContext) {
        let (charset_name, collation) = ctx.get_charset_info();
        assert_eq!(charset_name, tidb_mysql::charset::DefaultCharset);
        let info = tidb_charset::get_charset_info(charset_name).unwrap();
        assert_eq!(charset_name, info.name);
        assert_eq!(collation, info.default_collation);
        assert_eq!(
            ctx.get_default_collation_for_utf8mb4(),
            tidb_mysql::charset::DefaultCollationName
        );
        assert_eq!(ctx.get_block_encryption_mode(), DEF_BLOCK_ENCRYPTION_MODE);
        assert_eq!(ctx.get_sysdate_is_now(), DEF_SYSDATE_IS_NOW);
        assert_eq!(
            ctx.get_noop_funcs_mode(),
            tidb_opt_on_off_warn(DEF_TIDB_ENABLE_NOOP_FUNCS)
        );
        assert!(ctx.is_use_cache());
        assert_eq!(ctx.connection_id(), 0);
        assert!(ctx.get_windowing_use_high_precision());
        assert_eq!(ctx.get_group_concat_max_len(), DEF_GROUP_CONCAT_MAX_LEN);
        assert!(!ctx.is_in_null_reject_check());
        assert!(!ctx.is_constant_propagate_check());
        assert!(!ctx.is_readonly_user_var("a"));
    }

    // Go `exprCtxOptionsTestState`.
    struct ExprCtxOptionsTestState {
        eval_ctx: Arc<EvalContext>,
        col_id_alloc: Arc<dyn PlanColumnIdAllocator + Send + Sync>,
        rng: Arc<MysqlRng>,
    }

    // Go `getExprCtxOptionsForTest`.
    fn expr_ctx_options_for_test() -> (Vec<ExprCtxOption>, ExprCtxOptionsTestState) {
        let state = ExprCtxOptionsTestState {
            eval_ctx: Arc::new(EvalContext::new([with_location(SessionTimeZone::Fixed {
                name: "UTC+11".into(),
                offset_secs: 11 * 3600,
            })])),
            col_id_alloc: Arc::new(SimplePlanColumnIdAllocator::new(1024)),
            rng: Arc::new(MysqlRng::new_with_seed(12_345_678)),
        };
        let plan_cache_tracker =
            Arc::new(PlanCacheTracker::new(Arc::new(StaticWarnHandler::new(0))));

        let opts = vec![
            with_eval_ctx(Arc::clone(&state.eval_ctx)),
            with_charset("gbk", "gbk_bin"),
            with_default_collation_for_utf_8_mb_4("utf8mb4_0900_ai_ci"),
            with_block_encryption_mode("aes-256-cbc"),
            with_sys_date_is_now(true),
            with_noop_funcs_mode(WARN_INT),
            with_rng(Arc::clone(&state.rng)),
            with_plan_cache_tracker(plan_cache_tracker),
            with_column_id_allocator(Arc::clone(&state.col_id_alloc)),
            with_connection_id(778_899),
            with_windowing_use_high_precision(false),
            with_group_concat_max_len(2_233_445_566),
        ];
        (opts, state)
    }

    // Go `checkOptionsStaticExprCtx`.
    fn check_options_static_expr_ctx(ctx: &ExprContext, state: &ExprCtxOptionsTestState) {
        assert!(Arc::ptr_eq(ctx.get_eval_ctx(), &state.eval_ctx));
        let (charset, collation) = ctx.get_charset_info();
        assert_eq!(charset, "gbk");
        assert_eq!(collation, "gbk_bin");
        assert_eq!(
            ctx.get_default_collation_for_utf8mb4(),
            "utf8mb4_0900_ai_ci"
        );
        assert_eq!(ctx.get_block_encryption_mode(), "aes-256-cbc");
        assert!(ctx.get_sysdate_is_now());
        assert_eq!(ctx.get_noop_funcs_mode(), WARN_INT);
        assert!(Arc::ptr_eq(ctx.rng(), &state.rng));
        // A freshly built tracker starts with the plan cache disabled, which
        // is Go's `require.False(t, ctx.IsUseCache())` here.
        assert!(!ctx.is_use_cache());
        ctx.set_skip_plan_cache("reason");
        assert!(Arc::ptr_eq(
            &ctx.state.column_id_allocator,
            &state.col_id_alloc
        ));
        assert_eq!(ctx.connection_id(), 778_899);
        assert!(!ctx.get_windowing_use_high_precision());
        assert_eq!(ctx.get_group_concat_max_len(), 2_233_445_566);
    }

    // Go `TestNewStaticExprCtx`.
    #[test]
    fn new_static_expr_ctx() {
        // Go asserts the id is exactly `prev+1`; the counter is process-wide
        // and Rust runs tests in parallel threads, so the assertion here is
        // that the new context took a LATER id.
        let prev_id = gen_context_id();
        let ctx = ExprContext::new([]);
        assert!(ctx.get_eval_ctx().ctx_id() > prev_id);
        check_default_static_expr_ctx(&ctx);

        let (opts, state) = expr_ctx_options_for_test();
        let ctx = ExprContext::new(opts);
        check_options_static_expr_ctx(&ctx, &state);
    }

    // Go `TestStaticExprCtxApplyOptions`.
    #[test]
    fn static_expr_ctx_apply_options() {
        let ctx = ExprContext::new([]);
        let old_eval_ctx = Arc::clone(ctx.get_eval_ctx());
        let old_allocator = Arc::clone(&ctx.state.column_id_allocator);

        let (opts, state) = expr_ctx_options_for_test();
        let ctx2 = ctx.apply(opts);
        assert!(Arc::ptr_eq(ctx.get_eval_ctx(), &old_eval_ctx));
        assert!(Arc::ptr_eq(&ctx.state.column_id_allocator, &old_allocator));
        check_default_static_expr_ctx(&ctx);
        check_options_static_expr_ctx(&ctx2, &state);

        // Apply with empty options keeps everything, including the tracker
        // that `checkOptionsStaticExprCtx` has already told to skip the cache.
        let ctx3 = ctx2.apply([]);
        assert!(Arc::ptr_eq(ctx3.get_eval_ctx(), &state.eval_ctx));
        assert!(!ctx3.is_use_cache());
        assert_eq!(ctx3.get_group_concat_max_len(), 2_233_445_566);
    }

    // Go `TestExprCtxColumnIDAllocator`.
    #[test]
    fn expr_ctx_column_id_allocator() {
        let ctx = ExprContext::new([]);
        assert_eq!(ctx.alloc_plan_column_id(), 1);

        // Apply without an allocator shares the old one.
        let ctx2 = ctx.apply([]);
        assert!(Arc::ptr_eq(
            &ctx2.state.column_id_allocator,
            &ctx.state.column_id_allocator
        ));
        assert_eq!(ctx2.alloc_plan_column_id(), 2);
        assert_eq!(ctx.alloc_plan_column_id(), 3);

        // Apply with a new allocator.
        let alloc: Arc<dyn PlanColumnIdAllocator + Send + Sync> =
            Arc::new(SimplePlanColumnIdAllocator::new(1024));
        let ctx3 = ctx.apply([with_column_id_allocator(Arc::clone(&alloc))]);
        assert!(Arc::ptr_eq(&ctx3.state.column_id_allocator, &alloc));
        assert!(!Arc::ptr_eq(
            &ctx.state.column_id_allocator,
            &ctx3.state.column_id_allocator
        ));
        assert_eq!(ctx3.alloc_plan_column_id(), 1025);
        assert_eq!(ctx.alloc_plan_column_id(), 4);

        // A new context with an allocator.
        let alloc: Arc<dyn PlanColumnIdAllocator + Send + Sync> =
            Arc::new(SimplePlanColumnIdAllocator::new(2048));
        let ctx4 = ExprContext::new([with_column_id_allocator(Arc::clone(&alloc))]);
        assert!(Arc::ptr_eq(&ctx4.state.column_id_allocator, &alloc));
        assert_eq!(ctx4.alloc_plan_column_id(), 2049);
    }

    #[test]
    fn new_collation_mode_is_captured_per_context() {
        let enabled = tidb_datatype::new_collation_enabled();
        let ctx = ExprContext::new([with_new_collation_enabled(!enabled)]);
        assert_eq!(ctx.new_collation_enabled(), !enabled);
        let applied = ctx.apply([with_new_collation_enabled(enabled)]);
        assert_eq!(applied.new_collation_enabled(), enabled);
    }
}
