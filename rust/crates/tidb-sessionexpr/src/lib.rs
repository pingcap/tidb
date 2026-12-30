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

//! Go `pkg/expression/sessionexpr`: the optional evaluation properties of a
//! live session (`NewEvalContext`'s `setOptionalProp` calls), its privilege
//! checks and its sequence operator.
//!
//! The rest of Go's `EvalContext` and `ExprContext` is the statement context
//! itself (`tidb_sessionctx::StmtContext`), which reads its session through
//! [`optional_prop_provider`]; `tidb-session`'s `tests_sessionexpr` ports the
//! tests of that part. The crate sits below the session, so what it reads of
//! one is [`PropSessionContext`].

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::any::Any;
use std::sync::Arc;

use tidb_mysql::privilege::PrivilegeType;
use tidb_parser::auth::RoleIdentity;

use tidb_exprctx::OptionalEvalPropKey;
use tidb_expropt::{
    new_session_vars_provider, AdvisoryLockContext, AdvisoryLockPropProvider,
    CurrentUserPropProvider, DdlOwnerInfoProvider, DynOptionalEvalPropProvider,
    ExprOptError, InfoSchemaPropProvider, KvStorage, KvStorePropProvider,
    PrivilegeChecker, PrivilegeCheckerProvider, SequenceOperator,
    SequenceOperatorProvider, SessionContext as ExproptSessionContext, SessionContextPropProvider,
    SessionVars as ExproptSessionVars, SessionVarsProvider, SqlExecutor, SqlExecutorPropProvider,
};
use tidb_infoschema_context::MetaOnlyInfoSchema;

/// boundary: the part of Go `sessionctx.Context` that `NewEvalContext`'s
/// optional properties read ([`optional_prop_provider`]); the live session's
/// statement context implements it.
pub trait PropSessionContext: Send + Sync {
    /// Go `Context.GetTraceCtx`.
    fn get_trace_ctx(&self) -> Option<Arc<dyn Any + Send + Sync>>;
    /// Go `Context.GetSessionVars`, as the properties read it.
    fn get_prop_session_vars(&self) -> Arc<dyn ExproptSessionVars>;
    /// Go `ValueStoreContext.GetDomain` as exposed by `sessionctx.Context`.
    fn get_domain(&self) -> Option<Arc<dyn Any + Send + Sync>>;
    /// Go `Context.GetStore`.
    fn get_store(&self) -> Arc<dyn KvStorage>;
    /// Go `Context.IsDDLOwner`.
    fn is_ddl_owner(&self) -> bool;
    /// Go `Context.GetInfoSchema`.
    fn get_info_schema(&self) -> Arc<dyn MetaOnlyInfoSchema + Send + Sync>;
    /// Go `Context.GetLatestInfoSchema`.
    fn get_latest_info_schema(&self) -> Arc<dyn MetaOnlyInfoSchema + Send + Sync>;
    /// Go `Context.GetRestrictedSQLExecutor`.
    fn get_restricted_sql_executor(&self) -> Arc<dyn SqlExecutor>;
    /// The session itself, which in Go *is* an `expropt.AdvisoryLockContext`
    /// and is handed to `NewAdvisoryLockPropProvider` unchanged.
    fn get_advisory_lock_context(&self) -> Arc<dyn AdvisoryLockContext>;
    /// boundary: Go `privilege.GetPrivilegeManager(sctx)`. `None` is Go's nil
    /// manager, under which every privilege check passes.
    fn get_privilege_manager(&self) -> Option<Arc<dyn PrivilegeManager>>;
    /// boundary: Go `util.GetSequenceByName(sctx.GetInfoSchema(), db, name)`.
    fn get_sequence_by_name(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Arc<dyn tidb_util::misc::SequenceTable>, ExprOptError>;
    /// boundary: whether the context has what property `key` reads. Go
    /// builds every `EvalContext` from a session, which has all of them; a
    /// statement context built without a session (tests, internal
    /// evaluation) lacks some, and their properties stay uninstalled.
    fn has_optional_prop(&self, key: OptionalEvalPropKey) -> bool {
        let _ = key;
        true
    }
    /// Go `sequenceOperator.checkReadOnly` (bf712cf67f6): NEXTVAL and SETVAL
    /// register the sequence with the open transaction and are refused in a
    /// database the latest schema has read-only.
    ///
    /// # Errors
    ///
    /// `ErrSchemaInReadOnlyMode`.
    fn check_sequence_read_only(&self, sequence_id: i64, db: &str) -> Result<(), tidb_terror::TerrorError> {
        let _ = (sequence_id, db);
        Ok(())
    }
}

/// boundary: Go `pkg/privilege.Manager`, narrowed to the two verification
/// methods this package calls.
pub trait PrivilegeManager: Send + Sync {
    /// Go `Manager.RequestVerification`.
    fn request_verification(
        &self,
        active_roles: &[Arc<RoleIdentity>],
        db: &str,
        table: &str,
        column: &str,
        privilege: PrivilegeType,
    ) -> bool;

    /// Go `Manager.RequestDynamicVerification`.
    fn request_dynamic_verification(
        &self,
        active_roles: &[Arc<RoleIdentity>],
        priv_name: &str,
        grantable: bool,
    ) -> bool;
}

/// Go `NewEvalContext`'s `setOptionalProp` of property `key` over a
/// session: the provider Go installs for it, or `None` when the context
/// lacks what it reads ([`PropSessionContext::has_optional_prop`]).
pub fn optional_prop_provider<C: PropSessionContext + ?Sized + 'static>(
    sctx: &Arc<C>,
    key: OptionalEvalPropKey,
) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
    if !sctx.has_optional_prop(key) {
        return None;
    }
    let sctx = Arc::clone(sctx);
    Some(match key {
        OptionalEvalPropKey::CurrentUser => Arc::new(current_user_prop(sctx)),
        OptionalEvalPropKey::SessionVars => {
            Arc::new(new_session_vars_provider(Arc::new(SessionVarsProviderAdapter(sctx))))
        }
        OptionalEvalPropKey::SessionContext => Arc::new(SessionContextPropProvider::from_context(Arc::new(
            SessionContextProviderAdapter(sctx),
        ))),
        OptionalEvalPropKey::InfoSchema => Arc::new(info_schema_prop(sctx)),
        OptionalEvalPropKey::KvStore => Arc::new(KvStorePropProvider::new(move || sctx.get_store())),
        OptionalEvalPropKey::SqlExecutor => Arc::new(sql_executor_prop(sctx)),
        OptionalEvalPropKey::SequenceOperator => Arc::new(sequence_operator_prop(sctx)),
        OptionalEvalPropKey::AdvisoryLock => {
            Arc::new(AdvisoryLockPropProvider::new(sctx.get_advisory_lock_context()))
        }
        OptionalEvalPropKey::DdlOwnerInfo => Arc::new(DdlOwnerInfoProvider::new(move || sctx.is_ddl_owner())),
        // Go hands the `EvalContext` itself, whose `RequestVerification` is
        // this checker's.
        OptionalEvalPropKey::PrivilegeChecker => Arc::new(PrivilegeCheckerProvider::new(move || {
            Arc::new(SessionPrivilegeChecker(Arc::clone(&sctx))) as Arc<dyn PrivilegeChecker>
        })),
    })
}

/// Go `EvalContext.RequestVerification` / `RequestDynamicVerification`: the
/// session's privilege manager over its active roles; no bound manager
/// passes everything.
pub struct SessionPrivilegeChecker<C: ?Sized>(pub Arc<C>);

impl<C: PropSessionContext + ?Sized + 'static> PrivilegeChecker for SessionPrivilegeChecker<C> {
    fn request_verification(&self, db: &str, table: &str, column: &str, privilege: PrivilegeType) -> bool {
        let Some(checker) = self.0.get_privilege_manager() else {
            return true;
        };
        checker.request_verification(&self.0.get_prop_session_vars().active_roles(), db, table, column, privilege)
    }

    fn request_dynamic_verification(&self, priv_name: &str, grantable: bool) -> bool {
        let Some(checker) = self.0.get_privilege_manager() else {
            return true;
        };
        checker.request_dynamic_verification(&self.0.get_prop_session_vars().active_roles(), priv_name, grantable)
    }
}

/// Go `currentUserProp`.
fn current_user_prop<C: PropSessionContext + ?Sized + 'static>(sctx: Arc<C>) -> CurrentUserPropProvider {
    CurrentUserPropProvider::new(move || {
        let vars = sctx.get_prop_session_vars();
        (vars.user(), vars.active_roles())
    })
}

/// Go `infoSchemaProp`.
fn info_schema_prop<C: PropSessionContext + ?Sized + 'static>(sctx: Arc<C>) -> InfoSchemaPropProvider {
    InfoSchemaPropProvider::new(move |is_domain| {
        if is_domain {
            sctx.get_latest_info_schema()
        } else {
            sctx.get_info_schema()
        }
    })
}

/// Go `sqlExecutorProp`.
fn sql_executor_prop<C: PropSessionContext + ?Sized + 'static>(sctx: Arc<C>) -> SqlExecutorPropProvider {
    SqlExecutorPropProvider::new(move || Ok(sctx.get_restricted_sql_executor()))
}

/// Go `sequenceOperator`: one sequence, bound to the session that reached it.
pub struct SessionSequenceOperator<C: ?Sized> {
    sctx: Arc<C>,
    db: String,
    name: String,
    tbl: Arc<dyn tidb_util::misc::SequenceTable>,
}

/// A sequence error as the table raised it, its code kept.
fn sequence_error(error: tidb_terror::TerrorError) -> ExprOptError {
    ExprOptError::from_eval(tidb_exprctx::EvalError::Sequence(tidb_exprctx::SequenceEvalError::Raised(error)))
}

impl<C: PropSessionContext + ?Sized + 'static> SequenceOperator for SessionSequenceOperator<C> {
    fn get_sequence_id(&self) -> i64 {
        self.tbl.get_sequence_id()
    }

    fn get_sequence_next_val(&self) -> Result<i64, ExprOptError> {
        self.check_read_only()?;
        self.tbl.get_sequence_next_val(&self.sctx, &self.db, &self.name).map_err(sequence_error)
    }

    fn set_sequence_val(&self, new_val: i64) -> Result<(i64, bool), ExprOptError> {
        self.check_read_only()?;
        self.tbl.set_sequence_val(&self.sctx, new_val, &self.db, &self.name).map_err(sequence_error)
    }
}

impl<C: PropSessionContext + ?Sized + 'static> SessionSequenceOperator<C> {
    /// Go `sequenceOperator.checkReadOnly` (bf712cf67f6): a sequence write
    /// rechecks its database's latest read-only flag.
    fn check_read_only(&self) -> Result<(), ExprOptError> {
        self.sctx.check_sequence_read_only(self.tbl.get_sequence_id(), &self.db).map_err(sequence_error)?;
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/expression/sessionexpr/afterSequenceReadOnlyCheck", &mut ());
        Ok(())
    }
}

/// Go `sequenceOperatorProp`.
fn sequence_operator_prop<C: PropSessionContext + ?Sized + 'static>(sctx: Arc<C>) -> SequenceOperatorProvider {
    SequenceOperatorProvider::new(move |db, name| {
        let sequence = sctx.get_sequence_by_name(db, name)?;
        Ok(Arc::new(SessionSequenceOperator {
            sctx: Arc::clone(&sctx),
            db: db.to_owned(),
            name: name.to_owned(),
            tbl: sequence,
        }) as Arc<dyn SequenceOperator>)
    })
}

/// Go passes the session straight to `expropt.NewSessionVarsProvider`, because
/// a `sessionctx.Context` *is* a `variable.SessionVarsProvider`. Rust needs a
/// named adapter for the same hand-off.
struct SessionVarsProviderAdapter<C: ?Sized>(Arc<C>);

impl<C: PropSessionContext + ?Sized + 'static> SessionVarsProvider for SessionVarsProviderAdapter<C> {
    fn get_session_vars(&self) -> Arc<dyn ExproptSessionVars> {
        self.0.get_prop_session_vars()
    }
}

/// Go hands the session straight to `NewSessionContextPropProvider`. The
/// local session boundary is wider than expropt's three-method view, so this
/// adapter exposes exactly that view without introducing a crate dependency.
struct SessionContextProviderAdapter<C: ?Sized>(Arc<C>);

impl<C: PropSessionContext + ?Sized + 'static> ExproptSessionContext for SessionContextProviderAdapter<C> {
    fn get_trace_ctx(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.0.get_trace_ctx()
    }

    fn get_session_vars(&self) -> Arc<dyn ExproptSessionVars> {
        self.0.get_prop_session_vars()
    }

    fn get_domain(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.0.get_domain()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Weak;
    use tidb_expropt::{
        AdvisoryLockPropReader, CurrentUserPropReader, DdlOwnerPropReader, EvalPropContext, InfoSchemaPropReader,
        KvStorePropReader, PrivilegeCheckerPropReader, SequenceOperatorPropReader,
        SessionContextPropReader, SessionVarsPropReader, SqlExecutorPropReader,
    };
    use tidb_goruntime::sync::Mutex;
    use tidb_mysql::privilege::{CreatePriv, SuperPriv};
    use tidb_parser::auth::UserIdentity;

    /// Go `require.Same` on two interface values: the same allocation, even
    /// when the two handles have different trait-object types.
    fn same_alloc<T: ?Sized, U: ?Sized>(a: &Arc<T>, b: &Arc<U>) -> bool {
        std::ptr::eq(Arc::as_ptr(a) as *const (), Arc::as_ptr(b) as *const ())
    }

    #[derive(Default)]
    struct MockSessionVars {
        user: Mutex<Option<Arc<UserIdentity>>>,
        active_roles: Mutex<Vec<Arc<RoleIdentity>>>,
    }

    impl ExproptSessionVars for MockSessionVars {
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

    struct MockStore;
    impl KvStorage for MockStore {}

    struct MockSqlExecutor;
    impl SqlExecutor for MockSqlExecutor {
        fn parse_with_params(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _sql: &str,
            _arguments: &[tidb_sqlescape::SqlArg<'_>],
        ) -> tidb_sqlexec::Result<tidb_ast::Stmt> {
            unreachable!("session-expression test does not execute SQL")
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

    struct MockInfoSchema(i64);
    impl MetaOnlyInfoSchema for MockInfoSchema {
        fn schema_meta_version(&self) -> i64 {
            self.0
        }
    }

    /// The mock session, Go's `mock.Context`.
    struct MockSession {
        this: Weak<MockSession>,
        vars: Arc<MockSessionVars>,
        ddl_owner: AtomicBool,
        privilege_manager: Mutex<Option<Arc<dyn PrivilegeManager>>>,
        store: Arc<MockStore>,
        executor: Arc<MockSqlExecutor>,
        /// Records the advisory-lock calls, so the fixture is more than a stub.
        advisory_locks: Mutex<Vec<String>>,
    }

    impl MockSession {
        fn new() -> Arc<MockSession> {
            Arc::new_cyclic(|this: &Weak<MockSession>| MockSession {
                this: this.clone(),
                vars: Arc::default(),
                ddl_owner: AtomicBool::new(false),
                privilege_manager: Mutex::new(None),
                store: Arc::new(MockStore),
                executor: Arc::new(MockSqlExecutor),
                advisory_locks: Mutex::new(Vec::new()),
            })
        }

        fn arc(&self) -> Arc<MockSession> {
            self.this.upgrade().expect("the session is alive")
        }

        /// Go `mock.Context.SetIsDDLOwner`.
        fn set_is_ddl_owner(&self, owner: bool) {
            self.ddl_owner.store(owner, Ordering::SeqCst);
        }

        /// Go `privilege.BindPrivilegeManager`.
        fn bind_privilege_manager(&self, manager: Option<Arc<dyn PrivilegeManager>>) {
            *self.privilege_manager.lock().unwrap() = manager;
        }
    }

    /// The evaluation context over a session.
    struct EvalContext(Arc<MockSession>);

    impl EvalPropContext for EvalContext {
        fn get_optional_prop_provider(&self, key: OptionalEvalPropKey) -> Option<Arc<dyn DynOptionalEvalPropProvider>> {
            optional_prop_provider(&self.0, key)
        }
    }

    impl AdvisoryLockContext for MockSession {
        fn get_advisory_lock(&self, name: &str, _timeout: i64) -> Result<(), tidb_expropt::GetAdvisoryLockError> {
            self.advisory_locks.lock().unwrap().push(name.to_owned());
            Ok(())
        }

        fn is_used_advisory_lock(&self, name: &str) -> u64 {
            u64::from(
                self.advisory_locks
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|n| n == name),
            )
        }

        fn release_advisory_lock(&self, name: &str) -> bool {
            let mut locks = self.advisory_locks.lock().unwrap();
            let before = locks.len();
            locks.retain(|n| n != name);
            locks.len() != before
        }

        fn release_all_advisory_locks(&self) -> i64 {
            let mut locks = self.advisory_locks.lock().unwrap();
            let count = i64::try_from(locks.len()).expect("in range");
            locks.clear();
            count
        }
    }

    impl PropSessionContext for MockSession {
        fn get_trace_ctx(&self) -> Option<Arc<dyn Any + Send + Sync>> {
            Some(Arc::new(()))
        }

        fn get_prop_session_vars(&self) -> Arc<dyn ExproptSessionVars> {
            Arc::clone(&self.vars) as _
        }

        fn get_domain(&self) -> Option<Arc<dyn Any + Send + Sync>> {
            None
        }

        fn get_store(&self) -> Arc<dyn KvStorage> {
            Arc::clone(&self.store) as _
        }

        fn is_ddl_owner(&self) -> bool {
            self.ddl_owner.load(Ordering::SeqCst)
        }

        fn get_info_schema(&self) -> Arc<dyn MetaOnlyInfoSchema + Send + Sync> {
            Arc::new(MockInfoSchema(1))
        }

        fn get_latest_info_schema(&self) -> Arc<dyn MetaOnlyInfoSchema + Send + Sync> {
            Arc::new(MockInfoSchema(2))
        }

        fn get_restricted_sql_executor(&self) -> Arc<dyn SqlExecutor> {
            Arc::clone(&self.executor) as _
        }

        fn get_advisory_lock_context(&self) -> Arc<dyn AdvisoryLockContext> {
            self.arc() as _
        }

        fn get_privilege_manager(&self) -> Option<Arc<dyn PrivilegeManager>> {
            self.privilege_manager.lock().unwrap().clone()
        }

        fn get_sequence_by_name(
            &self,
            db: &str,
            name: &str,
        ) -> Result<Arc<dyn tidb_util::misc::SequenceTable>, ExprOptError> {
            // A session with no infoschema: Go's `ErrTableNotExists`.
            use tidb_util::misc::SequenceSchema as _;
            let error = tidb_util::misc::NoSequences
                .get_sequence_by_name(db, name)
                .expect_err("no infoschema names no sequence");
            Err(ExprOptError::new(error.to_string()))
        }
    }

    /// One `RequestVerification` expectation: roles, db, table, column,
    /// privilege, and the answer to give.
    type VerificationCall = (Vec<String>, String, String, String, PrivilegeType, bool);
    /// One `RequestDynamicVerification` expectation: roles, privilege name,
    /// grantable, and the answer to give.
    type DynamicCall = (Vec<String>, String, bool, bool);

    /// Go's `mockPrivManager`: the expected calls, checked in order.
    #[derive(Default)]
    struct MockPrivManager {
        verification: Mutex<Vec<VerificationCall>>,
        dynamic: Mutex<Vec<DynamicCall>>,
    }

    impl MockPrivManager {
        fn role_names(roles: &[Arc<RoleIdentity>]) -> Vec<String> {
            roles.iter().map(|r| r.to_string()).collect()
        }

        fn on_request_verification(
            &self,
            roles: &[Arc<RoleIdentity>],
            db: &str,
            table: &str,
            column: &str,
            privilege: PrivilegeType,
            ret: bool,
        ) {
            self.verification.lock().unwrap().push((
                Self::role_names(roles),
                db.to_owned(),
                table.to_owned(),
                column.to_owned(),
                privilege,
                ret,
            ));
        }

        fn on_request_dynamic_verification(
            &self,
            roles: &[Arc<RoleIdentity>],
            priv_name: &str,
            grantable: bool,
            ret: bool,
        ) {
            self.dynamic.lock().unwrap().push((
                Self::role_names(roles),
                priv_name.to_owned(),
                grantable,
                ret,
            ));
        }

        /// Go `mgr.AssertExpectations(t)`.
        fn assert_expectations(&self) {
            assert!(self.verification.lock().unwrap().is_empty());
            assert!(self.dynamic.lock().unwrap().is_empty());
        }
    }

    impl PrivilegeManager for MockPrivManager {
        fn request_verification(
            &self,
            active_roles: &[Arc<RoleIdentity>],
            db: &str,
            table: &str,
            column: &str,
            privilege: PrivilegeType,
        ) -> bool {
            let expected = self.verification.lock().unwrap().remove(0);
            assert_eq!(
                (
                    Self::role_names(active_roles),
                    db.to_owned(),
                    table.to_owned(),
                    column.to_owned(),
                    privilege
                ),
                (expected.0, expected.1, expected.2, expected.3, expected.4)
            );
            expected.5
        }

        fn request_dynamic_verification(
            &self,
            active_roles: &[Arc<RoleIdentity>],
            priv_name: &str,
            grantable: bool,
        ) -> bool {
            let expected = self.dynamic.lock().unwrap().remove(0);
            assert_eq!(
                (
                    Self::role_names(active_roles),
                    priv_name.to_owned(),
                    grantable
                ),
                (expected.0, expected.1, expected.2)
            );
            expected.3
        }
    }

    fn role(username: &str, hostname: &str) -> Arc<RoleIdentity> {
        Arc::new(RoleIdentity {
            username: username.to_owned(),
            hostname: hostname.to_owned(),
        })
    }

    // Go `TestSessionEvalContextPrivilegeCheck`.
    #[test]
    fn session_eval_context_privilege_check() {
        let ctx = MockSession::new();
        let eval_ctx = SessionPrivilegeChecker(Arc::clone(&ctx));
        let active_roles = vec![role("role1", "host1"), role("role2", "host2")];
        *ctx.vars.active_roles.lock().unwrap() = active_roles.clone();

        // With no privilege manager every check passes.
        ctx.bind_privilege_manager(None);
        assert!(eval_ctx.request_verification("test", "tbl1", "col1", SuperPriv));
        assert!(eval_ctx.request_dynamic_verification("RESTRICTED_TABLES_ADMIN", true));
        assert!(eval_ctx.request_dynamic_verification("RESTRICTED_TABLES_ADMIN", false));

        // With one bound, its answer is the answer.
        let manager = Arc::new(MockPrivManager::default());
        ctx.bind_privilege_manager(Some(Arc::clone(&manager) as _));

        manager.on_request_verification(&active_roles, "db1", "t1", "c1", CreatePriv, true);
        assert!(eval_ctx.request_verification("db1", "t1", "c1", CreatePriv));
        manager.assert_expectations();

        manager.on_request_verification(&active_roles, "db2", "t2", "c2", SuperPriv, false);
        assert!(!eval_ctx.request_verification("db2", "t2", "c2", SuperPriv));
        manager.assert_expectations();

        manager.on_request_dynamic_verification(
            &active_roles,
            "RESTRICTED_USER_ADMIN",
            false,
            true,
        );
        assert!(eval_ctx.request_dynamic_verification("RESTRICTED_USER_ADMIN", false));

        manager.on_request_dynamic_verification(
            &active_roles,
            "RESTRICTED_CONNECTION_ADMIN",
            true,
            false,
        );
        assert!(!eval_ctx.request_dynamic_verification("RESTRICTED_CONNECTION_ADMIN", true));
        manager.assert_expectations();
    }

    /// Go `TestSessionEvalContextBasic`, its properties: a session has every
    /// one, each under its own key.
    #[test]
    fn a_session_has_every_optional_property() {
        let ctx = MockSession::new();
        for key in OptionalEvalPropKey::ALL {
            assert_eq!(optional_prop_provider(&ctx, key).unwrap().desc().key(), key);
        }
    }

    // Go `TestSessionEvalContextOptProps`.
    #[test]
    fn session_eval_context_opt_props() {
        let ctx = MockSession::new();
        let eval_ctx = Arc::new(EvalContext(Arc::clone(&ctx)));

        // OptPropCurrentUser.
        let identity = Arc::new(UserIdentity {
            username: "user1".to_owned(),
            hostname: "host1".to_owned(),
            ..UserIdentity::default()
        });
        *ctx.vars.user.lock().unwrap() = Some(Arc::clone(&identity));
        *ctx.vars.active_roles.lock().unwrap() =
            vec![role("role1", "host1"), role("role2", "host2")];
        let user = CurrentUserPropReader
            .current_user(eval_ctx.as_ref())
            .unwrap()
            .unwrap();
        assert!(same_alloc(&user, &identity));
        let roles = CurrentUserPropReader
            .active_roles(eval_ctx.as_ref())
            .unwrap();
        assert_eq!(roles.len(), 2);
        assert!(same_alloc(
            &roles[0],
            &ctx.vars.active_roles.lock().unwrap()[0]
        ));
        assert!(same_alloc(
            &roles[1],
            &ctx.vars.active_roles.lock().unwrap()[1]
        ));

        // OptPropSessionVars: the reader hands back the session's own vars.
        let got_vars = SessionVarsPropReader
            .get_session_vars(eval_ctx.as_ref())
            .unwrap();
        assert!(same_alloc(&got_vars, &ctx.vars));

        // OptPropSessionContext: the adapter forwards the session's
        // trace/domain values and session variables through expropt's narrow
        // boundary.
        let got_session = SessionContextPropReader
            .get_session_context(eval_ctx.as_ref())
            .unwrap()
            .expect("a live EvalContext always has a session");
        assert!(got_session.get_trace_ctx().is_some());
        assert!(got_session.get_domain().is_none());
        assert!(same_alloc(&got_session.get_session_vars(), &ctx.vars));

        // OptPropAdvisoryLock: the lock context is the session itself.
        let lock_provider = AdvisoryLockPropReader
            .advisory_lock_ctx(eval_ctx.as_ref())
            .unwrap();
        assert!(same_alloc(
            lock_provider.advisory_lock_context(),
            &Arc::clone(&ctx)
        ));

        // OptPropDDLOwnerInfo.
        assert!(!DdlOwnerPropReader.is_ddl_owner(eval_ctx.as_ref()).unwrap());
        ctx.set_is_ddl_owner(true);
        assert!(DdlOwnerPropReader.is_ddl_owner(eval_ctx.as_ref()).unwrap());

        // OptPropPrivilegeChecker: the session's privilege manager answers.
        ctx.bind_privilege_manager(Some(Arc::new(MockPrivManager::default()) as _));
        PrivilegeCheckerPropReader
            .get_privilege_checker(eval_ctx.as_ref())
            .unwrap();

        // The remaining properties this package installs, which Go's test
        // leaves to the constructor's `IsFull` assertion.
        let store = KvStorePropReader.get_kv_store(eval_ctx.as_ref()).unwrap();
        assert!(same_alloc(&store, &ctx.store));
        let executor = SqlExecutorPropReader
            .get_sql_executor(eval_ctx.as_ref())
            .unwrap();
        assert!(same_alloc(&executor, &ctx.executor));
        assert_eq!(
            InfoSchemaPropReader
                .get_session_info_schema(eval_ctx.as_ref())
                .unwrap()
                .schema_meta_version(),
            1
        );
        assert_eq!(
            InfoSchemaPropReader
                .get_latest_info_schema(eval_ctx.as_ref())
                .unwrap()
                .schema_meta_version(),
            2
        );
        let sequence_err = SequenceOperatorPropReader
            .get_sequence_operator(eval_ctx.as_ref(), "db1", "seq1")
            .err()
            .expect("the mock session has no sequences");
        assert_eq!(
            sequence_err.message(),
            "[schema:1146]Table 'db1.seq1' doesn't exist"
        );
    }
}
