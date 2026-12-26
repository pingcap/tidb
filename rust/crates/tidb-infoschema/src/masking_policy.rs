// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go `pkg/infoschema/masking_policy.go` and `masking_policy_loader.go`:
//! snapshot-aware lazy masking policies.

use std::collections::BTreeMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};
use tidb_ast::CiString;
use tidb_gocontext::{Context, CtxError};
use tidb_datatype::Datum;
use tidb_model::MaskingPolicyInfo;
use tidb_terror::MysqlError;

/// Go `factory`'s session resource. Dropping it closes the acquired resource.
pub trait MaskingPolicySession: Send {
    /// Go sets `vars.SnapshotTS` and `vars.SnapshotInfoschema`: the session
    /// reads at `ts` through `schema`, which the domain may not hold yet.
    ///
    /// # Errors
    ///
    /// The session is closed.
    fn bind_snapshot(&self, ts: u64, schema: &crate::SessionExtendedInfoSchema) -> Result<(), MysqlError>;

    /// Go `ExecRestrictedSQL` with `ExecOptionUseCurSession` and snapshot TS.
    fn exec_restricted_sql(
        &self,
        snapshot_ts: u64,
        sql: &str,
        table_ids: &[i64],
    ) -> Result<Vec<Vec<Datum>>, MysqlError>;
}

/// Go `infoSchema.factory` (the domain's system-session pool factory).
pub type MaskingPolicySessionFactory =
    Arc<dyn Fn() -> Result<Box<dyn MaskingPolicySession>, MysqlError> + Send + Sync>;

/// Go `maskingPolicyLoadTimeout`: bounds one policy lookup, including the
/// time spent waiting for a load owned by another caller.
pub const MASKING_POLICY_LOAD_TIMEOUT: Duration = Duration::from_secs(30);

/// Go `ctx.Err()` as the error a lookup returns.
fn ctx_error(err: CtxError) -> MysqlError {
    MysqlError::unknown(err.to_string())
}

/// Go `maskingPolicyLoad`: one load attempt. `err` is set before `done` is
/// closed.
#[derive(Debug)]
struct MaskingPolicyLoad {
    done_tx: Mutex<Option<tidb_goruntime::chan::Sender<()>>>,
    done: tidb_goruntime::chan::Receiver<()>,
    err: Mutex<Option<MysqlError>>,
}

impl MaskingPolicyLoad {
    fn new() -> Self {
        let (done_tx, done) = tidb_goruntime::chan::bounded(0);
        Self {
            done_tx: Mutex::new(Some(done_tx)),
            done,
            err: Mutex::new(None),
        }
    }

    /// Go `load.err = err; close(load.done)`.
    fn finish(&self, err: Option<MysqlError>) {
        *self
            .err
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = err;
        self.done_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }
}

#[derive(Clone, Debug, Default)]
struct State {
    /// Go `maskingPoliciesLoaded`.
    loaded: bool,
    /// Go `maskingPoliciesLoad`: non-nil while a load is in progress.
    load: Option<Arc<MaskingPolicyLoad>>,
    /// Go `maskingPolicyTableColumnMap`.
    policies: BTreeMap<i64, BTreeMap<i64, MaskingPolicyInfo>>,
    /// Go `maskingPolicySnapshotTS`.
    snapshot_ts: u64,
}

/// Go `infoSchema`'s masking-policy mutex, map and load state.
#[derive(Default)]
pub struct MaskingPolicyCache {
    state: Mutex<State>,
    factory: Option<MaskingPolicySessionFactory>,
    /// `state.loaded && state.policies.is_empty()`, republished by every
    /// [`StateGuard`] before it unlocks: the cache sits on the published
    /// schema every session shares, and each cached execution asks this
    /// ([`Self::loaded_without_policies`]) without taking the lock.
    loaded_empty: std::sync::atomic::AtomicBool,
}

/// The state under the lock; on drop it republishes
/// [`MaskingPolicyCache::loaded_empty`] before releasing the lock, so a
/// change is visible to the lock-free read once the change completes.
struct StateGuard<'a> {
    state: tidb_goruntime::sync::MutexGuard<'a, State>,
    loaded_empty: &'a std::sync::atomic::AtomicBool,
}

impl std::ops::Deref for StateGuard<'_> {
    type Target = State;

    fn deref(&self) -> &State {
        &self.state
    }
}

impl std::ops::DerefMut for StateGuard<'_> {
    fn deref_mut(&mut self) -> &mut State {
        &mut self.state
    }
}

impl Drop for StateGuard<'_> {
    fn drop(&mut self) {
        self.loaded_empty.store(
            self.state.loaded && self.state.policies.is_empty(),
            std::sync::atomic::Ordering::Release,
        );
    }
}

impl std::fmt::Debug for MaskingPolicyCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaskingPolicyCache")
            .field("snapshot_ts", &self.lock().snapshot_ts)
            .finish_non_exhaustive()
    }
}

impl MaskingPolicyCache {
    fn lock(&self) -> StateGuard<'_> {
        StateGuard {
            state: self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
            loaded_empty: &self.loaded_empty,
        }
    }

    /// Go `Builder.InitWithOldInfoSchema`: copy maps, loaded state and
    /// snapshot TS, never the in-flight load. Session snapshots share this
    /// cache; only a builder creates an independent copy.
    pub fn clone_for_builder(&self) -> Self {
        let mut state = self.lock().clone();
        if state.load.is_some() {
            state.loaded = false;
        }
        state.load = None;
        Self {
            loaded_empty: std::sync::atomic::AtomicBool::new(state.loaded && state.policies.is_empty()),
            state: Mutex::new(state),
            factory: self.factory.clone(),
        }
    }

    /// Go `Builder.Build(schemaTS)` and `NewBuilder(..., factory, ...)`.
    pub fn with_factory_and_ts(
        mut self,
        factory: Option<MaskingPolicySessionFactory>,
        ts: u64,
    ) -> Self {
        self.factory = factory;
        self.set_snapshot_ts(ts);
        self
    }

    /// Go `Builder.Build`: `maskingPolicySnapshotTS = schemaTS`.
    pub fn set_snapshot_ts(&mut self, ts: u64) {
        self.state
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .snapshot_ts = ts;
    }

    /// Go `UpdateMaskingPolicySnapshotTS`: advance the policy read time after
    /// the caller has verified that this schema version is valid at `ts`.
    pub fn update_masking_policy_snapshot_ts(&self, ts: u64) {
        let mut state = self.lock();
        if ts > state.snapshot_ts {
            state.snapshot_ts = ts;
        }
    }

    /// Go `MaskingPolicySnapshotTS`.
    pub fn masking_policy_snapshot_ts(&self) -> u64 {
        self.lock().snapshot_ts
    }

    /// Go `applyMaskingPolicyChange` / `refreshMaskingPoliciesForTableIDs` on
    /// the builder's new image.
    pub fn reset_masking_policy_cache(&mut self) {
        let state = self
            .state
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.loaded = false;
        state.policies = BTreeMap::new();
        state.load = None;
        *self.loaded_empty.get_mut() = false;
    }

    /// Go `MaskingPoliciesLoaded`: whether lookups can avoid internal SQL.
    pub fn masking_policies_loaded(&self) -> bool {
        self.known_empty() || self.lock().loaded || self.factory.is_none()
    }

    /// The policies are loaded and there are none, read without the lock;
    /// `false` says nothing.
    fn known_empty(&self) -> bool {
        self.loaded_empty.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Go `MaskingPoliciesLoaded` and then `!HasMaskingPolicies`, under one
    /// lock: the policies are loaded and there are none. A cache with no
    /// factory loads by marking itself loaded, as
    /// [`Self::has_masking_policies`] would.
    pub fn loaded_without_policies(&self) -> bool {
        if self.known_empty() {
            return true;
        }
        let mut state = self.lock();
        if self.factory.is_none() {
            state.loaded = true;
        }
        state.loaded && state.policies.is_empty()
    }

    /// Go `PreloadMaskingPolicies`: load through `schema`, the image this
    /// cache belongs to, before it is published.
    ///
    /// # Errors
    ///
    /// The load failed or `ctx` ended.
    pub fn preload_masking_policies(
        &self,
        ctx: &Context,
        schema: &crate::SessionExtendedInfoSchema,
    ) -> Result<(), MysqlError> {
        self.load_masking_policies(ctx, Some(schema))
    }

    /// Go `infoSchema.loadMaskingPoliciesIfNeeded`.
    fn load_masking_policies_if_needed(&self, ctx: &Context) -> Result<(), MysqlError> {
        self.load_masking_policies(ctx, None)
    }

    /// Go `infoSchema.loadMaskingPolicies`: only one caller loads, others
    /// wait for it.
    fn load_masking_policies(
        &self,
        ctx: &Context,
        snapshot_schema: Option<&crate::SessionExtendedInfoSchema>,
    ) -> Result<(), MysqlError> {
        let mut deadline: Option<Instant> = None;
        loop {
            let mut state = self.lock();
            if state.loaded {
                return Ok(());
            }
            if let Some(err) = ctx.err() {
                return Err(ctx_error(err));
            }
            let Some(factory) = &self.factory else {
                state.loaded = true;
                return Ok(());
            };
            let deadline =
                *deadline.get_or_insert_with(|| Instant::now() + MASKING_POLICY_LOAD_TIMEOUT);
            if let Some(load) = state.load.clone() {
                drop(state);
                let timer = tidb_goruntime::chan::at(deadline);
                let ctx_done = ctx.done();
                tidb_goruntime::select! {
                    recv(load.done) -> _ => {}
                    recv(ctx_done) -> _ => {
                        return Err(ctx_error(ctx.err().unwrap_or(CtxError::Canceled)));
                    }
                    recv(timer) -> _ => return Err(ctx_error(CtxError::DeadlineExceeded)),
                }
                // A failed attempt fails everyone who waited for it. Only
                // requests arriving after it has finished start a new one.
                let err = load
                    .err
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                if let Some(err) = err {
                    return Err(err);
                }
                continue;
            }
            let load = Arc::new(MaskingPolicyLoad::new());
            state.load = Some(Arc::clone(&load));
            let snapshot_ts = state.snapshot_ts;
            drop(state);

            let mut result = load_masking_policies_with_table_ids(factory, &[], snapshot_ts, snapshot_schema);
            let caller_err = ctx.err();
            if let Some(err) = caller_err {
                result = Err(ctx_error(err));
            }

            let mut state = self.lock();
            let err = match result {
                Err(err) if is_masking_policy_table_not_ready(&err) => {
                    // The table may not be available during bootstrap or
                    // upgrade. Stop retrying on this image; the next schema
                    // reload re-evaluates.
                    state.loaded = true;
                    None
                }
                // Keep loaded=false so future requests can retry. Do not log
                // arbitrary storage error text (it may contain credentials).
                Err(err) => Some(err),
                Ok(policies) => {
                    if !state.loaded {
                        let mut map = BTreeMap::<_, BTreeMap<_, _>>::new();
                        for policy in policies {
                            map.entry(policy.table_id)
                                .or_default()
                                .insert(policy.column_id, policy);
                        }
                        state.policies = map;
                        state.loaded = true;
                    }
                    None
                }
            };
            // The loader's own cancellation is not a result of the load, so
            // its waiters retry within their remaining budget.
            load.finish(if caller_err.is_none() { err.clone() } else { None });
            state.load = None;
            drop(state);
            return err.map_or(Ok(()), Err);
        }
    }

    /// Go `infoSchema.MaskingPolicyByTableColumn`.
    ///
    /// # Errors
    ///
    /// The policies could not be loaded.
    pub fn masking_policy_by_table_column(
        &self,
        ctx: &Context,
        table_id: i64,
        column_id: i64,
    ) -> Result<Option<MaskingPolicyInfo>, MysqlError> {
        if self.known_empty() {
            return Ok(None);
        }
        self.load_masking_policies_if_needed(ctx)?;
        Ok(self
            .lock()
            .policies
            .get(&table_id)
            .and_then(|columns| columns.get(&column_id))
            .cloned())
    }

    /// Go `infoSchema.MaskingPolicyByID`: a load failure reads as no policy.
    pub fn masking_policy_by_id(&self, id: i64) -> Option<MaskingPolicyInfo> {
        let _ = self.load_masking_policies_if_needed(&Context::background());
        self.lock()
            .policies
            .values()
            .flat_map(|columns| columns.values())
            .find(|policy| policy.id == id)
            .cloned()
    }

    /// Go `infoSchema.MaskingPolicyByName`: policy names are unique only per
    /// table, so ambiguous names return no policy.
    ///
    /// # Errors
    ///
    /// The policies could not be loaded.
    pub fn masking_policy_by_name(
        &self,
        ctx: &Context,
        name: &CiString,
    ) -> Result<Option<MaskingPolicyInfo>, MysqlError> {
        self.load_masking_policies_if_needed(ctx)?;
        let state = self.lock();
        let mut found = state
            .policies
            .values()
            .flat_map(|columns| columns.values())
            .filter(|p| p.name.lowercase() == name.lowercase());
        let Some(policy) = found.next() else {
            return Ok(None);
        };
        Ok(if found.next().is_some() {
            None
        } else {
            Some(policy.clone())
        })
    }

    /// Go `infoSchema.AllMaskingPolicies`: name, then ID order.
    ///
    /// # Errors
    ///
    /// The policies could not be loaded.
    pub fn all_masking_policies(&self, ctx: &Context) -> Result<Vec<MaskingPolicyInfo>, MysqlError> {
        self.load_masking_policies_if_needed(ctx)?;
        let mut policies: Vec<_> = self
            .lock()
            .policies
            .values()
            .flat_map(|columns| columns.values().cloned())
            .collect();
        sort_masking_policies(&mut policies);
        Ok(policies)
    }

    /// Go `infoSchema.HasMaskingPolicies`.
    ///
    /// # Errors
    ///
    /// The policies could not be loaded.
    pub fn has_masking_policies(&self, ctx: &Context) -> Result<bool, MysqlError> {
        if self.known_empty() {
            return Ok(false);
        }
        self.load_masking_policies_if_needed(ctx)?;
        Ok(!self.lock().policies.is_empty())
    }
}

/// Go `sortMaskingPolicies`: by name, then by ID.
pub fn sort_masking_policies(policies: &mut [MaskingPolicyInfo]) {
    policies.sort_by(|a, b| {
        a.name
            .lowercase()
            .cmp(b.name.lowercase())
            .then(a.id.cmp(&b.id))
    });
}

/// Go `isMaskingPolicyTableNotReady`.
fn is_masking_policy_table_not_ready(err: &MysqlError) -> bool {
    err.identity == Some(crate::infoschema_errors::ERR_TABLE_NOT_EXISTS.identity())
}

/// Go `needRefreshMaskingPoliciesForTableDiff`: the diff's action or one
/// of its sub-actions moves or drops a table's policies.
pub fn need_refresh_masking_policies_for_table_diff(diff: &tidb_model::SchemaDiff) -> bool {
    masking_policy_table_action(diff.action_type)
        || diff
            .sub_action_types
            .iter()
            .any(|tp| masking_policy_table_action(*tp))
}

/// Go `maskingPolicyTableAction`.
pub fn masking_policy_table_action(tp: tidb_model::ActionType) -> bool {
    use tidb_model::ActionType as A;
    matches!(
        tp,
        A::ACTION_CREATE_MASKING_POLICY
            | A::ACTION_ALTER_MASKING_POLICY
            | A::ACTION_DROP_MASKING_POLICY
            | A::ACTION_DROP_TABLE
            | A::ACTION_DROP_MATERIALIZED_VIEW
            | A::ACTION_DROP_MATERIALIZED_VIEW_LOG
            | A::ACTION_RECOVER_TABLE
            | A::ACTION_TRUNCATE_TABLE
            | A::ACTION_EXCHANGE_TABLE_PARTITION
            | A::ACTION_DROP_COLUMN
            | A::ACTION_MODIFY_COLUMN
            | A::ACTION_RENAME_TABLE
            | A::ACTION_RENAME_TABLES
            | A::ACTION_ALTER_TABLE_PARTITIONING
            | A::ACTION_REMOVE_PARTITIONING
    )
}

/// Go `LoadMaskingPolicies`: all policies at the current snapshot.
///
/// # Errors
///
/// The resource or the query failed.
pub fn load_masking_policies(
    factory: &MaskingPolicySessionFactory,
    snapshot_ts: u64,
) -> Result<Vec<MaskingPolicyInfo>, MysqlError> {
    load_masking_policies_with_table_ids(factory, &[], snapshot_ts, None)
}

/// Go `normalizeMaskingPolicyTableIDs`.
pub fn normalize_masking_policy_table_ids(table_ids: &[i64]) -> (Vec<i64>, bool) {
    let mut ids: Vec<_> = table_ids.iter().copied().filter(|id| *id > 0).collect();
    ids.sort_unstable();
    ids.dedup();
    (ids, !table_ids.is_empty())
}

/// Go `buildLoadMaskingPoliciesQuery`.
pub fn build_load_masking_policies_query(table_ids: &[i64]) -> String {
    let mut query = tidb_meta_masking::select_sql();
    if !table_ids.is_empty() {
        query.push_str(" WHERE table_id IN (");
        query.push_str(&vec!["%?"; table_ids.len()].join(", "));
        query.push(')');
    }
    query.push_str(" ORDER BY table_id, column_id, policy_id");
    query
}

/// Go `loadMaskingPoliciesWithTableIDs`: acquire and close one resource,
/// query in batches of 1024 at the schema's snapshot, then order by IDs.
///
/// # Errors
///
/// The resource, the query or a row's decoding failed.
pub fn load_masking_policies_with_table_ids(
    factory: &MaskingPolicySessionFactory,
    table_ids: &[i64],
    mut snapshot_ts: u64,
    snapshot_schema: Option<&crate::SessionExtendedInfoSchema>,
) -> Result<Vec<MaskingPolicyInfo>, MysqlError> {
    const MAX_BATCH_SIZE: usize = 1024;
    tidb_failpoint::inject_call(
        "github.com/pingcap/tidb/pkg/infoschema/beforeLoadMaskingPolicies",
        &mut (),
    );
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/infoschema/mockLoadMaskingPoliciesError")
        .is_some()
    {
        return Err(MysqlError::unknown("mock masking policy load error"));
    }
    let session = factory()?;
    // Go: "This schema may not be in Domain's cache yet. Bind it directly to
    // the dedicated internal session instead of recursively resolving its
    // timestamp."
    if let (Some(schema), true) = (snapshot_schema, snapshot_ts > 0) {
        session.bind_snapshot(snapshot_ts, schema)?;
        snapshot_ts = 0;
    }
    let (ids, has_filter) = normalize_masking_policy_table_ids(table_ids);
    if has_filter && ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut policies = Vec::new();
    let mut load_batch = |batch: &[i64]| -> Result<(), MysqlError> {
        for row in session.exec_restricted_sql(
            snapshot_ts,
            &build_load_masking_policies_query(batch),
            batch,
        )? {
            policies.push(masking_policy_info_from_chunk_row(&row).map_err(MysqlError::unknown)?);
        }
        Ok(())
    };
    if has_filter {
        for batch in ids.chunks(MAX_BATCH_SIZE) {
            load_batch(batch)?;
        }
    } else {
        load_batch(&[])?;
    }
    policies.sort_by_key(|p| (p.table_id, p.column_id, p.id));
    Ok(policies)
}

/// Go `maskingPolicyInfoFromChunkRow`.
///
/// # Errors
///
/// The row does not decode (see `tidb_meta_masking`).
pub fn masking_policy_info_from_chunk_row(row: &[Datum]) -> Result<MaskingPolicyInfo, String> {
    tidb_meta_masking::decode_masking_policy_row(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn policy(id: i64, table: i64, col: i64, name: &str) -> MaskingPolicyInfo {
        MaskingPolicyInfo {
            id,
            table_id: table,
            column_id: col,
            name: CiString::new(name),
            ..Default::default()
        }
    }

    fn cache_with(factory: impl Fn() -> Result<Box<dyn MaskingPolicySession>, MysqlError> + Send + Sync + 'static) -> MaskingPolicyCache {
        MaskingPolicyCache::default().with_factory_and_ts(Some(Arc::new(factory)), 0)
    }

    fn bg() -> Context {
        Context::background()
    }

    /// Go `TestLoadMaskingPoliciesRetryOnGenericError`.
    #[test]
    fn test_load_masking_policies_retry_on_generic_error() {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let cache = cache_with(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Err(MysqlError::unknown("temporary load failure"))
        });
        for n in 1..=2 {
            assert!(cache.load_masking_policies_if_needed(&bg()).is_err());
            assert!(!cache.lock().loaded);
            assert_eq!(calls.load(Ordering::SeqCst), n);
        }
    }

    /// Go `TestLoadMaskingPoliciesNoRetryWhenTableNotReady`.
    #[test]
    fn test_load_masking_policies_no_retry_when_table_not_ready() {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let cache = cache_with(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Err(MysqlError::from_terror(
                &crate::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&["mysql".into(), "tidb_masking_policy".into()]),
            ))
        });
        cache.load_masking_policies_if_needed(&bg()).unwrap();
        assert!(cache.lock().loaded);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        cache.load_masking_policies_if_needed(&bg()).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// Go `TestInitWithOldInfoSchemaCopiesMaskingLoadedState`.
    #[test]
    fn test_init_with_old_info_schema_copies_masking_loaded_state() {
        let old = MaskingPolicyCache::default();
        {
            let mut state = old.lock();
            state.loaded = true;
            state
                .policies
                .entry(42)
                .or_default()
                .insert(7, policy(1, 42, 7, "p"));
        }
        let new = old.clone_for_builder();
        assert!(new.lock().loaded);
        assert_eq!(new.lock().policies[&42][&7].id, 1);
    }

    /// Go `TestInitWithOldInfoSchemaDoesNotInheritMaskingLoadChannel`.
    #[test]
    fn test_init_with_old_info_schema_does_not_inherit_masking_load_channel() {
        let old = MaskingPolicyCache::default();
        {
            let mut state = old.lock();
            state.load = Some(Arc::new(MaskingPolicyLoad::new()));
            state
                .policies
                .entry(42)
                .or_default()
                .insert(7, policy(1, 42, 7, "p"));
        }
        let new = old.clone_for_builder();
        let state = new.lock();
        assert!(state.load.is_none());
        assert!(!state.loaded);
        assert_eq!(state.policies[&42][&7].id, 1);
    }

    /// Go `TestMaskingPolicyByNameAmbiguous`.
    #[test]
    fn test_masking_policy_by_name_ambiguous() {
        let cache = MaskingPolicyCache::default();
        {
            let mut state = cache.lock();
            state.loaded = true;
            state
                .policies
                .entry(101)
                .or_default()
                .insert(11, policy(1, 101, 11, "dup"));
            state
                .policies
                .entry(202)
                .or_default()
                .insert(22, policy(2, 202, 22, "dup"));
        }
        assert!(cache
            .masking_policy_by_name(&bg(), &CiString::new("dup"))
            .unwrap()
            .is_none());
    }

    /// Go `TestNormalizeMaskingPolicyTableIDs`.
    #[test]
    fn test_normalize_masking_policy_table_ids() {
        assert_eq!(normalize_masking_policy_table_ids(&[]), (vec![], false));
        assert_eq!(
            normalize_masking_policy_table_ids(&[0, -1, 42, 42, 7]),
            (vec![7, 42], true)
        );
        assert_eq!(normalize_masking_policy_table_ids(&[0, -1]), (vec![], true));
    }

    /// Go `TestMaskingPolicyLoadErrorsAreReturned`.
    #[test]
    fn test_masking_policy_load_errors_are_returned() {
        for load_err in [
            MysqlError::unknown("temporary load failure"),
            MysqlError::unknown("key not exist"),
            MysqlError::from_terror(
                &crate::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&["missing".into()]),
            ),
        ] {
            let err = load_err.clone();
            let cache = cache_with(move || Err(err.clone()));
            assert_eq!(
                cache.masking_policy_by_name(&bg(), &CiString::new("p")).unwrap_err(),
                load_err
            );
            assert_eq!(
                cache.masking_policy_by_table_column(&bg(), 1, 1).unwrap_err(),
                load_err
            );
            assert_eq!(cache.all_masking_policies(&bg()).unwrap_err(), load_err);
            assert_eq!(cache.has_masking_policies(&bg()).unwrap_err(), load_err);
            assert!(!cache.lock().loaded);
        }
    }

    /// Wait until `n` callers wait on the in-flight load: each holds a clone
    /// of it besides the cache's and the loader's (Go's
    /// `maskingPolicyWaitContext`, whose `Done` reports the wait).
    fn wait_for_waiters(cache: &MaskingPolicyCache, holders: usize) {
        while cache
            .lock()
            .load
            .as_ref()
            .is_none_or(|load| Arc::strong_count(load) < holders)
        {
            std::thread::yield_now();
        }
    }

    /// Go `TestMaskingPolicyLoadWaitCancellation`.
    #[test]
    fn test_masking_policy_load_wait_cancellation() {
        let cache = Arc::new(cache_with(|| panic!("waiter must not start another load")));
        cache.lock().load = Some(Arc::new(MaskingPolicyLoad::new()));
        let (ctx, cancel) = Context::with_cancel(&bg());
        let waiter = {
            let cache = Arc::clone(&cache);
            std::thread::spawn(move || cache.has_masking_policies(&ctx))
        };
        // The cache's reference and the waiter's.
        wait_for_waiters(&cache, 2);
        cancel.cancel();
        assert_eq!(
            waiter.join().unwrap().unwrap_err(),
            MysqlError::unknown("context canceled")
        );
        assert!(!cache.lock().loaded);
    }

    /// Go `TestMaskingPolicyLoadCancellation`.
    #[test]
    fn test_masking_policy_load_cancellation() {
        let (ctx, cancel) = Context::with_cancel(&bg());
        let cancel = Mutex::new(Some(cancel));
        let cache = cache_with(move || {
            if let Some(cancel) = cancel.lock().unwrap().take() {
                cancel.cancel();
            }
            Err(MysqlError::unknown("context canceled"))
        });
        assert_eq!(
            cache.has_masking_policies(&ctx).unwrap_err(),
            MysqlError::unknown("context canceled")
        );
        assert!(!cache.lock().loaded);
        assert!(cache.lock().load.is_none());
    }

    /// Go `TestMaskingPolicyLoadFailureSharedWithWaiters`.
    #[test]
    fn test_masking_policy_load_failure_shared_with_waiters() {
        const CALLERS: usize = 8;
        let first_err = MysqlError::unknown("first load failure");
        let second_err = MysqlError::unknown("second load failure");
        let (started_tx, started) = tidb_goruntime::chan::bounded::<()>(1);
        let (release_tx, release) = tidb_goruntime::chan::bounded::<()>(0);
        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new({
            let calls = Arc::clone(&calls);
            let (first_err, second_err) = (first_err.clone(), second_err.clone());
            cache_with(move || {
                if calls.fetch_add(1, Ordering::SeqCst) > 0 {
                    return Err(second_err.clone());
                }
                started_tx.send(()).unwrap();
                let _ = release.recv();
                Err(first_err.clone())
            })
        });
        let spawn = |cache: &Arc<MaskingPolicyCache>| {
            let cache = Arc::clone(cache);
            std::thread::spawn(move || cache.load_masking_policies_if_needed(&Context::background()))
        };
        let mut finished = vec![spawn(&cache)];
        started.recv().unwrap();
        for n in 1..CALLERS {
            finished.push(spawn(&cache));
            // The cache's and the loader's references, and n waiters'.
            wait_for_waiters(&cache, 2 + n);
        }
        drop(release_tx);
        for caller in finished {
            assert_eq!(caller.join().unwrap().unwrap_err(), first_err);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // The failure is not cached: a request arriving afterwards loads again.
        assert_eq!(cache.load_masking_policies_if_needed(&bg()).unwrap_err(), second_err);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    /// Go `TestMaskingPolicyLoaderCancellationNotSharedWithWaiters`.
    #[test]
    fn test_masking_policy_loader_cancellation_not_shared_with_waiters() {
        let retry_err = MysqlError::unknown("retry load failure");
        let (started_tx, started) = tidb_goruntime::chan::bounded::<()>(1);
        let (release_tx, release) = tidb_goruntime::chan::bounded::<()>(0);
        let calls = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new({
            let calls = Arc::clone(&calls);
            let retry_err = retry_err.clone();
            cache_with(move || {
                if calls.fetch_add(1, Ordering::SeqCst) > 0 {
                    return Err(retry_err.clone());
                }
                started_tx.send(()).unwrap();
                let _ = release.recv();
                Err(MysqlError::unknown("context canceled"))
            })
        });
        let (loader_ctx, cancel) = Context::with_cancel(&bg());
        let loader = {
            let cache = Arc::clone(&cache);
            std::thread::spawn(move || cache.load_masking_policies_if_needed(&loader_ctx))
        };
        started.recv().unwrap();
        let waiter = {
            let cache = Arc::clone(&cache);
            std::thread::spawn(move || cache.load_masking_policies_if_needed(&Context::background()))
        };
        wait_for_waiters(&cache, 3);
        cancel.cancel();
        drop(release_tx);
        assert_eq!(
            loader.join().unwrap().unwrap_err(),
            MysqlError::unknown("context canceled")
        );
        assert_eq!(waiter.join().unwrap().unwrap_err(), retry_err);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    /// Go `TestMaskingPolicyCachedReadWithCanceledContext`.
    #[test]
    fn test_masking_policy_cached_read_with_canceled_context() {
        let (ctx, cancel) = Context::with_cancel(&bg());
        cancel.cancel();
        let cache = cache_with(|| panic!("cached read must not load policies"));
        cache.lock().loaded = true;
        assert!(!cache.has_masking_policies(&ctx).unwrap());
    }

    /// Go `TestMaskingPolicyCacheInvalidatedByMaterializedViewDrop`'s rule
    /// (`needRefreshMaskingPoliciesForTableDiff`): MV drops and sub-actions
    /// refresh, as V1 and V2 both apply it.
    #[test]
    fn test_need_refresh_masking_policies_for_table_diff() {
        use tidb_model::{ActionType as A, SchemaDiff};
        let diff = |tp, subs: Vec<A>| SchemaDiff {
            action_type: tp,
            sub_action_types: tidb_model::serde_helpers::GoValueSlice::allocated(subs),
            ..SchemaDiff::default()
        };
        for tp in [A::ACTION_DROP_MATERIALIZED_VIEW, A::ACTION_DROP_MATERIALIZED_VIEW_LOG, A::ACTION_EXCHANGE_TABLE_PARTITION, A::ACTION_RECOVER_TABLE] {
            assert!(need_refresh_masking_policies_for_table_diff(&diff(tp, vec![])));
        }
        assert!(!need_refresh_masking_policies_for_table_diff(&diff(A::ACTION_DROP_SCHEMA, vec![])));
        assert!(!need_refresh_masking_policies_for_table_diff(&diff(A::ACTION_ADD_COLUMN, vec![])));
        assert!(need_refresh_masking_policies_for_table_diff(&diff(
            A::ACTION_MULTI_SCHEMA_CHANGE,
            vec![A::ACTION_ADD_COLUMN, A::ACTION_DROP_COLUMN]
        )));
    }

    /// Go `UpdateMaskingPolicySnapshotTS` only advances; `MaskingPoliciesLoaded`
    /// is true without a factory.
    #[test]
    fn test_masking_policy_snapshot_ts_and_loaded() {
        let cache = MaskingPolicyCache::default();
        assert!(cache.masking_policies_loaded());
        cache.update_masking_policy_snapshot_ts(10);
        cache.update_masking_policy_snapshot_ts(5);
        assert_eq!(cache.masking_policy_snapshot_ts(), 10);
        let cache = cache_with(|| Err(MysqlError::unknown("x")));
        assert!(!cache.masking_policies_loaded());
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn row(id: i64, name: &str, status: &str) -> Vec<Datum> {
        let text = |s: &str| Datum::Bytes(s.as_bytes().to_vec());
        vec![
            Datum::Int(id),
            text(name),
            text("test"),
            text("t"),
            Datum::Int(id),
            text("c"),
            Datum::Int(1),
            text("`c`"),
            text(status),
            text("CUSTOM"),
            text("NONE"),
            Datum::Null,
            Datum::Null,
            Datum::Null,
        ]
    }

    struct SnapshotSession {
        closed: Arc<AtomicUsize>,
    }
    impl Drop for SnapshotSession {
        fn drop(&mut self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl MaskingPolicySession for SnapshotSession {
        fn bind_snapshot(&self, _: u64, _: &crate::SessionExtendedInfoSchema) -> Result<(), MysqlError> {
            Ok(())
        }
        fn exec_restricted_sql(
            &self,
            ts: u64,
            sql: &str,
            ids: &[i64],
        ) -> Result<Vec<Vec<Datum>>, MysqlError> {
            assert_eq!(sql, build_load_masking_policies_query(ids));
            Ok(vec![
                row(1, "Z", if ts == 10 { "ENABLED" } else { "DISABLED" }),
                row(2, "a", "ENABLED"),
            ])
        }
    }

    /// Go `TestMaskingPolicySnapshotAndLookup` (zzprobe/d01): LoadMaskingPolicies
    /// reads ENABLED at the prior snapshot, DISABLED at current; All sorts a
    /// before Z, both lookup forms identify Z case-insensitively.
    /// Go `TestLoadMaskingPoliciesWithTableIDs` (zzprobe/d01).
    /// Go `loadMaskingPoliciesWithTableIDs(.., snapshotSchema)`: a candidate
    /// schema, not in the domain's cache yet, is bound to the session with its
    /// timestamp, and the query does not resolve that timestamp again. A later
    /// load has no candidate and reads at the timestamp.
    #[test]
    fn a_preload_reads_through_the_schema_it_warms() {
        #[derive(Clone, Default)]
        struct Calls(Arc<std::sync::Mutex<Vec<String>>>);
        impl MaskingPolicySession for Calls {
            fn bind_snapshot(&self, ts: u64, schema: &crate::SessionExtendedInfoSchema) -> Result<(), MysqlError> {
                self.0.lock().unwrap().push(format!("bind {ts} v{}", schema.schema_meta_version()));
                Ok(())
            }
            fn exec_restricted_sql(&self, ts: u64, _: &str, _: &[i64]) -> Result<Vec<Vec<Datum>>, MysqlError> {
                self.0.lock().unwrap().push(format!("read {ts}"));
                Ok(Vec::new())
            }
        }
        let calls = Calls::default();
        let opened = calls.clone();
        let factory: MaskingPolicySessionFactory = Arc::new(move || Ok(Box::new(opened.clone())));
        let schema = crate::SessionExtendedInfoSchema::init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 9);
        for (ts, candidate) in [(42, Some(&schema)), (42, None), (0, Some(&schema))] {
            load_masking_policies_with_table_ids(&factory, &[], ts, candidate).unwrap();
        }
        assert_eq!(*calls.0.lock().unwrap(), ["bind 42 v9", "read 0", "read 42", "read 0"]);
    }

    #[test]
    fn test_load_masking_policies_with_table_ids() {
        struct RecordingSession {
            batches: Arc<Mutex<Vec<Vec<i64>>>>,
            closed: Arc<AtomicUsize>,
        }
        impl Drop for RecordingSession {
            fn drop(&mut self) {
                self.closed.fetch_add(1, Ordering::SeqCst);
            }
        }
        impl MaskingPolicySession for RecordingSession {
            fn bind_snapshot(&self, _: u64, _: &crate::SessionExtendedInfoSchema) -> Result<(), MysqlError> {
                Ok(())
            }
            fn exec_restricted_sql(
                &self,
                ts: u64,
                sql: &str,
                ids: &[i64],
            ) -> Result<Vec<Vec<Datum>>, MysqlError> {
                assert_eq!(ts, 0);
                assert_eq!(sql, build_load_masking_policies_query(ids));
                self.batches.lock().unwrap().push(ids.to_vec());
                Ok(if ids.contains(&1) {
                    vec![row(1, "p", "ENABLED")]
                } else {
                    Vec::new()
                })
            }
        }
        let batches = Arc::new(Mutex::new(Vec::new()));
        let closed = Arc::new(AtomicUsize::new(0));
        let factory: MaskingPolicySessionFactory = Arc::new({
            let batches = Arc::clone(&batches);
            let closed = Arc::clone(&closed);
            move || {
                Ok(Box::new(RecordingSession {
                    batches: Arc::clone(&batches),
                    closed: Arc::clone(&closed),
                }))
            }
        });
        let ids: Vec<_> = [0, -1, 1, 1].into_iter().chain(1..=1025).collect();
        let policies = load_masking_policies_with_table_ids(&factory, &ids, 0, None).unwrap();
        assert_eq!(policies.len(), 1);
        assert_eq!(policies[0].name.original(), "p");
        assert_eq!(
            *batches.lock().unwrap(),
            [(1..=1024).collect::<Vec<_>>(), vec![1025]]
        );
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        batches.lock().unwrap().clear();
        assert!(load_masking_policies_with_table_ids(&factory, &[0, -1], 0, None)
            .unwrap()
            .is_empty());
        assert!(batches.lock().unwrap().is_empty());
        assert_eq!(closed.load(Ordering::SeqCst), 2);
    }

    /// The plan cache's one-lock check equals Go's `MaskingPoliciesLoaded`
    /// followed by `!HasMaskingPolicies`, for a cold cache, a loaded one with
    /// and without policies, and one with no factory.
    /// The lock-free answer follows every change: a load with no rows, a
    /// reset of the builder's image and a load that finds policies.
    #[test]
    fn loaded_without_policies_follows_loads_and_resets() {
        let with_rows = |rows: bool| {
            MaskingPolicyCache::default().with_factory_and_ts(
                Some(Arc::new(move || {
                    struct Session(bool);
                    impl MaskingPolicySession for Session {
                        fn bind_snapshot(&self, _: u64, _: &crate::SessionExtendedInfoSchema) -> Result<(), MysqlError> {
                            Ok(())
                        }
                        fn exec_restricted_sql(&self, _: u64, _: &str, _: &[i64]) -> Result<Vec<Vec<Datum>>, MysqlError> {
                            Ok(if self.0 { vec![row(1, "p", "ENABLED")] } else { Vec::new() })
                        }
                    }
                    Ok(Box::new(Session(rows)) as Box<dyn MaskingPolicySession>)
                })),
                1,
            )
        };
        let mut empty = with_rows(false);
        assert!(!empty.loaded_without_policies(), "cold");
        empty.preload_masking_policies(&Context::background(), &crate::SessionExtendedInfoSchema::init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)).unwrap();
        assert!(empty.loaded_without_policies());
        empty.reset_masking_policy_cache();
        assert!(!empty.loaded_without_policies(), "a reset image is cold again");
        let full = with_rows(true);
        full.preload_masking_policies(&Context::background(), &crate::SessionExtendedInfoSchema::init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)).unwrap();
        assert!(!full.loaded_without_policies());
        assert!(!full.clone_for_builder().loaded_without_policies());
        assert!(empty.clone_for_builder().loaded_without_policies() == empty.loaded_without_policies());
    }

    #[test]
    fn loaded_without_policies_matches_the_two_calls() {
        let two_calls = |cache: &MaskingPolicyCache| {
            cache.masking_policies_loaded()
                && matches!(cache.has_masking_policies(&Context::background()), Ok(false))
        };
        let with_rows = |rows: bool| {
            MaskingPolicyCache::default().with_factory_and_ts(
                Some(Arc::new(move || {
                    struct Session(bool);
                    impl MaskingPolicySession for Session {
                        fn bind_snapshot(&self, _: u64, _: &crate::SessionExtendedInfoSchema) -> Result<(), MysqlError> {
                            Ok(())
                        }
                        fn exec_restricted_sql(&self, _: u64, _: &str, _: &[i64]) -> Result<Vec<Vec<Datum>>, MysqlError> {
                            Ok(if self.0 { vec![row(1, "p", "ENABLED")] } else { Vec::new() })
                        }
                    }
                    Ok(Box::new(Session(rows)) as Box<dyn MaskingPolicySession>)
                })),
                0,
            )
        };
        for rows in [false, true] {
            let cold = with_rows(rows);
            assert!(!cold.loaded_without_policies(), "a cold cache is not known to be empty");
            assert_eq!(cold.loaded_without_policies(), two_calls(&with_rows(rows)));
            cold.preload_masking_policies(&Context::background(), &crate::SessionExtendedInfoSchema::init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)).unwrap();
            assert_eq!(cold.loaded_without_policies(), !rows);
            assert_eq!(cold.loaded_without_policies(), two_calls(&cold));
        }
        let no_factory = MaskingPolicyCache::default();
        assert!(no_factory.loaded_without_policies());
        assert_eq!(no_factory.loaded_without_policies(), two_calls(&MaskingPolicyCache::default()));
    }

    /// Go `TestMaskingPolicyConcurrentReaders` (zzprobe/d01).
    #[test]
    fn test_masking_policy_concurrent_readers() {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let (entered_tx, entered_rx) = tidb_goruntime::chan::unbounded();
        let (release_tx, release_rx) = tidb_goruntime::chan::unbounded();
        let release_rx = Mutex::new(release_rx);
        let factory: MaskingPolicySessionFactory = Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            entered_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
            Ok(Box::new(SnapshotSession {
                closed: Arc::new(AtomicUsize::new(0)),
            }))
        });
        let cache = Arc::new(MaskingPolicyCache::default().with_factory_and_ts(Some(factory), 10));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let cache = Arc::clone(&cache);
                std::thread::spawn(move || assert_eq!(cache.all_masking_policies(&Context::background()).unwrap().len(), 2))
            })
            .collect();
        entered_rx.recv().unwrap();
        release_tx.send(()).unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_masking_policy_snapshot_and_lookup() {
        let closed = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&closed);
        let factory: MaskingPolicySessionFactory = Arc::new(move || {
            Ok(Box::new(SnapshotSession {
                closed: Arc::clone(&count),
            }))
        });
        assert_eq!(
            load_masking_policies(&factory, 10).unwrap()[0].status,
            tidb_model::MaskingPolicyStatus::ENABLE
        );
        assert_eq!(
            load_masking_policies(&factory, 0).unwrap()[0].status,
            tidb_model::MaskingPolicyStatus::DISABLE
        );
        assert_eq!(closed.load(Ordering::SeqCst), 2);
        let cache = MaskingPolicyCache::default().with_factory_and_ts(Some(factory), 10);
        assert_eq!(
            cache
                .all_masking_policies(&Context::background())
                .unwrap()
                .iter()
                .map(|p| p.name.original())
                .collect::<Vec<_>>(),
            ["a", "Z"]
        );
        assert_eq!(
            cache
                .masking_policy_by_table_column(&Context::background(), 1, 1)
                .unwrap()
                .unwrap()
                .name
                .original(),
            "Z"
        );
        assert_eq!(
            cache
                .masking_policy_by_name(&Context::background(), &CiString::new("z"))
                .unwrap()
                .unwrap()
                .name
                .original(),
            "Z"
        );
        assert_eq!(cache.masking_policy_by_id(1).unwrap().name.original(), "Z");
        assert!(cache.masking_policy_by_id(-1).is_none());
        assert_eq!(
            closed.load(Ordering::SeqCst),
            3,
            "all lookups share one load and close its resource"
        );
        // Go master `parseMaskingPolicyType`: unknown types read as custom.
        let mut unknown = row(1, "Z", "DISABLED");
        unknown[9] = Datum::Bytes(b"bad".to_vec());
        assert_eq!(
            masking_policy_info_from_chunk_row(&unknown).unwrap().masking_type,
            tidb_model::MaskingPolicyType::CUSTOM
        );
    }
}
