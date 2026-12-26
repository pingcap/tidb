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

//! Go master `pkg/ttl/ttlworker/job_version_checker.go` (c5c97d97a64): TTL
//! index scan tasks use a range format older workers cannot read, so they
//! are created only while every TiDB server runs the same build.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_domain_serverinfo::serverinfo::{ServerInfo, VersionInfo};
use tidb_domain_serverinfo::serverinfo_syncer::Syncer;
use tidb_gocontext::Context;
use tidb_logutil::bg_logger;


/// Go `serverVersionAllowCacheInterval`.
const SERVER_VERSION_ALLOW_CACHE_INTERVAL: Duration = Duration::from_secs(10);
/// Go `serverVersionMismatchCacheInterval`.
const SERVER_VERSION_MISMATCH_CACHE_INTERVAL: Duration = Duration::from_secs(60);

/// Go `ttlJobVersionCheckResult`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TtlJobVersionCheckResult {
    /// Go `ttlJobVersionFallbackToPK`: the old primary-key scan task format,
    /// selected without a check when index scan is disabled or unavailable,
    /// and by the checker when server versions cannot be read reliably.
    #[default]
    FallbackToPk,
    /// Go `ttlJobVersionAllowIndexScan`.
    AllowIndexScan,
    /// Go `ttlJobVersionBlockJob`: a mixed TiDB build is known to exist; the
    /// submission is blocked so the timer retries after the upgrade converges
    /// rather than silently running a much more expensive PK scan.
    BlockJob,
}

/// Go `getServerInfoForTestContextKey`.
pub struct GetServerInfoForTestContextKey;
/// Go `getAllServerInfoForTestContextKey`.
pub struct GetAllServerInfoForTestContextKey;

/// The test getter of this node's server info.
pub type GetServerInfoForTest = Box<dyn Fn() -> Result<Option<ServerInfo>, String> + Send + Sync>;
/// The test getter of every server's info.
pub type GetAllServerInfoForTest =
    Box<dyn Fn(&Context) -> Result<HashMap<String, Option<ServerInfo>>, String> + Send + Sync>;

fn in_test() -> bool {
    cfg!(test) || tidb_intest::in_test()
}

/// Go `getServerInfoForTTLJob`: through `syncer`, the job manager's
/// keyspace's, else the process's.
fn get_server_info_for_ttl_job(
    ctx: &Context,
    syncer: Option<&Syncer>,
) -> Result<Option<ServerInfo>, String> {
    if in_test() {
        if let Some(getter) = ctx.value::<GetServerInfoForTestContextKey, GetServerInfoForTest>() {
            return getter();
        }
    }
    match syncer {
        Some(syncer) => Ok(Some(syncer.get_local_server_info())),
        None => tidb_domain_serverinfo::serverinfo_syncer::get_server_info_global().map(Some),
    }
}

/// Go `getAllServerInfoForTTLJob`: the members of the job manager's
/// keyspace (`syncer`), else the process's.
fn get_all_server_info_for_ttl_job(
    ctx: &Context,
    syncer: Option<&Syncer>,
) -> Result<HashMap<String, Option<ServerInfo>>, String> {
    if in_test() {
        if let Some(getter) = ctx.value::<GetAllServerInfoForTestContextKey, GetAllServerInfoForTest>() {
            return getter(ctx);
        }
    }
    match syncer {
        Some(syncer) => syncer.get_all_server_info(),
        None => tidb_domain_serverinfo::serverinfo_syncer::get_all_server_info_global(),
    }
    .map(|infos| {
        infos
            .into_iter()
            .map(|(id, info)| (id, Some(info)))
            .collect()
    })
}

/// Go `ttlJobVersionChecker`: enables TTL index scans only while all TiDB
/// servers have the same build. Not safe for concurrent use.
#[derive(Default)]
pub struct TtlJobVersionChecker {
    last_check_time: Option<Instant>,
    last_check_result: TtlJobVersionCheckResult,
    /// The server-info syncer of the job manager's domain (Go's domain
    /// `InfoSyncer`): the TiDB members serving its keyspace (multi-keyspace
    /// design §6.2). `None` reads the process's.
    server_info: Option<Arc<Syncer>>,
}

impl std::fmt::Debug for TtlJobVersionChecker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TtlJobVersionChecker")
            .field("last_check_time", &self.last_check_time)
            .field("last_check_result", &self.last_check_result)
            .finish_non_exhaustive()
    }
}

impl TtlJobVersionChecker {
    /// A checker over the members `server_info` reads (the job manager's
    /// domain's), or the process's with `None`.
    #[must_use]
    pub fn new(server_info: Option<Arc<Syncer>>) -> Self {
        Self {
            server_info,
            ..Self::default()
        }
    }

    /// Go `cachedResult`.
    fn cached_result(&self, now: Instant) -> Option<TtlJobVersionCheckResult> {
        let last = self.last_check_time?;
        let cache_interval = if self.last_check_result == TtlJobVersionCheckResult::BlockJob {
            SERVER_VERSION_MISMATCH_CACHE_INTERVAL
        } else {
            SERVER_VERSION_ALLOW_CACHE_INTERVAL
        };
        (now.saturating_duration_since(last) < cache_interval).then_some(self.last_check_result)
    }

    /// Go `cacheResult`.
    fn cache_result(&mut self, now: Instant, result: TtlJobVersionCheckResult) -> TtlJobVersionCheckResult {
        self.last_check_time = Some(now);
        self.last_check_result = result;
        result
    }

    /// Go `check`: compares every real TiDB server's complete `VersionInfo`
    /// (version string and Git hash) with this server's. A known mismatch
    /// blocks the submission; lookup failures fall back to the PK scan
    /// format because there is no positive evidence of a mixed build.
    pub fn check(&mut self, ctx: &Context) -> TtlJobVersionCheckResult {
        self.check_at(ctx, Instant::now())
    }

    pub(crate) fn check_at(&mut self, ctx: &Context, now: Instant) -> TtlJobVersionCheckResult {
        if let Some(result) = self.cached_result(now) {
            return result;
        }
        let local_info = match get_server_info_for_ttl_job(ctx, self.server_info.as_deref()) {
            Ok(Some(info)) => info,
            Ok(None) => {
                bg_logger().warn("current TiDB server info is nil, create TTL job with PK scan", &[]);
                return self.cache_result(now, TtlJobVersionCheckResult::FallbackToPk);
            }
            Err(err) => {
                bg_logger().warn(
                    "failed to get current TiDB server version, create TTL job with PK scan",
                    &[tidb_log::Field::string("error", err)],
                );
                return self.cache_result(now, TtlJobVersionCheckResult::FallbackToPk);
            }
        };
        let server_infos = match get_all_server_info_for_ttl_job(ctx, self.server_info.as_deref()) {
            Ok(infos) => infos,
            Err(err) => {
                bg_logger().warn("failed to get TiDB server versions, create TTL job with PK scan", &[tidb_log::Field::string("error", err)]);
                return self.cache_result(now, TtlJobVersionCheckResult::FallbackToPk);
            }
        };
        match tidb_server_version_infos_consistent(&local_info.static_info.version_info, &server_infos) {
            Err(err) => {
                bg_logger().warn(
                    "failed to check TiDB server build versions, create TTL job with PK scan",
                    &[tidb_log::Field::string("error", err)],
                );
                self.cache_result(now, TtlJobVersionCheckResult::FallbackToPk)
            }
            Ok(true) => self.cache_result(now, TtlJobVersionCheckResult::AllowIndexScan),
            Ok(false) => {
                bg_logger().warn(
                    "skip creating TTL job because TiDB server build versions are inconsistent",
                    &[
                        tidb_log::Field::string("currentVersion", local_info.static_info.version_info.version.clone()),
                        tidb_log::Field::string("currentGitHash", local_info.static_info.version_info.git_hash.clone()),
                    ],
                );
                self.cache_result(now, TtlJobVersionCheckResult::BlockJob)
            }
        }
    }
}

/// Go `tiDBServerVersionInfosConsistent`.
pub fn tidb_server_version_infos_consistent(
    current_version: &VersionInfo,
    server_infos: &HashMap<String, Option<ServerInfo>>,
) -> Result<bool, String> {
    if server_infos.is_empty() {
        return Err("TiDB server info list is empty".to_owned());
    }
    let mut real_server_count = 0;
    for (id, info) in server_infos {
        let Some(info) = info else {
            return Err(format!("TiDB server info is nil, server ID: {id}"));
        };
        // Assumed cross-keyspace entries and processes that only publish
        // server info, such as standalone BR, are not TiDB workers.
        if info.static_info.is_assumed() || info.static_info.is_disable_rpc() {
            continue;
        }
        real_server_count += 1;
        if *current_version != info.static_info.version_info {
            return Ok(false);
        }
    }
    if real_server_count == 0 {
        return Err("TiDB server info list contains no real servers".to_owned());
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;

    fn version(version: &str, git_hash: &str) -> VersionInfo {
        VersionInfo { version: version.to_owned(), git_hash: git_hash.to_owned() }
    }

    fn server_info(id: &str, version: VersionInfo) -> ServerInfo {
        let mut info = ServerInfo::default();
        info.static_info.id = id.to_owned();
        info.static_info.version_info = version;
        info
    }

    fn server_infos(versions: &[VersionInfo]) -> HashMap<String, Option<ServerInfo>> {
        versions
            .iter()
            .enumerate()
            .map(|(i, version)| (i.to_string(), Some(server_info(&i.to_string(), version.clone()))))
            .collect()
    }

    fn getters_context(local: GetServerInfoForTest, all: GetAllServerInfoForTest) -> Context {
        let ctx = Context::with_value::<GetServerInfoForTestContextKey, GetServerInfoForTest>(&Context::background(), local);
        Context::with_value::<GetAllServerInfoForTestContextKey, GetAllServerInfoForTest>(&ctx, all)
    }

    /// Go `TestTiDBServerVersionInfosConsistent`.
    #[test]
    fn tidb_server_version_infos_consistent_follows_go() {
        let current = version("8.0.11-TiDB-v9.0.0-alpha-123-g1111111", "1111111");
        for (name, current_version, infos, consistent, err) in [
            ("same build", current.clone(), server_infos(&[current.clone(), current.clone()]), true, false),
            (
                "same version with different Git hash",
                current.clone(),
                server_infos(&[version(&current.version, "2222222")]),
                false,
                false,
            ),
            (
                "different prerelease",
                current.clone(),
                server_infos(&[version("8.0.11-TiDB-v9.0.0-alpha-456-g2222222-dirty", &current.git_hash)]),
                false,
                false,
            ),
            (
                "different release",
                current.clone(),
                server_infos(&[version("8.0.11-TiDB-v8.5.0", &current.git_hash)]),
                false,
                false,
            ),
            ("empty server info", current.clone(), HashMap::new(), false, true),
            (
                "opaque version strings match",
                version("custom-build", &current.git_hash),
                server_infos(&[version("custom-build", &current.git_hash)]),
                true,
                false,
            ),
            (
                "opaque version strings differ",
                version("custom-build-1", &current.git_hash),
                server_infos(&[version("custom-build-2", &current.git_hash)]),
                false,
                false,
            ),
            ("nil remote server info", current.clone(), HashMap::from([("nil".to_owned(), None)]), false, true),
        ] {
            let result = tidb_server_version_infos_consistent(&current_version, &infos);
            if err {
                assert!(result.is_err(), "{name}");
            } else {
                assert_eq!(result, Ok(consistent), "{name}");
            }
        }

        // Assumed cross-keyspace entries and RPC-disabled servers are ignored,
        // and are not real servers on their own.
        let mut assumed = server_info("assumed", version("8.0.11-TiDB-v8.5.0", "2222222"));
        assumed.static_info.assumed_keyspace = "system".to_owned();
        let mut br = server_info("br", version("8.0.11-TiDB-v8.5.0", "2222222"));
        br.static_info.disable_rpc = true;
        for ignored in [assumed.clone(), br.clone()] {
            let infos = HashMap::from([
                ("real".to_owned(), Some(server_info("real", current.clone()))),
                ("other".to_owned(), Some(ignored.clone())),
            ]);
            assert_eq!(tidb_server_version_infos_consistent(&current, &infos), Ok(true));
            let mut only = ignored;
            only.static_info.version_info = current.clone();
            let infos = HashMap::from([("only".to_owned(), Some(only))]);
            assert!(tidb_server_version_infos_consistent(&current, &infos).is_err());
        }
    }

    /// Go `TestTiDBServerVersionInfosConsistent/cache version check`.
    #[test]
    fn cache_version_check() {
        let local_version = version("8.0.11-TiDB-v9.0.0", "1111111");
        let calls = Arc::new(AtomicUsize::new(0));
        let remote = Arc::new(Mutex::new(local_version.clone()));
        let ctx = getters_context(
            Box::new({
                let local_version = local_version.clone();
                move || Ok(Some(server_info("local", local_version.clone())))
            }),
            Box::new({
                let calls = Arc::clone(&calls);
                let remote = Arc::clone(&remote);
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(server_infos(&[remote.lock().unwrap().clone()]))
                }
            }),
        );
        let mut checker = TtlJobVersionChecker::default();
        let calls_now = || calls.load(Ordering::SeqCst);
        assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::AllowIndexScan);
        assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::AllowIndexScan);
        assert_eq!(calls_now(), 1);

        checker.last_check_time = Some(Instant::now() - SERVER_VERSION_ALLOW_CACHE_INTERVAL);
        assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::AllowIndexScan);
        assert_eq!(calls_now(), 2);

        *remote.lock().unwrap() = version("8.0.11-TiDB-v10.0.0", "2222222");
        checker.last_check_time = Some(Instant::now() - SERVER_VERSION_ALLOW_CACHE_INTERVAL);
        assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::BlockJob);
        assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::BlockJob);
        assert_eq!(calls_now(), 3);

        // The mismatch stays cached briefly even after the cluster converges.
        *remote.lock().unwrap() = local_version.clone();
        assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::BlockJob);
        assert_eq!(calls_now(), 3);

        checker.last_check_time = Some(Instant::now() - SERVER_VERSION_MISMATCH_CACHE_INTERVAL);
        assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::AllowIndexScan);
        assert_eq!(calls_now(), 4);
    }

    /// Go `TestTiDBServerVersionInfosConsistent/fallback to PK`.
    #[test]
    fn fallback_to_pk() {
        let valid = version("8.0.11-TiDB-v9.0.0", "1111111");
        type Local = Result<Option<ServerInfo>, String>;
        type All = Result<HashMap<String, Option<ServerInfo>>, String>;
        for (name, local, all, expected_all_calls) in [
            (
                "current server lookup fails",
                Err::<Option<ServerInfo>, String>("mock current server info error".to_owned()) as Local,
                Ok(server_infos(&[valid.clone()])) as All,
                0,
            ),
            ("server list lookup fails", Ok(Some(server_info("local", valid.clone()))), Err("mock server info error".to_owned()), 1),
            ("versions cannot be compared", Ok(Some(server_info("local", valid.clone()))), Ok(HashMap::new()), 1),
            ("current server info is nil", Ok(None), Ok(server_infos(&[valid.clone()])), 0),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let ctx = getters_context(
                Box::new(move || local.clone()),
                Box::new({
                    let calls = Arc::clone(&calls);
                    move |_| {
                        calls.fetch_add(1, Ordering::SeqCst);
                        all.clone()
                    }
                }),
            );
            let mut checker = TtlJobVersionChecker::default();
            assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::FallbackToPk, "{name}");
            assert_eq!(checker.check(&ctx), TtlJobVersionCheckResult::FallbackToPk, "{name}");
            assert_eq!(calls.load(Ordering::SeqCst), expected_all_calls, "{name}");
        }
    }

    /// A mixed fleet: this node serves keyspaces A (the process's) and B,
    /// and a TiDB of an older build serves only B. B's job manager compares
    /// B's members, so its TTL jobs wait for B's upgrade; A's do not.
    #[test]
    fn job_version_check_reads_the_job_managers_keyspace() {
        use tidb_domain_serverinfo::serverinfo_syncer::{set_global_syncer, StaticMembers};
        let current = version("8.0.11-TiDB-v9.0.0", "1111111");
        let old = version("8.0.11-TiDB-v8.5.0", "2222222");
        let keyspace = |members: Vec<ServerInfo>| {
            let etcd = Arc::new(StaticMembers::new(members.clone()));
            Arc::new(Syncer::new(members[0].clone(), Some(etcd)))
        };
        let a = keyspace(vec![server_info("node", current.clone())]);
        let b = keyspace(vec![
            server_info("node", current),
            server_info("b-only-old", old),
        ]);
        set_global_syncer(Some(Arc::clone(&a)));
        let in_a = TtlJobVersionChecker::new(Some(a)).check(&Context::background());
        let in_b = TtlJobVersionChecker::new(Some(b)).check(&Context::background());
        set_global_syncer(None);
        assert_eq!(in_a, TtlJobVersionCheckResult::AllowIndexScan);
        assert_eq!(in_b, TtlJobVersionCheckResult::BlockJob);
    }
}
