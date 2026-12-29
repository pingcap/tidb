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

//! Go `pkg/server/handler/tikvhandler/region_cache_handler.go`: `GET
//! /regions/cache/status` and `POST /regions/cache/refresh`, which tell and
//! change how many cached regions still work on one TiKV store.

use serde::Serialize;
use tidb_kv::driver::tikv_store::{list_cached_stores, RegionCacheStore};

use crate::http_status::{query_value, respond, Request};

/// Go `regionCacheStoreDetail`.
#[derive(Debug, Default, Serialize)]
struct RegionCacheStoreDetail {
    #[serde(skip_serializing_if = "String::is_empty")]
    keyspace: String,
    #[serde(skip_serializing_if = "is_zero")]
    cluster_id: u64,
    ready: bool,
    remaining: usize,
    failed: usize,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    in_progress: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    errors: Vec<String>,
    #[serde(skip_serializing_if = "is_zero")]
    observed_at: i64,
}

/// Go `regionCacheHTTPResult`.
#[derive(Debug, Default, Serialize)]
struct RegionCacheHttpResult {
    ready: bool,
    remaining: usize,
    failed: usize,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    in_progress: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    errors: Vec<String>,
    #[serde(skip_serializing_if = "is_zero")]
    observed_at: i64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    stores: Vec<RegionCacheStoreDetail>,
    #[serde(skip)]
    veto: bool,
}

fn is_zero<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

/// Go `parseStoreID`.
fn parse_store_id(query: &str) -> Result<u64, &'static str> {
    let raw = query_value(query, "store_id");
    if raw.is_empty() {
        return Err("store_id is required");
    }
    match tidb_go_strconv::parse_uint(&raw, 10, 64) {
        Ok(id) if id != 0 => Ok(id),
        _ => Err("store_id is invalid"),
    }
}

/// Go `parseReset` and `parseDetail`.
fn parse_flag(query: &str, name: &str) -> bool {
    matches!(query_value(query, name).as_str(), "1" | "true")
}

impl RegionCacheHttpResult {
    /// Counts one store's answer in, with Go `noteObserved`: the oldest
    /// observation is the answer's.
    fn add(&mut self, item: RegionCacheStoreDetail, detail: bool) {
        self.veto |= !item.ready;
        self.remaining += item.remaining;
        self.failed += item.failed;
        self.in_progress |= item.in_progress;
        self.errors.extend_from_slice(&item.errors);
        if item.observed_at > 0 && (self.observed_at == 0 || item.observed_at < self.observed_at) {
            self.observed_at = item.observed_at;
        }
        if detail {
            self.stores.push(item);
        }
    }

    /// Go `finish`. Errors are diagnostic: they do not make it unready.
    fn finish(&mut self) {
        self.errors.truncate(8);
        self.ready = self.remaining == 0 && self.failed == 0 && !self.in_progress && !self.veto;
    }
}

/// Go `RegionCacheHandler.ServeHTTP`, over Go `collectRegionCacheStores`: the
/// node's store and every other the process has open, once each.
pub(crate) fn serve_http(r: &Request<'_>) -> axum::response::Response {
    let cached = list_cached_stores();
    let primary = r.server.mvcc.as_deref().and_then(|store| store.region_cache_store());
    let mut stores: Vec<&dyn RegionCacheStore> = Vec::new();
    for store in primary.into_iter().chain(cached.iter().map(|store| store as &dyn RegionCacheStore)) {
        let known = |seen: &&dyn RegionCacheStore| {
            seen.get_keyspace() == store.get_keyspace() && seen.get_cluster_id() == store.get_cluster_id()
        };
        if !stores.iter().any(known) {
            stores.push(store);
        }
    }
    respond(answer(r.method, r.query, &stores))
}

/// The status, content type and body of the answer about `stores`.
fn answer(method: &str, query: &str, stores: &[&dyn RegionCacheStore]) -> (u16, &'static str, String) {
    // Go `http.Error`.
    let refuse = |code, message: &str| (code, "text/plain; charset=utf-8", format!("{message}\n"));
    let store_id = match parse_store_id(query) {
        Ok(store_id) => store_id,
        Err(message) => return refuse(400, message),
    };
    if stores.is_empty() {
        return refuse(501, "store does not support region cache refresh");
    }
    let (detail, reset) = (parse_flag(query, "detail"), parse_flag(query, "reset"));
    let mut out = RegionCacheHttpResult::default();
    for store in stores {
        let item = RegionCacheStoreDetail {
            keyspace: store.get_keyspace().to_owned(),
            cluster_id: store.get_cluster_id(),
            ..RegionCacheStoreDetail::default()
        };
        let status = match method {
            "GET" => {
                let mut status = store.get_store_cache_status(store_id);
                status.ready = status.matched == 0 && status.failed == 0 && !status.in_progress;
                status
            }
            "POST" => {
                if let Some(error) = reset.then(|| store.reset_store_cache_refresh(store_id).err()).flatten() {
                    out.add(RegionCacheStoreDetail { errors: vec![error.to_string()], ..item }, detail);
                    continue;
                }
                store.start_refresh_store_cache(store_id)
            }
            _ => return refuse(405, "method not allowed"),
        };
        let item = RegionCacheStoreDetail {
            ready: status.ready,
            remaining: status.matched,
            failed: status.failed,
            in_progress: status.in_progress,
            observed_at: status.observed_at,
            ..item
        };
        out.add(item, detail);
    }
    out.finish();
    (200, "application/json", serde_json::to_string(&out).expect("plain fields") + "\n")
}

#[cfg(test)]
mod tests {
    //! Go `region_cache_handler_test.go`. Its two tests of a cancelled
    //! request have no counterpart: the handler reads no context.

    use std::sync::atomic::{AtomicBool, Ordering};

    use tidb_kv::driver::tikv_store::{StoreCacheRefreshBusy, StoreCacheStatus};

    use super::*;

    /// Go `fakeCacheStore`.
    #[derive(Default)]
    struct FakeCacheStore {
        status: StoreCacheStatus,
        refresh: StoreCacheStatus,
        busy: bool,
        keyspace: &'static str,
        reset_called: AtomicBool,
        refresh_called: AtomicBool,
    }

    impl RegionCacheStore for FakeCacheStore {
        fn get_store_cache_status(&self, store_id: u64) -> StoreCacheStatus {
            assert_eq!(store_id, 7);
            self.status.clone()
        }
        fn start_refresh_store_cache(&self, store_id: u64) -> StoreCacheStatus {
            assert_eq!(store_id, 7);
            self.refresh_called.store(true, Ordering::Relaxed);
            self.refresh.clone()
        }
        fn reset_store_cache_refresh(&self, _: u64) -> Result<(), StoreCacheRefreshBusy> {
            self.reset_called.store(true, Ordering::Relaxed);
            if self.busy { Err(StoreCacheRefreshBusy) } else { Ok(()) }
        }
        fn get_cluster_id(&self) -> u64 {
            11
        }
        fn get_keyspace(&self) -> &str {
            self.keyspace
        }
    }

    fn status(matched: usize, failed: usize, ready: bool, in_progress: bool, observed_at: i64) -> StoreCacheStatus {
        StoreCacheStatus { matched, failed, ready, in_progress, observed_at, ..StoreCacheStatus::default() }
    }

    /// The body of a 200 answer of `/regions/cache/*?store_id=7`.
    #[track_caller]
    fn ok(method: &str, flags: &str, stores: &[&dyn RegionCacheStore]) -> String {
        let (code, content_type, body) = answer(method, &format!("store_id=7{flags}"), stores);
        assert_eq!((code, content_type), (200, "application/json"), "{body}");
        body
    }

    /// Go `TestRegionCacheHandlerGetPost`.
    #[test]
    fn a_get_reads_and_a_post_refreshes() {
        let fake = FakeCacheStore {
            status: status(3, 0, false, false, 1),
            refresh: status(1, 0, false, false, 2),
            keyspace: "ks1",
            ..FakeCacheStore::default()
        };
        assert_eq!(ok("GET", "", &[&fake]), "{\"ready\":false,\"remaining\":3,\"failed\":0,\"observed_at\":1}\n");
        assert_eq!(
            ok("GET", "&detail=1", &[&fake]),
            "{\"ready\":false,\"remaining\":3,\"failed\":0,\"observed_at\":1,\"stores\":[{\"keyspace\":\"ks1\",\"cluster_id\":11,\"ready\":false,\"remaining\":3,\"failed\":0,\"observed_at\":1}]}\n"
        );
        assert!(!fake.refresh_called.load(Ordering::Relaxed));
        assert_eq!(ok("POST", "", &[&fake]), "{\"ready\":false,\"remaining\":1,\"failed\":0,\"observed_at\":2}\n");
        let text = "text/plain; charset=utf-8";
        for (method, query, stores, code, message) in [
            ("GET", "", &[&fake as &dyn RegionCacheStore][..], 400, "store_id is required\n"),
            ("GET", "store_id=0", &[&fake], 400, "store_id is invalid\n"),
            ("GET", "store_id=%2B7", &[&fake], 400, "store_id is invalid\n"),
            ("PUT", "store_id=7", &[&fake], 405, "method not allowed\n"),
            ("GET", "store_id=7", &[], 501, "store does not support region cache refresh\n"),
        ] {
            assert_eq!(answer(method, query, stores), (code, text, message.to_owned()), "{method} {query}");
        }
    }

    /// Go `TestRegionCacheHandlerResetThenRefresh` and
    /// `TestRegionCacheHandlerResetBusySkipsRefresh`.
    #[test]
    fn a_reset_comes_before_the_refresh() {
        for (busy, want) in [
            (false, "{\"ready\":true,\"remaining\":0,\"failed\":0}\n"),
            (true, "{\"ready\":false,\"remaining\":0,\"failed\":0,\"errors\":[\"store cache refresh is in progress\"]}\n"),
        ] {
            let fake = FakeCacheStore { refresh: status(0, 0, true, false, 0), busy, ..FakeCacheStore::default() };
            assert_eq!(ok("POST", "&reset=1", &[&fake]), want);
            assert!(fake.reset_called.load(Ordering::Relaxed));
            assert_eq!(fake.refresh_called.load(Ordering::Relaxed), !busy);
        }
    }

    /// Go `TestRegionCacheHandlerSumsSystemAndBusinessStores`,
    /// `…PostContinuesAfterOneStoreFails`, `…PostReportsInProgressAcrossStores`
    /// and `…ZeroCountsKeepNotReady`.
    #[test]
    fn the_stores_are_summed() {
        type Answer = (bool, usize, usize, bool, i64);
        let ready = || status(0, 0, true, false, 0);
        let cases: [(StoreCacheStatus, StoreCacheStatus, Answer); 5] = [
            (status(2, 0, false, false, 1), status(3, 1, false, false, 2), (false, 5, 1, false, 1)),
            (status(2, 2, false, false, 0), ready(), (false, 2, 2, false, 0)),
            (status(0, 0, false, true, 0), ready(), (false, 0, 0, true, 0)),
            (ready(), status(0, 0, false, true, 0), (false, 0, 0, true, 0)),
            (status(0, 0, false, false, 9), ready(), (false, 0, 0, false, 9)),
        ];
        for (first, second, want) in cases {
            let store = |refresh, keyspace| FakeCacheStore { refresh, keyspace, ..FakeCacheStore::default() };
            let (system, business) = (store(first, "SYSTEM"), store(second, "keyspace1"));
            let body = ok("POST", "&detail=true", &[&system, &business]);
            let got: serde_json::Value = serde_json::from_str(&body).unwrap();
            let sum = (
                got["ready"].as_bool().unwrap(),
                got["remaining"].as_u64().unwrap() as usize,
                got["failed"].as_u64().unwrap() as usize,
                got["in_progress"].as_bool().unwrap_or_default(),
                got["observed_at"].as_i64().unwrap_or_default(),
            );
            assert_eq!(sum, want, "{body}");
            let stores = got["stores"].as_array().unwrap();
            let details: Vec<_> = stores.iter().map(|item| (item["keyspace"].as_str().unwrap(), item["ready"].as_bool().unwrap())).collect();
            assert_eq!(details, [("SYSTEM", system.refresh.ready), ("keyspace1", business.refresh.ready)]);
            assert!(system.refresh_called.load(Ordering::Relaxed) && business.refresh_called.load(Ordering::Relaxed));
        }
    }
}
