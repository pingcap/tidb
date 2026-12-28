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

//! Go `pkg/ddl/util/watcher.go`.

use std::sync::{Arc, PoisonError};
use std::time::Instant;

use tidb_gocontext::Context;
use tidb_goruntime::sync::RwLock;
use tidb_metrics::ddl::{DDL_DEPLOY_SYNCER_DURATION, SYNCER_REWATCH};
use tidb_pd_client::{EtcdClient, WatchChan, WatchOptions};

/// clientv3 `Watcher`, which a test's etcd implements too.
pub trait EtcdWatch: Send + Sync {
    /// Go `Watch(ctx, key, opts...)`.
    fn watch(&self, ctx: &Context, key: &str, options: WatchOptions) -> WatchChan;
}

impl EtcdWatch for EtcdClient {
    fn watch(&self, ctx: &Context, key: &str, options: WatchOptions) -> WatchChan {
        let ctx = ctx.clone();
        EtcdClient::watch(self, move || ctx.err().is_some(), key, options)
    }
}

/// Go `watcher`: the current watch of one etcd path.
#[derive(Clone, Debug, Default)]
pub struct Watcher(Arc<RwLock<Option<WatchChan>>>);

impl Watcher {
    /// Go `WatchChan`. `None` is Go's nil channel, on which nothing arrives.
    pub fn watch_chan(&self) -> Option<WatchChan> {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Go `Watch`: watches the etcd path.
    pub fn watch(&self, ctx: &Context, etcd_cli: &dyn EtcdWatch, path: &str) {
        self.replace(Some(etcd_cli.watch(ctx, path, WatchOptions::default())));
    }

    /// Go `Rewatch`: rewatches the etcd path. There is no channel until the
    /// new watch exists, so nobody reads the end of the old one again.
    pub fn rewatch(&self, ctx: &Context, etcd_cli: Arc<dyn EtcdWatch>, path: &str) {
        let start_time = Instant::now();
        self.replace(None);
        let (watcher, ctx, path) = (self.clone(), ctx.clone(), path.to_owned());
        tidb_goruntime::goroutine::spawn(move || {
            watcher.watch(&ctx, etcd_cli.as_ref(), &path);
            tidb_ddl_logutil::ddl_logger().info("syncer rewatch global info finished", &[]);
            DDL_DEPLOY_SYNCER_DURATION
                .with_label_values(&[SYNCER_REWATCH, "ok"])
                .observe(start_time.elapsed().as_secs_f64());
        });
    }

    fn replace(&self, w_ch: Option<WatchChan>) {
        let old = std::mem::replace(&mut *self.0.write().unwrap_or_else(PoisonError::into_inner), w_ch);
        // The old channel waits for its watch to end: not under the lock.
        drop(old);
    }
}
