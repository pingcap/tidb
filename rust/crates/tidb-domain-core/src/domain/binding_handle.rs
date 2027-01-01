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


//! Go `Domain`'s binding handle and the loop that maintains it.

use std::sync::Arc;
use std::time::Duration;

use tidb_bindinfo::binding_handle::{lease, BindingHandle, OWNER_KEY, PROMPT};
use tidb_goruntime::chan::{Receiver, Ticker};
use tidb_logutil::{bg_logger, zap_error};

use super::{BindingHandleSlot, Domain, DomainLoop};

impl Domain {
    /// Go `Domain.InitBindingHandle`: the bindings loaded, then
    /// [`global_bind_handle_worker_loop`] unless `bind-info-lease` is 0. "It
    /// should be called only once in BootstrapSession." `new_owner_manager`
    /// is Go's `do.NewOwnerManager`.
    ///
    /// # Errors
    ///
    /// The bindings could not be read, or the owner campaign did not start.
    pub fn init_binding_handle(
        self: &Arc<Self>,
        new_owner_manager: impl FnOnce(&str, &str) -> Arc<dyn tidb_owner::Manager>,
    ) -> Result<Option<DomainLoop>, String> {
        let handle = self.load_binding_handle()?;
        if lease().is_zero() {
            return Ok(None);
        }
        let owner = new_owner_manager(PROMPT, OWNER_KEY);
        owner.campaign_owner(&[]).map_err(|error| {
            bg_logger().warn("campaign owner failed", &[zap_error(&error)]);
            error.to_string()
        })?;
        Ok(Some(DomainLoop::spawn("bindinfo", "globalBindHandleWorkerLoop", move |exit| {
            global_bind_handle_worker_loop(&handle, &*owner, &exit);
        })))
    }

    /// Go `Domain.LoadBindingLoop`: "loads bindings and periodically refreshes
    /// the cache"; "unlike InitBindingHandle, it does not start binding
    /// ownership, GC, or usage persistence".
    ///
    /// # Errors
    ///
    /// The first load failed.
    pub fn load_binding_loop(self: &Arc<Self>) -> Result<Option<DomainLoop>, String> {
        let handle = self.load_binding_handle()?;
        if lease().is_zero() {
            return Ok(None);
        }
        Ok(Some(DomainLoop::spawn("bindinfo", "loadBindingLoop", move |exit| {
            let ticker = Ticker::new(Some(lease()));
            loop {
                tidb_goruntime::select! {
                    recv(exit) -> _ => break,
                    recv(ticker.c) -> _ => {
                        if let Err(error) = handle.load_from_storage_to_cache(false, false) {
                            bg_logger().warn("update bindinfo failed", &[zap_error(error)]);
                        }
                    },
                }
            }
            handle.close();
        })))
    }

    /// Go `Domain.LoadBindingHandle`: "loads existing bindings without
    /// starting binding maintenance".
    fn load_binding_handle(self: &Arc<Self>) -> Result<Arc<BindingHandle>, String> {
        let handle = Arc::new(BindingHandle::new(Arc::new(tidb_syssession::SessionPoolView::new(
            self.advanced_sys_session_pool(),
            |context, run| run(context.binding_session()),
        ))));
        self.register_statistics(Arc::clone(&handle) as _);
        assert!(self.bindings.set(Arc::clone(&handle)).is_ok(), "the binding handle is stored once");
        handle.load_from_storage_to_cache(true, false).map_err(|error| error.to_string())?;
        Ok(handle)
    }

    /// Go `Domain.BindingHandle`.
    #[must_use]
    pub fn binding_handle(&self) -> Option<&Arc<BindingHandle>> {
        self.bindings.get()
    }

    /// The slot [`Self::init_binding_handle`] fills, for a session opened
    /// before it.
    #[must_use]
    pub fn binding_handle_slot(&self) -> BindingHandleSlot {
        Arc::clone(&self.bindings)
    }
}

/// Go `Domain.globalBindHandleWorkerLoop`: the cache follows the storage, the
/// owner deletes what every node has seen dropped, and the bindings' last-used
/// times are written.
fn global_bind_handle_worker_loop(handle: &BindingHandle, owner: &dyn tidb_owner::Manager, exit: &Receiver<()>) {
    let bind_worker_ticker = Ticker::new(Some(lease()));
    let gc_bind_ticker = Ticker::new(Some(100 * lease()));
    let write_binding_usage_ticker = Ticker::new(Some(100 * lease()));
    loop {
        tidb_goruntime::select! {
            recv(exit) -> _ => break,
            recv(bind_worker_ticker.c) -> _ => {
                if let Err(error) = handle.load_from_storage_to_cache(false, false) {
                    bg_logger().warn("update bindinfo failed", &[zap_error(error)]);
                }
            },
            recv(gc_bind_ticker.c) -> _ => {
                if !owner.is_owner() {
                    continue;
                }
                if let Err(error) = handle.gc_binding() {
                    bg_logger().error("GC bind record failed", &[zap_error(error)]);
                }
            },
            recv(write_binding_usage_ticker.c) -> _ => {
                if let Err(error) = handle.update_binding_usage_info_to_storage() {
                    bg_logger().warn("BindingHandle.UpdateBindingUsageInfoToStorage", &[zap_error(error)]);
                }
                // Go: "randomize the next write interval to avoid thundering
                // herd problem if there are many tidb servers. The next write
                // interval is [3h, 6h]."
                write_binding_usage_ticker.reset(Duration::from_secs(rand::random_range(3 * 60 * 60..=6 * 60 * 60)));
            }
        }
    }
    handle.close();
    owner.close();
    bg_logger().info("globalBindHandleWorkerLoop exited.", &[]);
}
