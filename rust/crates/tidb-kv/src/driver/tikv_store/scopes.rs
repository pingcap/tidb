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

//! The TiKV client can park while polling a future, so the active request
//! belongs to the running goroutine even within one poll.

use tikv_client::trace::scopes::{self, RequestScopes};

tidb_goruntime::goroutine_local! {
    static SCOPES: RequestScopes = RequestScopes::default();
}

pub(super) fn install() {
    scopes::set_provider(|visit| {
        // Resolve every visit against the scheduler's current stack. A wait
        // inside the visitor may hand this same thread to another stack.
        if tidb_goruntime::proc::is_goroutine() {
            SCOPES.with(visit);
        }
    });
}

#[cfg(test)]
mod tests;
