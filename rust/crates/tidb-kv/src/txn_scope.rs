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

//! The scope names of Go `pkg/kv/txn_scope_var.go`. Its `TxnScopeVar` holds a
//! scope and the SQL name it was set by; local transactions
//! (`NewLocalTxnScopeVar`) are not supported, so a session keeps the name only.

/// Scope used by PD for globally synchronized timestamps.
pub const GLOBAL_TXN_SCOPE: &str = tikv_client::oracle::GLOBAL_TXN_SCOPE;

/// SQL-visible scope for a transaction that uses a local timestamp oracle.
pub const LOCAL_TXN_SCOPE: &str = "local";
