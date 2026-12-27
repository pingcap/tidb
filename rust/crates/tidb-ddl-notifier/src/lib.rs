// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/ddl/notifier`: durable, ordered schema-change delivery.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod event;
mod store;
mod subscribe;

pub use event::{
    MiniDbInfoForSchemaEvent, MiniPartitionInfoForSchemaEvent, MiniTableInfoForSchemaEvent,
    SchemaChangeEvent,
};
pub use store::TABLE_STORE_INSERT;
pub use subscribe::{
    pub_scheme_change_to_store, DdlNotifier, Handler, HandlerId, ListResult, NotifierError,
    MV_SERVICE_HANDLER_ID, NotifierSession, SchemaChange, SessionPool, Store, PRIORITY_QUEUE_HANDLER_ID,
    PROCESS_EVENTS_BATCH_SIZE, STATS_META_HANDLER_ID, TEST_HANDLER_ID,
};
