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

//! Go `pkg/kv/kv.go`'s interfaces of the coprocessor client and of the memory
//! buffer's readers; its `Storage` and `Transaction` are in
//! [`crate::kv_storage`].

use std::fmt;
use std::sync::atomic::AtomicU32;
use std::sync::Arc;

use crate::{Getter, Key, KvIterator, QueryResponseError, QueryResultSubset, TransportRequest};
use tidb_tiflash::ReplicaRead;
use tidb_trxevents::EventCallback;

/// Per-send client controls.
pub struct ClientSendOption<W> {
    /// Session memory tracker.
    pub session_memory_tracker: Option<Arc<tidb_memory::Tracker>>,
    /// Whether a rate-limit action is active.
    pub rate_limit_action_enabled: bool,
    /// Transaction event callback.
    pub event_callback: Option<EventCallback>,
    /// Whether execution information is collected.
    pub collect_execution_info: bool,
    /// TiFlash replica-read policy.
    pub tiflash_replica_read: ReplicaRead,
    /// Warning publisher.
    pub append_warning: Option<Box<dyn FnMut(W) + Send>>,
    /// Shared lite-worker selection state.
    pub try_coprocessor_lite_worker: Option<Arc<AtomicU32>>,
}

impl<W> Default for ClientSendOption<W> {
    fn default() -> Self {
        Self {
            session_memory_tracker: None,
            rate_limit_action_enabled: false,
            event_callback: None,
            collect_execution_info: false,
            tiflash_replica_read: ReplicaRead::default(),
            append_warning: None,
            try_coprocessor_lite_worker: None,
        }
    }
}

/// Go `kv.Client`: sends a built coprocessor request to the KV layer.
///
/// Object-safe, so a storage hands out its client as `Arc<dyn Client>`, as
/// Go's `kv.Storage.GetClient` does.
pub trait Client: fmt::Debug + Send + Sync {
    /// Go `Client.Send`: sends one already-built request and returns its
    /// response. The request is claimed for this send (its request-local
    /// cancellation is minted here); a failure before any response existed
    /// is a [`CopErrorResponse`], whose `next` answers it.
    fn send(&self, request: &TransportRequest) -> Box<dyn Response + Send>;

    /// Go `Client.IsRequestTypeSupported`.
    fn is_request_type_supported(&self, request_type: i64, sub_type: i64) -> bool;
}

/// Go `copErrorResponse`: the response of a request that failed before any
/// response existed; every `Next` answers the error.
#[derive(Debug)]
pub struct CopErrorResponse(QueryResponseError);

impl CopErrorResponse {
    /// The response of a send that failed with `error`.
    #[must_use]
    pub fn boxed(error: QueryResponseError) -> Box<dyn Response + Send> {
        Box::new(Self(error))
    }
}

impl Response for CopErrorResponse {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        Err(self.0.clone())
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        Ok(())
    }
}

/// Go `kv.StagingHandle`: the reference of one staging buffer.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct StagingHandle(isize);

impl StagingHandle {
    /// Invalid staging handle, matching the Go zero value.
    pub const INVALID: Self = Self(0);
    /// Sentinel that always names the last active stage.
    pub const LAST_ACTIVE: Self = Self(-1);

    /// Wraps one backend-native staging index.
    #[must_use]
    pub const fn new(index: usize) -> Self {
        Self(index as isize)
    }

    /// Returns a positive backend-native staging index.
    #[must_use]
    pub fn index(self) -> Option<usize> {
        (self.0 > 0).then_some(self.0 as usize)
    }

    /// Returns the source signed representation.
    #[must_use]
    pub const fn raw(self) -> isize {
        self.0
    }
}

/// Basic key mutation operations.
pub trait Mutator {
    /// Mutation error.
    type Error;

    /// Sets one non-empty value.
    fn set(&mut self, key: Key, value: Vec<u8>) -> Result<(), Self::Error>;
    /// Deletes one key.
    fn delete(&mut self, key: Key) -> Result<(), Self::Error>;
}

/// Point and directional range retrieval.
pub trait Retriever: Getter {
    /// Iterator type.
    type Iterator: KvIterator<Error = <Self as Getter>::Error>;

    /// Creates a forward iterator over `[key, upper_bound)`.
    fn iter(
        &mut self,
        key: Option<&Key>,
        upper_bound: Option<&Key>,
    ) -> Result<Self::Iterator, <Self as Getter>::Error>;

    /// Creates a reverse iterator over `[lower_bound, key)`.
    fn iter_reverse(
        &mut self,
        key: Option<&Key>,
        lower_bound: Option<&Key>,
    ) -> Result<Self::Iterator, <Self as Getter>::Error>;
}

/// Combined retrieval and mutation contract.
pub trait RetrieverMutator: Retriever + Mutator<Error = <Self as Getter>::Error> {}

impl<T> RetrieverMutator for T where T: Retriever + Mutator<Error = <T as Getter>::Error> {}

/// Go `kv.Response`: the stream of result subsets one send returns.
pub trait Response {
    /// Go `Response.Next`: pulls one result subset, or `None` after natural
    /// exhaustion.
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError>;

    /// Go `Response.Close`: closes the response and releases any unconsumed
    /// subsets.
    ///
    /// # Errors
    /// Go's close error.
    fn close(&mut self) -> Result<(), QueryResponseError>;

    /// Pulls one raw result subset while forwarding the caller's remaining row
    /// budget to response owners that can use it; the default is the plain
    /// unbudgeted pull.
    fn next_with_required_rows(
        &mut self,
        _required_rows: usize,
    ) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        self.next()
    }

    /// Request-limiter wait evidence accumulated by this response (Go's
    /// `selectResult.closeImpl` reads `HasLimiterWaitStats` from it); zero
    /// for owners without a limiter.
    #[must_use]
    fn limiter_wait_stats(&self) -> crate::LimiterWaitStats {
        crate::LimiterWaitStats::default()
    }

    /// Go `copr.CopInfo`, which distsql type-asserts on the response: the
    /// concurrency and task-building time of the iterator behind it, `None`
    /// for owners that are not a coprocessor iterator.
    #[must_use]
    fn cop_info(&self) -> Option<crate::CopInfo> {
        None
    }

    /// Go `copIterator.Next` answers a response beside
    /// `ErrMaxKeysReadExceeded`, whose runtime stats the reader still merges:
    /// those of the last error, where it had any.
    fn take_failed_response_stats(&mut self) -> Option<Box<crate::ResponseRuntimeStats>> {
        None
    }

    /// Go `CollectUnconsumedCopRuntimeStats`, read once the response is
    /// closed: the runtime stats no response carried to the reader.
    fn collect_unconsumed_cop_runtime_stats(&mut self) -> Vec<Box<crate::ResponseRuntimeStats>> {
        Vec::new()
    }

    /// Go `ExecutorWithRetry.ReportsExecutionSummariesDirectly`, the
    /// `mppReportsDirectly` an MPP select result reads: whether the current
    /// coordinator reports TiFlash execution summaries through
    /// `ReportStatus` instead of the streamed responses. `None` for every
    /// response that is not an MPP gather (Go's nil func).
    #[must_use]
    fn reports_execution_summaries_directly(&self) -> Option<bool> {
        None
    }
}

impl<R: Response + ?Sized> Response for Box<R> {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        (**self).next()
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        (**self).close()
    }

    fn next_with_required_rows(
        &mut self,
        required_rows: usize,
    ) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        (**self).next_with_required_rows(required_rows)
    }

    fn limiter_wait_stats(&self) -> crate::LimiterWaitStats {
        (**self).limiter_wait_stats()
    }

    fn cop_info(&self) -> Option<crate::CopInfo> {
        (**self).cop_info()
    }

    fn take_failed_response_stats(&mut self) -> Option<Box<crate::ResponseRuntimeStats>> {
        (**self).take_failed_response_stats()
    }

    fn collect_unconsumed_cop_runtime_stats(&mut self) -> Vec<Box<crate::ResponseRuntimeStats>> {
        (**self).collect_unconsumed_cop_runtime_stats()
    }

    fn reports_execution_summaries_directly(&self) -> Option<bool> {
        (**self).reports_execution_summaries_directly()
    }
}
