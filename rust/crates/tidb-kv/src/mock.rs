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

//! Go `pkg/util/mock/client.go`: a coprocessor client for tests.

use std::collections::VecDeque;
use std::fmt;

use crate::{QueryResponseError, QueryResultSubset, RequestTypeSupportedChecker, Response, TransportRequest};

/// Go `mock.Client`: `Send` answers what the test's function does.
pub struct Client<F>(pub F);

impl<F> fmt::Debug for Client<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("mock.Client")
    }
}

impl<F> crate::Client for Client<F>
where
    F: Fn(&TransportRequest) -> Box<dyn Response + Send> + Send + Sync,
{
    fn send(&self, request: &TransportRequest) -> Box<dyn Response + Send> {
        (self.0)(request)
    }

    fn is_request_type_supported(&self, request_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(request_type, sub_type)
    }
}

struct Subsets(VecDeque<Vec<u8>>);

impl Response for Subsets {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        Ok(self.0.pop_front().map(|data| QueryResultSubset { data: data.into(), runtime: None }))
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        Ok(())
    }
}

/// A response of `subsets`, one per region, then its end.
pub fn response(subsets: impl IntoIterator<Item = Vec<u8>>) -> Box<dyn Response + Send> {
    Box::new(Subsets(subsets.into_iter().collect()))
}
