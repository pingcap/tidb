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

//! Go `pkg/objstore/s3like/metrics.go`: the API calls the S3-compatible
//! stores make.

use std::sync::LazyLock;

use prometheus::{CounterVec, Opts};

/// Go `BackendS3`: AWS S3 and compatible stores.
pub const BACKEND_S3: &str = "s3";
/// Go `BackendOSS`.
pub const BACKEND_OSS: &str = "oss";
/// Go `BackendKS3`.
pub const BACKEND_KS3: &str = "ks3";

/// Go `APICallListObjects`.
pub const API_CALL_LIST_OBJECTS: &str = "ListObjects";
/// Go `APICallHeadObjects`.
pub const API_CALL_HEAD_OBJECTS: &str = "HeadObjects";
/// Go `APICallPutObject`.
pub const API_CALL_PUT_OBJECT: &str = "PutObject";

/// Go `S3APICallCounter`.
pub static S3_API_CALL_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    tidb_metrics::register(CounterVec::new(
        Opts::new(
            "tidb_br_s3_api_call_total",
            "The total number of S3-compatible API calls made by BR external storage.",
        ),
        &["backend", "api"],
    ))
});

/// Go `RecordAPICall`.
pub fn record_api_call(backend: &str, api: &str) {
    S3_API_CALL_COUNTER.with_label_values(&[backend, api]).inc();
}
