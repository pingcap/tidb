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

//! Go's build tags as Cargo features.
//!
//! Go switches failpoints, `intest`, `enableassert`, `race` and the jemalloc
//! build process-wide with a tag on `go build` / `go test`. Cargo features are
//! per crate, so this crate is the one switch: enabling `failpoints` here
//! enables it in every package crate that reads it. It has no Go package and
//! no code of its own.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
