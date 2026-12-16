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

//! Single integration-test binary for all `tidb-parser` source tests.

// Register module-safe suites here; isolated suites remain explicit Cargo targets.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;
mod arena_source;
mod parser_auth_package_source;
mod parser_digester_source;
mod parser_duration_package_source;
mod parser_hint_source;
mod parser_integration_source;
mod parser_regressions_source;
mod parser_root_source;
mod parser_run_test_builtin_source;
mod parser_run_test_ddl_source;
mod parser_run_test_helper;
mod parser_run_test_source;
mod parser_util_consumer_source;
mod reserved_words_mysql_source;
mod util_parser_package_source;
mod visitor_ref_source;
