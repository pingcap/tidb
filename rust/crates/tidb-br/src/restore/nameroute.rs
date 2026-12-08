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

//! Go `br/pkg/restore/nameroute`: parses and applies exact schema and table
//! rename rules for BR restore operations (Go 523e0f0d2eb).

pub mod parser;
pub mod router;

pub use parser::parse_rules;
pub use router::{new, parse, ObjectName, Router, Rule};

#[cfg(test)]
mod tests;
