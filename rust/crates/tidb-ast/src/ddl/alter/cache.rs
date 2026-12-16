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

//! Physical AST payload for table-level `ALTER TABLE {CACHE|NOCACHE}`.

/// The two table-cache alteration specifications accepted by Go's
/// `parseAlterTableSpec`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlterTableCacheMode {
    /// `CACHE`.
    Cache,
    /// `NOCACHE`.
    NoCache,
}

impl AlterTableCacheMode {
    pub(crate) fn sql(self) -> &'static str {
        match self {
            Self::Cache => "CACHE",
            Self::NoCache => "NOCACHE",
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for AlterTableCacheMode {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Cache => {}
            Self::NoCache => {}
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Cache => {}
            Self::NoCache => {}
        }
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
