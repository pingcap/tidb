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

//! Payload-free `ALTER TABLE ... DROP PRIMARY KEY` action.

/// Go's `AlterTableDropPrimaryKey` specification carries no secondary-index
/// name or conditional flag. Keeping it distinct from `DROP INDEX` prevents
/// impossible state such as `DROP PRIMARY KEY IF EXISTS name`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DropPrimaryKey;

impl DropPrimaryKey {
    pub(crate) fn restore_into(self, out: &mut String) {
        out.push_str("DROP PRIMARY KEY");
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for DropPrimaryKey {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
