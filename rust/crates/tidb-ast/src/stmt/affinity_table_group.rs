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

//! Typed payload and canonical restore for `CREATE`, `DROP` and `ADMIN REPAIR
//! AFFINITY TABLE GROUP` (Go `ast/ddl.go` and `ast/misc.go`).

use crate::util::back_quote;
use crate::RestoreContext;

/// Go `tidb.FeatureIDAffinityTableGroup`.
const FEATURE_AFFINITY_TABLE_GROUP: &str = "affinity_table_group";

const CREATE_COMMENT_TERMINATOR: &str = "cannot restore CREATE AFFINITY TABLE GROUP as a TiDB special comment: \
     group name contains a comment terminator";
const DROP_COMMENT_TERMINATOR: &str = "cannot restore DROP AFFINITY TABLE GROUP as a TiDB special comment: \
     group name contains a comment terminator";
pub(crate) const OPTION_COMMENT_TERMINATOR: &str = "cannot restore AFFINITY TABLE GROUP as a TiDB special comment: \
     group name contains a comment terminator";

/// Writes `restore` in the feature's special comment when the flags ask for
/// one. A server skipping the comment stops at the first closing delimiter, so
/// Go's `Restore` fails for a name with one and writes nothing.
pub(crate) fn restore_in_special_comment(
    out: &mut String,
    context: &RestoreContext,
    name: &str,
    refusal: &'static str,
    restore: impl FnOnce(&mut String),
) {
    if context.flags().has_tidb_special_comment() && name.contains("*/") {
        crate::format::note_restore_error(refusal);
        return;
    }
    context.write_with_tidb_special_comment(out, FEATURE_AFFINITY_TABLE_GROUP, restore);
}

/// Go `CreateAffinityTableGroupStmt`: a statement to create an affinity table
/// group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAffinityTableGroupStmt {
    /// Whether an existing group is only noted.
    pub if_not_exists: bool,
    /// The group name.
    pub group_name: String,
    /// The partition count.
    pub partitions: u64,
    /// `None` when MEMBER_SLOTS is omitted.
    pub member_slots: Option<u64>,
}

impl CreateAffinityTableGroupStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &RestoreContext) {
        restore_in_special_comment(out, context, &self.group_name, CREATE_COMMENT_TERMINATOR, |out| {
            out.push_str("CREATE AFFINITY TABLE GROUP ");
            if self.if_not_exists {
                out.push_str("IF NOT EXISTS ");
            }
            out.push_str(&back_quote(&self.group_name));
            out.push_str(&format!(" PARTITIONS {}", self.partitions));
            if let Some(member_slots) = self.member_slots {
                out.push_str(&format!(" MEMBER_SLOTS = {member_slots}"));
            }
        });
    }
}

/// Go `DropAffinityTableGroupStmt`: a statement to drop an affinity table
/// group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropAffinityTableGroupStmt {
    /// Whether a missing group is only noted.
    pub if_exists: bool,
    /// The group name.
    pub group_name: String,
}

impl DropAffinityTableGroupStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &RestoreContext) {
        restore_in_special_comment(out, context, &self.group_name, DROP_COMMENT_TERMINATOR, |out| {
            out.push_str("DROP AFFINITY TABLE GROUP ");
            if self.if_exists {
                out.push_str("IF EXISTS ");
            }
            out.push_str(&back_quote(&self.group_name));
        });
    }
}

/// Go `RepairAffinityTableGroupStmt`: a synchronous admin statement to repair
/// the PD affinity groups of an affinity table group without running a
/// persisted DDL job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairAffinityTableGroupStmt {
    /// The group name.
    pub group_name: String,
    /// `FORCE`.
    pub force: bool,
}

impl RepairAffinityTableGroupStmt {
    pub(crate) fn restore_into(&self, out: &mut String) {
        out.push_str("ADMIN REPAIR AFFINITY TABLE GROUP ");
        out.push_str(&back_quote(&self.group_name));
        if self.force {
            out.push_str(" FORCE");
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for CreateAffinityTableGroupStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { if_not_exists, group_name, partitions, member_slots } = self;
        let _ = if_not_exists;
        let _ = group_name;
        let _ = partitions;
        let _ = member_slots;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { if_not_exists, group_name, partitions, member_slots } = self;
        let _ = if_not_exists;
        let _ = group_name;
        let _ = partitions;
        let _ = member_slots;
        visitor.leave(self)
    }
}

impl crate::Visitable for DropAffinityTableGroupStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { if_exists, group_name } = self;
        let _ = if_exists;
        let _ = group_name;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { if_exists, group_name } = self;
        let _ = if_exists;
        let _ = group_name;
        visitor.leave(self)
    }
}

impl crate::Visitable for RepairAffinityTableGroupStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { group_name, force } = self;
        let _ = group_name;
        let _ = force;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { group_name, force } = self;
        let _ = group_name;
        let _ = force;
        visitor.leave(self)
    }
}
