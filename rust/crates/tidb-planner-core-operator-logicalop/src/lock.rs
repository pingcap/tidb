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

//! Go `pkg/planner/core/operator/logicalop/logical_lock.go`: `LogicalLock`,
//! the `SELECT ... FOR UPDATE` / `FOR SHARE` operator.
//!
//! SEED of `pkg/planner/core`. This operator was a
//! `LogicalPlan` placeholder arm before this batch.
//!
//! # Narrowings, by name
//!
//! * `Lock *ast.SelectLockInfo` carries the lock type and a `WaitSec`. The AST
//!   node is not transcreated, so the DECISION-bearing half is [`SelectLockType`]
//!   here — every body below branches on the type and on nothing else.
//! * `TblID2Handle map[int64][]util.HandleCols` becomes a table-id to COLUMNS
//!   map, the same narrowing [`crate::DataSource`] already makes for
//!   its own `HandleCols`.

use std::collections::BTreeMap;

use tidb_expr::column::Column;

use crate::BaseLogicalPlan;

/// Go `ast.SelectLockType`, in the variants `logical_lock.go` distinguishes.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum SelectLockType {
    /// Go `ast.SelectLockNone`.
    #[default]
    None,
    /// Go `ast.SelectLockForUpdate`.
    ForUpdate,
    /// Go `ast.SelectLockForUpdateNoWait`.
    ForUpdateNoWait,
    /// Go `ast.SelectLockForUpdateWaitN`.
    ForUpdateWaitN,
    /// Go `ast.SelectLockForShare`.
    ForShare,
    /// Go `ast.SelectLockForShareNoWait`.
    ForShareNoWait,
    /// Go `ast.SelectLockForShareWaitN`.
    ForShareWaitN,
    /// Go `ast.SelectLockForUpdateSkipLocked`.
    ForUpdateSkipLocked,
    /// Go `ast.SelectLockForShareSkipLocked`.
    ForShareSkipLocked,
}

impl std::fmt::Display for SelectLockType {
    /// Go `ast.SelectLockType.String()` (`parser/ast/dml.go:724`).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Self::None => "none",
            Self::ForUpdate => "for update",
            Self::ForShare => "for share",
            Self::ForUpdateNoWait => "for update nowait",
            Self::ForUpdateWaitN => "for update wait",
            Self::ForShareNoWait => "for share nowait",
            Self::ForShareWaitN => "for share wait",
            Self::ForUpdateSkipLocked => "for update skip locked",
            Self::ForShareSkipLocked => "for share skip locked",
        };
        f.write_str(text)
    }
}

/// Go `isSelectForUpdateLockType(lockType)` (`logical_lock.go:131`).
#[must_use]
pub const fn is_select_for_update_lock_type(lock_type: SelectLockType) -> bool {
    matches!(
        lock_type,
        SelectLockType::ForUpdate
            | SelectLockType::ForUpdateNoWait
            | SelectLockType::ForUpdateWaitN
    )
}

/// Go `isSelectForShareLockType(lockType)` (`logical_lock.go:141`).
#[must_use]
pub const fn is_select_for_share_lock_type(lock_type: SelectLockType) -> bool {
    matches!(
        lock_type,
        SelectLockType::ForShare | SelectLockType::ForShareNoWait
    )
}

/// Go `logicalop.IsSupportedSelectLockType(lockType)`
/// (`logical_lock.go:151`): whether this lock type acquires pessimistic locks.
///
/// This is the gate on the whole handle-column widening in
/// [`LogicalLock::prune_columns_local`]: a lock TiDB does not implement reads no
/// handle, so it must not force one to survive pruning.
#[must_use]
pub const fn is_supported_select_lock_type(lock_type: SelectLockType) -> bool {
    is_select_for_update_lock_type(lock_type) || is_select_for_share_lock_type(lock_type)
}

/// Go `ast.SelectLockInfo`: a locking clause's lock type, `WAIT n`
/// seconds and `OF` tables.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectLockInfo {
    /// Go `LockType`.
    pub lock_type: SelectLockType,
    /// Go `WaitSec`, which `ForUpdateWaitN` carries.
    pub wait_sec: u64,
    /// Go `Tables`: the `OF` clause's table names.
    pub tables: Vec<Vec<String>>,
}

impl From<&tidb_ast::SelectLock> for SelectLockInfo {
    fn from(lock: &tidb_ast::SelectLock) -> Self {
        use tidb_ast::{LockKind, LockWait};
        let (lock_type, wait_sec) = match (lock.kind, lock.wait) {
            (LockKind::Update, LockWait::Default) => (SelectLockType::ForUpdate, 0),
            (LockKind::Update, LockWait::NoWait) => (SelectLockType::ForUpdateNoWait, 0),
            (LockKind::Update, LockWait::Wait(seconds)) => (SelectLockType::ForUpdateWaitN, seconds),
            (LockKind::Update, LockWait::SkipLocked) => (SelectLockType::ForUpdateSkipLocked, 0),
            (LockKind::Share, LockWait::Default) => (SelectLockType::ForShare, 0),
            (LockKind::Share, LockWait::NoWait) => (SelectLockType::ForShareNoWait, 0),
            (LockKind::Share, LockWait::Wait(seconds)) => (SelectLockType::ForShareWaitN, seconds),
            (LockKind::Share, LockWait::SkipLocked) => (SelectLockType::ForShareSkipLocked, 0),
        };
        Self { lock_type, wait_sec, tables: lock.of.iter().map(|path| path.to_strings()).collect() }
    }
}

/// Go `logicalop.LogicalLock` (`logical_lock.go:27`).
#[derive(Clone, Debug, Default)]
pub struct LogicalLock {
    /// The shared logical base.
    pub base: BaseLogicalPlan,
    /// Go `Lock`; see this module's header for its lock type.
    pub lock: SelectLockInfo,
    /// Go `TblID2Handle`: each table's handles.
    pub tbl_id2_handle: BTreeMap<i64, Vec<tidb_planner_util::handle_cols::HandleCols>>,
    /// Go `TblID2PhysTblIDCol`: for a partitioned table, "the child executor
    /// need to return an extra column containing the Physical Table ID (i.e.
    /// from which partition the row came from)".
    pub tbl_id2_phys_tbl_id_col: BTreeMap<i64, Column>,
}

impl LogicalLock {
    /// Go `plancodec.TypeLock`.
    pub const TYPE: &'static str = "SelectLock";

    /// Go `LogicalLock.Init(ctx)` (`logical_lock.go:42`), which fixes the
    /// query-block offset at 0.
    #[must_use]
    pub fn new(base: BaseLogicalPlan, lock: SelectLockInfo) -> Self {
        Self {
            base,
            lock,
            tbl_id2_handle: BTreeMap::new(),
            tbl_id2_phys_tbl_id_col: BTreeMap::new(),
        }
    }

    /// Go `LogicalLock.PruneColumns(parentUsedCols)`'s LOCAL half
    /// (`logical_lock.go:52`): every locked table's handle columns — and its
    /// partition-id column, when it has one — must survive pruning, because the
    /// lock is taken on the ROW and the row is named by its handle.
    ///
    /// An unsupported lock type widens nothing; see
    /// [`is_supported_select_lock_type`].
    #[must_use]
    pub fn prune_columns_local(&self, mut used: Vec<Column>) -> Vec<Column> {
        if !is_supported_select_lock_type(self.lock.lock_type) {
            return used;
        }
        for (table_id, handle_cols) in &self.tbl_id2_handle {
            for cols in handle_cols {
                used.extend((0..cols.num_cols()).map(|i| cols.get_col(i).clone()));
            }
            if let Some(phys_col) = self.tbl_id2_phys_tbl_id_col.get(table_id) {
                used.push(phys_col.clone());
            }
        }
        used
    }

    /// Go `LogicalLock.PushDownTopN(topN)` (`logical_lock.go:85`): a TopN is
    /// pushed THROUGH the lock into its child, and the lock stays where it is.
    ///
    /// It never collapses: the lock must still be taken on whichever rows
    /// survive. Returns whether the driver should push into `children[0]`.
    #[must_use]
    pub const fn pushes_topn_into_child(has_topn: bool) -> bool {
        has_topn
    }

    /// This operator's own fields with NO children; see
    /// [`crate::LogicalPlan::clone_shallow`].
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.shell(),
            lock: self.lock.clone(),
            tbl_id2_handle: self.tbl_id2_handle.clone(),
            tbl_id2_phys_tbl_id_col: self.tbl_id2_phys_tbl_id_col.clone(),
        }
    }
}
