// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `physicalop/foreign_key.go`: `BuildOnInsertFKTriggers`,
//! `BuildOnUpdateFKTriggers` and `BuildOnDeleteFKTriggers`, which every
//! INSERT, UPDATE and DELETE builder runs last. The checks and cascades they
//! select are retained once on the DML root and consumed by both execution and
//! EXPLAIN.
//!
//! The foreign key metadata is reached through [`ForeignKeyCatalog`], the part
//! of Go's `table.Table` and `infoschema.InfoSchema` these functions read.

use tidb_ast::{CiString, ReferOptionType};
use tidb_hack::{GoCaseCompare, GoToLower};
use tidb_model::column::ColumnInfo;
use tidb_model::table::FKInfo;
use tidb_model::table_info::TableInfo;
use tidb_model::GoShared;

use crate::{FkTriggerKind, FkTriggerNode};
use tidb_planner_core_base::PlanIdAllocator;

/// Go `tbl.Cols()`: the table's public columns in offset order, the row
/// layout the triggers' offsets index.
fn public_columns(table: &GoShared<TableInfo>) -> Vec<GoShared<ColumnInfo>> {
    table.read().cols().iter_handles().flatten().collect()
}

/// The metadata `BuildOn*FKTriggers` reads.
pub trait ForeignKeyCatalog {
    /// Go `is.TableByName(...).Meta()` of a base table, or `None` for any
    /// other kind or a missing one.
    fn table(&self, database: &str, table: &str) -> Option<GoShared<TableInfo>>;

    /// Go `is.GetTableReferredForeignKeys`: the constraints of other tables
    /// that reference `table`, as `(child schema, child table, constraint)`,
    /// in schema/table then declaration order.
    fn get_table_referred_foreign_keys(&self, database: &str, table: &str) -> Vec<(String, String, GoShared<FKInfo>)>;
    /// Go `buildOnDeleteOrUpdateFKTrigger`'s read-only check (bf712cf67f6):
    /// the child database's stored name when it is read-only and the
    /// session may not write it (`privilege.CanWriteReadOnlySchema`).
    fn read_only_child_schema(&self, _database: &str) -> Option<String> {
        None
    }

    /// Go `FindIndexByColumnsForForeignKey` over the table's columns at
    /// `columns` (offsets). The outer `None` is a missing access path, the
    /// inner `None` an integer clustered key that needs no secondary index;
    /// otherwise the index id and name.
    fn lookup_index(
        &self,
        database: &str,
        table: &str,
        columns: &[usize],
    ) -> Option<Option<(i64, String)>>;
}

/// What a DML statement asks of the trigger builder for one affected table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FkPlanSpec {
    /// The affected table's database (Go `tnW.DBInfo.Name.L`).
    pub database: String,
    /// The affected table name.
    pub table: String,
    /// Go `buildTbl2UpdateColumns` for UPDATE: the SET column names.
    pub updated_cols: Vec<String>,
    /// Go `Insert.IsReplace`.
    pub replace: bool,
    /// Go `buildOnDuplicateUpdateColumns`: the ON DUPLICATE KEY UPDATE
    /// assignment targets.
    pub on_duplicate_cols: Vec<String>,
}

/// Why a trigger could not be planned.
#[derive(Clone, Debug)]
pub enum FkPlanError {
    /// Go `ErrNoReferencedRow2`: a child-side check has no access path;
    /// the payload is the foreign key's `FKInfo.String`.
    NoReferencedRow(String),
    /// Go `ErrRowIsReferenced2`: a parent-side check has no access path;
    /// the payload is the foreign key's `FKInfo.String`.
    RowIsReferenced(String),
    /// Go `ErrProtectedTableMode` from `buildOnDeleteOrUpdateFKTrigger`'s
    /// `dbutil.CheckTableModeIsNormal`: the child table's name and mode.
    ProtectedTableMode(String, tidb_model::TableMode),
    /// Go `ErrSchemaInReadOnlyMode` from `buildOnDeleteOrUpdateFKTrigger`
    /// (bf712cf67f6): a cascade would write a read-only child database.
    SchemaInReadOnlyMode(String),
    /// A message-only refusal.
    Unsupported(String),
}

/// Select constraints once, following Go's BuildOn{Insert,Update,Delete}FKTriggers.
pub fn build_fk_triggers(
    catalog: &dyn ForeignKeyCatalog,
    foreign_key_checks: bool,
    operator: &str,
    spec: &FkPlanSpec,
    plan_ids: &PlanIdAllocator,
) -> Result<Vec<FkTriggerNode>, FkPlanError> {
    if !foreign_key_checks {
        return Ok(Vec::new());
    }
    // `spec` carries Go's write-list columns, generated assignments
    // included (the caller's `Update.OrderedList` / `Insert.OnDuplicate`).
    let own_table = catalog.table(&spec.database, &spec.table);
    let mut nodes = Vec::new();
    if let Some((on_delete, updated)) = parent_change(operator, spec) {
        for (child_db, child_table, fk) in catalog.get_table_referred_foreign_keys(&spec.database, &spec.table) {
            let fk = fk.read();
            if !on_delete && !touches(updated, &fk.ref_cols.snapshot()) {
                continue;
            }
            // Go `buildOnDeleteOrUpdateFKTrigger`: a child table that is
            // not in `TableModeNormal` refuses the parent's write.
            if let Some(child) = catalog.table(&child_db, &child_table) {
                let child = child.read();
                if child.mode != tidb_model::TableMode::NORMAL {
                    return Err(FkPlanError::ProtectedTableMode(
                        child.name.original().to_owned(),
                        child.mode,
                    ));
                }
            }
            let action = parent_action(&fk, on_delete);
            let kind = match action {
                ReferOptionType::Cascade | ReferOptionType::SetNull => FkTriggerKind::Cascade {
                    on_delete,
                    set_null: action == ReferOptionType::SetNull,
                },
                _ => FkTriggerKind::ParentCheck,
            };
            let cascade = matches!(kind, FkTriggerKind::Cascade { .. });
            if let Some(node) = compile_trigger(catalog, &child_db, &child_table, &fk, kind, action, plan_ids)? {
                // Go (bf712cf67f6): a built cascade or SET NULL writes the
                // child, so its database must not be read-only.
                if cascade {
                    if let Some(name) = catalog.read_only_child_schema(&child_db) {
                        return Err(FkPlanError::SchemaInReadOnlyMode(name));
                    }
                }
                nodes.push(node);
            }
        }
    }
    if let Some(table) = &own_table {
        // Go `buildOnInsertFKTriggers` / `buildOnUpdateFKTriggers` check every
        // foreign key of the child, whatever its state: a key `ADD FOREIGN
        // KEY` made write-only is already enforced while its owner checks the
        // existing rows (`onCreateForeignKey`).
        let foreign_keys = table.read().foreign_keys.iter_deref().collect::<Vec<_>>();
        for fk in &foreign_keys {
            let fk = fk.read();
            if fk.version < tidb_model::table::FK_VERSION1 {
                continue;
            }
            if operator != "Insert"
                && (operator != "Update" || !touches(&spec.updated_cols, &fk.cols.snapshot()))
            {
                continue;
            }
            // Go master 53dfbb9d6d `buildFKCheck` -> `pinAndCheckFKTable`:
            // a referenced table not in `TableModeNormal` refuses the
            // child's write.
            if let Some(parent) = catalog.table(fk.ref_schema.original(), fk.ref_table.original()) {
                let parent = parent.read();
                if parent.mode != tidb_model::TableMode::NORMAL {
                    return Err(FkPlanError::ProtectedTableMode(
                        parent.name.original().to_owned(),
                        parent.mode,
                    ));
                }
            }
            if let Some(node) = compile_trigger(
                catalog,
                &spec.database,
                &spec.table,
                &fk,
                FkTriggerKind::ChildCheck,
                ReferOptionType::NoOption,
                plan_ids,
            )? {
                nodes.push(node);
            }
        }
    }
    Ok(nodes)
}

/// What a write does to its table's rows as a foreign key's parent: whether
/// it deletes them, and otherwise the columns it updates.
#[must_use]
pub fn parent_change<'a>(operator: &str, spec: &'a FkPlanSpec) -> Option<(bool, &'a [String])> {
    match operator {
        "Delete" => Some((true, &[][..])),
        "Update" if !spec.updated_cols.is_empty() => Some((false, spec.updated_cols.as_slice())),
        "Insert" if !spec.on_duplicate_cols.is_empty() => {
            Some((false, spec.on_duplicate_cols.as_slice()))
        }
        "Insert" if spec.replace => Some((true, &[][..])),
        _ => None,
    }
}

/// Go `buildOnDeleteOrUpdateFKTrigger`'s `fkReferOption`: a foreign key that
/// is not public yet restricts its parent, whatever its action.
#[must_use]
pub fn parent_action(fk: &FKInfo, on_delete: bool) -> ReferOptionType {
    if fk.state != tidb_model::SchemaState::PUBLIC {
        return ReferOptionType::Restrict;
    }
    ReferOptionType::from(if on_delete { fk.on_delete } else { fk.on_update })
}

/// Go `isMapContainAnyCols`.
#[must_use]
pub fn touches(updated: &[String], columns: &[CiString]) -> bool {
    columns
        .iter()
        .any(|column| updated.iter().any(|name| name.go_lower_eq(column.lowercase())))
}

fn compile_trigger(
    catalog: &dyn ForeignKeyCatalog,
    child_db: &str,
    child_table: &str,
    fk: &FKInfo,
    kind: FkTriggerKind,
    action: ReferOptionType,
    plan_ids: &PlanIdAllocator,
) -> Result<Option<FkTriggerNode>, FkPlanError> {
    let Some(parent) = catalog.table(fk.ref_schema.original(), fk.ref_table.original()) else {
        // Go buildFKCheckOnModifyChildTable omits a missing parent.
        return Ok(None);
    };
    let Some(child) = catalog.table(child_db, child_table) else {
        return Ok(None);
    };
    let offsets = |table: &GoShared<TableInfo>, names: &[CiString]| -> Result<Vec<usize>, FkPlanError> {
        let columns = public_columns(table);
        names
            .iter()
            .map(|name| {
                columns
                    .iter()
                    .position(|column| column.read().name.lowercase() == name.lowercase())
                    .ok_or_else(|| {
                        FkPlanError::Unsupported(format!("foreign key column {name} is not found"))
                    })
            })
            .collect()
    };
    let child_offsets = offsets(&child, &fk.cols.snapshot())?;
    let parent_offsets = offsets(&parent, &fk.ref_cols.snapshot())?;
    // Go `fk.String(dbName, tblInfo.Name.L)` / `(ChildSchema.L, ChildTable.L)`.
    let fk_string = fk.string(&child_db.go_to_lower(), &child_table.go_to_lower());
    let failure = || {
        if kind == FkTriggerKind::ChildCheck {
            FkPlanError::NoReferencedRow(fk_string.clone())
        } else {
            FkPlanError::RowIsReferenced(fk_string.clone())
        }
    };
    let (table_schema, table_name, columns) = if kind == FkTriggerKind::ChildCheck {
        (
            fk.ref_schema.original(),
            fk.ref_table.original(),
            &parent_offsets,
        )
    } else {
        (child_db, child_table, &child_offsets)
    };
    let mut access = format!("table:{table_name}");
    let Some(lookup_index) = catalog.lookup_index(table_schema, table_name, columns) else {
        return Err(if matches!(kind, FkTriggerKind::Cascade { .. }) {
            FkPlanError::Unsupported(format!(
                "Missing index for '{}' foreign key columns in the table '{}'",
                fk.name.original(),
                child_table
            ))
        } else {
            failure()
        });
    };
    let lookup_id = lookup_index.as_ref().map(|(id, _)| *id);
    if let Some((_, index_name)) = &lookup_index {
        access.push_str(&format!(", index:{index_name}"));
    }
    // Go `buildFKCheck`: an integer handle is the exclusive record key; an
    // index is exclusive when the constraint covers all its columns, and the
    // record key when it is a clustered primary key.
    let (idx_is_primary_key, idx_is_exclusive) = match lookup_id {
        None => (true, true),
        Some(id) => catalog
            .table(table_schema, table_name)
            .and_then(|table| {
                let table = table.read();
                let common_handle = table.is_common_handle;
                let found = table
                    .indices
                    .iter_deref()
                    .find(|index| index.read().id == id)
                    .map(|index| {
                        let index = index.read();
                        (
                            index.primary && common_handle,
                            columns.len() == index.columns.iter_deref().count(),
                        )
                    });
                found
            })
            .unwrap_or((false, false)),
    };
    let (operator, info) = match kind {
        FkTriggerKind::ChildCheck => (
            "Foreign_Key_Check",
            format!("foreign_key:{}, check_exist", fk.name.original()),
        ),
        FkTriggerKind::ParentCheck => (
            "Foreign_Key_Check",
            format!("foreign_key:{}, check_not_exist", fk.name.original()),
        ),
        FkTriggerKind::Cascade { on_delete, .. } => (
            "Foreign_Key_Cascade",
            format!(
                "foreign_key:{}, {}:{}",
                fk.name.original(),
                if on_delete { "on_delete" } else { "on_update" },
                if action == ReferOptionType::SetNull {
                    "SET NULL"
                } else {
                    "CASCADE"
                }
            ),
        ),
    };
    Ok(Some(FkTriggerNode {
        id: plan_ids.alloc(),
        operator,
        access,
        info,
        kind,
        child_database: child_db.to_owned(),
        child_table: child_table.to_owned(),
        parent_database: fk.ref_schema.original().to_owned(),
        parent_table: fk.ref_table.original().to_owned(),
        child_offsets,
        parent_offsets,
        lookup_index: lookup_id,
        fk_string,
        idx_is_primary_key,
        idx_is_exclusive,
        cascade_plans: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::FkTriggerKind;

    /// `parent(id)` referenced by `child(pid)` with `fk_child (pid) REFERENCES
    /// parent (id)`, the child indexed on `pid`.
    struct Fake {
        tables: BTreeMap<(String, String), GoShared<TableInfo>>,
        indexed: Vec<(String, String)>,
        action: ReferOptionType,
        state: tidb_model::SchemaState,
    }

    /// Go `model.TableInfo` with public `columns` and `foreign_keys`.
    fn table(columns: &[&str], foreign_keys: Vec<GoShared<FKInfo>>) -> GoShared<TableInfo> {
        GoShared::new(TableInfo {
            columns: columns
                .iter()
                .enumerate()
                .map(|(offset, name)| ColumnInfo {
                    id: offset as i64 + 1,
                    name: CiString::new(*name),
                    offset: offset as i64,
                    state: tidb_model::SchemaState::PUBLIC,
                    ..ColumnInfo::default()
                })
                .collect::<Vec<_>>()
                .into(),
            foreign_keys: tidb_model::GoSharedPointerSlice::from_handles(
                foreign_keys.into_iter().map(Some).collect(),
            ),
            ..TableInfo::default()
        })
    }

    fn fk(action: ReferOptionType) -> GoShared<FKInfo> {
        GoShared::new(FKInfo {
            version: tidb_model::table::FK_VERSION1,
            name: CiString::new("fk_child"),
            cols: vec![CiString::new("pid")].into(),
            ref_schema: CiString::new("test"),
            ref_table: CiString::new("parent"),
            ref_cols: vec![CiString::new("id")].into(),
            on_delete: action.into(),
            on_update: action.into(),
            state: tidb_model::SchemaState::PUBLIC,
            ..FKInfo::default()
        })
    }

    fn fake(action: ReferOptionType, indexed: &[&str]) -> Fake {
        let mut tables = BTreeMap::new();
        tables.insert(
            ("test".to_owned(), "parent".to_owned()),
            table(&["id"], Vec::new()),
        );
        tables.insert(
            ("test".to_owned(), "child".to_owned()),
            table(&["id", "pid"], vec![fk(action)]),
        );
        Fake {
            tables,
            indexed: indexed
                .iter()
                .map(|name| ("test".to_owned(), (*name).to_owned()))
                .collect(),
            action,
            state: tidb_model::SchemaState::PUBLIC,
        }
    }

    impl ForeignKeyCatalog for Fake {
        fn table(&self, database: &str, table: &str) -> Option<GoShared<TableInfo>> {
            self.tables
                .get(&(database.to_owned(), table.to_owned()))
                .cloned()
        }

        fn get_table_referred_foreign_keys(&self, database: &str, table: &str) -> Vec<(String, String, GoShared<FKInfo>)> {
            if (database, table) == ("test", "parent") {
                let fk = fk(self.action);
                fk.write().state = self.state;
                vec![("test".to_owned(), "child".to_owned(), fk)]
            } else {
                Vec::new()
            }
        }

        fn lookup_index(
            &self,
            database: &str,
            table: &str,
            _columns: &[usize],
        ) -> Option<Option<(i64, String)>> {
            self.indexed
                .contains(&(database.to_owned(), table.to_owned()))
                .then(|| Some((7, format!("idx_{table}"))))
        }
    }

    fn spec(table: &str) -> FkPlanSpec {
        FkPlanSpec {
            database: "test".to_owned(),
            table: table.to_owned(),
            ..FkPlanSpec::default()
        }
    }

    #[test]
    fn deleting_a_parent_row_selects_the_cascade_or_the_not_exist_check() {
        let ids = PlanIdAllocator::new();
        let cascade = build_fk_triggers(
            &fake(ReferOptionType::Cascade, &["child", "parent"]),
            true,
            "Delete",
            &spec("parent"),
            &ids,
        )
        .unwrap();
        assert_eq!(cascade.len(), 1);
        assert_eq!(cascade[0].operator, "Foreign_Key_Cascade");
        assert_eq!(cascade[0].info, "foreign_key:fk_child, on_delete:CASCADE");
        assert_eq!(cascade[0].access, "table:child, index:idx_child");
        assert!(matches!(
            cascade[0].kind,
            FkTriggerKind::Cascade {
                on_delete: true,
                set_null: false
            }
        ));
        let restrict = build_fk_triggers(
            &fake(ReferOptionType::Restrict, &["child"]),
            true,
            "Delete",
            &spec("parent"),
            &ids,
        )
        .unwrap();
        assert_eq!(restrict[0].operator, "Foreign_Key_Check");
        assert_eq!(restrict[0].info, "foreign_key:fk_child, check_not_exist");
    }

    #[test]
    fn writing_a_child_checks_the_parent_only_for_touched_columns() {
        let ids = PlanIdAllocator::new();
        let catalog = fake(ReferOptionType::Restrict, &["parent"]);
        let insert = build_fk_triggers(&catalog, true, "Insert", &spec("child"), &ids).unwrap();
        assert_eq!(insert[0].info, "foreign_key:fk_child, check_exist");
        assert_eq!(insert[0].access, "table:parent, index:idx_parent");
        let mut update = spec("child");
        update.updated_cols = vec!["ID".to_owned()];
        assert!(build_fk_triggers(&catalog, true, "Update", &update, &ids)
            .unwrap()
            .is_empty());
        update.updated_cols = vec!["PID".to_owned()];
        assert_eq!(
            build_fk_triggers(&catalog, true, "Update", &update, &ids)
                .unwrap()
                .len(),
            1
        );
    }

    /// Go `buildOnInsertFKTriggers` / `buildOnUpdateChildFKChecks` check a
    /// child's foreign key in every state: one `ADD FOREIGN KEY` left
    /// write-only is enforced while its owner checks the existing rows.
    #[test]
    fn a_write_only_foreign_key_is_checked_on_its_child() {
        let ids = PlanIdAllocator::new();
        let catalog = fake(ReferOptionType::Restrict, &["parent"]);
        for state in [
            tidb_model::SchemaState::WRITE_ONLY,
            tidb_model::SchemaState::WRITE_REORGANIZATION,
        ] {
            catalog.tables[&("test".to_owned(), "child".to_owned())]
                .read()
                .foreign_keys
                .iter_deref()
                .for_each(|fk| fk.write().state = state);
            let insert = build_fk_triggers(&catalog, true, "Insert", &spec("child"), &ids).unwrap();
            assert_eq!(insert.len(), 1, "{state:?}");
            assert_eq!(insert[0].info, "foreign_key:fk_child, check_exist");
            let mut update = spec("child");
            update.updated_cols = vec!["PID".to_owned()];
            assert_eq!(
                build_fk_triggers(&catalog, true, "Update", &update, &ids).unwrap().len(),
                1,
                "{state:?}"
            );
        }
    }

    /// Go `buildOnDeleteOrUpdateFKTrigger`: "if fk.State != StatePublic", the
    /// parent's write is restricted, not cascaded.
    #[test]
    fn a_foreign_key_that_is_not_public_restricts_its_parent() {
        let ids = PlanIdAllocator::new();
        let mut catalog = fake(ReferOptionType::Cascade, &["child", "parent"]);
        catalog.state = tidb_model::SchemaState::WRITE_ONLY;
        let mut update = spec("parent");
        update.updated_cols = vec!["id".to_owned()];
        for (operator, spec) in [("Delete", spec("parent")), ("Update", update)] {
            let triggers = build_fk_triggers(&catalog, true, operator, &spec, &ids).unwrap();
            assert_eq!(triggers.len(), 1, "{operator}");
            assert_eq!(triggers[0].kind, FkTriggerKind::ParentCheck, "{operator}");
            assert_eq!(triggers[0].info, "foreign_key:fk_child, check_not_exist", "{operator}");
        }
    }

    #[test]
    fn a_disabled_check_or_a_missing_index_changes_the_outcome() {
        let ids = PlanIdAllocator::new();
        assert!(build_fk_triggers(
            &fake(ReferOptionType::Cascade, &["child"]),
            false,
            "Delete",
            &spec("parent"),
            &ids
        )
        .unwrap()
        .is_empty());
        // No index on the child: a cascade is refused by message, a check by
        // the constraint violation Go reports.
        assert!(matches!(
            build_fk_triggers(&fake(ReferOptionType::Cascade, &[]), true, "Delete", &spec("parent"), &ids),
            Err(FkPlanError::Unsupported(message)) if message.contains("Missing index")
        ));
        assert!(matches!(
            build_fk_triggers(
                &fake(ReferOptionType::Restrict, &[]),
                true,
                "Delete",
                &spec("parent"),
                &ids
            ),
            Err(FkPlanError::RowIsReferenced(_))
        ));
        assert!(matches!(
            build_fk_triggers(
                &fake(ReferOptionType::Restrict, &[]),
                true,
                "Insert",
                &spec("child"),
                &ids
            ),
            Err(FkPlanError::NoReferencedRow(_))
        ));
    }

    /// The write list carries a generated column the SET moves (the
    /// planner's `Update.OrderedList`, `generated_assignments`), and the
    /// child-side check the foreign key over it needs is built from it.
    #[test]
    fn a_generated_column_in_the_write_list_selects_its_foreign_key() {
        let ids = PlanIdAllocator::new();
        let catalog = fake(ReferOptionType::Restrict, &["parent", "child"]);
        let child = &catalog.tables[&("test".to_owned(), "child".to_owned())];
        // `pid` becomes generated from `id`: updating `id` moves `pid`, which
        // the foreign key reads.
        let pid = child.read().columns.get(1).unwrap();
        let mut pid = pid.write();
        pid.generated_expr_string = "`id`".to_owned();
        pid.dependences.insert("id");
        drop(pid);
        let mut update = spec("child");
        update.updated_cols = vec!["id".to_owned()];
        assert!(
            build_fk_triggers(&catalog, true, "Update", &update, &ids)
                .unwrap()
                .is_empty(),
            "the SET alone does not name the foreign key's column"
        );
        update.updated_cols.push("pid".to_owned());
        assert_eq!(
            build_fk_triggers(&catalog, true, "Update", &update, &ids)
                .unwrap()
                .len(),
            1
        );
    }
}
