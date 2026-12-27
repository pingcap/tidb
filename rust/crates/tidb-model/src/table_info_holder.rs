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

//! What the planner reads through Go's `ds.TableInfo` and `tn.TableInfo`: one
//! implementation for every struct that carries a table's shared
//! `*model.TableInfo`.

use crate::{GoShared, GoSharedPointerSlice, TableInfo};

/// A struct holding a table's shared `*model.TableInfo`. Without one (a
/// fixture that sets none) every read answers the field's zero value.
pub trait TableInfoHolder {
    /// The shared `*model.TableInfo`.
    fn table_info_handle(&self) -> Option<&GoShared<TableInfo>>;

    /// The slot itself, to point at another `TableInfo`.
    fn table_info_handle_mut(&mut self) -> &mut Option<GoShared<TableInfo>>;

    /// Go `TableInfo.GetPartitionInfo().Definitions[i].ID`.
    #[must_use]
    fn partition_definition_ids(&self) -> Vec<i64> {
        self.partition_definitions(|definition| definition.id)
    }

    /// Go `TableInfo.GetPartitionInfo().Definitions[i].Name.O`.
    #[must_use]
    fn partition_definition_names(&self) -> Vec<String> {
        self.partition_definitions(|definition| definition.name.original().to_owned())
    }

    /// One value per partition definition.
    fn partition_definitions<U>(&self, map: impl FnMut(&crate::PartitionDefinition) -> U) -> Vec<U> {
        self.table_info_handle()
            .and_then(|info| info.read().get_partition_info())
            .map(|partition| partition.read().definitions.map_visible(map))
            .unwrap_or_default()
    }

    /// Sets the partition definitions' ids on a copy of `TableInfo` (fixtures).
    fn set_partition_definition_ids(&mut self, ids: Vec<i64>) {
        self.update_partition_definitions(ids.len(), |definition, position| definition.id = ids[position]);
    }

    /// Sets the partition definitions' names on a copy of `TableInfo` (fixtures).
    fn set_partition_definition_names(&mut self, names: Vec<String>) {
        self.update_partition_definitions(names.len(), |definition, position| {
            definition.name = tidb_ast::CiString::new(names[position].clone());
        });
    }

    /// Changes `len` partition definitions on a copy of `TableInfo` (fixtures).
    fn update_partition_definitions(
        &mut self,
        len: usize,
        mut update: impl FnMut(&mut crate::PartitionDefinition, usize),
    ) {
        self.update_table_info(|info| {
            let mut partition = info
                .partition
                .as_ref()
                .map(|partition| partition.read().clone())
                .unwrap_or_default();
            let mut definitions = partition.definitions.snapshot();
            definitions.resize_with(len, Default::default);
            for (position, definition) in definitions.iter_mut().enumerate() {
                update(definition, position);
            }
            partition.definitions = definitions.into();
            partition.enable = true;
            info.partition = Some(crate::GoShared::new(partition));
        });
    }

    /// The source table's Go `TableInfo.ID`.
    #[must_use]
    fn table_id(&self) -> i64 {
        self.table_info_handle().map_or(0, |info| info.read().id)
    }

    /// The source table's Go `TableInfo.Name.O`.
    #[must_use]
    fn table_name(&self) -> tidb_ast::Name {
        // The model's shared name: no copy.
        self.table_info_handle()
            .map_or_else(tidb_ast::Name::default, |info| info.read().name.original_name())
    }

    /// Sets `TableInfo.ID` on a copy.
    fn set_table_id(&mut self, id: i64) {
        self.update_table_info(|info| info.id = id);
    }

    /// Sets `TableInfo.Name` on a copy.
    fn set_table_name(&mut self, name: impl Into<String>) {
        let name = tidb_ast::CiString::new(name.into());
        self.update_table_info(|info| info.name = name);
    }

    /// The source table's Go `TableInfo.PKIsHandle`.
    #[must_use]
    fn pk_is_handle(&self) -> bool {
        self.table_info_handle().is_some_and(|info| info.read().pk_is_handle)
    }

    /// The source table's Go `TableInfo.IsCommonHandle`.
    #[must_use]
    fn is_common_handle(&self) -> bool {
        self.table_info_handle().is_some_and(|info| info.read().is_common_handle)
    }

    /// The source table's Go `TableInfo.CommonHandleVersion`.
    #[must_use]
    fn common_handle_version(&self) -> u16 {
        self.table_info_handle().map_or(0, |info| info.read().common_handle_version)
    }

    /// Go `TableInfo.TempTableType != model.TempTableNone`.
    #[must_use]
    fn is_temporary(&self) -> bool {
        self.table_info_handle()
            .is_some_and(|info| info.read().temp_table_type != crate::TempTableType::NONE)
    }

    /// Go `TableInfo.TempTableType == model.TempTableLocal`.
    #[must_use]
    fn is_local_temporary(&self) -> bool {
        self.table_info_handle()
            .is_some_and(|info| info.read().temp_table_type == crate::TempTableType::LOCAL)
    }

    /// Go `TableInfo.TableCacheStatusType != model.TableCacheStatusDisable`.
    #[must_use]
    fn is_cached(&self) -> bool {
        self.table_info_handle().is_some_and(|info| {
            info.read().table_cache_status_type != crate::TableCacheStatusType::DISABLE
        })
    }

    /// Whether Go `TableInfo.Affinity` is non-nil.
    #[must_use]
    fn has_affinity(&self) -> bool {
        self.table_info_handle().is_some_and(|info| info.read().affinity.is_some())
    }

    /// Marks `TableInfo` temporary (GLOBAL unless already LOCAL), or not, on
    /// a copy.
    fn set_is_temporary(&mut self, value: bool) {
        self.update_table_info(|info| {
            if !value {
                info.temp_table_type = crate::TempTableType::NONE;
            } else if info.temp_table_type == crate::TempTableType::NONE {
                info.temp_table_type = crate::TempTableType::GLOBAL;
            }
        });
    }

    /// Marks `TableInfo` a LOCAL temporary table, or a GLOBAL one when it was
    /// LOCAL, on a copy.
    fn set_is_local_temporary(&mut self, value: bool) {
        self.update_table_info(|info| {
            if value {
                info.temp_table_type = crate::TempTableType::LOCAL;
            } else if info.temp_table_type == crate::TempTableType::LOCAL {
                info.temp_table_type = crate::TempTableType::GLOBAL;
            }
        });
    }

    /// Sets `TableInfo.TableCacheStatusType` enabled or disabled, on a copy.
    fn set_is_cached(&mut self, value: bool) {
        self.update_table_info(|info| {
            info.table_cache_status_type = if value {
                crate::TableCacheStatusType::ENABLE
            } else {
                crate::TableCacheStatusType::DISABLE
            };
        });
    }

    /// Gives `TableInfo` an `Affinity`, or clears it, on a copy.
    fn set_has_affinity(&mut self, value: bool) {
        self.update_table_info(|info| {
            info.affinity = value.then(|| crate::GoShared::new(crate::TableAffinityInfo::default()));
        });
    }

    /// Sets `TableInfo.PKIsHandle` on a copy (see [`Self::update_table_info`]).
    fn set_pk_is_handle(&mut self, value: bool) {
        self.update_table_info(|info| info.pk_is_handle = value);
    }

    /// Sets `TableInfo.IsCommonHandle` on a copy.
    fn set_is_common_handle(&mut self, value: bool) {
        self.update_table_info(|info| info.is_common_handle = value);
    }

    /// Sets `TableInfo.CommonHandleVersion` on a copy.
    fn set_common_handle_version(&mut self, value: u16) {
        self.update_table_info(|info| info.common_handle_version = value);
    }

    /// Points `TableInfo` at an updated copy, for a fixture or a synthesized
    /// table: the shared `TableInfo` other occurrences hold is never written
    /// through.
    fn update_table_info(&mut self, update: impl FnOnce(&mut TableInfo)) {
        let mut info = self
            .table_info_handle()
            .map(|info| info.read().clone())
            .unwrap_or_default();
        update(&mut info);
        *self.table_info_handle_mut() = Some(GoShared::new(info));
    }

    /// Points `TableInfo` at a copy whose `Indices` are `indexes`; the shared
    /// `TableInfo` is never written through.
    fn set_table_indices(&mut self, indexes: Vec<GoShared<crate::IndexInfo>>) {
        let mut info = self
            .table_info_handle()
            .map(|info| info.read().clone())
            .unwrap_or_default();
        info.indices = GoSharedPointerSlice::from_handles(indexes.into_iter().map(Some).collect());
        *self.table_info_handle_mut() = Some(GoShared::new(info));
    }

    /// Sets `TableInfo.TiFlashReplica` on a copy.
    fn set_tiflash_replica(&mut self, replica: Option<crate::TiFlashReplicaInfo>) {
        self.update_table_info(|info| info.tiflash_replica = replica.map(GoShared::new));
    }
}
