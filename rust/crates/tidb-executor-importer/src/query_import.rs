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

//! Go master `pkg/executor/importer/query_import.go` (17fb68617f7): the
//! query source of an IMPORT INTO ... FROM SELECT on a DXF worker.
//! `BuildQueryImportPlan`, which builds the plan without planning the
//! statement, has no Go production caller yet and is not ported.

use crate::query_source::QuerySource;
use crate::{DriverError, LoadDataController};

impl LoadDataController {
    /// Go `InitQuerySource`: sets the query source and initializes the node
    /// and thread limits for running it on a DXF worker.
    ///
    /// # Errors
    /// The node's CPU count cannot be read.
    pub fn init_query_source(
        &mut self,
        ctx: &tidb_gocontext::Context,
        query: QuerySource,
    ) -> Result<(), DriverError> {
        self.plan.query_source = Some(query);
        // TODO: split I/O-bound single-table queries into range subtasks, and
        // remove this cap, which also keeps the later steps on one node.
        self.plan.max_node_cnt = 1;
        // The query takes all slots of a DXF node.
        let cpu_cnt = tidb_dxf_handle::get_cpu_count_of_node(ctx).map_err(|error| {
            DriverError::from(tidb_terror::MysqlError::unknown(error.to_string()))
        })?;
        self.plan.thread_cnt = usize::try_from(cpu_cnt).unwrap_or_default();
        Ok(())
    }
}
