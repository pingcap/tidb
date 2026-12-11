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

//! Go `pkg/dxf/framework/planner`: a task's logical plan becomes its task
//! meta, and its physical plan the subtask metas of each step.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod plan;
mod planner;

pub use plan::{
    InputSpec, LinkSpec, LogicalPlan, OutputSpec, PhysicalPlan, PipelineSpec, PlanCtx,
    ProcessorSpec,
};
pub use planner::Planner;

/// The error a plan returns.
pub type PlanError = Box<dyn std::error::Error + Send + Sync>;
