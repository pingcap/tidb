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

//! Go `pkg/expression/exprctx`: the evaluation and build context an expression runs in (`EvalContext` / `BuildContext`, Rust `Columns`), and the error an evaluation returns.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

/// The AST identifier a column path is made of (`tidb_ast::Name`).
pub use tidb_ast::Name;

pub mod context;
pub mod optional;

pub use context::{BlockEncryptionMode, Columns, CurrentTso, MLogCommitTSEstimation, EncodeKeyArgs, EncodeKeyError, Level, EvalError, JsonError, NoColumns, PlanCacheParams, SequenceEvalError, TruncateFlags, ZonedNoColumns};
pub use optional::{
    optional_property_desc_list, DynOptionalEvalPropProvider, EmptyParamValues, OptionalEvalPropDesc, OptionalEvalPropKey,
    OptionalEvalPropKeySet, OptionalEvalPropProvider, ParamIndexExceedParamCounts, ParamValues,
    PlanColumnIdAllocator, SimplePlanColumnIdAllocator, EMPTY_PARAM_VALUES,
    ERR_PARAM_INDEX_EXCEED_PARAM_COUNTS, OPT_PROPS_CNT,
};
