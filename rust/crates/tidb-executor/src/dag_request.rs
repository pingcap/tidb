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

//! What every coprocessor DAG request of this crate shares: the executor's
//! non-nullable fields.

use tidb_proto::tipb::{ExecType, Executor};

/// Go's default `div_precision_increment`; the field is omitted at this value.
pub const DEFAULT_DIV_PRECISION_INCREMENT: u32 = 4;

/// Go's `&tipb.Executor{Tp: tp, ...}`: the executor fields Go's TiPB
/// declares non-nullable (`gogoproto.nullable = false`) are encoded on every
/// executor, as zero unless set -- `tp` and the two TiFlash fine-grained
/// shuffle settings.
#[must_use]
pub(crate) fn go_executor(tp: ExecType) -> Executor {
    Executor {
        tp: Some(tp as i32),
        fine_grained_shuffle_stream_count: Some(0),
        fine_grained_shuffle_batch_size: Some(0),
        ..Default::default()
    }
}
