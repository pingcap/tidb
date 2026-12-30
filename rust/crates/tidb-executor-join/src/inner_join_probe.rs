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

//! Go `pkg/executor/join/inner_join_probe.go`.

use tidb_chunk::chunk::Chunk;
use tidb_codec::JoinKeyColumns;
use tidb_sqlkiller::SqlKiller;

use crate::base_join_probe::{
    check_probe_killed, new_join_probe, BaseJoinProbe, JoinOtherCondition, ProbeContext, ProbeError, ProbeFilter,
    ProbeV2, BATCH_BUILD_ROW_SIZE,
};
use tidb_planner_core_base::JoinType;

/// V2 inner join: equality candidates, batch residual evaluation, late output reconstruction.
pub struct InnerJoinProbe<'a> {
    base: BaseJoinProbe,
    ctx: ProbeContext<'a>,
    key_serializer: JoinKeyColumns,
    filter: Option<ProbeFilter<'a>>,
    other_condition: Option<JoinOtherCondition<'a>>,
}

impl<'a> InnerJoinProbe<'a> {
    /// Constructs a probe for one worker of an inner v2 join.
    #[must_use]
    pub fn new(
        ctx: ProbeContext<'a>,
        work_id: usize,
        key_index: Vec<usize>,
        probe_key_nullable: &[bool],
        right_as_build_side: bool,
        key_serializer: JoinKeyColumns,
        filter: Option<ProbeFilter<'a>>,
        other_condition: Option<JoinOtherCondition<'a>>,
    ) -> Self {
        assert_eq!(
            ctx.has_other_condition,
            other_condition.is_some(),
            "inner join residual context and evaluator must agree"
        );
        let base = new_join_probe(
            &ctx,
            work_id,
            JoinType::Inner,
            key_index,
            probe_key_nullable,
            right_as_build_side,
        );
        Self {
            base,
            ctx,
            key_serializer,
            filter,
            other_condition,
        }
    }

    /// Provides read-only access to the shared base for probe diagnostics.
    #[must_use]
    pub const fn base(&self) -> &BaseJoinProbe {
        &self.base
    }
}

impl ProbeV2 for InnerJoinProbe<'_> {
    fn set_restored_chunk_for_probe(&mut self, chunk: Chunk) -> Result<(), ProbeError> {
        self.base.set_restored_chunk_for_probe(&self.ctx, chunk)
    }

    fn spill_remaining_probe_chunks(&mut self) -> Result<(), ProbeError> {
        self.base.spill_remaining_probe_chunks(&self.ctx)
    }

    fn take_probe_chunk(&mut self) -> Option<Chunk> {
        self.base.take_probe_chunk()
    }

    fn set_chunk_for_probe(&mut self, chunk: Chunk) -> Result<(), ProbeError> {
        self.base
            .set_chunk_for_probe(&self.ctx, chunk, self.filter, &self.key_serializer)
    }

    fn is_current_chunk_probe_done(&self) -> bool {
        self.base.is_current_chunk_probe_done()
    }

    fn probe(&mut self, joined_chk: &mut Chunk, killer: &SqlKiller) -> Result<(), ProbeError> {
        if joined_chk.is_full() {
            return Ok(());
        }
        let (_, remain_cap) = self.base.prepare_for_probe(&self.ctx, joined_chk);
        if let Some(condition) = &mut self.other_condition {
            condition.chunk.reset();
            collect_inner_join_candidates(
                &mut self.base,
                &self.ctx,
                &mut condition.chunk,
                remain_cap,
                true,
                killer,
            )?;
            if condition.chunk.num_rows() > 0 {
                let selected = std::mem::take(self.base.selected_mut());
                *self.base.selected_mut() =
                    (condition.evaluate)(&condition.chunk, selected, Vec::new(), false)?.0;
                self.base.build_result_after_other_condition(
                    &self.ctx,
                    self.ctx.hash_table,
                    joined_chk,
                    &condition.chunk,
                );
            }
        } else {
            collect_inner_join_candidates(
                &mut self.base,
                &self.ctx,
                joined_chk,
                remain_cap,
                false,
                killer,
            )?;
        }
        Ok(())
    }

    fn need_scan_row_table(&self) -> bool {
        false
    }

    fn init_for_scan_row_table(&mut self) {
        panic!("inner join does not scan the build row table")
    }

    fn is_scan_row_table_done(&self) -> bool {
        panic!("inner join does not scan the build row table")
    }

    fn scan_row_table(
        &mut self,
        _joined_chk: &mut Chunk,
        _killer: &SqlKiller,
    ) -> Result<(), ProbeError> {
        panic!("inner join does not scan the build row table")
    }

    fn reset_probe(&mut self) {
        self.base.reset_probe(&self.ctx);
    }

    fn reset_probe_collision(&mut self) {
        self.base.reset_probe_collision();
    }

    fn get_probe_collision(&self) -> u64 {
        self.base.get_probe_collision()
    }

    fn take_joined_rows(&mut self) -> i64 {
        self.base.take_joined_rows()
    }
}

fn collect_inner_join_candidates(
    base: &mut BaseJoinProbe,
    ctx: &ProbeContext<'_>,
    joined_chk: &mut Chunk,
    mut remain_cap: usize,
    for_other_condition: bool,
    killer: &SqlKiller,
) -> Result<(), ProbeError> {
    let was_incomplete = joined_chk.is_in_complete_chunk();
    joined_chk.set_num_virtual_rows(joined_chk.num_rows());
    joined_chk.set_in_complete_chunk(true);

    while remain_cap > 0 && !base.is_current_chunk_probe_done() {
        remain_cap -= base.collect_inner_candidate_batch(ctx, remain_cap);
        if base.next_cached_build_row_index() == BATCH_BUILD_ROW_SIZE {
            base.batch_construct_build_rows(
                ctx,
                ctx.hash_table,
                joined_chk,
                0,
                for_other_condition,
            );
        }
    }

    let result = check_probe_killed(killer);
    if result.is_ok() {
        base.finish_current_lookup_loop(ctx, ctx.hash_table, joined_chk);
    }
    joined_chk.set_in_complete_chunk(was_incomplete);
    result
}
