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

//! Go `pkg/executor/join/outer_join_probe.go`.

use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_util::copy_selected_rows_with_row_id_func;
use tidb_codec::JoinKeyColumns;
use tidb_sqlkiller::SqlKiller;

use crate::base_join_probe::{
    check_probe_killed, common_init_for_scan_row_table, is_key_matched_mode, new_join_probe,
    BaseJoinProbe, JoinOtherCondition, ProbeContext, ProbeError, ProbeFilter, ProbeV2,
};
use crate::hash_table_v2::{row_address_of, RowIter};
use crate::join_table_meta::KeyMode;
use crate::joiner::JoinType;
use crate::row_table_builder::generate_partition_index;

/// Go outerJoinProbe: batched matched rows, persistent unmatched state,
/// and a post-probe row-table scan when the preserved side is built.
pub struct OuterJoinProbe<'a> {
    base: BaseJoinProbe,
    ctx: ProbeContext<'a>,
    key_serializer: JoinKeyColumns,
    filter: Option<ProbeFilter<'a>>,
    other_condition: Option<JoinOtherCondition<'a>>,
    outer_side_build: bool,
    is_not_matched: Vec<bool>,
    row_iter: Option<RowIter<'a>>,
}

impl<'a> OuterJoinProbe<'a> {
    /// Constructs a left/right outer probe with either build orientation.
    #[must_use]
    pub fn new(
        ctx: ProbeContext<'a>,
        work_id: usize,
        join_type: JoinType,
        key_index: Vec<usize>,
        probe_key_nullable: &[bool],
        right_as_build_side: bool,
        key_serializer: JoinKeyColumns,
        filter: Option<ProbeFilter<'a>>,
        other_condition: Option<JoinOtherCondition<'a>>,
    ) -> Self {
        assert!(matches!(
            join_type,
            JoinType::LeftOuter | JoinType::RightOuter
        ));
        assert_eq!(
            ctx.has_other_condition,
            other_condition.is_some(),
            "outer join residual context and evaluator must agree"
        );
        let outer_side_build = matches!(
            (join_type, right_as_build_side),
            (JoinType::LeftOuter, false) | (JoinType::RightOuter, true)
        );
        Self {
            base: new_join_probe(
                &ctx,
                work_id,
                join_type,
                key_index,
                probe_key_nullable,
                right_as_build_side,
            ),
            ctx,
            key_serializer,
            filter,
            other_condition,
            outer_side_build,
            is_not_matched: Vec::new(),
            row_iter: None,
        }
    }

    fn append_unmatched_probe_rows(&self, output: &mut Chunk, start: usize) {
        let end = self.base.current_probe_row();
        let null_rows = self.is_not_matched[start..end]
            .iter()
            .filter(|&&unmatched| unmatched)
            .count();
        let before = output.num_rows();
        let (probe_used, probe_offset, build_used, build_offset) = if self.ctx.right_as_build_side {
            (&self.ctx.l_used, 0, &self.ctx.r_used, self.ctx.l_used.len())
        } else {
            (&self.ctx.r_used, self.ctx.l_used.len(), &self.ctx.l_used, 0)
        };
        let input = self.base.current_chunk().expect("probe chunk is set");
        for (index, &column) in probe_used.iter().enumerate() {
            let source = input.column(column);
            let mut destination = output.column_mut(probe_offset + index);
            copy_selected_rows_with_row_id_func(
                &mut destination,
                &source,
                &self.is_not_matched,
                start,
                end,
                |row| self.base.used_rows()[row],
            );
        }
        for index in 0..build_used.len() {
            output
                .column_mut(build_offset + index)
                .append_n_nulls(null_rows);
        }
        output.set_num_virtual_rows(before + null_rows);
    }
}

impl ProbeV2 for OuterJoinProbe<'_> {
    fn take_probe_chunk(&mut self) -> Option<Chunk> {
        self.base.take_probe_chunk()
    }

    fn set_chunk_for_probe(&mut self, chunk: Chunk) -> Result<(), ProbeError> {
        self.base
            .set_chunk_for_probe(&self.ctx, chunk, self.filter, &self.key_serializer)?;
        if !self.outer_side_build {
            self.is_not_matched.resize(self.base.chunk_rows(), true);
            self.is_not_matched.fill(true);
            for &row in self.base.spilled_indices() {
                self.is_not_matched[row] = false;
            }
        }
        Ok(())
    }

    fn set_restored_chunk_for_probe(&mut self, chunk: Chunk) -> Result<(), ProbeError> {
        self.base.set_restored_chunk_for_probe(&self.ctx, chunk)?;
        if !self.outer_side_build {
            self.is_not_matched.resize(self.base.chunk_rows(), true);
            self.is_not_matched.fill(true);
            for &row in self.base.spilled_indices() {
                self.is_not_matched[row] = false;
            }
        }
        Ok(())
    }

    fn spill_remaining_probe_chunks(&mut self) -> Result<(), ProbeError> {
        self.base.spill_remaining_probe_chunks(&self.ctx)
    }

    fn is_current_chunk_probe_done(&self) -> bool {
        self.base.is_current_chunk_probe_done()
    }

    fn probe(&mut self, output: &mut Chunk, killer: &SqlKiller) -> Result<(), ProbeError> {
        if output.is_full() {
            return Ok(());
        }
        let (_, remain_cap) = self.base.prepare_for_probe(&self.ctx, output);
        let start = self.base.current_probe_row();
        let outer_side_build = self.outer_side_build;
        if let Some(condition) = &mut self.other_condition {
            condition.chunk.reset();
            if outer_side_build {
                collect_outer_join_candidates::<true, true>(
                    &mut self.base,
                    &self.ctx,
                    &mut self.is_not_matched,
                    &mut condition.chunk,
                    remain_cap,
                    killer,
                )?;
            } else {
                collect_outer_join_candidates::<false, true>(
                    &mut self.base,
                    &self.ctx,
                    &mut self.is_not_matched,
                    &mut condition.chunk,
                    remain_cap,
                    killer,
                )?;
            }
            if condition.chunk.num_rows() > 0 {
                let selected = std::mem::take(self.base.selected_mut());
                *self.base.selected_mut() =
                    (condition.evaluate)(&condition.chunk, selected, Vec::new(), false)?.0;
                for index in 0..self.base.row_index_infos().len() {
                    if self.base.selected_mut()[index] {
                        let info = self.base.row_index_infos()[index];
                        if self.outer_side_build {
                            if let Some(location) = self.base.row_index_locations()[index] {
                                self.ctx
                                    .hash_table
                                    .mark_build_row_matched_at_location(location);
                            } else {
                                self.ctx
                                    .hash_table
                                    .mark_build_row_matched(info.build_row_start);
                            }
                        } else {
                            self.is_not_matched[info.probe_row_index] = false;
                        }
                    }
                }
                self.base.build_result_after_other_condition(
                    &self.ctx,
                    self.ctx.hash_table,
                    output,
                    &condition.chunk,
                );
            }
        } else if outer_side_build {
            collect_outer_join_candidates::<true, false>(
                &mut self.base,
                &self.ctx,
                &mut self.is_not_matched,
                output,
                remain_cap,
                killer,
            )?;
        } else {
            collect_outer_join_candidates::<false, false>(
                &mut self.base,
                &self.ctx,
                &mut self.is_not_matched,
                output,
                remain_cap,
                killer,
            )?;
        }
        if !outer_side_build {
            self.append_unmatched_probe_rows(output, start);
        }
        Ok(())
    }

    fn need_scan_row_table(&self) -> bool {
        self.outer_side_build
    }

    fn init_for_scan_row_table(&mut self) {
        assert!(
            self.outer_side_build,
            "probe-preserved outer join does not scan the build row table"
        );
        self.row_iter = Some(common_init_for_scan_row_table(
            self.ctx.hash_table,
            self.base.work_id(),
            self.ctx.concurrency,
        ));
    }

    fn is_scan_row_table_done(&self) -> bool {
        self.row_iter
            .as_ref()
            .expect("scan row table before init")
            .is_end()
    }

    fn scan_row_table(&mut self, output: &mut Chunk, killer: &SqlKiller) -> Result<(), ProbeError> {
        assert!(
            self.outer_side_build,
            "probe-preserved outer join does not scan the build row table"
        );
        if output.is_full() {
            return Ok(());
        }
        let before = output.num_rows();
        let inserted = self
            .base
            .scan_build_rows(&self.ctx, self.row_iter.as_mut(), false, output, killer)?;
        let (probe_used, offset) = if self.ctx.right_as_build_side {
            (&self.ctx.l_used, 0)
        } else {
            (&self.ctx.r_used, self.ctx.l_used.len())
        };
        for index in 0..probe_used.len() {
            output.column_mut(offset + index).append_n_nulls(inserted);
        }
        output.set_num_virtual_rows(before + inserted);
        Ok(())
    }

    fn reset_probe(&mut self) {
        self.row_iter = None;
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

// Go budgets every lookup/advance on a preserved probe side, but only matches
// when the preserved side is built. That leaves room for deferred NULL rows.
// Const-specialize the two Go probe methods, their residual/no-residual
// callers, and the table's physical key representation so those mode checks do
// not run for every chain candidate.
#[inline(always)]
fn collect_outer_join_candidates<const OUTER_SIDE_BUILD: bool, const RESIDUAL: bool>(
    base: &mut BaseJoinProbe,
    ctx: &ProbeContext<'_>,
    is_not_matched: &mut [bool],
    output: &mut Chunk,
    remain_cap: usize,
    killer: &SqlKiller,
) -> Result<(), ProbeError> {
    match ctx.meta.key_mode {
        KeyMode::OneInt64 => {
            collect_outer_join_candidates_mode::<OUTER_SIDE_BUILD, RESIDUAL, true, false>(
                base,
                ctx,
                is_not_matched,
                output,
                remain_cap,
                killer,
            )
        }
        KeyMode::FixedSerializedKey => {
            collect_outer_join_candidates_mode::<OUTER_SIDE_BUILD, RESIDUAL, false, false>(
                base,
                ctx,
                is_not_matched,
                output,
                remain_cap,
                killer,
            )
        }
        KeyMode::VariableSerializedKey => {
            collect_outer_join_candidates_mode::<OUTER_SIDE_BUILD, RESIDUAL, false, true>(
                base,
                ctx,
                is_not_matched,
                output,
                remain_cap,
                killer,
            )
        }
    }
}

#[inline(always)]
fn collect_outer_join_candidates_mode<
    const OUTER_SIDE_BUILD: bool,
    const RESIDUAL: bool,
    const INTEGER_KEY: bool,
    const VARIABLE_KEY: bool,
>(
    base: &mut BaseJoinProbe,
    ctx: &ProbeContext<'_>,
    is_not_matched: &mut [bool],
    output: &mut Chunk,
    mut remain_cap: usize,
    killer: &SqlKiller,
) -> Result<(), ProbeError> {
    let was_incomplete = output.is_in_complete_chunk();
    output.set_num_virtual_rows(output.num_rows());
    output.set_in_complete_chunk(true);
    while remain_cap > 0 && !base.is_current_chunk_probe_done() {
        let probe_row = base.current_probe_row();
        let header = base.matched_rows_headers()[probe_row];
        if header == 0 {
            base.finish_lookup_current_probe_row();
            base.set_current_probe_row(probe_row + 1);
        } else {
            let hash = base.matched_rows_hash_value()[probe_row];
            let hash_tag_value = ctx.tag_helper.get_tagged_value(hash);
            let partition =
                generate_partition_index(hash, ctx.partition_mask_offset)
                    as usize;
            let table = ctx.hash_table.sub_table(partition);
            let address = row_address_of(&ctx.tag_helper, header);
            let (build_row, next, location) =
                ctx.hash_table.row_bytes_and_next_in_sub_table_with_tag(
                    table,
                    partition,
                    address,
                    hash_tag_value,
                );
            if is_key_matched_mode::<INTEGER_KEY, VARIABLE_KEY>(
                &base.serialized_keys()[probe_row],
                build_row,
                ctx.meta,
            ) {
                // Go `outerJoinProbe.probeFor{Inner,Outer}SideBuild`'s
                // `addJoinedRow`.
                base.add_joined_row();
                base.append_build_row_to_cached_build_rows_v1_with_location(
                    ctx,
                    ctx.hash_table,
                    probe_row,
                    address,
                    Some(location),
                    output,
                    0,
                    RESIDUAL,
                );
                if !RESIDUAL {
                    if OUTER_SIDE_BUILD {
                        ctx.hash_table.mark_build_row_matched_at_location(location);
                    } else {
                        is_not_matched[probe_row] = false;
                    }
                }
                base.record_matched_row_for_current_probe_row();
                if OUTER_SIDE_BUILD {
                    remain_cap -= 1;
                }
            } else {
                base.record_probe_collision();
            }
            base.set_matched_rows_header(probe_row, next);
        }
        if !OUTER_SIDE_BUILD {
            remain_cap -= 1;
        }
    }
    let result = check_probe_killed(killer);
    if result.is_ok() {
        base.finish_current_lookup_loop(ctx, ctx.hash_table, output);
    }
    output.set_in_complete_chunk(was_incomplete);
    result
}
