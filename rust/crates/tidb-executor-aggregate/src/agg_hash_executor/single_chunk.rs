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

//! Decide on the first Next, when the actual amount of input is known.
//! A short chunk alone does not imply EOF.

use super::{Chunk, Columns, ExecError, HashAggExec, Tracker};
use std::sync::Arc;

#[derive(Default)]
pub(super) struct Lookahead {
    chunks: std::vec::IntoIter<Chunk>,
}

impl Lookahead {
    // The regular serial reader and parallel fetcher each charge the
    // size change of their buffer. Remove the temporary charge on transfer.
    pub(super) fn replay(
        &mut self,
        dst: &mut Chunk,
        tracker: &Arc<Tracker>,
    ) -> Result<bool, ExecError> {
        let Some(chunk) = self.chunks.next() else {
            return Ok(false);
        };
        tracker.consume(-chunk.memory_usage())?;
        *dst = chunk;
        Ok(true)
    }
}

impl<C: Columns + Send + Sync + 'static> HashAggExec<C> {
    /// Called only for grouped FIRST_ROW functions whose partial aggregate
    /// has the same inputs and final output as its complete form.
    pub fn enable_single_chunk_first_row(&mut self) {
        if !self.is_unparallel_exec && !self.has_distinct && !self.group_by_items.is_empty() {
            self.lookahead = Some(Lookahead::default());
        }
    }

    pub(super) fn choose_first_row_path(&mut self) -> Result<(), ExecError> {
        if self.lookahead.is_none() || self.is_unparallel_exec || self.parallel_exec_valid {
            return Ok(());
        }
        let mut chunks = Vec::with_capacity(2);
        let mut eof = false;
        while chunks.len() < 2 {
            self.memory.check()?;
            let mut input = Chunk::new(&self.child_field_types, 0, self.meta.max_chunk_size());
            self.stmt_child().next(&mut input)?;
            if input.num_rows() == 0 {
                eof = true;
                break;
            }
            self.mem_tracker.consume(input.memory_usage())?;
            let full = input.is_full();
            chunks.push(input);
            // A full batch can start the pipeline without a second read.
            if full {
                break;
            }
        }
        // Apply must distinguish a real singleton from a default row on
        // empty input. Recompute this on every open, before moving the prefix.
        let empty = chunks.is_empty();
        self.lookahead = Some(Lookahead {
            chunks: chunks.into_iter(),
        });
        if eof {
            self.is_child_return_empty = empty;
            self.is_unparallel_exec = true;
            self.init_for_unparallel_exec()?;
            self.is_child_drained = true;
            Ok(())
        } else {
            self.init_for_parallel_exec()
        }
    }

    pub(super) fn clear_lookahead(&mut self) {
        if let Some(prefix) = &mut self.lookahead {
            *prefix = Lookahead::default();
            if !self.parallel_exec_valid && !self.is_unparallel_exec {
                // A child or quota error can precede either initialization.
                self.mem_tracker.replace_bytes_used_for_cleanup(0);
            }
        }
    }
}
