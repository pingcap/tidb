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

use super::{ExecError, MergeJoinBuild, MergeJoinExec, MergeJoinTable};
use crate::join::tests::{eq_on, in_eq_residual, join_of, run, schema_of, NoColumns, RowSource};
use crate::join::JoinKind;
use crate::joiner::{new_joiner, JoinType, JoinerChunkSizes};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_datatype::Datum;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::builtin_compare::get_cmp_function;
use tidb_expr::expression::Expression;
use tidb_vardef::OomAction;
use tidb_variable::mem_quota::StatementMemory;

const CHUNK: usize = 1024;

/// A merge join over two sources of `width` integer columns, built as Go
/// `buildMergeJoin` does.
struct Merge {
    join_type: JoinType,
    /// The key pairs, as column offsets of the left and the right side.
    keys: Vec<(usize, usize)>,
    desc: bool,
    other_conditions: Vec<Expression>,
    outer_filters: Vec<Expression>,
    memory: StatementMemory,
}

impl Merge {
    fn on(join_type: JoinType, keys: &[(usize, usize)]) -> Self {
        Self {
            join_type,
            keys: keys.to_vec(),
            desc: false,
            other_conditions: Vec::new(),
            outer_filters: Vec::new(),
            memory: StatementMemory::default(),
        }
    }

    fn rows(self, left: Vec<Vec<Datum>>, right: Vec<Vec<Datum>>, width: usize) -> MergeJoinExec<NoColumns> {
        self.children([Box::new(RowSource::new(left, width)), Box::new(RowSource::new(right, width))], width)
    }

    fn children(self, children: [Box<dyn Executor>; 2], width: usize) -> MergeJoinExec<NoColumns> {
        let output_width = match self.join_type {
            JoinType::SemiJoin | JoinType::AntiSemiJoin => width,
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => width + 1,
            _ => 2 * width,
        };
        let key = |child: usize, offset: usize| {
            Expression::Column(children[child].schema().columns[offset].clone())
        };
        let left_keys: Vec<_> = self.keys.iter().map(|&(left, _)| key(0, left)).collect();
        let right_keys: Vec<_> = self.keys.iter().map(|&(_, right)| key(1, right)).collect();
        let compare_funcs =
            left_keys.iter().zip(&right_keys).map(|(left, right)| get_cmp_function(left, right)).collect();
        let inner_is_left = self.join_type == JoinType::RightOuter;
        let joiner = new_joiner(
            NoColumns,
            self.join_type,
            inner_is_left,
            &vec![Datum::Null; width],
            self.other_conditions,
            children[0].ret_field_types(),
            children[1].ret_field_types(),
            None,
            false,
            JoinerChunkSizes { vectorized: true, init_chunk_size: CHUNK, max_chunk_size: CHUNK },
        );
        let (left_filters, right_filters) =
            if inner_is_left { (Vec::new(), self.outer_filters) } else { (self.outer_filters, Vec::new()) };
        let left_table = MergeJoinTable::new(0, left_keys, left_filters);
        let right_table = MergeJoinTable::new(1, right_keys, right_filters);
        let (inner_table, outer_table) =
            if inner_is_left { (left_table, right_table) } else { (right_table, left_table) };
        MergeJoinExec::new(MergeJoinBuild {
            meta: ExecutorMeta::new(schema_of(output_width), 1, CHUNK, CHUNK),
            children,
            compare_funcs,
            joiner,
            is_outer_join: !matches!(
                self.join_type,
                JoinType::Inner | JoinType::SemiJoin | JoinType::AntiSemiJoin
            ),
            desc: self.desc,
            inner_table,
            outer_table,
            ctx: NoColumns,
            memory: self.memory,
            vectorized: true,
            runtime_stats: None,
        })
    }
}

/// The kinds both the merge and the hash join test compare.
const OUTER_KINDS: [(JoinType, JoinKind); 3] = [
    (JoinType::Inner, JoinKind::Inner),
    (JoinType::LeftOuter, JoinKind::Left),
    (JoinType::RightOuter, JoinKind::Right),
];

/// What the statement wrote to spill files at most.
fn spilled_bytes(memory: &StatementMemory) -> i64 {
    memory.stmt_disk_tracker().max_consumed()
}

/// The same fixture shape as the hash differential test -- duplicate keys
/// on both sides, keys present on one side only, and NULL keys -- but
/// SORTED, because that is the promise a merge join is given.
///
/// NULLs sort first, which is where a key-ordered read puts them, so this
/// is a stream a real ordered scan could produce.
fn sorted_fixture(n: i64, modulus: i64, nulls: bool) -> Vec<Vec<Datum>> {
    let mut rows: Vec<Vec<Datum>> = (0..n)
        .map(|i| {
            let key = if nulls && i % 11 == 10 {
                Datum::Null
            } else {
                Datum::Int(i % modulus)
            };
            vec![key, Datum::Int(i)]
        })
        .collect();
    rows.sort_by_key(|row| match row[0] {
        Datum::Null => (0, 0),
        Datum::Int(key) => (1, key),
        _ => unreachable!("the fixture builds only NULLs and ints"),
    });
    rows
}

fn large_duplicate_group_merge(memory: StatementMemory) -> MergeJoinExec<NoColumns> {
    let left = vec![vec![Datum::Int(1), Datum::Int(0)]];
    let right = (0..5000).map(|value| vec![Datum::Int(1), Datum::Int(value)]).collect();
    Merge { memory, ..Merge::on(JoinType::Inner, &[(0, 0)]) }.rows(left, right, 2)
}

/// A multiset comparison: the merge path emits in KEY order and the hash
/// path in OUTER-ROW order, so the two agree on rows without agreeing on
/// their sequence. That difference is the algorithm, not a bug -- Go's
/// merge join reorders the result the same way, which is why its plans
/// still carry a `Sort` above when the query asked for one.
pub(crate) fn as_multiset(mut rows: Vec<Vec<i64>>) -> Vec<Vec<i64>> {
    rows.sort_unstable();
    rows
}

/// The merge path must produce the same ROWS as the hash path for every
/// join kind, over sorted data with duplicate keys on BOTH sides (the
/// group-by-group cross product), keys matched on neither side, and NULL
/// keys (which must match nothing, not even each other).
#[test]
fn merge_path_matches_the_hash_path_row_for_row() {
    for (join_type, kind) in OUTER_KINDS {
        let left = sorted_fixture(200, 7, true);
        let right = sorted_fixture(200, 5, true);
        let mut merged = Merge::on(join_type, &[(0, 0)]).rows(left.clone(), right.clone(), 2);
        let mut hashed = join_of(kind, vec![eq_on(0, 0, 2)], left, right, 2);
        assert!(hashed.is_hash_join());
        assert_eq!(as_multiset(run(&mut merged)), as_multiset(run(&mut hashed)), "{kind:?}");
    }
}

/// A residual conjunct still filters the pairs a matched group produces,
/// and an outer row every pair rejects is still emitted NULL-padded --
/// the rule `emit_outer_row` owns for all three strategies.
#[test]
fn residual_conditions_still_filter_merged_groups() {
    let left = sorted_fixture(150, 7, false);
    let right = sorted_fixture(150, 5, false);
    let mut merged = Merge { other_conditions: vec![eq_on(1, 1, 2)], ..Merge::on(JoinType::LeftOuter, &[(0, 0)]) }
        .rows(left.clone(), right.clone(), 2);
    let mut hashed = join_of(JoinKind::Left, vec![eq_on(0, 0, 2), eq_on(1, 1, 2)], left, right, 2);
    assert_eq!(as_multiset(run(&mut merged)), as_multiset(run(&mut hashed)));
}

/// An outer row its own filter refuses is emitted unmatched, without looking
/// at the inner rows of its key (Go `filtersSelected`).
#[test]
fn an_outer_filter_refuses_matches_not_rows() {
    let filter = eq_on(0, 1, 0);
    let left = vec![
        vec![Datum::Int(1), Datum::Int(1)],
        vec![Datum::Int(1), Datum::Int(7)],
        vec![Datum::Int(2), Datum::Int(2)],
        vec![Datum::Int(3), Datum::Int(3)],
    ];
    let right = vec![vec![Datum::Int(1), Datum::Int(5)], vec![Datum::Int(2), Datum::Int(6)]];
    let mut merged = Merge { outer_filters: vec![filter], ..Merge::on(JoinType::LeftOuter, &[(0, 0)]) }
        .rows(left, right, 2);
    assert_eq!(
        run(&mut merged),
        [[1, 1, 1, 5], [1, 7, -1, -1], [2, 2, 2, 6], [3, 3, -1, -1]]
    );
}

/// A DESCENDING merge reads both sides high to low, and must find the
/// same matches: `PhysicalMergeJoin.Desc` reverses the comparison, not
/// the semantics.
#[test]
fn a_descending_merge_finds_the_same_matches() {
    for (join_type, kind) in OUTER_KINDS {
        for composite in [false, true] {
            let mut left = sorted_fixture(120, 7, true);
            let mut right = sorted_fixture(120, 5, true);
            left.reverse();
            right.reverse();
            // Key positions belong to each side's own schema.
            for row in &mut right {
                row.swap(0, 1);
            }
            let mut conditions = vec![eq_on(0, 1, 2)];
            let mut keys = vec![(0, 1)];
            if composite {
                conditions.push(eq_on(1, 0, 2));
                keys.push((1, 0));
            }
            let mut merged = Merge { desc: true, ..Merge::on(join_type, &keys) }.rows(left.clone(), right.clone(), 2);
            let mut hashed = join_of(kind, conditions, left, right, 2);
            assert_eq!(
                as_multiset(run(&mut merged)),
                as_multiset(run(&mut hashed)),
                "{kind:?}, composite={composite}"
            );
        }
    }
}

/// One empty side: an inner join produces nothing, and an outer join
/// still emits every preserved row NULL-padded. This is the arm where a
/// merge loop most easily stops early.
#[test]
fn an_empty_side_still_emits_the_preserved_rows() {
    for (join_type, expected) in [(JoinType::Inner, 0), (JoinType::LeftOuter, 30), (JoinType::RightOuter, 0)] {
        let left = sorted_fixture(30, 7, false);
        let mut merged = Merge::on(join_type, &[(0, 0)]).rows(left, Vec::new(), 2);
        assert_eq!(run(&mut merged).len(), expected, "{join_type:?}");
    }
}

/// A group larger than one chunk must still be one group: the merge
/// collects a whole run of equal keys before joining it, so a 3000-row
/// group spanning several source chunks fans out completely.
#[test]
fn a_group_spanning_chunks_is_still_one_group() {
    // The run begins and ends inside its chunks. Transferring a whole
    // unselected child chunk would incorrectly include either boundary row.
    let mut large = vec![vec![Datum::Int(0), Datum::Int(-1)]];
    large.extend((0..3000).map(|i| vec![Datum::Int(1), Datum::Int(i)]));
    large.push(vec![Datum::Int(2), Datum::Int(-1)]);
    let small = vec![vec![Datum::Int(1), Datum::Int(0)]; 3];
    for (left, right) in [(large.clone(), small.clone()), (small, large)] {
        let mut merged = Merge::on(JoinType::Inner, &[(0, 0)]).rows(left, right, 2);
        let rows = run(&mut merged);
        assert_eq!(rows.len(), 9000);
        assert!(rows.iter().all(|row| row[0] == 1 && row[2] == 1));
    }
}

/// Go keeps a current inner chunk outside the spillable row container and
/// only transfers completed chunks when an equal-key run crosses a chunk
/// boundary. A unique-key inner stream must therefore not perform one
/// RowContainer add/reset cycle per row.
#[test]
fn a_single_row_inner_group_uses_child_until_chunk_boundary() {
    let left: Vec<Vec<Datum>> = (0..3000)
        .map(|i| vec![Datum::Int(i), Datum::Int(i)])
        .collect();
    let right = left.clone();
    let mut merged = Merge::on(JoinType::Inner, &[(0, 0)]).rows(left, right, 2);
    merged.open().unwrap();
    let mut req = merged.new_chunk();
    let chunk_rows = merged.max_chunk_size();
    req.set_required_rows((chunk_rows - 1) as isize, chunk_rows);
    merged.next(&mut req).unwrap();
    assert_eq!(req.num_rows(), chunk_rows - 1);
    assert_eq!(merged.inner_container_chunks(), 0);
    // Go must retain even a unique final key before fetching the next
    // chunk: only that fetch tells it whether the same key continues.
    req.set_required_rows(1, chunk_rows);
    merged.next(&mut req).unwrap();
    assert_eq!(req.get_row(0).get_int64(0), (chunk_rows - 1) as i64);
    assert_eq!(merged.inner_container_chunks(), 1);
    merged.next(&mut req).unwrap();
    assert_eq!(req.get_row(0).get_int64(0), chunk_rows as i64);
    assert_eq!(merged.inner_container_chunks(), 0);
    merged.close().unwrap();
}

/// The OUTER side is a stream, not a second materialized equal-key group.
/// A duplicate run larger than the statement quota must reuse the small
/// installed INNER group one row at a time instead of being cancelled or
/// spilled as another build side.
#[test]
fn a_large_outer_duplicate_run_remains_streaming() {
    for join_type in [JoinType::LeftOuter, JoinType::RightOuter] {
        let rows = |count| (0..count).map(|value| vec![Datum::Int(1), Datum::Int(value)]).collect();
        let (left, right) =
            if join_type == JoinType::LeftOuter { (rows(5000), rows(3)) } else { (rows(3), rows(5000)) };
        let memory = StatementMemory::new(64 * 1024, OomAction::Cancel, 1);
        let mut merged = Merge { memory: memory.clone(), ..Merge::on(join_type, &[(0, 0)]) }.rows(left, right, 2);
        assert_eq!(run(&mut merged).len(), 15_000, "{join_type:?}");
        assert_eq!(spilled_bytes(&memory), 0, "{join_type:?}");
    }
}

/// Go `fetchNextOuterGroup`: "we just push the requiredRows down when it's
/// outer join and has no filter": each outer row then yields one row at least.
#[test]
fn an_outer_join_without_filters_reads_only_the_required_rows() {
    let rows = || (0..3000).map(|value| vec![Datum::Int(value), Datum::Int(value)]).collect::<Vec<_>>();
    let read_after_one = |merge: Merge| {
        let read_rows = Arc::new(AtomicUsize::new(0));
        let outer = RowSource::counting(rows(), 2, Arc::clone(&read_rows));
        let mut join = merge.children([Box::new(outer), Box::new(RowSource::new(rows(), 2))], 2);
        join.open().unwrap();
        let mut req = join.new_chunk();
        req.set_required_rows(3, CHUNK);
        join.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 3);
        join.close().unwrap();
        read_rows.load(Ordering::SeqCst)
    };
    assert_eq!(read_after_one(Merge::on(JoinType::LeftOuter, &[(0, 0)])), 3);
    assert_eq!(read_after_one(Merge::on(JoinType::Inner, &[(0, 0)])), CHUNK);
    let filtered = Merge { outer_filters: vec![eq_on(0, 1, 0)], ..Merge::on(JoinType::LeftOuter, &[(0, 0)]) };
    assert_eq!(read_after_one(filtered), CHUNK);
}

/// Go `TestMergeJoinInDisk`: one equal-key inner group may span many
/// chunks, so it must move to the row-container spill file instead of
/// cancelling the statement or retaining every datum row in memory.
#[test]
fn a_large_duplicate_group_spills_and_matches_the_unspilled_result() {
    let roomy = StatementMemory::default();
    let expected = run(&mut large_duplicate_group_merge(roomy.clone()));
    assert_eq!(spilled_bytes(&roomy), 0);
    assert_eq!(expected.len(), 5000);

    let tight = StatementMemory::new(64 * 1024, OomAction::Cancel, 1);
    let actual = run(&mut large_duplicate_group_merge(tight.clone()));
    assert!(spilled_bytes(&tight) > 0, "the merge inner group must actually reach disk");
    assert_eq!(actual, expected);
}

/// A spilled group is read again from its start for each outer row, across
/// result chunks smaller than it, and ends in the child's own chunk.
#[test]
fn a_spilled_group_is_read_once_per_outer_row() {
    let left = (0..3).map(|value| vec![Datum::Int(1), Datum::Int(value)]).collect::<Vec<_>>();
    let right = (0..5000)
        .map(|value| vec![Datum::Int(1), Datum::Int(value)])
        .chain([vec![Datum::Int(2), Datum::Int(0)]])
        .collect::<Vec<_>>();
    let memory = StatementMemory::new(64 * 1024, OomAction::Cancel, 1);
    let mut join =
        Merge { memory: memory.clone(), ..Merge::on(JoinType::Inner, &[(0, 0)]) }.rows(left, right, 2);
    join.open().unwrap();
    let mut req = join.new_chunk();
    let mut pairs = Vec::new();
    loop {
        req.set_required_rows(700, CHUNK);
        join.next(&mut req).unwrap();
        if req.num_rows() == 0 {
            break;
        }
        pairs.extend((0..req.num_rows()).map(|row| (req.get_row(row).get_int64(1), req.get_row(row).get_int64(3))));
    }
    join.close().unwrap();
    assert!(spilled_bytes(&memory) > 0);
    let expected: Vec<_> = (0..3).flat_map(|left| (0..5000).map(move |right| (left, right))).collect();
    assert_eq!(pairs, expected);
}

/// A spilled cross product is still a streaming executor result: one
/// `Next` honors the parent's `required_rows` instead of recreating the
/// whole disk-backed group as one oversized output chunk.
#[test]
fn spilled_merge_cross_product_honors_required_rows() {
    let memory = StatementMemory::new(64 * 1024, OomAction::Cancel, 1);
    let mut join = large_duplicate_group_merge(memory.clone());
    join.open().unwrap();
    let mut req = join.new_chunk();
    req.set_required_rows(137, 1024);
    let mut rows = 0;
    let mut batches = 0;
    loop {
        join.next(&mut req).unwrap();
        if req.num_rows() == 0 {
            break;
        }
        assert!(req.num_rows() <= 137, "batch had {} rows", req.num_rows());
        rows += req.num_rows();
        batches += 1;
    }
    assert_eq!(rows, 5000);
    assert!(batches > 1);
    join.close().unwrap();
    assert!(spilled_bytes(&memory) > 0);
}

/// A RIGHT join flips the inner authority to the left child. The same
/// spill path must preserve left-then-right output ordering and the full
/// duplicate fanout.
#[test]
fn right_merge_spills_its_left_inner_group() {
    let left: Vec<Vec<Datum>> = (0..5000)
        .map(|value| vec![Datum::Int(1), Datum::Int(value)])
        .collect();
    let right = vec![vec![Datum::Int(1), Datum::Int(0)]];
    let make = |memory: &StatementMemory| {
        Merge { memory: memory.clone(), ..Merge::on(JoinType::RightOuter, &[(0, 0)]) }
            .rows(left.clone(), right.clone(), 2)
    };
    let expected = run(&mut make(&StatementMemory::default()));
    let tight = StatementMemory::new(64 * 1024, OomAction::Cancel, 1);
    let actual = run(&mut make(&tight));
    assert!(spilled_bytes(&tight) > 0);
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 5000);
    assert_eq!(actual[0], vec![1, 0, 1, 0]);
    assert_eq!(actual[4999], vec![1, 4999, 1, 0]);
}

/// `tidb_enable_tmp_storage_on_oom=OFF` keeps the session cancellation at
/// the head of the action chain, so the same group returns errno 8175
/// instead of creating a spill file.
#[test]
fn merge_group_respects_the_tmp_storage_gate() {
    let memory =
        StatementMemory::new(64 * 1024, OomAction::Cancel, 1).with_tmp_storage_on_oom(false);
    let mut join = large_duplicate_group_merge(memory.clone());
    join.open().unwrap();
    let mut req = join.new_chunk();
    let error = join
        .next(&mut req)
        .expect_err("the disabled spill gate must enforce the quota");
    assert!(matches!(error, ExecError::MemoryExceedForQuery { .. }));
    assert_eq!(spilled_bytes(&memory), 0);
    assert!(join.inner_table.spill_action.is_none());
    join.close().unwrap();
}

/// The merge group action is statement-scoped. Closing the join must
/// remove that exact action and restore its cancellation fallback.
#[test]
fn merge_close_unbinds_its_spill_action() {
    let memory = StatementMemory::new(64 * 1024, OomAction::Cancel, 1);
    let mut join = large_duplicate_group_merge(memory.clone());
    join.open().unwrap();
    let mut req = join.new_chunk();
    join.next(&mut req).unwrap();
    let action = join
        .inner_table
        .spill_action
        .clone()
        .expect("merge inner group registers a spill action");
    let head = memory
        .session_tracker()
        .get_fallback_for_test(false)
        .expect("session action chain");
    assert!(Arc::ptr_eq(&head, &action));

    join.close().unwrap();
    assert_eq!(join.mem_tracker.bytes_consumed(), 0);

    let mut current = memory.session_tracker().get_fallback_for_test(false);
    while let Some(candidate) = current {
        assert!(!Arc::ptr_eq(&candidate, &action));
        current = candidate.get_fallback();
    }
}

/// Go `MergeJoinExec` runs `LeftOuterSemiJoin`/`AntiLeftOuterSemiJoin`
/// through the same `Joiner` as every other kind (`merge_join.go:381,396`):
/// a `PhysicalMergeJoin` the planner chose for them must execute as a merge
/// join, with `hasNull` carried across the inner group per outer row and
/// `OnMissMatch(false, ...)` for an outer group with no inner group.
#[test]
fn merge_join_executes_the_marker_kinds() {
    for (join_type, expected) in [
        (
            JoinType::LeftOuterSemiJoin,
            vec![vec![1, -1, -1], vec![2, 3, 1], vec![3, 9, 0], vec![4, 4, 0]],
        ),
        (
            JoinType::AntiLeftOuterSemiJoin,
            vec![vec![1, -1, -1], vec![2, 3, 0], vec![3, 9, 1], vec![4, 4, 1]],
        ),
    ] {
        // Sorted on the key. Key 1: the IN equality is UNKNOWN -> NULL.
        // Key 2: a definite match. Key 3: an inner group whose IN equality
        // is definitely false -> hard miss. Key 4: no inner group at all.
        let left = vec![
            vec![Datum::Int(1), Datum::Null],
            vec![Datum::Int(2), Datum::Int(3)],
            vec![Datum::Int(3), Datum::Int(9)],
            vec![Datum::Int(4), Datum::Int(4)],
        ];
        let right = vec![
            vec![Datum::Int(1), Datum::Int(5)],
            vec![Datum::Int(2), Datum::Int(3)],
            vec![Datum::Int(3), Datum::Int(8)],
        ];
        let mut join =
            Merge { other_conditions: vec![in_eq_residual(1, 1, 2)], ..Merge::on(join_type, &[(0, 0)]) }
                .rows(left, right, 2);
        assert_eq!(run(&mut join), expected, "{join_type:?}");
    }
}
