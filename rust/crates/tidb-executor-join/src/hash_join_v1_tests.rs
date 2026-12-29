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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::Datum;
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::expression::Expression;
use tidb_vardef::OomAction;
use tidb_variable::mem_quota::StatementMemory;

use super::{HashJoinCtxV1, HashJoinKeys, HashJoinV1Build, HashJoinV1Exec, ProbeJoiners};
use crate::joiner::{new_joiner, JoinType, JoinerChunkSizes};
use crate::test_kit::{
    as_multiset, compare_on, eq_on, equal_keys, fixture, in_eq_residual, long, nested_loop, run, schema_of, NoColumns,
    RowSource, CHUNK,
};

/// A version 1 hash join of two sources of `width` integer columns, built as
/// Go `buildHashJoinFromChildExecs` does.
pub(crate) struct HashJoin {
    join_type: JoinType,
    /// The key pairs, as column offsets of the left and the right side.
    keys: Vec<(usize, usize)>,
    is_null_eq: Vec<bool>,
    /// The null-aware key pairs of a `NOT IN`.
    na_keys: Vec<(usize, usize)>,
    use_outer_to_build: bool,
    /// Which side an inner join builds on.
    inner_is_left: bool,
    other_conditions: Vec<Expression>,
    left_conditions: Vec<Expression>,
    right_conditions: Vec<Expression>,
    concurrency: usize,
    memory: StatementMemory,
}

impl HashJoin {
    pub(crate) fn on(join_type: JoinType, keys: &[(usize, usize)]) -> Self {
        Self {
            join_type,
            keys: keys.to_vec(),
            is_null_eq: vec![false; keys.len()],
            na_keys: Vec::new(),
            use_outer_to_build: false,
            inner_is_left: join_type == JoinType::RightOuter,
            other_conditions: Vec::new(),
            left_conditions: Vec::new(),
            right_conditions: Vec::new(),
            concurrency: 5,
            memory: StatementMemory::default(),
        }
    }

    /// One worker, whose output order is the probe side's.
    fn serial(join_type: JoinType, keys: &[(usize, usize)]) -> Self {
        Self { concurrency: 1, ..Self::on(join_type, keys) }
    }

    pub(crate) fn rows(
        self,
        left: Vec<Vec<Datum>>,
        right: Vec<Vec<Datum>>,
        width: usize,
    ) -> HashJoinV1Exec<NoColumns> {
        self.children([RowSource::new(left, width), RowSource::new(right, width)], width)
    }

    fn children(self, children: [RowSource; 2], width: usize) -> HashJoinV1Exec<NoColumns> {
        let is_full = self.join_type == JoinType::FullOuter;
        let output_width = match self.join_type {
            JoinType::SemiJoin | JoinType::AntiSemiJoin => width,
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => width + 1,
            _ => 2 * width,
        };
        let types = vec![long(); width];
        let joiner = |join_type, outer_is_right, conditions: &[Expression], is_na| {
            new_joiner(
                NoColumns,
                join_type,
                outer_is_right,
                &vec![Datum::Null; width],
                conditions.to_vec(),
                &types,
                &types,
                None,
                is_na,
                JoinerChunkSizes { vectorized: true, init_chunk_size: CHUNK, max_chunk_size: CHUNK },
            )
        };
        let is_null_aware = !self.na_keys.is_empty();
        let build_is_left = self.inner_is_left != self.use_outer_to_build;
        let outer_joiner = |outer_is_left: bool, conditions: &[Expression]| {
            let join_type = if outer_is_left { JoinType::LeftOuter } else { JoinType::RightOuter };
            joiner(join_type, !outer_is_left, conditions, false)
        };
        let joiners = (0..self.concurrency)
            .map(|_| ProbeJoiners {
                joiner: if is_full {
                    outer_joiner(!build_is_left, &[])
                } else {
                    joiner(self.join_type, self.inner_is_left, &self.other_conditions, is_null_aware)
                },
                full_join_build_joiner: is_full.then(|| outer_joiner(build_is_left, &self.other_conditions)),
            })
            .collect();
        let side = |is_left: bool| {
            let columns = |pairs: &[(usize, usize)]| {
                pairs.iter().map(|&(left, right)| if is_left { left } else { right }).collect::<Vec<_>>()
            };
            HashJoinKeys {
                types: vec![long(); self.keys.len() + self.na_keys.len()],
                key_col_idx: columns(&self.keys),
                na_key_col_idx: columns(&self.na_keys),
            }
        };
        let (build_keys, probe_keys) = (side(build_is_left), side(!build_is_left));
        let (outer_filter, build_filter, probe_filter) = if is_full {
            let (left, right) = (self.left_conditions, self.right_conditions);
            let (build, probe) = if build_is_left { (left, right) } else { (right, left) };
            (Vec::new(), build, probe)
        } else {
            let outer = if self.inner_is_left { self.right_conditions } else { self.left_conditions };
            (outer, Vec::new(), Vec::new())
        };
        HashJoinV1Exec::new(HashJoinV1Build {
            meta: ExecutorMeta::new(schema_of(output_width), 1, CHUNK, CHUNK),
            children: children.map(|child| Box::new(child) as Box<dyn Executor>),
            build_child_idx: usize::from(!build_is_left),
            build_keys,
            probe_keys,
            hash_join_ctx: HashJoinCtxV1 {
                ctx: NoColumns,
                memory: self.memory,
                vectorized: true,
                concurrency: self.concurrency,
                join_type: self.join_type,
                is_null_eq: self.is_null_eq,
                is_null_aware,
                use_outer_to_build: self.use_outer_to_build,
                is_outer_join: !matches!(
                    self.join_type,
                    JoinType::Inner | JoinType::SemiJoin | JoinType::AntiSemiJoin
                ),
                outer_filter,
                full_outer_join_build_filter: build_filter,
                full_outer_join_probe_filter: probe_filter,
            },
            joiners,
            runtime_stats: None,
        })
    }
}

fn ints<const N: usize>(rows: &[[i64; N]]) -> Vec<Vec<Datum>> {
    let datum = |value: i64| if value == -1 { Datum::Null } else { Datum::Int(value) };
    rows.iter().map(|row| row.iter().map(|&value| datum(value)).collect()).collect()
}

/// Every join type, and whether its outer side is built.
const SHAPES: [(JoinType, bool); 8] = [
    (JoinType::Inner, false),
    (JoinType::LeftOuter, false),
    (JoinType::LeftOuter, true),
    (JoinType::RightOuter, false),
    (JoinType::RightOuter, true),
    (JoinType::SemiJoin, false),
    (JoinType::AntiSemiJoin, false),
    (JoinType::FullOuter, false),
];

/// Repeated keys, keys of one side alone and NULL keys on both sides: every
/// join type answers what a nested loop does, over one key, two, or none.
#[test]
fn every_join_type_answers_as_a_nested_loop() {
    let (left, right) = (fixture(200, 7, true), fixture(200, 5, true));
    for (join_type, use_outer_to_build) in SHAPES {
        for keys in [&[][..], &[(0, 0)], &[(0, 0), (1, 1)]] {
            for concurrency in [1, 5] {
                let mut join = HashJoin { use_outer_to_build, concurrency, ..HashJoin::on(join_type, keys) }
                    .rows(left.clone(), right.clone(), 2);
                assert_eq!(
                    as_multiset(run(&mut join)),
                    nested_loop(join_type, &left, &right, 2, equal_keys(keys)),
                    "{join_type:?} on {keys:?}, use_outer_to_build={use_outer_to_build}, {concurrency} workers"
                );
            }
        }
    }
}

/// A condition the keys do not cover refuses pairs, and an outer row it
/// refuses every pair of is unmatched, whichever side is built.
#[test]
fn other_conditions_refuse_pairs() {
    let (left, right) = (fixture(150, 7, true), fixture(150, 5, true));
    for (join_type, use_outer_to_build) in SHAPES {
        let mut join = HashJoin {
            use_outer_to_build,
            other_conditions: vec![compare_on("lt", 1, 1, 2)],
            ..HashJoin::on(join_type, &[(0, 0)])
        }
        .rows(left.clone(), right.clone(), 2);
        let expected = nested_loop(join_type, &left, &right, 2, |left, right| {
            equal_keys(&[(0, 0)])(left, right) && left[1] < right[1]
        });
        assert_eq!(as_multiset(run(&mut join)), expected, "{join_type:?}, use_outer_to_build={use_outer_to_build}");
    }
}

/// An outer row its own filter refuses is emitted unmatched; a full outer
/// join's filters do so for either side.
#[test]
fn an_outer_filter_refuses_matches_not_rows() {
    let left = ints(&[[1, 1], [1, 7], [2, 2], [3, 3]]);
    let right = ints(&[[1, 5], [2, 2]]);
    // key = value, of one side.
    let filter = || vec![eq_on(0, 1, 0)];
    for use_outer_to_build in [false, true] {
        let mut join = HashJoin { left_conditions: filter(), use_outer_to_build, ..HashJoin::on(JoinType::LeftOuter, &[(0, 0)]) }
            .rows(left.clone(), right.clone(), 2);
        assert_eq!(
            as_multiset(run(&mut join)),
            [[1, 1, 1, 5], [1, 7, -1, -1], [2, 2, 2, 2], [3, 3, -1, -1]],
            "use_outer_to_build={use_outer_to_build}"
        );
    }
    let mut join = HashJoin {
        left_conditions: filter(),
        right_conditions: filter(),
        ..HashJoin::on(JoinType::FullOuter, &[(0, 0)])
    }
    .rows(left, right, 2);
    assert_eq!(
        as_multiset(run(&mut join)),
        [[-1, -1, 1, 5], [1, 1, -1, -1], [1, 7, -1, -1], [2, 2, 2, 2], [3, 3, -1, -1]]
    );
}

/// `<=>` keys: a NULL equals a NULL, and only on such a key.
#[test]
fn a_null_safe_key_matches_null() {
    let left = ints(&[[-1, 1], [1, 2]]);
    let right = ints(&[[-1, 3], [1, 4]]);
    for (is_null_eq, expected) in
        [(true, vec![vec![-1, 1, -1, 3], vec![1, 2, 1, 4]]), (false, vec![vec![1, 2, 1, 4]])]
    {
        let mut join = HashJoin { is_null_eq: vec![is_null_eq], ..HashJoin::on(JoinType::Inner, &[(0, 0)]) }
            .rows(left.clone(), right.clone(), 2);
        assert_eq!(as_multiset(run(&mut join)), expected, "is_null_eq={is_null_eq}");
    }
}

/// A build row is put before the ones its key has (Go `value.Next =
/// oldValue`), so a probe row meets the newest first, with a key or without.
#[test]
fn a_probe_row_meets_the_newest_build_row_first() {
    for keys in [&[][..], &[(0, 0)]] {
        let mut join =
            HashJoin::serial(JoinType::Inner, keys).rows(ints(&[[1, 0]]), ints(&[[1, 70], [1, 80], [1, 90]]), 2);
        assert_eq!(run(&mut join), [[1, 0, 1, 90], [1, 0, 1, 80], [1, 0, 1, 70]], "keys {keys:?}");
    }
}

/// Go `joinNAASJ…` and `joinNAOuterSemi…`: `x NOT IN (set)` and `x IN (set)`
/// for sets without rows, with a NULL and without, and for a NULL `x`.
#[test]
fn null_aware_joins_answer_not_in() {
    let probe = ints(&[[-1], [1], [2]]);
    // The set, then the rows NOT IN keeps, then the value of IN (-1 is NULL).
    for (set, kept, marks) in [
        (Vec::new(), vec![-1, 1, 2], [0, 0, 0]),
        (ints(&[[1], [3]]), vec![2], [-1, 1, 0]),
        (ints(&[[1], [-1]]), vec![], [-1, 1, -1]),
        (ints(&[[-1]]), vec![], [-1, -1, -1]),
    ] {
        let join = |join_type| HashJoin { na_keys: vec![(0, 0)], ..HashJoin::serial(join_type, &[]) };
        let anti = run(&mut join(JoinType::AntiSemiJoin).rows(probe.clone(), set.clone(), 1));
        assert_eq!(anti, kept.iter().map(|&x| vec![x]).collect::<Vec<_>>(), "NOT IN {set:?}");
        let marked = run(&mut join(JoinType::LeftOuterSemiJoin).rows(probe.clone(), set.clone(), 1));
        assert_eq!(marked.iter().map(|row| row[1]).collect::<Vec<_>>(), marks, "IN {set:?}");
        let marked = run(&mut join(JoinType::AntiLeftOuterSemiJoin).rows(probe.clone(), set.clone(), 1));
        let not_marks = marks.map(|mark| if mark == -1 { -1 } else { 1 - mark });
        assert_eq!(marked.iter().map(|row| row[1]).collect::<Vec<_>>(), not_marks, "value of NOT IN {set:?}");
    }
}

/// `(a, b) NOT IN (set)`: a row with one NULL is refused only by a row that
/// may equal it in the other key.
#[test]
fn a_null_aware_row_compares_the_keys_it_has() {
    let probe = ints(&[[1, -1], [2, -1], [1, 5], [3, 6]]);
    let set = ints(&[[1, 4], [3, -1]]);
    let mut join = HashJoin { na_keys: vec![(0, 0), (1, 1)], ..HashJoin::serial(JoinType::AntiSemiJoin, &[]) }
        .rows(probe, set, 2);
    // (1, NULL) may be (1, 4); (3, 6) may be (3, NULL).
    assert_eq!(run(&mut join), [[2, -1], [1, 5]]);
}

/// Go's `nullAwareAntiSemiJoiner.TryToMatchInners` keeps only `EvalBool`'s
/// first value: an unknown condition is a plain miss there, not the
/// forgiven one of the ordinary anti semi join.
#[test]
fn a_null_aware_joins_unknown_condition_is_a_miss() {
    let mut join = HashJoin {
        na_keys: vec![(0, 0)],
        other_conditions: vec![in_eq_residual(1, 1, 2)],
        ..HashJoin::on(JoinType::AntiSemiJoin, &[])
    }
    .rows(ints(&[[1, -1]]), ints(&[[1, 5]]), 2);
    assert_eq!(run(&mut join), [[1, -1]]);
}

/// The value of `IN` and `NOT IN` when the equality is a condition: an
/// unknown one makes it NULL unless another row matches; an ordinary
/// condition's NULL is a definite miss.
#[test]
fn an_outer_semi_join_marks_null_for_an_unknown_in() {
    let left = ints(&[[1, -1], [2, 7], [3, 7], [4, 7]]);
    let right = ints(&[[1, 5], [2, -1], [2, 7], [3, 8], [3, -1]]);
    for (condition, marks) in
        [(in_eq_residual(1, 1, 2), [-1, 1, -1, 0]), (compare_on("eq", 1, 1, 2), [0, 1, 0, 0])]
    {
        for (join_type, expected) in [
            (JoinType::LeftOuterSemiJoin, marks),
            (JoinType::AntiLeftOuterSemiJoin, marks.map(|mark| if mark == -1 { -1 } else { 1 - mark })),
        ] {
            let mut join =
                HashJoin { other_conditions: vec![condition.clone()], ..HashJoin::serial(join_type, &[(0, 0)]) }
                    .rows(left.clone(), right.clone(), 2);
            let marked = run(&mut join).iter().map(|row| row[2]).collect::<Vec<_>>();
            assert_eq!(marked, expected, "{join_type:?} {condition:?}");
        }
    }
    // `select a in (select b ...)`: no key at all.
    let mut join = HashJoin { other_conditions: vec![in_eq_residual(0, 0, 1)], ..HashJoin::on(JoinType::LeftOuterSemiJoin, &[]) }
        .rows(ints(&[[-1]]), ints(&[[5]]), 1);
    assert_eq!(run(&mut join), [[-1, -1]]);
}

/// Go `wait4BuildSide`: an inner join and a semi join with an empty hash
/// table read no more than the first probe chunk; the others emit them all.
#[test]
fn an_empty_build_side_ends_an_inner_or_semi_join() {
    const ROWS: usize = 4 * CHUNK;
    for (join_type, skips) in [
        (JoinType::Inner, true),
        (JoinType::SemiJoin, true),
        (JoinType::AntiSemiJoin, false),
        (JoinType::LeftOuter, false),
        (JoinType::FullOuter, false),
    ] {
        let read = Arc::new(AtomicUsize::new(0));
        let probe = RowSource::counting(fixture(ROWS as i64, 7, false), 2, Arc::clone(&read));
        let mut join = HashJoin::on(join_type, &[(0, 0)]).children([probe, RowSource::new(Vec::new(), 2)], 2);
        assert_eq!(run(&mut join).len(), if skips { 0 } else { ROWS }, "{join_type:?}");
        assert_eq!(read.load(Ordering::SeqCst), if skips { CHUNK } else { ROWS }, "{join_type:?}");
    }
}

/// The sizes of the chunks a join returns.
fn chunk_sizes(join: &mut HashJoinV1Exec<NoColumns>) -> Vec<usize> {
    join.open().unwrap();
    let mut req = join.new_chunk();
    let mut sizes = Vec::new();
    loop {
        join.next(&mut req).unwrap();
        if req.num_rows() == 0 {
            break;
        }
        sizes.push(req.num_rows());
    }
    join.close().unwrap();
    sizes
}

/// A worker fills one result chunk across the probe chunks it joins, and a
/// probe row's matches go on in the next chunk when one is full.
#[test]
fn a_worker_returns_full_chunks() {
    let selective = HashJoin::serial(JoinType::Inner, &[(0, 0)]).rows(fixture(20_000, 100, false), fixture(10, 10, false), 2);
    let wide = HashJoin::serial(JoinType::Inner, &[(0, 0)]).rows(ints(&[[1, 2]]), vec![ints(&[[1, 1]]).remove(0); 2 * CHUNK + 1], 2);
    for (mut join, rows) in [(selective, 2_000), (wide, 2 * CHUNK + 1)] {
        let sizes = chunk_sizes(&mut join);
        assert_eq!(sizes.iter().sum::<usize>(), rows);
        assert!(sizes[..sizes.len() - 1].iter().all(|&size| size == CHUNK), "{sizes:?}");
    }
}

/// A cross join's output is streamed: 5,000 rows under a quota they would
/// not fit in.
#[test]
fn a_cross_join_streams_within_its_quota() {
    let memory = StatementMemory::new(512 * 1024, OomAction::Cancel, 1).with_tmp_storage_on_oom(false);
    let mut join = HashJoin { memory, ..HashJoin::on(JoinType::Inner, &[]) }
        .rows(fixture(5_000, 17, false), fixture(10, 5, false), 2);
    assert_eq!(chunk_sizes(&mut join).iter().sum::<usize>(), 50_000);
}

/// Go `Close` ends the workers and closes the row container: a join left
/// early keeps no charge, and opens again.
#[test]
fn a_join_closed_early_releases_its_memory() {
    let memory = StatementMemory::default();
    let mut join = HashJoin { memory: memory.clone(), ..HashJoin::on(JoinType::Inner, &[(0, 0)]) }
        .rows(fixture(50_000, 1_000, false), fixture(1_000, 1_000, false), 2);
    join.open().unwrap();
    let mut req = join.new_chunk();
    join.next(&mut req).unwrap();
    assert!(join.mem_tracker.bytes_consumed() > 0);
    join.close().unwrap();
    assert_eq!(join.mem_tracker.bytes_consumed(), 0);
    assert_eq!(run(&mut join).len(), 50_000);
    // Dropped while its workers run.
    join.open().unwrap();
    join.next(&mut req).unwrap();
}

/// A build side of five chunks, each key's five rows in five of them, so a
/// probe of a spilled build side reads all over the file.
const BUILD_ROWS: i64 = 5000;
const BUILD_KEYS: i64 = 1000;

fn spilling_join(join_type: JoinType, memory: &StatementMemory) -> HashJoinV1Exec<NoColumns> {
    HashJoin { memory: memory.clone(), ..HashJoin::serial(join_type, &[(0, 0)]) }.rows(
        fixture(200, BUILD_KEYS + 7, true),
        fixture(BUILD_ROWS, BUILD_KEYS, true),
        2,
    )
}

/// A quota the build side's rows do not fit in, though its hash table and
/// more than one chunk do.
fn tight_quota() -> StatementMemory {
    StatementMemory::new(250 * 1024, OomAction::Cancel, 1)
}

fn spilled_bytes(memory: &StatementMemory) -> i64 {
    memory.stmt_disk_tracker().max_consumed()
}

/// Go `TestHashJoinV1`'s spill: the build side moves to disk, and every join
/// type answers the same rows in the same order. As in Go's test, the build
/// waits for the spill it starts: a join may otherwise end before it.
#[test]
fn a_spilled_build_side_answers_the_same_rows() {
    let _spill = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/join/testRowContainerSpill",
        "return(true)",
    );
    for (join_type, use_outer_to_build) in SHAPES {
        let join = |memory: &StatementMemory| {
            let (probe, build) = (fixture(200, BUILD_KEYS, true), fixture(BUILD_ROWS, BUILD_KEYS + 7, true));
            let build_is_left = (join_type == JoinType::RightOuter) != use_outer_to_build;
            let (left, right) = if build_is_left { (build, probe) } else { (probe, build) };
            HashJoin { memory: memory.clone(), use_outer_to_build, ..HashJoin::serial(join_type, &[(0, 0)]) }
                .rows(left, right, 2)
        };
        let (roomy, tight) = (StatementMemory::default(), tight_quota());
        let expected = run(&mut join(&roomy));
        assert_eq!(spilled_bytes(&roomy), 0, "{join_type:?}");
        assert!(!expected.is_empty(), "{join_type:?}");
        assert_eq!(run(&mut join(&tight)), expected, "{join_type:?}, use_outer_to_build={use_outer_to_build}");
        assert!(spilled_bytes(&tight) > 0, "{join_type:?}");
    }
}

/// With `tidb_enable_tmp_storage_on_oom` off the statement is cancelled, and
/// nothing reaches the disk.
#[test]
fn without_tmp_storage_the_quota_cancels() {
    let memory = tight_quota().with_tmp_storage_on_oom(false);
    let mut join = spilling_join(JoinType::Inner, &memory);
    join.open().unwrap();
    let error = drain_to_error(&mut join);
    assert!(matches!(error, ExecError::MemoryExceedForQuery { .. }), "{error:?}");
    join.close().unwrap();
    assert_eq!(spilled_bytes(&memory), 0);
}

fn drain_to_error(join: &mut HashJoinV1Exec<NoColumns>) -> ExecError {
    let mut req = join.new_chunk();
    loop {
        match join.next(&mut req) {
            Ok(()) => assert!(req.num_rows() > 0, "the error must come before the end"),
            Err(error) => return error,
        }
    }
}

/// Go `Close`'s `UnbindActionFromHardLimit`: a closed join's spill action is
/// gone from the session's chain, whose other actions stay.
#[test]
fn close_unbinds_the_spill_action() {
    let memory = tight_quota();
    let actions = || {
        std::iter::successors(memory.session_tracker().get_fallback_for_test(false), |action| action.get_fallback())
            .collect::<Vec<_>>()
    };
    let before = actions();
    let mut join = spilling_join(JoinType::Inner, &memory);
    join.open().unwrap();
    let mut req = join.new_chunk();
    join.next(&mut req).unwrap();
    assert_eq!(actions().len(), before.len() + 1);
    join.close().unwrap();
    let after = actions();
    assert_eq!(after.len(), before.len());
    assert!(after.iter().zip(&before).all(|(after, before)| Arc::ptr_eq(after, before)));
}

/// Go `issue59377Intest` in `fetchBuildSideRows`: its error reaches `Next`.
#[test]
fn an_error_fetching_the_build_side_is_nexts() {
    let _issue = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/join/Issue59377", "return");
    let mut join = spilling_join(JoinType::Inner, &tight_quota());
    join.open().unwrap();
    let error = join.next(&mut Chunk::new_empty_chunk(&vec![long(); 4])).expect_err("the injected error");
    assert!(error.error_string().contains("Random failpoint error is triggered"), "{error:?}");
    join.close().unwrap();
}

/// A panic of any of the join's goroutines is the error `Next` returns, after
/// which the join still closes.
#[test]
fn a_goroutines_panic_is_nexts_error() {
    for memory in [StatementMemory::default(), tight_quota()] {
        for before in 0..8 {
            let terms = format!("{before}*off->panic(\"join boom\")");
            let _panic =
                tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic", &terms);
            let mut join = spilling_join(JoinType::LeftOuter, &memory);
            join.open().unwrap();
            let error = drain_to_error(&mut join);
            assert!(error.error_string().contains("join boom"), "after {before}: {error:?}");
            join.close().unwrap();
        }
    }
}
