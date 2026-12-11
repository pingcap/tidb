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

//! Go 90606ad7e57 (`casetest/mpp`): a Projection or Expand keeps an MPP
//! hash distribution only for keys it passes through unchanged.

use crate::support::testkit::{set_tiflash_replica, TestKit};

fn mpp_session(tk: &mut TestKit) {
    tk.must_exec(
        "set tidb_allow_mpp = on, tidb_enforce_mpp = on, tidb_isolation_read_engines = 'tiflash'",
    );
    tk.must_exec(
        "set tidb_broadcast_join_threshold_size = 0, tidb_broadcast_join_threshold_count = 0",
    );
}

fn plan_tree(tk: &mut TestKit, sql: &str) -> String {
    tk.must_query(&format!("explain format = 'plan_tree' {sql}"))
        .rows()
        .iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Go `TestMPPProjectionDropsShuffleKey`.
#[test]
fn test_mpp_projection_drops_shuffle_key() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table b (d decimal(10,0) not null)");
    tk.must_exec("create table c (d decimal(10,0) not null)");
    tk.must_exec("create table dd (i bigint not null)");
    tk.must_exec("insert into b values (10)");
    tk.must_exec("insert into c values (10), (20)");
    tk.must_exec("insert into dd values (10), (20), (30)");
    for table in ["b", "c", "dd"] {
        set_tiflash_replica(&tk, "test", table);
    }
    tk.must_exec("analyze table b, c, dd");
    mpp_session(&mut tk);
    let plan = plan_tree(
        &mut tk,
        "select b.d from c join b on c.d = b.d where exists (select 1 from dd where dd.i = b.d)",
    );
    for want in ["mpp[tiflash]", "semi join", "cast(test.b.d,"] {
        assert!(plan.contains(want), "{want}:\n{plan}");
    }
}

/// Go `TestMPPRollupRepartitionsAfterExpand`: rows of the grand total are
/// shuffled together after Expand sets the grouping key to NULL.
#[test]
fn test_mpp_rollup_repartitions_after_expand() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    for table in ["t", "t2", "t3"] {
        tk.must_exec(&format!("create table {table} (k int not null)"));
        set_tiflash_replica(&tk, "test", table);
    }
    tk.must_exec("insert into t values (1),(2),(3),(4),(5),(6),(7),(8),(9)");
    tk.must_exec("insert into t2 values (1),(2),(3),(4)");
    tk.must_exec("insert into t3 values (1),(2),(3),(4)");
    tk.must_exec("analyze table t, t2, t3");
    mpp_session(&mut tk);
    let plan = plan_tree(
        &mut tk,
        "select g.k, g.n, t3.k from (\
            select /*+ mpp_1phase_agg() hash_join_build(t2) */ t.k, count(*) n \
            from t join t2 on t.k = t2.k group by t.k with rollup\
         ) g left join t3 on g.k = t3.k",
    );
    let lines: Vec<&str> = plan.lines().collect();
    let found = lines.windows(4).any(|window| {
        window[0].contains("HashAgg")
            && window[1].contains("ExchangeReceiver")
            && window[2].contains("ExchangeSender")
            && window[2].contains("HashPartition")
            && window[2]
                .trim_end()
                .ends_with("Hash Cols: [name: Column, collate: binary]")
            && window[3].contains("Expand ")
            && window[3].contains("level-projection:[<nil>->Column,")
    });
    assert!(found, "{plan}");
}

/// Go `TestMPPProjectionWithCompositeShuffleJoin`: the lower joins
/// partition on `l.a` and `r.d`, which belong to different equalities of
/// the upper join, so the upper join reshuffles both sides on its two keys.
#[test]
fn test_mpp_projection_with_composite_shuffle_join() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table l(a int not null, b int not null)");
    tk.must_exec("create table r(c int not null, d int not null)");
    tk.must_exec("create table lk(k int not null)");
    tk.must_exec("create table rk(k int not null)");
    tk.must_exec("insert into lk values (1),(2),(3),(4),(5),(6),(7),(8)");
    tk.must_exec("insert into rk select k from lk");
    tk.must_exec("insert into l select lk.k, rk.k from lk, rk");
    tk.must_exec("insert into r select a, b from l");
    for table in ["l", "r", "lk", "rk"] {
        set_tiflash_replica(&tk, "test", table);
    }
    tk.must_exec("analyze table l,r,lk,rk");
    mpp_session(&mut tk);
    let rows = tk
        .must_query(
            "explain select x.a,x.b,x.z,y.z from \
             (select l.a,l.b,l.a+100 z from lk join l on l.a=lk.k \
              group by l.a,l.b order by count(*)) x join \
             (select r.c,r.d,r.c+100 z from rk join r on r.d=rk.k \
              group by r.c,r.d order by count(*)) y on x.a=y.c and x.b=y.d",
        )
        .rows()
        .to_vec();
    // The upper join is the only one with two equalities; each of its
    // children is an ExchangeReceiver over a hash sender on both keys.
    let join = rows
        .iter()
        .position(|row| {
            row[0].contains("HashJoin")
                && row[4].contains("equal:[eq(")
                && row[4].matches("eq(").count() == 2
        })
        .unwrap_or_else(|| panic!("missing upper shuffle join on both equalities: {rows:#?}"));
    // The tree text indents each level by two columns: the join's children
    // sit one level below it, and each receiver's sender right after it.
    let depth = |id: &str| id.chars().take_while(|c| !c.is_ascii_alphabetic()).count();
    let join_depth = depth(&rows[join][0]);
    let mut senders = Vec::new();
    for (i, row) in rows.iter().enumerate().skip(join + 1) {
        let row_depth = depth(&row[0]);
        if row_depth <= join_depth {
            break;
        }
        if row_depth == join_depth + 2 {
            assert!(row[0].contains("ExchangeReceiver"), "{row:?}");
            senders.push(&rows[i + 1][4]);
        }
    }
    assert_eq!(senders.len(), 2, "{rows:#?}");
    for (sender, want) in senders.iter().zip([
        "[name: test.l.a, collate: binary], [name: test.l.b, collate: binary]",
        "[name: test.r.c, collate: binary], [name: test.r.d, collate: binary]",
    ]) {
        assert!(
            sender.contains("HashPartition") && sender.contains(want),
            "{want}: {sender}\n{rows:#?}"
        );
    }
}
