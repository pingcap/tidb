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

//! `pseudoSelectivity`, which `Selectivity` uses for more than 63 conditions
//! (`selectivity.go:69-73`). `tidb-session`'s
//! `unanalyzed_predicates_estimate_rows_as_go` has the same answers from SQL.

use tidb_planner_cardinality::pseudo::{pseudo_selectivity, PseudoFunctionKind, PseudoIndex, PseudoPredicate};
use tidb_planner_property::stats_info::PseudoColumn;

/// TiDB's pseudo table row count for a table with no statistics.
const PSEUDO_ROWS: f64 = 10000.0;

/// Formats like TiDB's `EXPLAIN` does, so the assertion compares the same
/// text the capture recorded.
fn explain_rows(rows: f64) -> String {
    format!("{rows:.2}")
}

/// Lowercased column names for the `pseudoSelectivity` fixtures.
fn plain_column(name: &str) -> PseudoColumn {
    PseudoColumn {
        lower_name: name.to_owned(),
        unique_key_flag: false,
    }
}

fn unique_column(name: &str) -> PseudoColumn {
    PseudoColumn {
        lower_name: name.to_owned(),
        unique_key_flag: true,
    }
}

fn resolved(kind: PseudoFunctionKind, column: PseudoColumn) -> PseudoPredicate {
    PseudoPredicate::Resolved {
        kind,
        column: Some(column),
    }
}

fn pseudo_est_rows(predicates: &[PseudoPredicate], indexes: &[PseudoIndex]) -> String {
    explain_rows(pseudo_selectivity(predicates, indexes, PSEUDO_ROWS as i64, 0.8) * PSEUDO_ROWS)
}

#[test]
fn more_than_63_conditions_take_pseudo_selectivity() {
    // 64 x `a != k`. `ne` is in neither switch arm, so `minFactor` never
    // moves off `SelectivityFactor` and `colExists` stays empty.
    let not_equal: Vec<PseudoPredicate> = (0..64)
        .map(|_| resolved(PseudoFunctionKind::Other, plain_column("a")))
        .collect();
    assert_eq!(pseudo_est_rows(&not_equal, &[]), "8000.00", "64 x a != k");

    // Adding one ordering predicate drops `minFactor` to 1/pseudoLessRate.
    let mut with_ordering = not_equal.clone();
    with_ordering.push(resolved(PseudoFunctionKind::Ordering, plain_column("b")));
    assert_eq!(
        pseudo_est_rows(&with_ordering, &[]),
        "3333.33",
        "64 x a != k and b > 3"
    );

    // Adding an equality on a UNIQUE column returns 1/RealtimeCount
    // immediately, discarding all 64 other conditions (`pseudo.go:60-62`).
    let mut with_unique = not_equal.clone();
    with_unique.push(resolved(PseudoFunctionKind::Equality, unique_column("d")));
    assert_eq!(
        pseudo_est_rows(&with_unique, &[]),
        "1.00",
        "64 x a != k and d = 7"
    );

    // Order does not matter: the shortcut fires wherever the unique equality
    // sits, so a later ordering predicate cannot raise the estimate back.
    let mut unique_first = vec![resolved(PseudoFunctionKind::Equality, unique_column("d"))];
    unique_first.extend(with_ordering.clone());
    assert_eq!(pseudo_est_rows(&unique_first, &[]), "1.00", "unique first");
}

#[test]
fn pseudo_selectivity_equality_and_index_arms() {
    // A plain equality with no unique flag: `minFactor` = 1/1000.
    let equality = [resolved(PseudoFunctionKind::Equality, plain_column("a"))];
    assert_eq!(pseudo_est_rows(&equality, &[]), "10.00", "a = 1");

    // An `Unresolved` predicate is skipped before the switch, so it cannot
    // lower `minFactor` even though it is a real condition.
    let unresolved = [PseudoPredicate::Unresolved, PseudoPredicate::Unresolved];
    assert_eq!(pseudo_est_rows(&unresolved, &[]), "8000.00", "unresolved");

    // An equality whose column has no statistics entry still charges 1/1000
    // -- the source updates `minFactor` before the nil check
    // (`pseudo.go:55-58`) -- but contributes nothing to `colExists`.
    let missing = [PseudoPredicate::Resolved {
        kind: PseudoFunctionKind::Equality,
        column: None,
    }];
    assert_eq!(pseudo_est_rows(&missing, &[]), "10.00", "missing column");

    // A composite UNIQUE index needs EVERY one of its columns in `colExists`.
    let composite = PseudoIndex {
        unique: true,
        column_lower_names: vec!["a".to_owned(), "b".to_owned()],
    };
    let only_a = [resolved(PseudoFunctionKind::Equality, plain_column("a"))];
    assert_eq!(
        pseudo_est_rows(&only_a, std::slice::from_ref(&composite)),
        "10.00",
        "prefix of a composite unique index is not enough"
    );

    let both = [
        resolved(PseudoFunctionKind::Equality, plain_column("a")),
        resolved(PseudoFunctionKind::Equality, plain_column("b")),
    ];
    assert_eq!(
        pseudo_est_rows(&both, std::slice::from_ref(&composite)),
        "1.00",
        "full cover of a composite unique index"
    );

    // A non-unique index covering the same columns changes nothing.
    let non_unique = PseudoIndex {
        unique: false,
        column_lower_names: vec!["a".to_owned(), "b".to_owned()],
    };
    assert_eq!(
        pseudo_est_rows(&both, &[non_unique]),
        "10.00",
        "non-unique index is not a shortcut"
    );
}
