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

//! Source-backed planner primitives, rooted on a plan interface tree.
//!
//! # The plan tree
//!
//! [`logical::LogicalPlan`] and [`physical::PhysicalPlan`] are this crate's
//! plan representation, over the shared [`plan_base::BasePlan`]. They port
//! Go's `pkg/planner/core/base.Plan` / `LogicalPlan` / `PhysicalPlan`
//! interfaces and the `baseimpl` / `logicalop` / `physicalop` base structs.
//!
//! It is an incremental transcreation of `pkg/planner/core`: the ordinary
//! SELECT path now builds and costs this tree, with typed variants for the
//! logical and physical operators rather than a silent default arm.
//!
//! # One tree is the truth
//!
//! [`logical::LogicalPlan`] is the SINGLE SOURCE OF TRUTH (user-ratified),
//! which is also Go's own shape: one `base.LogicalPlan` interface carries
//! `RecursiveDeriveStats` and `findBestTask` alike.
//!
//! * Statistics derive on the tree directly:
//!   `LogicalPlan::recursive_derive_stats`, over the per-operator
//!   `DeriveStats` bodies.
//! * Join enumeration projects only the fields it reads from the shared
//!   logical join; its
//!   leaves take caller-supplied access-path alternatives until access-path
//!   enumeration is real — a named residue.
//! * The former executor-local catalog and statistics representation has been
//!   removed. This crate keeps the shared per-rule arithmetic in
//!   [`cardinality`], cited to the corresponding Go planner implementation.
//!
//! Do not add reduced plan representations here: project from the tree, or
//! derive on it.
//!
//! # Closed enums, not `Box<dyn LogicalPlan>`
//!
//! Both trees are closed enums with inherent methods and `match` dispatch.
//!
//! * Go's rule signatures return a REPLACEMENT node —
//!   `PredicatePushDown(...) ([]expression.Expression, LogicalPlan, error)`,
//!   `PruneColumns(...) (LogicalPlan, error)`. An owned enum expresses that
//!   directly as `fn(self, ...) -> LogicalPlan`: the node is moved in and the
//!   replacement moved out, with no clone and no interior mutability. Trait
//!   objects need `Box<Self>` receivers for the same shape.
//! * `Clone`, `Hash64`/`Equals`, and structural comparison come free. Go gets
//!   them from `base.HashEquals` on concrete types; with `dyn` they fight
//!   object safety, and every one of them is load-bearing for the cascades
//!   memo.
//! * The precedent is in-tree and has held: `tidb-expr::Expression` made
//!   exactly this call for Go's `expression.Expression` interface.
//!
//! The price is that a new operator touches every `match`. That is the point —
//! an unhandled operator becomes a compile error instead of a silently wrong
//! plan. Children are owned rather than `Rc`, and the walks are all
//! stack-explicit; the measurements behind both decisions are recorded in the
//! [`logical`] module header.
//!
//! # Runtime boundary
//!
//! [`plan_builder`], [`logical::prepare_possible_properties`], and
//! [`find_best_task`] form the live ordinary SELECT optimizer. The executor
//! driver supplies catalog/session inputs and mechanically lowers the selected
//! physical receipt; it must not re-enumerate access, join, or aggregation
//! alternatives. EXPLAIN derives metadata from the same physical tree.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod mview;
pub mod util;
pub mod access_path;
pub mod import_into;
pub mod cascades;
pub mod configured_order_limit_contract;
pub mod common_plans;
pub mod explain;
pub mod expression_rewriter;

/// Go `core_init.go`'s package `init`, for the function variables lower
/// packages call the planner through: `expression.BuildSimpleExpr`. Rust has
/// no package initializers, so the server and every test that reaches a lower
/// crate's simple-expression build run this once first; it is idempotent.
pub fn init() {
    tidb_expr::column_resolver::set_rewrite_expr_func(expression_rewriter::leave::build_simple_expr);
}

pub mod telemetry;
pub mod find_best_task;
pub mod from_scope;
pub mod point_get_key;
pub mod point_get_plan;
pub mod stats;
pub mod stmt_ctx;
pub mod fulltext;
pub mod rule;
pub mod memtable_infoschema_extractor;
pub mod memtable_predicate_extractor;
pub mod flat_plan;
pub mod optimize;
pub mod optimizer;
pub mod privilege_check;
pub mod plan_cache_utils;
pub mod pb_to_plan;
pub mod catalog_ctx;
pub mod dml_optimize;
pub mod statement_plan;
#[cfg(test)]
mod partidx_tests;
pub mod post_optimize;
mod fine_grained_shuffle;
#[cfg(test)]
mod physical_tests;
pub mod chunk_reuse;
pub mod resolve_indices;
pub mod inject_extra_projection;
pub mod shuffle_optimize;
pub mod plan_cacheable_checker;
pub mod plan_builder;
mod masking_policy_expr_cache;
mod masking_policy_projection;
mod masking_policy_restrict;
pub use masking_policy_restrict::can_read_unmasked_column;
pub mod plan_cache_lru;
pub mod plan_cache;
pub mod plan_cache_instance;
pub mod plan_cache_rebuild;
pub mod plan_cost_ver1;
pub mod plan_cost_ver2;
pub mod plan_hint;
pub mod point_get_value;
pub mod preprocess;
pub mod calc_found_rows;
pub mod transaction_control;
pub mod show_predicate_extractor;
pub mod show_schema;
pub mod task_attach;

/// Typed Rust counterpart of Go `planner/util.SliceRecursiveFlattenIter`.
///
/// Go discovers slice depth with reflection. Rust represents the same
/// arbitrary-depth tree explicitly, preserving lazy depth-first iteration,
/// global leaf indices, and early iterator termination without runtime type
/// inspection.
pub mod recursive_flatten {
    /// One leaf or nested slice in an arbitrary-dimensional input.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum RecursiveSlice<T> {
        /// One lowest-level element.
        Item(T),
        /// Another slice layer; an empty vector represents either a nil or an
        /// empty Go slice, which are observationally identical to the source
        /// iterator.
        Slice(Vec<Self>),
    }

    impl<T> RecursiveSlice<T> {
        /// Constructs a lowest-level value.
        pub fn item(value: T) -> Self {
            Self::Item(value)
        }

        /// Constructs one nested slice layer.
        #[must_use]
        pub fn slice(values: Vec<Self>) -> Self {
            Self::Slice(values)
        }
    }

    /// Lazy depth-first iterator over all leaves of recursive slices.
    pub struct RecursiveFlatten<'a, T> {
        stack: Vec<std::slice::Iter<'a, RecursiveSlice<T>>>,
        index: usize,
    }

    impl<'a, T> Iterator for RecursiveFlatten<'a, T> {
        type Item = (usize, &'a T);

        fn next(&mut self) -> Option<Self::Item> {
            loop {
                let node = self.stack.last_mut()?.next();
                match node {
                    Some(RecursiveSlice::Item(value)) => {
                        let index = self.index;
                        self.index += 1;
                        return Some((index, value));
                    }
                    Some(RecursiveSlice::Slice(values)) => self.stack.push(values.iter()),
                    None => {
                        self.stack.pop();
                    }
                }
            }
        }
    }

    /// Go `SliceRecursiveFlattenIter`: recursively yields each leaf together
    /// with its zero-based position in the completely flattened sequence.
    pub fn slice_recursive_flatten_iter<T>(
        values: &[RecursiveSlice<T>],
    ) -> RecursiveFlatten<'_, T> {
        RecursiveFlatten {
            stack: vec![values.iter()],
            index: 0,
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        type ThreeDimensional = Vec<Vec<Vec<&'static str>>>;

        fn recursive(input: ThreeDimensional) -> Vec<RecursiveSlice<String>> {
            input
                .into_iter()
                .map(|middle| {
                    RecursiveSlice::slice(
                        middle
                            .into_iter()
                            .map(|leaf| {
                                RecursiveSlice::slice(
                                    leaf.into_iter()
                                        .map(|value| RecursiveSlice::item(value.to_owned()))
                                        .collect(),
                                )
                            })
                            .collect(),
                    )
                })
                .collect()
        }

        struct Case {
            input: ThreeDimensional,
            continue_values: &'static [&'static str],
            break_value: Option<&'static str>,
            expected: &'static [(usize, &'static str)],
        }

        /// Source:
        /// `pkg/planner/util/slice_recursive_flatten_iter_test.go::TestSliceRecursiveFlattenIter`.
        #[test]
        fn test_slice_recursive_flatten_iter() {
            let cases = [
                Case {
                    input: vec![],
                    continue_values: &[],
                    break_value: None,
                    expected: &[],
                },
                Case {
                    input: vec![
                        vec![vec![], vec![]],
                        vec![],
                        vec![],
                        vec![vec![], vec![]],
                        vec![],
                        vec![],
                        vec![vec![]],
                        vec![vec![], vec![]],
                    ],
                    continue_values: &[],
                    break_value: None,
                    expected: &[],
                },
                Case {
                    input: vec![vec![vec!["111", "", "333"]]],
                    continue_values: &[],
                    break_value: None,
                    expected: &[(0, "111"), (1, ""), (2, "333")],
                },
                Case {
                    input: vec![
                        vec![],
                        vec![vec!["111", "", "333"], vec![], vec!["234"]],
                        vec![],
                    ],
                    continue_values: &[],
                    break_value: None,
                    expected: &[(0, "111"), (1, ""), (2, "333"), (3, "234")],
                },
                Case {
                    input: vec![vec![
                        vec!["111", "", "333"],
                        vec![],
                        vec!["444", "555", "666"],
                    ]],
                    continue_values: &["444"],
                    break_value: None,
                    expected: &[(0, "111"), (1, ""), (2, "333"), (4, "555"), (5, "666")],
                },
                Case {
                    input: vec![vec![
                        vec!["111", "", "333"],
                        vec![],
                        vec!["444", "555", "666"],
                    ]],
                    continue_values: &["111"],
                    break_value: Some("555"),
                    expected: &[(1, ""), (2, "333"), (3, "444")],
                },
                Case {
                    input: vec![
                        vec![
                            vec![],
                            vec!["", "", "998877"],
                            vec![],
                            vec![],
                            vec![],
                            vec![],
                            vec!["321"],
                        ],
                        vec![vec!["555", "222", "1"]],
                    ],
                    continue_values: &["321"],
                    break_value: Some("222"),
                    expected: &[(0, ""), (1, ""), (2, "998877"), (4, "555")],
                },
            ];

            for case in cases {
                let input = recursive(case.input);
                let mut output = Vec::new();
                for (index, value) in slice_recursive_flatten_iter(&input) {
                    if case.continue_values.contains(&value.as_str()) {
                        continue;
                    }
                    if case.break_value == Some(value.as_str()) {
                        break;
                    }
                    output.push((index, value.as_str()));
                }
                assert_eq!(output, case.expected);
            }
        }
    }
}

// Go runs this package's `init` before its tests.
#[cfg(test)]
tidb_planner_init::link!();
