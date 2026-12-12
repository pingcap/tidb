# Apply column masking policies to query results (AT RESULT)

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).
It holds remaining work only; finished steps live in commit messages.

## Purpose / Big Picture

Rust stores masking policies (CREATE/ALTER/DROP MASKING POLICY, the DDL half of
Go master ff28966df44 and 0f46bfd13f8) but never applies them: `SELECT c FROM t`
returns the raw value of a masked column. Go master masks every result value
(`select * from t` -> `XXXXX`; `max(c)` masks the raw MAX; `upper(c)` is rebuilt
over the masked value) while WHERE, JOIN, GROUP BY, ORDER BY and set operators
compare raw values. This plan ports Go's query-time half so stored policies
are enforced.

Observable outcome: Go master's `pkg/planner/core/masking_policy_projection_test.go`
(66 tests), `masking_policy_at_result_test.go`, `masking_policy_diagnostics_test.go`
and `casetest/maskingpolicy/restrict_test.go` pass when ported to `tidb-session`
tests, and `./gorun-master` agrees on the probed statements.

## Go sources (gomaster 77d801c00b)

- `pkg/planner/core/masking_policy_projection.go` (983): the result tracer
  (`maskingResultBuilder`), final and predicate masking projections.
- `pkg/planner/core/masking_policy_expr_cache.go` (198): policy expression
  build and session cache.
- `pkg/planner/core/masking_policy_restrict.go` (654): RESTRICT ON checks,
  read recording, plan-cache access checks.
- `pkg/expression/scalar_function.go` `SubstituteSources`, `util.go`
  `ColumnSubstituteAllFromSource`, `constant_fold.go` `skipNotNullFolding`,
  `expression.go` `WithDisableConstantFolding` / `WithDeferredFunctions`.
- Call sites: `logical_plan_builder.go` (buildSelect / buildSetOpr final
  projection, CTE/derived guards, `maskingOuterPlans`), `expression_rewriter.go`
  (`preserveMaskingDependencies`, `maskSubqueryResult`, masking state writes),
  `planbuilder.go` (builder fields, `enterMaskedValueContext`), `point_get_plan.go`
  (`MaskingExprs`), `executor/point_get.go`, `batch_point_get.go`, `show.go`,
  `stmtctx/masking_diagnostics.go`, `plan_cache*.go`, `optimizer.go`.

## Milestones

M1. Final-projection masking for plans over DataSource, Projection, Selection,
    Sort, Limit, Join, Aggregation (FIRST_ROW, MIN/MAX), UnionAll, Window,
    Expand, CTE: port `masking_policy_projection.go` whole, the expression
    cache, `findMaskingPolicy`, the `TableSource` lookup, and the buildSelect /
    buildSetOpr call sites with Go's guards (`buildingSetOprOperands`, `isCTE`,
    `buildingCTE`, `buildingResultSetNode`). `ColumnSubstituteAllFromSource`
    lands without sources (every function substituted in place).
M2. `SubstituteSources`: the rewriter records each function's pre-cast
    arguments and rebuild closure, so type-changing policies rebuild functions
    over the masked value (`TestMaskingPolicyTypeChangingResultExpressions`).
    `skipNotNullFolding` and `preserveMaskingDependencies`.
M3. Subqueries and predicates: `maskSubqueryResult`, the predicate projection,
    `maskingOuterPlans`, scalar-subquery value contexts.
M4. Point get / batch point get `MaskingExprs` and their executors.
M5. RESTRICT ON (INSERT ... SELECT, UPDATE/DELETE sources, assignments, ON
    DUPLICATE), read recording, `masking_diagnostics.go`, plan-cache checks,
    EXPLAIN redaction, SHOW halves.

## Progress

- [x] M1 (final projection over every operator shape; the policy expression is built per use, Go's session cache not kept)
- [ ] M2
- [ ] M3
- [x] M4
- [ ] M5

## Decisions

- Rust logical plans are an owned enum tree, not shared pointers. Go's tracer
  mutates child plans in place by identity (appending raw inputs to child
  schemas); the port walks the owned tree with `&mut` and keys its caches by
  plan ID and column unique ID, as Go does.
