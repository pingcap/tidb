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

M2. `SubstituteSources`: the rewriter records each function's pre-cast
    arguments and rebuild closure, so type-changing policies rebuild functions
    over the masked value (`TestMaskingPolicyTypeChangingResultExpressions`).
    `skipNotNullFolding` and `preserveMaskingDependencies`.
M3. Subqueries and predicates: `maskSubqueryResult`, the predicate projection,
    `maskingOuterPlans`, scalar-subquery value contexts.
M5. RESTRICT ON (INSERT ... SELECT, UPDATE/DELETE sources, assignments, ON
    DUPLICATE), read recording, `masking_diagnostics.go`, plan-cache checks,
    EXPLAIN redaction, SHOW halves.

## Progress

- [x] M2 `deferCollation`: a collation invalid for the column's charset is deferred (`SubstituteSources.Defer`) and raised by `BuilderParts::build` (Go Build's `PendingError`) unless the masking rebuild validated it; the reapply always casts (Go `applyExplicitCollation`). The key is the node's text and the original names of its columns (Rust builds read copies of the tree, so node addresses differ between a CTE's builds); a CTE's builds share one definition tree.
- [x] M2 IFNULL shortcut: Go `rewriteFuncCall`'s `ast.Ifnull` arm (`IFNULL(col, x)` over a NOT NULL column is the column when the IFNULL has its type) with its `!preserveMaskingDependencies` guard. With Go's inferred types the shortcut fires only for a NULL fallback, where the guard cannot change a value, so no test observes the guard.
- [ ] M2: the session-wide masking expression cache (`SessionVars.MaskingPolicyExprCache`); the port builds the policy expression per use, with the same results.
- [x] A subquery in a window function's argument is planned: `check_window_func_args` rewrites the arguments with the plan as Go `buildArgs4WindowFunc` does (the Apply it builds is dropped); `masking_policy_scalar_subquery_in_function_args` runs Go's five window statements.
- [x] Every Go test of `masking_policy_projection_test.go` is ported (`comm` of the Go `func Test` names against the Rust `Go \`Test...\`` doc comments lists none). The MDL replacement tests brought Go `SessionExtendedInfoSchema.MdlTables` (`TableByID` reads it first) and `SetMaskingPolicySchema` (policies of a replaced table come from the schema it was taken from).
- [x] Parser: Go master's `TableNameExpr` is `Expr::TableName`, the argument of the keyword `NEXTVAL`/`LASTVAL`/`SETVAL` and `NEXT VALUE FOR`; a quoted `` `lastval`(c) `` evaluates `c` (Go master; the hand-written Go parser takes `c` as the name, a divergence from master). `masking_policy_diagnostics_lastval_evaluated_name` runs.

## Decisions

- State writes (Go `checkMaskingStateWrite`) are checked when the plan they
  were rewritten over is complete: at the end of each query block, before
  its masking projection and before a subquery is evaluated, and after each
  DML assignment and VALUES row. The Rust rewriter has no plan to check
  against. A subquery's reads of outer columns are checked by the enclosing
  block. A statement that fails for two reasons may report the other first.
- The policy cache is preloaded by an `InfoCache` publish hook, right after
  a schema is published, not inside the build (the build's `loading` lock
  deadlocks the preload's snapshot read).
- Go marks the build context with `SkipNotNullFolding`; the Rust builds share
  no one context, so the mark is a scoped thread-local (like the fold's
  suspension).
- Rust keeps a diagnostic's code and rendered text, not its template and
  arguments: `tidb_stmtctx::masking_diagnostics` recovers the arguments by
  matching the text against the error code's catalog template, which gives
  Go's result whenever the error was raised with that template.
- Go evaluates a deferred constant where the plan runs (`getLazyDatum`); the
  executor's expression copy keeps the deferred expression of one no rebuild
  evaluated (a masking policy's `CURRENT_USER()`), instead of dropping it with
  the planning-time NULL.
- Rust logical plans are an owned enum tree, not shared pointers. Go's tracer
  mutates child plans in place by identity (appending raw inputs to child
  schemas); the port walks the owned tree with `&mut` and keys its caches by
  plan ID and column unique ID, as Go does.
