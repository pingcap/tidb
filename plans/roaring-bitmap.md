# Add roaring64_contains, roaring64_cardinality, roaring_contains, roaring_cardinality SQL functions

This ExecPlan is a living document. Keep `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` up to date as work proceeds.

Reference: `PLANS.md` at repository root; this plan must be maintained according to it.

## Purpose / Big Picture

After this change, TiDB can evaluate Roaring bitmap membership in SQL, without pulling rows to the application.

The concrete use case: an experimentation platform stores per-arm membership as 64-bit portable Roaring bitmaps in a `MEDIUMBLOB` column. Each blob covers one chunk of `2^24` member IDs and is at most ~2 MB. A metrics table has ~3 B rows keyed by `member_id BIGINT`. The target query is:

    SELECT COUNT(*), SUM(value)
    FROM metrics
    WHERE member_id >= 256 << 24 AND member_id < 257 << 24
      AND roaring64_contains(
            (SELECT bitmap FROM arm_bitmap
             WHERE experiment_id = 1 AND treatment_id = 1
               AND time_bucket = '2026-12-16 00:00:00' AND chunk_id = 256),
            member_id);

Before this change the application had to fetch every metric row and filter client-side. After this change filtering happens inside TiDB, so only matching rows are returned.

## Progress

- [x] (2026-12-15) Added `github.com/RoaringBitmap/roaring v1.9.4` to `go.mod` / `go.sum`.
- [x] (2026-12-15) Created `pkg/util/roaringbytes/roaringbytes.go` — thin wrapper exposing `ReadPortable32`, `ReadPortable64`, `Contains32`, `Cardinality32`, `Contains64`, `Cardinality64`.
- [x] (2026-12-15) Created `pkg/util/roaringbytes/roaringbytes_test.go` — 7 tests including corrupt-bytes coverage.
- [x] (2026-12-15) Created `pkg/util/roaringbytes/BUILD.bazel`.
- [x] (2026-12-15) Added 4 function name constants to `pkg/parser/ast/functions.go`.
- [x] (2026-12-15) Created `pkg/expression/builtin_bitmap.go` — 4 function classes with row-eval implementations.
- [x] (2026-12-15) Created `pkg/expression/builtin_bitmap_vec.go` — vectorized implementations with constant-bitmap optimization.
- [x] (2026-12-15) Registered 4 functions in `funcs` map in `pkg/expression/builtin.go`.
- [x] (2026-12-15) Regenerated `pkg/expression/builtin_threadsafe_generated.go` via `go generate`.
- [x] (2026-12-15) Updated `pkg/expression/function_traits_test.go` (`knownGood` list).
- [x] (2026-12-15) Updated `tests/integrationtest/r/executor/show.result` (4 new function names).
- [x] (2026-12-15) Updated `pkg/expression/BUILD.bazel` and `DEPS.bzl` for Bazel.
- [x] (2026-12-15) Created `pkg/expression/builtin_bitmap_test.go` — 6 tests.
- [x] (2026-12-15) All Go tests pass: `roaringbytes` (7/7), `expression/TestRoaring*` (6/6), `function_traits` (2/2).
- [ ] Run `make bazel_prepare` on a machine with Bazel/Bazelisk installed.
- [ ] Run `make lint` and fix any lint findings.
- [ ] Run integration test recording (`tests/integrationtest`) to verify `show.result`.
- [ ] End-to-end test on a local `tidb-server` (unistore) with the target query.
- [ ] PR review and merge.

## Surprises & Discoveries

- Bazel is not installed on the development machine. `BUILD.bazel` files and `DEPS.bzl` entries were written manually from the existing patterns. `make bazel_prepare` must be run on a Bazel-equipped machine before the PR is submitted.
- The `roaring64` sub-package serialization format is the 64-bit extension of the portable spec (documented at https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations). It is distinct from the 32-bit format; using the wrong deserializer will return an error, not silently wrong results.

## Decision Log

- Decision: Store bitmaps in existing `VARBINARY`/`MEDIUMBLOB` columns; no new column type.
  Rationale: Out of scope per spec; minimizes surface area.
  Date/Author: 2026-12-15 / plan author.

- Decision: Use `github.com/RoaringBitmap/roaring` Go library instead of a custom parser.
  Rationale: It is the reference Go implementation of the portable Roaring spec; well-tested against CRoaring.
  Date/Author: 2026-12-15 / plan author.

- Decision: Constant-bitmap optimization in `vecEvalInt` for `contains` functions.
  Rationale: The bitmap blob is typically a correlated scalar subquery result — constant within the query. Without the optimization, a ~2 MB bitmap is deserialized 1,024 times per batch. With it, deserialization happens once per batch.
  Date/Author: 2026-12-15 / plan author.

- Decision: `builtin_bitmap_vec.go` imports `roaring` and `roaring64` directly (not via `roaringbytes`) for the constant-bitmap path.
  Rationale: The vectorized `contains` needs the `*Bitmap` object to call `Contains` in a loop. Exposing `ReadPortable32`/`ReadPortable64` from `roaringbytes` and using them in the expression file is clean and avoids leaking the library type out of the utility package.
  Date/Author: 2026-12-15 / plan author.

## Outcomes & Retrospective

(To be filled after end-to-end validation.)

## Context and Orientation

TiDB is a distributed SQL database in Go. Adding a new SQL scalar function requires touching four areas:

1. **Parser** (`pkg/parser/ast/functions.go`): add a string constant for the function name. TiDB uses these constants as keys in a map — no grammar changes are needed for functions that are not reserved words.

2. **Expression evaluator** (`pkg/expression/`): implement the function class (type checks, argument count) and both a row-level `evalInt` and a vectorized `vecEvalInt`. The vectorized path is used in bulk scans; the row path is used for single-row lookups and fallback.

3. **Function registry** (`pkg/expression/builtin.go`): register the function class in the `funcs` map, keyed by the parser constant.

4. **Generated code** (`pkg/expression/builtin_threadsafe_generated.go`): re-run `go generate .` in `pkg/expression` after adding new `builtin*Sig` structs.

Key files:
- `pkg/parser/ast/functions.go` — all SQL function name constants.
- `pkg/expression/builtin.go` — `funcs` map and `go:generate` directives.
- `pkg/expression/builtin_bitmap.go` — new file; function classes and row eval.
- `pkg/expression/builtin_bitmap_vec.go` — new file; vectorized eval.
- `pkg/expression/function_traits_test.go` — `knownGood` list must include every new function name.
- `tests/integrationtest/r/executor/show.result` — golden file listing all built-in functions; must include new names in alphabetical order.

## Plan of Work

Already complete; see Progress above.

## Concrete Steps

Build and test:

    cd /home/ayush571995/tidb
    go build ./pkg/util/roaringbytes/...
    go build ./pkg/expression/...
    go test ./pkg/util/roaringbytes/... -v
    go test ./pkg/expression/ -run "TestRoaring" -v
    go test ./pkg/expression/ -run "TestIllegalFunctions4GeneratedColumns|TestUnfoldable" -v

Regenerate threadsafe file (already done; re-run if any builtin*Sig struct changes):

    (cd pkg/expression && go generate .)

Bazel (requires Bazel/Bazelisk):

    make bazel_prepare

Benchmark (constant-bitmap optimization):

    go test ./pkg/expression/ -run "^$" -bench BenchmarkRoaring64ContainsConstBitmap -benchmem -benchtime=3s
    go test ./pkg/util/roaringbytes/ -run "^$" -bench BenchmarkContains64Constant -benchmem -benchtime=3s

Expected results (observed 2026-12-15):
- `BenchmarkContains64Constant` (roaringbytes): ~16 ns/op, 0 B/op — this is the per-row cost once the bitmap is decoded.
- `BenchmarkRoaring64ContainsConstBitmap` (expression row-eval path): ~2300 ns/op — includes one full bitmap decode per call; vectorized batches amortize this across 1024 rows.

## Validation and Acceptance

1. All targeted tests pass (see Concrete Steps).
2. `make lint` passes.
3. On a local tidb-server (unistore), the following query returns correct totals for member IDs above 2^32:

       SELECT COUNT(*), SUM(value)
       FROM metrics
       WHERE member_id >= 256 << 24 AND member_id < 257 << 24
         AND roaring64_contains(
               (SELECT bitmap FROM arm_bitmap
                WHERE experiment_id = 1 AND treatment_id = 1
                  AND time_bucket = '2026-12-16 00:00:00' AND chunk_id = 256),
               member_id);

4. `SHOW BUILTIN FUNCTIONS` (or equivalent) lists all 4 new function names.

## Idempotence and Recovery

All steps are safe to re-run. `go generate .` overwrites `builtin_threadsafe_generated.go` with a fresh version; running it again produces the same output. `make bazel_prepare` is idempotent.

## Artifacts and Notes

Benchmark results (2026-12-15):

    BenchmarkContains64Constant-20   222469314   16.53 ns/op   0 B/op   0 allocs/op
    BenchmarkRoaring64ContainsConstBitmap-20   1506142   2339 ns/op   17993 B/op   16 allocs/op

The 16 ns vs 2339 ns difference illustrates the value of the constant-bitmap optimization in the vectorized path: at 1024 rows per batch, the total batch cost drops from ~2.4 ms to ~16 µs for the bitmap access portion.

## Interfaces and Dependencies

In `pkg/util/roaringbytes/roaringbytes.go`:

    func ReadPortable32(data []byte) (*roaring.Bitmap, error)
    func ReadPortable64(data []byte) (*roaring64.Bitmap, error)
    func Contains32(data []byte, id uint32) (bool, error)
    func Cardinality32(data []byte) (uint64, error)
    func Contains64(data []byte, id uint64) (bool, error)
    func Cardinality64(data []byte) (uint64, error)

In `pkg/parser/ast/functions.go`:

    Roaring64Contains    = "roaring64_contains"
    Roaring64Cardinality = "roaring64_cardinality"
    RoaringContains      = "roaring_contains"
    RoaringCardinality   = "roaring_cardinality"

In `pkg/expression/builtin_bitmap.go`:

    type roaring64ContainsFunctionClass struct { baseFunctionClass }
    type builtinRoaring64ContainsSig struct { baseBuiltinFunc }
    type roaring64CardinalityFunctionClass struct { baseFunctionClass }
    type builtinRoaring64CardinalitySig struct { baseBuiltinFunc }
    type roaringContainsFunctionClass struct { baseFunctionClass }
    type builtinRoaringContainsSig struct { baseBuiltinFunc }
    type roaringCardinalityFunctionClass struct { baseFunctionClass }
    type builtinRoaringCardinalitySig struct { baseBuiltinFunc }
