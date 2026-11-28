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

//! Go `pkg/util/stmtsummary` (v1) and `pkg/util/stmtsummary/v2`.
//!
//! **v1 — `pkg/util/stmtsummary` — lands complete.** `statement_summary.go`,
//! `evicted.go`, and `reader.go`: the statement-summary LRU keyed by
//! `StmtDigestKey`, the per-digest and per-interval statistics it accumulates,
//! the option surface the system variables drive, the rollup of the digests the
//! LRU evicts, and the reader that turns both into `information_schema` rows.
//! Every production symbol of the three files is here, and so are all 31 of
//! their upstream tests, one Rust test per Go test. The reader's own tests live
//! in Go's `statement_summary_test.go` and are ported next to the reader; the
//! assertions the other tests had to weaken while the reader was absent now go
//! through it again.
//!
//! **v2 — `pkg/util/stmtsummary/v2` — is IN PROGRESS and NOT complete.** The v1
//! "lands complete" claim above covers v1 only, and must not be read as
//! covering v2. Four of v2's five production files land complete —
//! [`v2::record`] (`record.go`), [`v2::column`] (`column.go`),
//! [`v2::reader`] (`reader.go`), and [`v2::stmtsummary`] (`stmtsummary.go`).
//! `v2/logger.go` remains incomplete: only the explicit marshalling, storage,
//! and rotating-writer boundaries used by the completed files are present.
//! The separate Go package under `v2/tests/` is outside this package claim.
//! See [`v2`]'s module header and each v2 module header for the exact inventory
//! and narrowings.
//!
//! `AddStatement`'s eviction path reaches the rollup through the named
//! [`statement_summary::EvictedSink`] boundary, which
//! `Arc<Mutex<`[`evicted::StmtSummaryByDigestEvicted`]`>>` implements;
//! [`statement_summary::StmtSummaryByDigestMap::new`] wires that implementation
//! in, as Go's `newStmtSummaryByDigestMap` does.
//! [`statement_summary::NoopEvictedSink`] remains for maps built through
//! [`statement_summary::StmtSummaryByDigestMap::new_stmt_summary_by_digest_map`].
//!
//! Narrowings applied to `statement_summary.go` itself:
//!
//! - `pkg/metrics` Prometheus gauges (`metrics.SetStmtSummaryWindowMetrics`)
//!   narrow to the [`statement_summary::WindowMetricsSink`] trait, defaulting
//!   to [`statement_summary::NoopWindowMetricsSink`].
//! - `go.uber.org/atomic` option cells narrow to `std::sync::atomic` types.
//! - `sync.Pool` (`StmtDigestKeyPool`) is dropped; keys are allocated per call.
//! - `github.com/pingcap/failpoint` (`mockTimeForStatementsSummary`) narrows to
//!   the [`statement_summary::StmtSummaryByDigestMap::set_mock_now`] test hook.
//! - `*stmtctx.StatementContext` narrows to
//!   [`statement_summary::StmtSummaryStmtCtx`], carrying only the fields this
//!   file reads.
//! - `execdetails.CopTasksSummary` uses the canonical
//!   `tidb_execdetails::exec_details::CopTasksSummary` owner.
//! - client-go `*util.RUDetails` / `*util.ExecDetails` use the canonical
//!   `tikv-client` `RuDetails` and already-loaded `ExecDetailsSnapshot`, so
//!   Go's atomic loads become canonical accessor calls or snapshot field
//!   reads.
//! - Go's `sql[:maxSQLLength]` byte slice becomes a UTF-8 boundary-safe
//!   truncation in [`statement_summary::format_sql`].
//!
//! Narrowings applied to `evicted.go`:
//!
//! - Go's embedded `sync.Mutex` on `stmtSummaryByDigestEvicted` moves outside
//!   the type: the map holds it as `Arc<Mutex<..>>`, and the inherent methods
//!   take `&mut self`.
//! - Go's `container/list` history becomes a `VecDeque`, and `AddEvicted`'s
//!   carried `h` list cursor becomes an index. Go's detached-node behavior
//!   after a trim (`Prev()` nil, `InsertAfter` a no-op, a match added into an
//!   unreachable node) is observationally equal to dropping the cursor.
//! - `evictedValue.history == nil` collapses into the empty-`VecDeque` case.
//! - `types.MakeDatums` / `types.NewTime` / `mysql.TypeTimestamp` narrow to
//!   `tidb-datatype`'s `Datum`, `Time`, and `TimeType::Timestamp`; Go renders
//!   `time.Unix` in the process-local zone, this crate stays in UTC.
//!
//! Narrowings applied to `reader.go`:
//!
//! - Go's `ssMap *stmtSummaryByDigestMap` pointer becomes the borrow
//!   [`reader::StmtSummaryReader`] carries; the constructor still points it at
//!   [`statement_summary::STMT_SUMMARY_BY_DIGEST_MAP`], and the field stays
//!   public because Go's tests reassign it.
//! - Go reads `summaryMap.Values()`, `beginTimeForCurInterval` and `other`
//!   under one `ssMap` lock; the ported map exposes each as its own locked
//!   accessor, so a concurrent `AddStatement` can interleave between them.
//! - Go drops `ssbd`'s lock before locking an element and then reads `ssbd`'s
//!   immutable-after-init fields unlocked; the port holds the `ssbd` guard
//!   across the element lock, in the order `AddStatement` already uses.
//! - `set.StringSet` narrows to `HashSet<String>` in
//!   [`reader::StmtSummaryChecker`].
//! - Go's package-level `columnValueFactoryMap` becomes the lookup function
//!   [`reader::column_value_factory`]; a factory returns the [`Datum`] that
//!   Go's `types.NewDatum(any)` would build from its `any`.
//!
//!   [`Datum`]: tidb_datatype::Datum
//! - `*time.Location` narrows to `chrono_tz::Tz`; `[]*model.ColumnInfo` and
//!   `*auth.UserIdentity` are the real `tidb_model::ColumnInfo` and
//!   `tidb_parser::auth::UserIdentity`.
//! - `logutil.BgLogger()` has no boundary here: a `plancodec::DecodePlan`
//!   failure is not logged, it only yields Go's empty plan string.
//!
//! Narrowings applied to the upstream tests:
//!
//! - Go's `match` compares `fmt.Sprintf("%v", …)` of each cell, so
//!   `TestToDatum` compares the same rendering of both sides rather than
//!   `Datum` equality; that keeps Go's laxity about which numeric kind a
//!   column yields.
//! - Go's `columnValueFactory(nil, nil, nil, stats)` becomes a call with a
//!   column-less reader standing in for the nil receiver, which none of the
//!   factories under test reads.
//! - `TestStmtSummaryMetrics` and `TestStmtSummaryMetricsAfterCapacityChange`
//!   read Go's process-global Prometheus gauges; here the map is built by
//!   [`statement_summary::StmtSummaryByDigestMap::new_stmt_summary_by_digest_map`] over a
//!   [`statement_summary::WindowMetricsSink`] that keeps the last values
//!   published.
//! - Go shares one reader across the goroutines of the parallel tests; the
//!   borrowing reader is shared the same way through scoped threads.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod evicted;
pub mod reader;
pub mod statement_summary;
pub mod v2;
