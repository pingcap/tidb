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

// Package coldpath provides helpers for keeping cold-path stack temporaries out
// of hot caller stack frames.
package coldpath

// Run invokes fn without inlining so cold-path stack temporaries (such as
// []zap.Field slices, fmt.Sprintf arguments, traceevent builders, failpoint
// diagnostics, and error/fallback locals) remain in fn's own frame instead of
// bloating the hot caller's static stack frame. Keeping hot frames small reduces
// runtime.newstack and runtime.copystack overhead, lowers per-goroutine stack
// memory usage, and reduces GC stack-scanning work — especially when mutually
// exclusive cold branches allocate pointer-bearing temporaries that the
// compiler cannot overlap.
//
// Usage guidelines:
//   - Only wrap genuinely cold or opt-in paths (errors, panics, timeouts,
//     retries, slow logs, fallbacks, failpoints, disabled-by-default tracing),
//     never normal hot execution paths.
//   - Keep captured outer variables read-only on the hot path and declare cold
//     output variables inside the cold branch so the hot path stays allocation-free;
//     verify with `-gcflags=-m` that the closure does not escape ("func literal
//     does not escape").
//   - Prefer named `//go:noinline` helpers instead of Run for large cohesive
//     branches, hot-path stack lifetime splitting, helpers returning values, or
//     large switch tiering.
//
//go:noinline
func Run(fn func()) {
	fn()
}
