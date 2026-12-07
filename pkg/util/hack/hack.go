// Copyright 2015 PingCAP, Inc.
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

package hack

import (
	"runtime"
	"unsafe"
)

// MutableString can be used as string via string(MutableString) without performance loss.
type MutableString string

// String converts slice to MutableString without copy.
// The MutableString can be converts to string without copy.
// Use it at your own risk.
func String(b []byte) MutableString {
	if len(b) == 0 {
		return ""
	}
	return MutableString(unsafe.String(unsafe.SliceData(b), len(b)))
}

// Slice converts string to slice without copy.
// Use at your own risk.
func Slice(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

func init() {
	checkMapABI()
}

// GetBytesFromPtr return a bytes array from the given ptr and length
func GetBytesFromPtr(ptr unsafe.Pointer, length int) []byte {
	return unsafe.Slice((*byte)(ptr), length)
}

// Cold runs fn without inlining so cold-path stack temporaries (such as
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
//   - Prefer named `//go:noinline` helpers instead of Cold for hot-path stack
//     lifetime splitting, helpers returning values, or large switch tiering.
//
//go:noinline
func Cold(fn func()) {
	fn()
}

// GrowStack16K pre-grows the current goroutine's stack to at least 16 KB.
//
// An out-of-line 8 KB stack frame (8192 B + saved BP + ~928 B Go stackGuard >
// 8 KB) forces a goroutine starting with a 2/4/8 KB stack to grow to 16 KB in a
// single shallow runtime.morestack call at worker entry, then releases the 8 KB
// frame on return so nearly the full ~15 KB usable stack remains available to
// subsequent calls.
//
// Keeping the target at 16 KB (rather than a 16 KB inline ballast, which forces
// a 32 KB stack) is intentional: Go's per-P mcache.stackcache only caches stacks
// strictly smaller than _StackCacheSize (32 KB in runtime/stack.go), so 32 KB
// stacks fall back to mheap_.allocManual/freeManual under the global heap lock.
//
//go:noinline
func GrowStack16K() {
	var data [8192]byte
	runtime.KeepAlive(&data)
}
