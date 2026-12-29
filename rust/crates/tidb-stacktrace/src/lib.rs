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

//! Captures the native caller stack of a TiDB error and resolves it on demand.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::backtrace::{Backtrace, BacktraceStatus};
use std::fmt;

#[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
#[allow(unsafe_code)]
mod frames;

/// A captured native stack. Capturing does not resolve addresses to symbols.
pub struct StackTrace(Inner);

enum Inner {
    #[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
    Frames(frames::Frames),
    Portable(Backtrace),
}

impl StackTrace {
    /// Captures the caller's stack regardless of the backtrace environment.
    pub fn capture() -> Self {
        #[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
        if let Some(frames) = frames::Frames::capture() {
            return Self(Inner::Frames(frames));
        }

        Self(Inner::Portable(Backtrace::force_capture()))
    }

    /// Reports whether the capture found a usable native stack.
    pub fn status(&self) -> BacktraceStatus {
        match &self.0 {
            #[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
            Inner::Frames(_) => BacktraceStatus::Captured,
            Inner::Portable(trace) => trace.status(),
        }
    }
}

impl fmt::Display for StackTrace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            #[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
            Inner::Frames(frames) => frames.fmt(formatter, backtrace::PrintFmt::Short),
            Inner::Portable(trace) => fmt::Display::fmt(trace, formatter),
        }
    }
}

impl fmt::Debug for StackTrace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            #[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
            Inner::Frames(frames) => frames.fmt(formatter, backtrace::PrintFmt::Full),
            Inner::Portable(trace) => fmt::Debug::fmt(trace, formatter),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[inline(never)] // its stack frame is what is measured
    fn known_stack_capture_caller() -> StackTrace {
        std::hint::black_box(StackTrace::capture())
    }

    /// Errors are captured on goroutines: there too the callers come from the
    /// frame pointers, not from the unwinder, which costs 70 us a capture.
    #[cfg(all(unix, any(target_arch = "x86_64", target_arch = "aarch64")))]
    #[test]
    fn captures_the_calling_function_by_frame_pointers() {
        let check = |place: &str| {
            let trace = known_stack_capture_caller();
            assert!(matches!(trace.0, Inner::Frames(_)), "unwound on {place}");
            assert_eq!(trace.status(), BacktraceStatus::Captured);
            let rendered = trace.to_string();
            assert!(rendered.contains("known_stack_capture_caller"), "{place}: {rendered}");
            assert!(rendered.contains("captures_the_calling_function"), "{place}: {rendered}");
        };
        check("a thread");
        tidb_goruntime::go::spawn(move || check("a goroutine")).join().unwrap();
    }

    /// A segment `maybe_grow` added has no known bounds: the unwinder serves it.
    #[test]
    fn a_grown_stack_segment_is_captured_too() {
        let trace = stacker_grow(known_stack_capture_caller);
        assert!(trace.to_string().contains("known_stack_capture_caller"), "{trace}");
    }

    fn stacker_grow<R>(f: impl FnOnce() -> R) -> R {
        // A red zone no stack satisfies.
        tidb_goruntime::proc::maybe_grow(1 << 40, 1 << 20, f)
    }

    #[test]
    fn portable_stack_can_be_rendered() {
        let native = Backtrace::force_capture();
        let expected = native.to_string();
        let trace = StackTrace(Inner::Portable(native));
        assert_eq!(trace.to_string(), expected);
    }
}
