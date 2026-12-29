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

use std::ffi::c_void;
use std::fmt;

use backtrace::{BacktraceFmt, PrintFmt};

// pingcap/errors.callers captures at most 32 return addresses.
const DEPTH: usize = 32;

/// The return addresses of the callers, read along the frame pointers as Go's
/// `runtime.Callers` does (`.cargo/config.toml` builds every crate with them).
pub(super) struct Frames {
    addresses: [usize; DEPTH],
    len: usize,
}

impl Frames {
    /// `None` where the stack's bounds are not known.
    #[inline(never)] // its own frame is the first record
    pub(super) fn capture() -> Option<Self> {
        let (mut below, high) = tidb_goruntime::proc::stack_bounds()?;
        let mut frame: usize;
        // SAFETY: copies the frame pointer register and touches nothing else.
        unsafe {
            #[cfg(target_arch = "x86_64")]
            std::arch::asm!("mov {}, rbp", out(reg) frame, options(nomem, nostack, preserves_flags));
            #[cfg(target_arch = "aarch64")]
            std::arch::asm!("mov {}, x29", out(reg) frame, options(nomem, nostack, preserves_flags));
        }
        const RECORD: usize = size_of::<[usize; 2]>();
        let mut frames = Self { addresses: [0; DEPTH], len: 0 };
        // Every record lies above the last one and inside the stack, whatever
        // a function built without frame pointers left in the register.
        while frames.len < DEPTH && frame > below && frame <= high - RECORD && frame % align_of::<usize>() == 0 {
            // SAFETY: an aligned address inside this thread's own live stack,
            // all of which is mapped.
            let [caller, address] = unsafe { std::ptr::read_volatile(frame as *const [usize; 2]) };
            if address == 0 {
                break;
            }
            frames.addresses[frames.len] = address;
            frames.len += 1;
            (below, frame) = (frame, caller);
        }
        (frames.len > 0).then_some(frames)
    }

    pub(super) fn fmt(&self, formatter: &mut fmt::Formatter<'_>, format: PrintFmt) -> fmt::Result {
        let mut print_path = |f: &mut fmt::Formatter<'_>,
                              path: backtrace::BytesOrWideString<'_>| {
            write!(f, "{}", path.into_path_buf().display())
        };
        let mut output = BacktraceFmt::new(formatter, format, &mut print_path);
        output.add_context()?;
        for &address in &self.addresses[..self.len] {
            let ip = address as *mut c_void;
            let mut frame = output.frame();
            let mut result = Ok(());
            let mut resolved = false;
            backtrace::resolve(ip, |symbol| {
                if result.is_ok() {
                    result = frame.print_raw_with_column(
                        ip,
                        symbol.name(),
                        symbol.filename_raw(),
                        symbol.lineno(),
                        symbol.colno(),
                    );
                }
                resolved = true;
            });
            result?;
            if !resolved {
                frame.print_raw(ip, None, None, None)?;
            }
        }
        output.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[inline(never)] // its stack frame is what is measured
    fn nested_capture(depth: usize) -> Frames {
        if depth == 0 {
            return Frames::capture().unwrap();
        }
        std::hint::black_box(nested_capture(depth - 1))
    }

    #[test]
    fn caps_capture_at_pingcap_error_stack_depth() {
        let stack = nested_capture(2 * DEPTH);
        assert_eq!(stack.len, DEPTH);
        assert!(stack.addresses.iter().all(|&address| address != 0));
    }
}
