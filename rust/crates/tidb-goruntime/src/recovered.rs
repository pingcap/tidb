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
// See the License for the specific language governing permissions and
// limitations under the License.

//! A `recover()` value as Go prints it.

use std::any::Any;

/// What a payload no Rust formatter knows prints as.
pub const NON_STRING_PANIC: &str = "non-string panic payload";

/// Go `fmt.Sprint(r)` (`%v`) of a `recover()` value. A Rust panic carries a
/// `&str` or `String` message (`panic!`) or a typed value (`panic_any`); a
/// typed error is turned into that error by the crate that knows its type
/// (Go `util.GetRecoverError`, `tidb_driver_error::panic_recovery`), so this
/// formats the messages.
#[must_use]
pub fn sprint(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_owned();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    NON_STRING_PANIC.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_prints_as_itself() {
        let literal = std::panic::catch_unwind(|| panic!("boom")).unwrap_err();
        assert_eq!(sprint(literal.as_ref()), "boom");
        let formatted = std::panic::catch_unwind(|| panic!("boom {}", 7)).unwrap_err();
        assert_eq!(sprint(formatted.as_ref()), "boom 7");
        let typed = std::panic::catch_unwind(|| std::panic::panic_any(7_u8)).unwrap_err();
        assert_eq!(sprint(typed.as_ref()), NON_STRING_PANIC);
    }
}
