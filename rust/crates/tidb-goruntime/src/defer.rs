//! Go's `defer` statement.

/// What [`defer`] returns: the deferred call.
struct Deferred<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for Deferred<F> {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}

/// Go `defer f()`: `f` runs when what this returns is dropped, a panic
/// included.
#[must_use = "the call runs at once when this is not held"]
pub fn defer<F: FnOnce()>(f: F) -> impl Drop + use<F> {
    Deferred(Some(f))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    #[test]
    fn deferred_calls_run_last_first_and_through_a_panic() {
        let calls = RefCell::new(Vec::new());
        let body = std::panic::AssertUnwindSafe(|| {
            let _first = super::defer(|| calls.borrow_mut().push("first"));
            let _second = super::defer(|| calls.borrow_mut().push("second"));
            calls.borrow_mut().push("body");
            panic!("stop");
        });
        assert!(std::panic::catch_unwind(body).is_err());
        assert_eq!(*calls.borrow(), ["body", "second", "first"]);
    }
}
