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

//! Go `github.com/pingcap/failpoint` and `pkg/testkit/testfailpoint`.
//!
//! A failpoint is named as failpoint-ctl names Go's: the package path plus
//! the `Inject` name (`github.com/pingcap/tidb/pkg/store/copr/x`), so a Go
//! test's `failpoint.Enable(path, terms)` ports verbatim. Terms are Go's
//! (`return(true)`, `3*return("x")`, `pause`, `panic`, `sleep(10)`). A build
//! without the `failpoints` feature (Go without failpoint-ctl) compiles every
//! failpoint out.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

/// Go `failpoint.Value`: the term's `return` argument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Value(Option<String>);

impl Value {
    /// Go `val.(bool)`.
    pub fn bool(&self) -> bool {
        match self.0.as_deref() {
            Some("true") => true,
            Some("false") => false,
            other => panic!("failpoint value {other:?} is not a bool"),
        }
    }

    /// Go `v, ok := val.(bool)`.
    pub fn as_bool(&self) -> Option<bool> {
        match self.0.as_deref() {
            Some("true") => Some(true),
            Some("false") => Some(false),
            _ => None,
        }
    }

    /// Go `val.(int)`.
    pub fn int(&self) -> i64 {
        self.0
            .as_deref()
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| panic!("failpoint value {:?} is not an int", self.0))
    }

    /// Go `v, ok := val.(int)`.
    pub fn as_int(&self) -> Option<i64> {
        self.0.as_deref().and_then(|value| value.parse().ok())
    }

    /// Go `v, ok := val.(string)`.
    pub fn as_string(&self) -> Option<String> {
        go_quoted_string(self.0.as_deref()?)
    }

    /// Go `val.(string)`.
    pub fn string(&self) -> String {
        self.as_string()
            .unwrap_or_else(|| panic!("failpoint value {:?} is not a string", self.0))
    }
}

/// Go failpoint `parseVal`'s `fmt.Sscanf(desc, "%q", &s)`: a double-quoted
/// literal with Go escapes, or a back-quoted raw one.
fn go_quoted_string(value: &str) -> Option<String> {
    if !(value.starts_with('"') || value.starts_with('`')) {
        return None;
    }
    String::from_utf8(tidb_go_strconv::unquote(value.as_bytes()).ok()?).ok()
}

static ACTIVE_FAILPOINTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Serializes every configuration change with its count refresh: two
/// threads each reading `fail::list()` and storing its length would let the
/// older reading land last and hide an enabled failpoint from `eval`.
static CONFIGURE: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());

/// A failpoint's configurations.
#[derive(Default)]
struct Configured {
    /// How many there were: a `pause` term holds its goroutines until the
    /// next one (Go `Failpoint.Pause`'s wait on `waitChan`).
    count: u64,
    /// The terms of the last one, as they were given.
    terms: String,
}

static CONFIGURED: std::sync::LazyLock<
    tidb_goruntime::sync::Mutex<std::collections::HashMap<String, Configured>>,
> = std::sync::LazyLock::new(Default::default);
static RECONFIGURED: tidb_goruntime::sync::Condvar = tidb_goruntime::sync::Condvar::new();

/// Applies one configuration change of `name` to `terms`, which gets the
/// number of this configuration, and republishes the active count.
fn configure<R>(name: &str, terms: &str, change: impl FnOnce(u64) -> R) -> R {
    let _serialized = CONFIGURE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let configuration = {
        let mut configured = CONFIGURED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let configured = configured.entry(name.to_owned()).or_default();
        configured.count += 1;
        configured.terms = terms.to_owned();
        configured.count
    };
    RECONFIGURED.notify_all();
    let result = change(configuration);
    ACTIVE_FAILPOINTS.store(fail::list().len(), std::sync::atomic::Ordering::Release);
    result
}

/// Returns `true` when at least one failpoint is currently active.
#[inline]
#[must_use]
pub fn has_active_failpoints() -> bool {
    cfg!(feature = "failpoints")
        && ACTIVE_FAILPOINTS.load(std::sync::atomic::Ordering::Acquire) != 0
}

/// Go `failpoint.Eval(name)`: the value when the failpoint fires.
#[inline]
pub fn eval(name: &str) -> Option<Value> {
    if cfg!(feature = "failpoints")
        && ACTIVE_FAILPOINTS.load(std::sync::atomic::Ordering::Acquire) != 0
    {
        fail::eval(name, Value)
    } else {
        None
    }
}

/// Go's `pause` and `sleep` hold the goroutine that evaluates them. `fail`'s
/// hold its thread, and every other goroutine that runs there: alone, they
/// are configured as callbacks, which `fail` runs with no lock held.
fn waiting_term(name: &str, terms: &str, configuration: u64) -> Option<Box<dyn Fn() + Send + Sync>> {
    if terms == "pause" {
        let name = name.to_owned();
        return Some(Box::new(move || {
            let mut configured = CONFIGURED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            while configured.get(&name).is_some_and(|configured| configured.count == configuration) {
                configured = RECONFIGURED.wait(configured).unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }));
    }
    let millis = terms.strip_prefix("sleep(")?.strip_suffix(')')?.parse().ok()?;
    Some(Box::new(move || tidb_goruntime::proc::sleep(std::time::Duration::from_millis(millis))))
}

/// Go `failpoint.Inject(name, f)`.
#[inline]
pub fn inject(name: &str, f: impl FnOnce(Value)) {
    if let Some(value) = eval(name) {
        f(value);
    }
}

/// Go `failpoint.Enable(name, terms)`.
///
/// # Errors
/// The terms do not parse.
pub fn enable(name: &str, terms: &str) -> Result<(), String> {
    assert!(
        cfg!(feature = "failpoints"),
        "failpoint {name} is enabled in a build without tidb-failpoint/failpoints"
    );
    configure(name, terms, |configuration| match waiting_term(name, terms, configuration) {
        Some(wait) => fail::cfg_callback(name, wait),
        None => fail::cfg(name, &go_panic_terms(terms)),
    })
}

/// Go failpoint's `init`: `GO_FAILPOINTS` is
/// `<FAILPOINT>=<TERMS>[;<FAILPOINT>=<TERMS>;...]`; an entry that does not
/// split into exactly two parts on `=`, or whose terms do not parse, is Go's
/// "bad failpoint" (the process exits). A build without the `failpoints`
/// feature has no failpoint sites, so it checks the format only.
///
/// # Errors
/// Go's message for the first bad entry.
fn init_from_env_str(spec: &str) -> Result<(), String> {
    for fp in spec.split(';') {
        let fp_terms: Vec<&str> = fp.split('=').collect();
        let [name, terms] = fp_terms[..] else {
            return Err(format!("bad failpoint {fp:?}"));
        };
        if cfg!(feature = "failpoints") {
            enable(name, terms).map_err(|error| format!("bad failpoint {error}"))?;
        }
    }
    Ok(())
}

/// Go failpoint's `init`: enables each failpoint `GO_FAILPOINTS` names.
///
/// # Errors
/// Go's "bad failpoint" message; Go then exits with status 1.
pub fn init_from_env() -> Result<(), String> {
    match std::env::var("GO_FAILPOINTS") {
        Ok(spec) if !spec.is_empty() => init_from_env_str(&spec),
        _ => Ok(()),
    }
}

/// Go failpoint `actPanic`: `panic(fmt.Sprintf("failpoint panic: %v", val))`
/// with a value, `panic("failpoint panic")` without. `fail` panics with the
/// action's raw argument (or its own text), so each `panic` term is given
/// Go's message.
fn go_panic_terms(terms: &str) -> String {
    terms
        .split("->")
        .map(|term| {
            let action_start = term
                .char_indices()
                .find(|&(_, c)| !(c.is_ascii_digit() || c == '.' || c == '%' || c == '*'))
                .map_or(term.len(), |(index, _)| index);
            let (prefix, action) = term.split_at(action_start);
            if action == "panic" {
                return format!("{prefix}panic(failpoint panic)");
            }
            match action.strip_prefix("panic(").and_then(|rest| rest.strip_suffix(')')) {
                Some(value) => {
                    let value = go_quoted_string(value).unwrap_or_else(|| value.to_owned());
                    format!("{prefix}panic(failpoint panic: {value})")
                }
                None => term.to_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join("->")
}

/// The functions `enable_call` registers, by failpoint name.
type CallFn = std::sync::Arc<dyn Fn(&mut dyn std::any::Any) + Send + Sync>;

static CALLS: std::sync::LazyLock<tidb_goruntime::sync::RwLock<std::collections::HashMap<String, CallFn>>> =
    std::sync::LazyLock::new(Default::default);

/// Go `failpoint.InjectCall(name, args...)`: while the failpoint is enabled,
/// the function `enable_call` registered runs with the site's arguments,
/// which Go passes by pointer (a site without arguments passes `&mut ()`).
pub fn inject_call(name: &str, args: &mut dyn std::any::Any) {
    if eval(name).is_some() {
        let call = CALLS
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .cloned();
        if let Some(call) = call {
            call(args);
        }
    }
}

/// Go `failpoint.EnableCall(name, fn)`: `fn` runs at the failpoint's
/// `InjectCall`. Like Go's, it registers in a build without failpoints, where
/// no site calls it.
///
/// # Errors
/// The failpoint cannot be configured.
pub fn enable_call(
    name: &str,
    f: impl Fn(&mut dyn std::any::Any) + Send + Sync + 'static,
) -> Result<(), String> {
    CALLS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(name.to_owned(), std::sync::Arc::new(f));
    configure(name, "return", |_| fail::cfg(name, "return"))
}

/// Go `testfailpoint.EnableCall(t, name, fn)`: the failpoint is disabled
/// when the guard drops.
#[must_use]
pub fn enable_call_for_test(name: &str, f: impl Fn(&mut dyn std::any::Any) + Send + Sync + 'static) -> Guard {
    assert!(
        cfg!(feature = "failpoints"),
        "failpoint {name} is enabled in a build without tidb-failpoint/failpoints"
    );
    enable_call(name, f).unwrap_or_else(|error| panic!("enable failpoint {name}: {error}"));
    Guard(name.to_owned())
}

/// An adapter over `inject_call`: Go `failpoint.InjectCall(name, args...)` whose arguments borrow from the
/// site (Go passes `e`, `&err` and other pointers that `&mut dyn Any` cannot
/// carry): while the failpoint is enabled, `call` runs with the function
/// `enable_call_ref_for_test` registered, which has type `F`.
pub fn inject_call_ref<F: ?Sized + 'static>(name: &str, call: impl FnOnce(&F)) {
    let mut registered: Option<std::sync::Arc<F>> = None;
    inject_call(name, &mut registered);
    if let Some(f) = registered {
        call(&f);
    }
}

/// Go `failpoint.EnableCall(name, fn)` for an `inject_call_ref` site: `F` is
/// the site's function type.
///
/// # Errors
/// The failpoint cannot be configured.
pub fn enable_call_ref<F: ?Sized + Send + Sync + 'static>(name: &str, f: std::sync::Arc<F>) -> Result<(), String> {
    let site = name.to_owned();
    enable_call(name, move |slot| {
        let slot = slot
            .downcast_mut::<Option<std::sync::Arc<F>>>()
            .unwrap_or_else(|| panic!("failpoint {site} is injected with another function type"));
        *slot = Some(std::sync::Arc::clone(&f));
    })
}

/// Go `testfailpoint.EnableCall(t, name, fn)` for an `inject_call_ref` site:
/// the failpoint is disabled when the guard drops.
#[must_use]
pub fn enable_call_ref_for_test<F: ?Sized + Send + Sync + 'static>(name: &str, f: std::sync::Arc<F>) -> Guard {
    assert!(
        cfg!(feature = "failpoints"),
        "failpoint {name} is enabled in a build without tidb-failpoint/failpoints"
    );
    enable_call_ref(name, f).unwrap_or_else(|error| panic!("enable failpoint {name}: {error}"));
    Guard(name.to_owned())
}

/// Go `failpoint.List()` with each failpoint's terms (Go `Status`).
#[must_use]
pub fn list() -> Vec<(String, String)> {
    let configured = CONFIGURED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    fail::list()
        .into_iter()
        .map(|(name, terms)| {
            let terms = configured.get(&name).map_or(terms, |configured| configured.terms.clone());
            (name, terms)
        })
        .collect()
}

/// Go `failpoint.Disable(name)`.
pub fn disable(name: &str) {
    CALLS.write().unwrap_or_else(std::sync::PoisonError::into_inner).remove(name);
    configure(name, "", |_| fail::remove(name));
}

/// Go `testfailpoint.Enable(t, name, terms)`: the failpoint is disabled when
/// the guard drops (Go's `t.Cleanup`).
#[must_use]
pub fn enable_for_test(name: &str, terms: &str) -> Guard {
    enable(name, terms).unwrap_or_else(|error| panic!("enable failpoint {name}: {error}"));
    Guard(name.to_owned())
}

/// Disables its failpoint on drop.
pub struct Guard(String);

impl Drop for Guard {
    fn drop(&mut self) {
        disable(&self.0);
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod tests {
    use super::*;

    /// Go failpoint `parseVal`: `return("...")` unescapes Go escapes and
    /// `return(`...`)` keeps a raw string, both as `val.(string)`.
    #[test]
    fn string_values_scan_like_go_percent_q() {
        let value = |text: &str| Value(Some(text.to_owned()));
        assert_eq!(value(r#""a\"b\n""#).string(), "a\"b\n");
        assert_eq!(value(r#"`{"k":"v\n"}`"#).string(), r#"{"k":"v\n"}"#);
        assert_eq!(value("1").as_string(), None);
        assert_eq!(value("true").as_string(), None);
    }

    #[test]
    fn terms_and_values_are_gos() {
        let name = "github.com/pingcap/tidb/pkg/failpoint/x";
        assert_eq!(eval(name), None);
        let _guard = enable_for_test(name, "2*return(\"a\")");
        assert_eq!(eval(name).map(|value| value.string()), Some("a".to_owned()));
        assert_eq!(eval(name).map(|value| value.string()), Some("a".to_owned()));
        assert_eq!(eval(name), None);
        enable(name, "return(true)").unwrap();
        assert!(eval(name).unwrap().bool());
        enable(name, "return(-3)").unwrap();
        assert_eq!(eval(name).unwrap().int(), -3);
        disable(name);
        assert_eq!(eval(name), None);
    }

    /// Go `actPanic`: `failpoint panic: <val>`, or `failpoint panic`.
    #[test]
    fn panic_terms_panic_with_gos_message() {
        let name = "github.com/pingcap/tidb/pkg/failpoint/panic";
        let message = |terms: &str| {
            let _guard = enable_for_test(name, terms);
            let payload = std::panic::catch_unwind(|| eval(name)).expect_err("the failpoint panics");
            payload.downcast_ref::<String>().cloned().or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        };
        assert_eq!(message("panic(\"x y\")").as_deref(), Some("failpoint panic: x y"));
        assert_eq!(message("panic").as_deref(), Some("failpoint panic"));
        assert_eq!(message("1*panic(3)").as_deref(), Some("failpoint panic: 3"));
        assert_eq!(go_panic_terms("2*return(1)->panic"), "2*return(1)->panic(failpoint panic)");
    }

    /// Go's `pause` and `sleep` stop one goroutine: the others of its thread
    /// go on.
    #[test]
    fn waiting_terms_hold_only_their_goroutine() {
        let name = "github.com/pingcap/tidb/pkg/failpoint/wait";
        for terms in ["pause", "sleep(200)"] {
            enable(name, terms).unwrap();
            assert!(list().contains(&(name.to_owned(), terms.to_owned())), "{terms}");
            let (evaluated, wait) = tidb_goruntime::chan::bounded(1);
            tidb_goruntime::proc::spawn(1 << 20, move || {
                let held = tidb_goruntime::proc::spawn_local(1 << 20, || eval(name)).unwrap();
                // It runs on this goroutine's thread, and is held there.
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(50));
                assert!(!held.is_finished(), "{terms}");
                disable(name);
                evaluated.send(held.join().unwrap()).unwrap();
            })
            .unwrap();
            let limit = std::time::Duration::from_secs(10);
            assert_eq!(wait.recv_timeout(limit), Ok(None), "{terms}: the thread was held");
        }
    }

    type Borrowing = dyn Fn(&str, &mut Option<String>) + Send + Sync;

    #[test]
    fn call_ref_borrows_the_sites_arguments() {
        let name = "github.com/pingcap/tidb/pkg/failpoint/callRef";
        let site = |exec_id: &str| {
            let mut err = None;
            inject_call_ref::<Borrowing>(name, |f| f(exec_id, &mut err));
            err
        };
        assert_eq!(site("a"), None);
        {
            let _guard = enable_call_ref_for_test::<Borrowing>(
                name,
                std::sync::Arc::new(|exec_id, err| *err = Some(exec_id.to_owned())),
            );
            assert_eq!(site("a"), Some("a".to_owned()));
        }
        assert_eq!(site("a"), None);
    }

    #[test]
    fn init_from_env_enables_each_entry_and_refuses_go_bad_failpoints() {
        let fp1 = "github.com/pingcap/tidb/pkg/server/enableTestAPI";
        let fp2 = "github.com/pingcap/tidb/pkg/failpoint/envInit";
        init_from_env_str(&format!("{fp1}=return;{fp2}=return(7)")).unwrap();
        assert!(eval(fp1).is_some());
        assert_eq!(eval(fp2).map(|v| v.int()), Some(7));
        disable(fp1);
        disable(fp2);
        // Go splits on ';' and '=' as is: a trailing ';' leaves an empty
        // entry, and a missing '=' leaves one part.
        assert_eq!(init_from_env_str(&format!("{fp1}=return;")), Err("bad failpoint \"\"".to_owned()));
        assert_eq!(init_from_env_str("missing_equals"), Err("bad failpoint \"missing_equals\"".to_owned()));
        assert!(init_from_env_str(&format!("{fp1}=return(1)=2")).is_err());
        disable(fp1);
    }
}
