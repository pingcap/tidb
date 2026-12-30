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

//! Complete Rust-native transcreation of `pkg/parser/terror/terror.go`.
//!
//! The package owns machine-width class/code domains, initialization-time
//! registration and freeze behavior, RFC identities, MySQL conversion,
//! compatible JSON, equality, logging/termination helpers, and stack capture.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod catalog_support;
mod mysql_error;

pub use mysql_error::MysqlError;
pub use tidb_stacktrace::StackTrace;

use std::borrow::Cow;
use std::error::Error;
use std::fmt;
use std::process;
use std::sync::{Arc, LazyLock};

use tidb_mysql::errors::{errcode, format_template, mysql_state, FormatArg, SqlError};
use tidb_mysql::errors::ErrMessage;
pub use tidb_terror_identity::{
    class_for_rfc_code, register_error_class, registration_frozen, TerrorClass, TerrorCode,
    TerrorIdentity,
};
use tidb_terror_identity::{is_registered_code, register_error_code};
use serde::de::{Error as SerdeError, Unexpected};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Source `RegisterFinish`: forces the package-level errors, then freezes
/// registration.
pub fn register_finish() {
    LazyLock::force(&ERR_CRITICAL);
    LazyLock::force(&ERR_RESULT_UNDETERMINED);
    tidb_terror_identity::freeze_registration();
}

/// Source `CodeUnknown`.
pub const CODE_UNKNOWN: TerrorCode = TerrorCode::new(-1);
/// Source `CodeExecResultIsEmpty`.
pub const CODE_EXEC_RESULT_IS_EMPTY: TerrorCode = TerrorCode::new(3);
/// Source `CodeMissConnectionID`.
pub const CODE_MISS_CONNECTION_ID: TerrorCode = TerrorCode::new(1);
/// Source `CodeResultUndetermined`.
pub const CODE_RESULT_UNDETERMINED: TerrorCode = TerrorCode::new(2);

/// A generated TiDB terror error.
#[derive(Clone)]
pub struct TerrorError {
    identity: TerrorIdentity,
    text: Arc<ErrorText>,
    rendered: Option<Arc<String>>,
    redact_arg_pos: &'static [usize],
    stack: Option<Arc<StackTrace>>,
    /// Source `cause`, set by `Wrap`.
    cause: Option<Arc<dyn Error + Send + Sync>>,
}

// Wrap and FastGenByArgs copy Go's immutable string headers. The message
// allocation can still be moved into a wire error when this is its last owner.
struct ErrorText {
    // Adopt an owned RFC string and share its bytes when replacing a template.
    rfc_code: bytes_utils::Str,
    template: Cow<'static, str>,
}

// The generators are cold: the compiler then keeps every failure branch that
// ends in one, and the arguments it formats, out of the statement's hot code.
impl TerrorError {
    fn prototype(
        identity: TerrorIdentity,
        rfc_code: String,
        message: Cow<'static, str>,
        redact_arg_pos: &'static [usize],
    ) -> Self {
        Self {
            identity,
            text: Arc::new(ErrorText {
                rfc_code: rfc_code.into(),
                template: message,
            }),
            rendered: None,
            redact_arg_pos,
            stack: None,
            cause: None,
        }
    }

    /// Constructs the compatibility form used by `pingcap/errors` without an RFC code.
    pub fn compatible(code: TerrorCode, message: impl Into<String>) -> Self {
        Self::prototype(
            TerrorIdentity::new(TerrorClass::from_value(0), code),
            String::new(),
            Cow::Owned(message.into()),
            &[],
        )
    }

    /// Defines a registered source error prototype, corresponding to `New` or
    /// `NewStdErr` during package initialization.
    pub fn registered(class: TerrorClass, code: TerrorCode, message: impl Into<String>) -> Self {
        register_error_code(class, code);
        Self::synthesize(class, code, message)
    }

    /// Source `NewStdErr`, retaining the shared catalog's redaction metadata
    /// for every generated message.
    pub fn registered_standard(class: TerrorClass, code: TerrorCode, message: ErrMessage) -> Self {
        register_error_code(class, code);
        let identity = TerrorIdentity::new(class, code);
        Self::prototype(
            identity,
            identity.rfc_code(),
            Cow::Borrowed(message.raw),
            message.redact_arg_pos,
        )
    }

    /// Source `NewStd`, resolving the complete checked MySQL message catalog.
    pub fn registered_from_catalog(class: TerrorClass, code: TerrorCode) -> Self {
        let protocol_code = u16::try_from(code.value())
            .expect("NewStd error code must fit the MySQL uint16 catalog domain");
        let message = tidb_mysql::errors::message_by_code(protocol_code)
            .copied()
            .expect("NewStd error code must exist in the MySQL message catalog");
        Self::registered_standard(class, code, message)
    }


    /// Source `Synthesize`: creates an identity without registering its code
    /// for protocol conversion.
    pub fn synthesize(class: TerrorClass, code: TerrorCode, message: impl Into<String>) -> Self {
        let identity = TerrorIdentity::new(class, code);
        Self::prototype(identity, identity.rfc_code(), Cow::Owned(message.into()), &[])
    }

    /// Source `errors.Normalize(message, errors.RFCCodeText(rfc_code),
    /// errors.MySQLErrorCode(code))`: an unregistered error with the given
    /// identity text and code.
    pub fn normalize(message: impl Into<String>, rfc_code: impl Into<String>, code: TerrorCode) -> Self {
        let rfc_code = rfc_code.into();
        let class = class_for_rfc_code(&rfc_code).unwrap_or_else(|| TerrorClass::from_value(0));
        Self::prototype(
            TerrorIdentity::new(class, code),
            rfc_code,
            Cow::Owned(message.into()),
            &[],
        )
    }

    /// Generates a contextual message while retaining the prototype identity.
    #[cold]
    pub fn generate(&self, message: impl Into<String>) -> Self {
        let text = Arc::new(ErrorText {
            rfc_code: self.text.rfc_code.clone(),
            template: Cow::Owned(message.into()),
        });
        self.format_with_text(text, &[])
    }

    /// Source `Wrap`: a copy of the error with `err` as its cause.
    #[cold]
    #[must_use]
    pub fn wrap(&self, err: Arc<dyn Error + Send + Sync>) -> Self {
        let mut new_err = self.clone();
        new_err.cause = Some(err);
        new_err
    }

    /// Source `GenWithStack`, using Rust's native captured backtrace.
    #[cold]
    pub fn gen_with_stack(&self, message: impl Into<String>) -> Self {
        let mut generated = self.generate(message);
        generated.stack = Some(Arc::new(StackTrace::capture()));
        generated
    }

    /// Source `GenWithStackByArgs`: formats the prototype's catalog message,
    /// applying its precision and redaction rules before capturing a stack.
    #[cold]
    pub fn gen_with_stack_by_args(&self, arguments: &[FormatArg]) -> Self {
        let mut generated = self.fast_gen_by_args(arguments);
        generated.stack = Some(Arc::new(StackTrace::capture()));
        generated
    }

    /// Source `FastGenByArgs`: formats the prototype's catalog message like
    /// [`Self::gen_with_stack_by_args`], without capturing a stack.
    #[cold]
    pub fn fast_gen_by_args(&self, arguments: &[FormatArg]) -> Self {
        self.format_with_text(Arc::clone(&self.text), arguments)
    }

    /// Source `FastGen` formatting over the shared Go-format authority.
    #[cold]
    pub fn fast_gen(&self, format: &str, arguments: &[FormatArg]) -> Self {
        if std::ptr::eq(format, self.text.template.as_ref()) {
            return self.fast_gen_by_args(arguments);
        }
        let text = Arc::new(ErrorText {
            rfc_code: self.text.rfc_code.clone(),
            template: Cow::Owned(format.to_owned()),
        });
        self.format_with_text(text, arguments)
    }

    fn format_with_text(&self, text: Arc<ErrorText>, arguments: &[FormatArg]) -> Self {
        // Go retains the template independently of the latest arguments. A
        // later FastGenByArgs with no arguments exposes the original text.
        let rendered = if arguments.is_empty() {
            None
        } else {
            Some(Arc::new(format_template(
                &text.template,
                self.redact_arg_pos,
                arguments,
            )))
        };
        Self {
            identity: self.identity,
            text,
            rendered,
            redact_arg_pos: self.redact_arg_pos,
            stack: None,
            cause: self.cause.clone(),
        }
    }

    /// Returns the stable class/code identity.
    pub const fn identity(&self) -> TerrorIdentity {
        self.identity
    }

    /// Returns the source error class.
    pub const fn class(&self) -> TerrorClass {
        self.identity.class()
    }

    /// Returns the source class-local error code.
    pub const fn code(&self) -> TerrorCode {
        self.identity.code()
    }

    /// Returns the generated message without the RFC prefix.
    pub fn message(&self) -> &str {
        self.rendered.as_deref().map_or(&self.text.template, String::as_str)
    }

    /// Returns the source RFC identity text.
    pub fn rfc_code(&self) -> &str {
        &self.text.rfc_code
    }

    /// Returns the captured Rust backtrace for a stack-generating operation.
    pub fn stack(&self) -> Option<&StackTrace> {
        self.stack.as_deref()
    }

    /// Identity equality used by Go's generated terror errors.
    pub fn equal(&self, other: Option<&(dyn Error + 'static)>) -> bool {
        other
            .map(root_cause)
            .and_then(|other| other.downcast_ref::<Self>())
            .is_some_and(|other| self == other)
    }

    /// Source `ToSQLError`. Synthesized/unregistered identities deliberately
    /// use `ErrUnknown`, matching `getMySQLErrorCode` fallback behavior.
    pub fn to_sql_error(&self) -> SqlError {
        self.sql_error_with_message(self.message().to_owned())
    }

    fn into_sql_error(self) -> SqlError {
        let mut error = self.sql_error_with_message(String::new());
        error.message = match self.rendered {
            Some(message) => Arc::unwrap_or_clone(message),
            None => match Arc::try_unwrap(self.text) {
                Ok(text) => text.template.into_owned(),
                Err(text) => text.template.to_string(),
            },
        };
        error
    }

    fn sql_error_with_message(&self, message: String) -> SqlError {
        let code = self.protocol_code();
        SqlError {
            code,
            message,
            state: mysql_state(code),
            identity: Some(self.identity),
        }
    }

    fn protocol_code(&self) -> u16 {
        let Some(class) = class_for_rfc_code(self.rfc_code()) else {
            return errcode::ErrUnknown;
        };
        let registered = is_registered_code(class, self.code());
        if !registered {
            return errcode::ErrUnknown;
        }
        u16::try_from(self.code().value()).unwrap_or(errcode::ErrUnknown)
    }

    /// Source `ID` (and `RFCCode`): the RFC code text, or the code when the
    /// error has none.
    pub fn id(&self) -> Cow<'_, str> {
        if self.rfc_code().is_empty() {
            Cow::Owned(self.code().value().to_string())
        } else {
            Cow::Borrowed(self.rfc_code())
        }
    }
}

impl PartialEq for TerrorError {
    fn eq(&self, other: &Self) -> bool {
        match (self.rfc_code().is_empty(), other.rfc_code().is_empty()) {
            (false, false) => {
                std::ptr::eq(self.rfc_code(), other.rfc_code()) || self.rfc_code() == other.rfc_code()
            }
            (true, true) => self.code() == other.code(),
            (true, false) => itoa::Buffer::new().format(self.code().value()) == other.rfc_code(),
            (false, true) => self.rfc_code() == itoa::Buffer::new().format(other.code().value()),
        }
    }
}

impl Eq for TerrorError {}

impl fmt::Debug for TerrorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TerrorError")
            .field("identity", &self.identity)
            .field("rfc_code", &self.rfc_code())
            .field("message", &self.message())
            .field("redact_arg_pos", &self.redact_arg_pos)
            .field("stack", &self.stack)
            .field("cause", &self.cause)
            .finish()
    }
}

impl fmt::Display for TerrorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.rfc_code().is_empty() {
            write!(formatter, "[{}]{}", self.code().value(), self.message())?;
        } else {
            write!(formatter, "[{}]{}", self.rfc_code(), self.message())?;
        }
        if let Some(cause) = &self.cause {
            write!(formatter, ": {cause}")?;
        }
        Ok(())
    }
}

impl Error for TerrorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.cause.as_deref().map(|cause| cause as &(dyn Error + 'static))
    }
}

/// Source `errors.Annotate`'s `withMessage`: a message in front of its cause.
#[derive(Debug, Clone)]
pub struct WithMessage {
    cause: Arc<dyn Error + Send + Sync>,
    msg: String,
}

impl fmt::Display for WithMessage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.msg, self.cause)
    }
}

impl Error for WithMessage {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.cause)
    }
}

/// Source `errors.Annotate`: `err` with `message` in front of it.
pub fn annotate(err: Arc<dyn Error + Send + Sync>, message: impl Into<String>) -> WithMessage {
    WithMessage {
        cause: err,
        msg: message.into(),
    }
}

/// Go `multierr`'s combined error (`errors.ErrorGroup`): several errors as
/// one value, shown joined by `"; "`. `errors.Cause` stops at it.
#[derive(Clone, Debug, Default)]
pub struct MultiError(Vec<Arc<dyn Error + Send + Sync>>);

impl MultiError {
    /// The group of `errors`.
    #[must_use]
    pub fn new(errors: Vec<Arc<dyn Error + Send + Sync>>) -> Self {
        Self(errors)
    }

    /// Go `ErrorGroup.Errors`: the contained errors in order.
    #[must_use]
    pub fn errors(&self) -> &[Arc<dyn Error + Send + Sync>] {
        &self.0
    }
}

impl fmt::Display for MultiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, error) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            write!(f, "{error}")?;
        }
        Ok(())
    }
}

impl Error for MultiError {}

/// Source `errors.GetErrStackMsg`: the messages along the error chain
/// without their error codes, joined by ": ".
pub fn get_err_stack_msg(err: Option<&(dyn Error + 'static)>) -> String {
    fn append(output: &mut String, message: &str) {
        if message.is_empty() {
            return;
        }
        if !output.is_empty() {
            output.push_str(": ");
        }
        output.push_str(message);
    }

    let mut output = String::new();
    let mut current = err;
    while let Some(error) = current {
        // Go recurses only through errors that expose a message.
        let message = if let Some(terror) = error.downcast_ref::<TerrorError>() {
            terror.message()
        } else if let Some(context) = error.downcast_ref::<WithMessage>() {
            &context.msg
        } else {
            let message = error.to_string();
            if output.is_empty() {
                return message;
            }
            append(&mut output, &message);
            break;
        };
        append(&mut output, message);
        current = error.source();
    }
    output
}

#[derive(Serialize)]
struct CompatibleJsonRef<'a> {
    class: isize,
    code: isize,
    message: &'a str,
    #[serde(rename = "rfccode")]
    rfc_code: &'a str,
}

#[derive(Deserialize)]
struct CompatibleJsonOwned {
    class: Option<isize>,
    code: Option<isize>,
    message: Option<String>,
    #[serde(rename = "rfccode")]
    rfc_code: Option<String>,
}

impl Serialize for TerrorError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        CompatibleJsonRef {
            class: legacy_class_for_rfc(self.rfc_code()),
            code: self.code().value(),
            message: self.message(),
            rfc_code: self.rfc_code(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TerrorError {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        if !value.is_object() {
            return Err(D::Error::invalid_type(
                Unexpected::Other("non-object JSON value"),
                &"a TiDB error JSON object",
            ));
        }
        let compatible =
            serde_json::from_value::<CompatibleJsonOwned>(value).map_err(D::Error::custom)?;
        let class = compatible.class.unwrap_or_default();
        let code = compatible.code.unwrap_or_default();
        let rfc_code = compatible.rfc_code.unwrap_or_default();
        let rfc_code = if rfc_code.is_empty() && class > 0 {
            format!("{}:{}", legacy_rfc_class(class).unwrap_or_default(), code)
        } else {
            rfc_code
        };
        let class = class_for_rfc_code(&rfc_code).unwrap_or_else(|| TerrorClass::from_value(class));
        Ok(Self::prototype(
            TerrorIdentity::new(class, TerrorCode::new(code)),
            rfc_code,
            Cow::Owned(compatible.message.unwrap_or_default()),
            &[],
        ))
    }
}

fn legacy_rfc_class(class: isize) -> Option<&'static str> {
    const LEGACY_CLASSES: [&str; 27] = [
        "autoid",
        "ddl",
        "domain",
        "evaluator",
        "executor",
        "expression",
        "admin",
        "kv",
        "meta",
        "planner",
        "parser",
        "perfschema",
        "privilege",
        "schema",
        "server",
        "struct",
        "variable",
        "xeval",
        "table",
        "types",
        "global",
        "mocktikv",
        "json",
        "tikv",
        "session",
        "plugin",
        "util",
    ];
    usize::try_from(class - 1)
        .ok()
        .and_then(|index| LEGACY_CLASSES.get(index).copied())
}

fn legacy_class_for_rfc(rfc_code: &str) -> isize {
    // Go `strings.Split(string(e.codeText), ":")[0]`.
    let class = rfc_code.split(':').next().unwrap_or_default();
    (1_isize..=27)
        .find(|candidate| legacy_rfc_class(*candidate) == Some(class))
        .unwrap_or(0)
}

/// Source `ErrCritical` prototype.
pub static ERR_CRITICAL: LazyLock<TerrorError> = LazyLock::new(|| {
    TerrorError::registered(
        TerrorClass::Global,
        CODE_EXEC_RESULT_IS_EMPTY,
        "critical error %v",
    )
});

/// Source `ErrResultUndetermined` prototype.
pub static ERR_RESULT_UNDETERMINED: LazyLock<TerrorError> = LazyLock::new(|| {
    TerrorError::registered(
        TerrorClass::Global,
        CODE_RESULT_UNDETERMINED,
        "execution result undetermined",
    )
});

/// Alias for the source `ErrorEqual` entry point.
pub use error_equal as terror_error_equal;

/// Source `GetErrClass`, resolved through the registered RFC class prefix.
pub fn get_error_class(error: &TerrorError) -> Option<TerrorClass> {
    class_for_rfc_code(error.rfc_code())
}

/// Source `Call`: execute a function and log its error without propagating it.
pub fn call<E>(function: impl FnOnce() -> Result<(), E>)
where
    E: fmt::Display,
{
    if let Err(error) = function() {
        tracing::error!(error = %error, stack = %StackTrace::capture(), "function call errored");
    }
}

/// Source `Log`: log a present error with a stack and ignore `None`.
pub fn log(error: Option<&(dyn Error + 'static)>) {
    if let Some(error) = error {
        tracing::error!(error = %error, stack = %StackTrace::capture(), "encountered error");
    }
}

/// Source `MustNil`: run cleanup in order, log, and terminate on an error.
pub fn must_nil(
    error: Option<&(dyn Error + 'static)>,
    cleanup: impl IntoIterator<Item = Box<dyn FnOnce()>>,
) {
    let Some(error) = error else {
        return;
    };
    for close in cleanup {
        close();
    }
    tracing::error!(error = %error, stack = %StackTrace::capture(), "unexpected error");
    process::exit(1);
}

/// `error` and what it was raised from, outermost first: the walk of Go's
/// `errors.Is` and `errors.As`.
pub fn error_chain<'a>(error: &'a (dyn Error + 'static)) -> impl Iterator<Item = &'a (dyn Error + 'static)> {
    std::iter::successors(Some(error), |error: &&'a (dyn Error + 'static)| (*error).source())
}

/// `github.com/pingcap/errors.Cause`: the innermost error a chain wraps.
pub fn root_cause<'a>(mut error: &'a (dyn Error + 'static)) -> &'a (dyn Error + 'static) {
    while let Some(source) = error.source() {
        error = source;
    }
    error
}

#[cfg(test)]
mod registered_std_tests {
    use super::TerrorClass;
    use super::TerrorError;


    #[test]
    fn compatible_json_accepts_defaults_and_unknown_fields() {
        let decoded: TerrorError = serde_json::from_str(
            r#"{"class":21,"code":2,"message":"kept","rfccode":"","unknown":{"ignored":true}}"#,
        )
        .unwrap();
        assert_eq!(decoded.class(), TerrorClass::Global);
        assert_eq!(decoded.code().value(), 2);
        assert_eq!(decoded.message(), "kept");
        assert_eq!(decoded.rfc_code(), "global:2");

        let unknown_legacy: TerrorError = serde_json::from_str(r#"{"class":99,"code":7}"#).unwrap();
        assert_eq!(unknown_legacy.rfc_code(), ":7");

        for non_object in ["[]", r#""text""#, "1", "true"] {
            assert!(serde_json::from_str::<TerrorError>(non_object).is_err());
        }

        let nulls: TerrorError =
            serde_json::from_str(r#"{"class":null,"code":null,"message":null,"rfccode":null}"#)
                .unwrap();
        assert_eq!(nulls.class().code(), 0);
        assert_eq!(nulls.code().value(), 0);
        assert_eq!(nulls.message(), "");
        assert_eq!(nulls.rfc_code(), "");
    }
}

/// Source `ErrorEqual`: the two errors' causes are the same error, two
/// terrors with one RFC code, or other errors with one message.
pub fn error_equal(err1: Option<&(dyn Error + 'static)>, err2: Option<&(dyn Error + 'static)>) -> bool {
    let (Some(left), Some(right)) = (err1, err2) else {
        return err1.is_none() && err2.is_none();
    };
    let left = root_cause(left);
    let right = root_cause(right);
    if std::ptr::eq(left, right) {
        return true;
    }
    match (left.downcast_ref::<TerrorError>(), right.downcast_ref::<TerrorError>()) {
        (Some(left), Some(right)) => left == right,
        _ => equal_messages(left, right),
    }
}

// MysqlError displays its stored wire message verbatim.
fn equal_messages(left: &(dyn Error + 'static), right: &(dyn Error + 'static)) -> bool {
    match (left.downcast_ref::<MysqlError>(), right.downcast_ref::<MysqlError>()) {
        (Some(left), Some(right)) => left.message == right.message,
        (Some(left), None) => displays_message(right, left.message.as_bytes()),
        (None, Some(right)) => displays_message(left, right.message.as_bytes()),
        (None, None) => {
            struct Message(smallvec::SmallVec<[u8; 64]>);
            impl fmt::Write for Message {
                fn write_str(&mut self, piece: &str) -> fmt::Result {
                    self.0.extend_from_slice(piece.as_bytes());
                    Ok(())
                }
            }
            let mut message = Message(smallvec::SmallVec::new());
            fmt::write(&mut message, format_args!("{left}")).expect("error failed to render");
            displays_message(right, &message.0)
        }
    }
}

fn displays_message(error: &dyn Error, message: &[u8]) -> bool {
    struct Compare<'a>(Option<&'a [u8]>);
    impl fmt::Write for Compare<'_> {
        fn write_str(&mut self, piece: &str) -> fmt::Result {
            self.0 = self.0.and_then(|rest| rest.strip_prefix(piece.as_bytes()));
            Ok(())
        }
    }
    let mut compare = Compare(Some(message));
    fmt::write(&mut compare, format_args!("{error}")).expect("error failed to render");
    compare.0 == Some(&[])
}

/// Source `ErrorNotEqual`.
pub fn error_not_equal(err1: Option<&(dyn Error + 'static)>, err2: Option<&(dyn Error + 'static)>) -> bool {
    !error_equal(err1, err2)
}

#[cfg(test)]
mod error_equal_tests {
    use super::*;

    #[derive(Debug)]
    struct TestError;
    impl fmt::Display for TestError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("test error")
        }
    }
    impl Error for TestError {}

    #[test]
    fn fast_gen_preserves_the_template_for_new_arguments() {
        let proto = TerrorError::compatible(TerrorCode::new(42), "unused");
        assert_eq!(proto.fast_gen("100%% (%d)", &[]).message(), "100%% (%d)");
        let first = proto.fast_gen("item=%d", &[7.into()]);
        assert_eq!(first.message(), "item=7");
        let wrapped = first.wrap(Arc::new(TestError));
        assert_eq!(wrapped.fast_gen_by_args(&[]).message(), "item=%d");
        assert_eq!(wrapped.fast_gen_by_args(&[8.into()]).message(), "item=8");
        assert_eq!(first.message(), "item=7");
        let traced = wrapped.gen_with_stack_by_args(&[9.into()]);
        assert_eq!(traced.message(), "item=9");
        assert!(traced.stack().is_some());
        assert_eq!(traced.fast_gen_by_args(&[]).message(), "item=%d");
    }

    #[test]
    fn normalize_retains_an_owned_rfc_code() {
        for spare_capacity in [0, 128] {
            let mut code = "BR:Backup:雲".repeat(8);
            code.reserve_exact(spare_capacity);
            let original = code.as_ptr();
            let error = TerrorError::normalize("one", code, TerrorCode::new(123));
            assert_eq!(error.rfc_code().as_ptr(), original);
            let other = error.fast_gen("two", &[]);
            drop(error);
            assert_eq!(other.rfc_code().as_ptr(), original);
            assert_eq!(other.rfc_code(), "BR:Backup:雲".repeat(8));
        }
    }

    #[test]
    fn compare_numeric_ids_like_go_rfc_code() {
        let numeric = TerrorError::compatible(TerrorCode::new(-123), "first");
        let different = TerrorError::compatible(TerrorCode::new(-124), "first");
        let text = TerrorError::normalize("second", "-123", TerrorCode::new(1));
        let padded = TerrorError::normalize("second", "-0123", TerrorCode::new(-123));
        for compare in [error_equal, terror_error_equal] {
            assert!(!compare(Some(&numeric), Some(&different)));
            assert!(compare(Some(&numeric), Some(&text)));
            assert!(compare(Some(&text), Some(&numeric)));
            assert!(!compare(Some(&numeric), Some(&padded)));
        }
    }

    #[test]
    fn compare_errors_of_distinct_types_at_the_same_address() {
        #[derive(Debug)]
        #[repr(transparent)]
        struct Outer(std::io::Error);
        impl fmt::Display for Outer {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("outer")
            }
        }
        impl Error for Outer {}

        let outer = Outer(std::io::Error::other("inner"));
        assert!(std::ptr::addr_eq(&outer, &outer.0));
        assert!(error_not_equal(Some(&outer), Some(&outer.0)));
    }

    /// Go `TestErrorEqual`'s `ErrorEqual` assertions (its `errors.Trace`
    /// lines test pingcap/errors, which has no Rust port: Rust errors
    /// propagate with `?`).
    #[test]
    fn test_error_equal() {
        let e1 = TestError;
        let e2 = annotate(Arc::new(TestError), "annotated");
        let e4 = TestError;
        assert!(error_equal(Some(&e1), Some(&e2)));
        assert!(error_equal(Some(&e1), Some(&e4)));

        assert!(error_equal(None, None));
        assert!(error_not_equal(Some(&e1), None));
        let code1 = TerrorCode::new(9001);
        let code2 = TerrorCode::new(9002);
        let te1 = TerrorError::synthesize(TerrorClass::Parser, code1, "abc");
        let te3 = TerrorError::synthesize(TerrorClass::Kv, code1, "abc");
        let te4 = TerrorError::synthesize(TerrorClass::Kv, code2, "abc");
        assert!(!error_equal(Some(&te1), Some(&te3)));
        assert!(!error_equal(Some(&te3), Some(&te4)));
        // Two terrors with one RFC code are equal whatever their messages.
        let te5 = TerrorError::synthesize(TerrorClass::Kv, code1, "other");
        assert!(error_equal(Some(&te3), Some(&te5)));
    }
}

/// Source `ErrClass.EqualClass`, following context wrappers to their root cause.
pub fn equal_class(class: TerrorClass, error: Option<&(dyn Error + 'static)>) -> bool {
    error
        .map(root_cause)
        .and_then(|error| error.downcast_ref::<TerrorError>())
        .and_then(get_error_class)
        .is_some_and(|found| found == class)
}

/// Source `ErrClass.NotEqualClass`, including the nil-error case.
pub fn not_equal_class(class: TerrorClass, error: Option<&(dyn Error + 'static)>) -> bool {
    !equal_class(class, error)
}
