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

//! Go `pkg/sessionctx/stmtctx/masking_diagnostics.go`: the data values in
//! the diagnostics of a statement that reads a column masked for the session.
//!
//! Go redacts a `*terror.Error` from its message template and arguments.
//! Rust keeps a diagnostic's code and rendered text, so the arguments are
//! recovered by matching the text against the template of the code: the
//! result is Go's whenever the error was raised with its code's template.

use std::collections::HashMap;
use std::sync::LazyLock;

use tidb_errno::errcode as errno;

/// Go `maskingRedactedValue`: the marker of `tidb_redact_log = ON`.
pub const MASKING_REDACTED_VALUE: &str = "?";

/// Go `errMaskingDiagnosticHidden`: replaces an execution error that has no
/// error code of its own.
pub const MASKING_DIAGNOSTIC_HIDDEN: &str =
    "the error message is hidden because the statement reads a column masked by a masking policy";

/// Go `txnRetryableMark` (`kv.TxnRetryableMark`).
const TXN_RETRYABLE_MARK: &str = "[try again later]";

/// Go `maskingExtraRedactArgPos`: the errors that embed data values in the
/// arguments at these positions although errno does not mark them.
const MASKING_EXTRA_REDACT_ARG_POS: &[(u16, &[usize])] = &[
    (errno::ErrRegexp, &[0]),
    (errno::ErrUnknownTimeZone, &[0]),
    (errno::ErrWrongValueForType, &[1]),
    (errno::ErrWrongStringLength, &[0]),
    (errno::ErrUnknownLocale, &[0]),
    (errno::ErrInvalidJSONData, &[1]),
    (errno::ErrInvalidJSONTextInParam, &[2, 3]),
    (errno::ErrInvalidJSONType, &[2]),
    (errno::ErrCannotConvertString, &[0]),
    (errno::ErrInvalidWeekModeFormat, &[0]),
    (errno::ErrLazyUniquenessCheckFailure, &[0]),
    (errno::ErrUserLockWrongName, &[0]),
    (errno::ErrTimeStampInDSTTransition, &[0]),
    (errno::ErrTooBigPrecision, &[0]),
];

/// Go `maskingNoDataArgCodes`: the errors whose arguments only name objects,
/// users and rows.
const MASKING_NO_DATA_ARG_CODES: &[u16] = &[
    errno::ErrDBaccessDenied,
    errno::ErrColumnaccessDenied,
    errno::ErrSpecificAccessDenied,
    errno::ErrAccessDeniedToMaskedColumn,
    errno::ErrBadDB,
    errno::ErrBadField,
    errno::ErrBadNull,
    errno::ErrDataTooLong,
];

/// Go `maskingTemplateAliases`: for an error code, the other errors whose
/// message template is also reported with that code.
fn masking_template_aliases(code: u16) -> &'static [u16] {
    match code {
        errno::ErrTruncatedWrongValue => &[errno::ErrWrongValue],
        _ => &[],
    }
}

/// Go `maskingRedactArgPosByCode`: the data value positions of every
/// data-carrying error (Go's `init`).
static MASKING_REDACT_ARG_POS_BY_CODE: LazyLock<HashMap<u16, &'static [usize]>> = LazyLock::new(|| {
    let mut by_code = HashMap::new();
    for &(code, message) in tidb_errno::errname::MYSQL_ERR_NAME {
        let pos = MASKING_EXTRA_REDACT_ARG_POS
            .iter()
            .find(|(extra, _)| *extra == code)
            .map_or(message.redact_arg_pos, |(_, pos)| *pos);
        if !pos.is_empty() {
            by_code.insert(code, pos);
        }
    }
    by_code
});

/// The catalog template of `code` (Go `errno.MySQLErrName[code].Raw`).
fn template_of(code: u16) -> Option<&'static str> {
    tidb_errno::errname::message_by_code(code).map(|message| message.raw)
}

/// Go `printfVerb` (`%[-+# 0]*\d*(?:\.\d+)?[a-zA-Z]`): the spans of the
/// formatting verbs of `template`.
fn printf_verbs(template: &str) -> Vec<(usize, usize)> {
    let bytes = template.as_bytes();
    let mut verbs = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            i += 1;
            continue;
        }
        let mut j = i + 1;
        while j < bytes.len() && matches!(bytes[j], b'-' | b'+' | b'#' | b' ' | b'0') {
            j += 1;
        }
        while j < bytes.len() && bytes[j].is_ascii_digit() {
            j += 1;
        }
        if j + 1 < bytes.len() && bytes[j] == b'.' && bytes[j + 1].is_ascii_digit() {
            j += 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
        }
        if j < bytes.len() && bytes[j].is_ascii_alphabetic() {
            verbs.push((i, j + 1));
            i = j + 1;
        } else {
            i += 1;
        }
    }
    verbs
}

/// `printfVerb.ReplaceAllString(template, maskingRedactedValue)`.
fn replace_verbs(template: &str) -> String {
    let mut out = String::with_capacity(template.len());
    let mut last = 0;
    for (start, end) in printf_verbs(template) {
        out.push_str(&template[last..start]);
        out.push_str(MASKING_REDACTED_VALUE);
        last = end;
    }
    out.push_str(&template[last..]);
    out
}

/// The spans of `text` that the verbs of `template` formatted, when `text`
/// is `template` with its verbs filled in: the error's arguments, which Go
/// keeps and Rust recovers. The literal after a verb may occur in the argument
/// too: an argument at a `data` position is taken as long as the rest still
/// matches, so all of a data value is in it, and any other as short.
fn template_args(template: &str, text: &str, data: &[usize]) -> Option<Vec<(usize, usize)>> {
    let verbs = printf_verbs(template);
    let first = verbs.first().map_or(template.len(), |verb| verb.0);
    let rest = text.strip_prefix(&template[..first])?;
    if verbs.is_empty() {
        return rest.is_empty().then(Vec::new);
    }
    let mut args = Vec::with_capacity(verbs.len());
    match_args(template, text, &verbs, data, first, &mut args).then_some(args)
}

/// Matches the verbs of `template` after `args` with `text` from `pos` on.
fn match_args(
    template: &str,
    text: &str,
    verbs: &[(usize, usize)],
    data: &[usize],
    pos: usize,
    args: &mut Vec<(usize, usize)>,
) -> bool {
    let index = args.len();
    let end = verbs[index].1;
    let Some(next) = verbs.get(index + 1) else {
        // The last literal ends the text.
        let Some(value) = text[pos..].strip_suffix(&template[end..]) else {
            return false;
        };
        args.push((pos, pos + value.len()));
        return true;
    };
    let literal = &template[end..next.0];
    if literal.is_empty() {
        // Two adjacent verbs: nothing tells where the first one ends.
        return false;
    }
    let mut try_end = |arg_end: usize| {
        args.push((pos, arg_end));
        let matched = match_args(template, text, verbs, data, arg_end + literal.len(), args);
        if !matched {
            args.pop();
        }
        matched
    };
    if data.contains(&index) {
        text[pos..].rmatch_indices(literal).any(|(at, _)| try_end(pos + at))
    } else {
        text[pos..].match_indices(literal).any(|(at, _)| try_end(pos + at))
    }
}

/// Go `stmtctx.MaskingPolicyCheck`: a masking policy the statement's plan
/// depends on, which a cached plan checks again for each execution. The
/// operation is empty for a column the statement only reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaskingPolicyCheck {
    /// Go `PolicyID`.
    pub policy_id: i64,
    /// Go `TableID`.
    pub table_id: i64,
    /// Go `ColumnID`.
    pub column_id: i64,
    /// Go `Operation`.
    pub operation: tidb_ast::MaskingPolicyRestrictOps,
}

/// What a diagnostic becomes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Redacted {
    /// The diagnostic is kept as it is.
    Keep,
    /// The same error (code, class, SQLSTATE) with this message.
    Message(String),
    /// Go `errMaskingDiagnosticHidden`: a plain error with
    /// [`MASKING_DIAGNOSTIC_HIDDEN`] replaces it.
    Hidden,
}

/// Go `redactMaskingDiagnostic`: `code` is the code of the `*terror.Error`
/// (its own, which the wire may report as `ErrUnknown`), `None` for any other
/// error. `evaluated` tells that the diagnostic may come from evaluating data,
/// so a value may be in any argument.
#[must_use]
pub fn redact_masking_diagnostic(code: Option<u16>, message: &str, evaluated: bool) -> Redacted {
    if let Some(code) = code {
        if let Some(redacted) = redact_masking_data_values(code, message) {
            return keep_txn_retryable_mark(message, redacted);
        }
    }
    if !evaluated {
        return Redacted::Keep;
    }
    let Some(code) = code.filter(|code| *code != errno::ErrUnknown) else {
        return Redacted::Hidden;
    };
    if MASKING_NO_DATA_ARG_CODES.contains(&code) {
        return Redacted::Keep;
    }
    let Some(template) = template_of(code) else {
        return keep_txn_retryable_mark(message, redact_masking_text("", code));
    };
    if template_args(template, message, &[]).is_some_and(|args| !args.is_empty()) {
        // Nothing tells which arguments are data values.
        return keep_txn_retryable_mark(message, replace_verbs(template));
    }
    if message == template {
        // The message is the template of the code, which holds no value.
        return Redacted::Keep;
    }
    // The message was formatted before, for example by the store that
    // evaluated the expression, so it is rebuilt from the template of the
    // code.
    keep_txn_retryable_mark(message, redact_masking_text("", code))
}

/// Go `keepTxnRetryableMark`: the mark of a retryable transaction error stays
/// at the end of its redacted message.
fn keep_txn_retryable_mark(original: &str, redacted: String) -> Redacted {
    if !original.ends_with(TXN_RETRYABLE_MARK) || redacted.ends_with(TXN_RETRYABLE_MARK) {
        return Redacted::Message(redacted);
    }
    Redacted::Message(format!("{} {TXN_RETRYABLE_MARK}", redacted.trim_end_matches(' ')))
}

/// Go `redactMaskingDataValues`: the message with its data values replaced,
/// or `None` if the error is not data-carrying. Redacting its result again
/// changes nothing.
fn redact_masking_data_values(code: u16, message: &str) -> Option<String> {
    let pos = *MASKING_REDACT_ARG_POS_BY_CODE.get(&code)?;
    for candidate in std::iter::once(code).chain(masking_template_aliases(code).iter().copied()) {
        let Some(template) = template_of(candidate) else {
            continue;
        };
        let pos = MASKING_REDACT_ARG_POS_BY_CODE.get(&candidate).copied().unwrap_or(pos);
        let Some(args) = template_args(template, message, pos) else {
            continue;
        };
        if args.is_empty() {
            break;
        }
        // Go `te.FastGen(maskingRedactedTemplates[tmpl], kept...)`.
        let mut out = String::with_capacity(message.len());
        let mut last = 0;
        for (index, (start, end)) in args.iter().enumerate() {
            out.push_str(&message[last..*start]);
            if pos.contains(&index) {
                out.push_str(MASKING_REDACTED_VALUE);
            } else {
                out.push_str(&message[*start..*end]);
            }
            last = *end;
        }
        out.push_str(&message[last..]);
        return Some(out);
    }
    // The message is plain text, such as a diagnostic that a store returns.
    Some(redact_masking_text(message, code))
}

/// Go `redactMaskingText`: the text of a data-carrying error with the given
/// code. The text before the first data value consists of the template and of
/// arguments that are not data, so it is kept when it follows a template of
/// the code. Everything from the first data value on is rebuilt from the
/// template.
fn redact_masking_text(text: &str, code: u16) -> String {
    for candidate in std::iter::once(code).chain(masking_template_aliases(code).iter().copied()) {
        let Some(raw) = template_of(candidate) else {
            continue;
        };
        let pos = MASKING_REDACT_ARG_POS_BY_CODE.get(&candidate).copied().unwrap_or(&[]);
        let verbs = printf_verbs(raw);
        if pos.is_empty() || verbs.is_empty() {
            continue;
        }
        let first = (*pos.iter().min().expect("non-empty")).min(verbs.len() - 1);
        let mut rest = text;
        let mut last = 0;
        let mut matched = true;
        for (i, verb) in verbs.iter().enumerate().take(first + 1) {
            if !matched {
                break;
            }
            let literal = &raw[last..verb.0];
            last = verb.1;
            if i == 0 {
                matched = rest.starts_with(literal);
                rest = rest.strip_prefix(literal).unwrap_or(rest);
                continue;
            }
            // Skip an argument that is not data up to the text that follows it.
            match rest.find(literal) {
                Some(idx) if !literal.is_empty() => rest = &rest[idx + literal.len()..],
                _ => matched = false,
            }
        }
        if matched {
            return format!("{}{}", &text[..text.len() - rest.len()], replace_verbs(&raw[verbs[first].0..]));
        }
    }
    match template_of(code) {
        Some(raw) => replace_verbs(raw),
        None => MASKING_REDACTED_VALUE.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(redacted: Redacted) -> String {
        match redacted {
            Redacted::Message(message) => message,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn data_values_are_replaced_and_the_rest_kept() {
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrTruncatedWrongValue),
                "Truncated incorrect INTEGER value: 'secret'",
                false
            )),
            "Truncated incorrect INTEGER value: '?'"
        );
        // Already redacted: unchanged.
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrTruncatedWrongValue),
                "Truncated incorrect INTEGER value: '?'",
                true
            )),
            "Truncated incorrect INTEGER value: '?'"
        );
        // An alias template reported with the code.
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrTruncatedWrongValue),
                "Incorrect datetime value: 'secret'",
                true
            )),
            "Incorrect datetime value: '?'"
        );
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrDupEntry),
                "Duplicate entry 'secret-1' for key 'tu.uk'",
                true
            )),
            "Duplicate entry '?' for key 'tu.uk'"
        );
        // The value holds the text that follows it in the template.
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrDupEntry),
                "Duplicate entry 'b' for key 'tail' for key 'h2.PRIMARY'",
                false
            )),
            "Duplicate entry '?' for key 'h2.PRIMARY'"
        );
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrTruncatedWrongValue),
                "Truncated incorrect INTEGER value: 'a value: 'b'",
                false
            )),
            "Truncated incorrect INTEGER value: '?'"
        );
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrTooBigPrecision),
                "Too-big precision 123456789 specified for 'now'. Maximum is 6.",
                true
            )),
            "Too-big precision ? specified for 'now'. Maximum is 6."
        );
    }

    #[test]
    fn plain_text_is_rebuilt_from_the_template() {
        // A store-formatted message of a data-carrying code.
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrRegexp),
                "Got error 'error parsing regexp: missing closing ): `secret(`' from regexp",
                true
            )),
            "Got error '?' from regexp"
        );
    }

    #[test]
    fn unclassified_diagnostics_follow_their_origin() {
        assert_eq!(redact_masking_diagnostic(None, "invalid key: 2173", true), Redacted::Hidden);
        assert_eq!(
            redact_masking_diagnostic(Some(errno::ErrUnknown), "invalid key: 2173", true),
            Redacted::Hidden
        );
        // The advice of the planner is kept.
        assert_eq!(redact_masking_diagnostic(None, "invalid key: 2173", false), Redacted::Keep);
        assert_eq!(
            redact_masking_diagnostic(Some(errno::ErrDivisionByZero), "Division by 0", true),
            Redacted::Keep
        );
        // A coded error with arguments that nothing classifies.
        assert_eq!(
            message(redact_masking_diagnostic(
                Some(errno::ErrTableaccessDenied),
                "SELECT command denied to user 'u2'@'%' for table 'secret'",
                true
            )),
            "? command denied to user '?'@'?' for table '?'"
        );
    }

    #[test]
    fn the_retryable_mark_stays() {
        assert_eq!(keep_txn_retryable_mark("x [try again later]", "y".to_owned()), Redacted::Message("y [try again later]".to_owned()));
    }
}
