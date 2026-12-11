// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");

//! Direct SQLError, NewErr, and NewErrf translation.

use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};

use super::{message_by_code, mysql_state};

/// Portable ErrBadConn message from the Go source.
pub const ERR_BAD_CONN: &str = "connection was bad";
/// Portable ErrMalformPacket message from the Go source.
pub const ERR_MALFORM_PACKET: &str = "malform packet error";

/// Global argument-redaction mode used by source error constructors.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum RedactionMode {
    /// Preserve arguments.
    #[default]
    Disabled = 0,
    /// Replace sensitive arguments with a question mark.
    Enabled = 1,
    /// Surround sensitive arguments with redaction markers.
    Marker = 2,
}

static REDACTION_MODE: AtomicU8 = AtomicU8::new(RedactionMode::Disabled as u8);

/// Sets the process-wide source-compatible error argument redaction mode.
pub fn set_redaction_mode(mode: RedactionMode) {
    REDACTION_MODE.store(mode as u8, Ordering::Relaxed);
}

/// Returns the process-wide error argument redaction mode.
#[must_use]
pub fn redaction_mode() -> RedactionMode {
    match REDACTION_MODE.load(Ordering::Relaxed) {
        1 => RedactionMode::Enabled,
        2 => RedactionMode::Marker,
        _ => RedactionMode::Disabled,
    }
}

/// Owned representation of a Go fmt argument.
///
/// Typed forms preserve Go's success and `%!verb(type=value)` mismatch paths;
/// the source catalog vocabulary itself is string, decimal, display, and
/// fixed/dynamic string precision.
#[derive(Clone, Eq, PartialEq)]
pub struct FormatArg {
    display: String,
    debug: String,
    type_name: String,
    precision: Option<isize>,
    kind: FormatKind,
    character: Option<char>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FormatKind {
    String,
    Signed,
    Unsigned,
    Bool,
    Float,
    Char,
    Nil,
    Custom,
}

impl FormatArg {
    /// Constructs an argument with explicit Go display/debug/type forms.
    #[must_use]
    pub fn new(
        display: impl Into<String>,
        debug: impl Into<String>,
        type_name: impl Into<String>,
    ) -> Self {
        Self {
            display: display.into(),
            debug: debug.into(),
            type_name: type_name.into(),
            precision: None,
            kind: FormatKind::Custom,
            character: None,
        }
    }

    /// Constructs the Go nil interface representation.
    #[must_use]
    pub fn nil() -> Self {
        Self {
            kind: FormatKind::Nil,
            ..Self::new("<nil>", "<nil>", "<nil>")
        }
    }
}

impl fmt::Debug for FormatArg {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let string_debug;
        let debug = if self.kind == FormatKind::String {
            string_debug = format!("{:?}", self.display);
            &string_debug
        } else {
            &self.debug
        };
        formatter
            .debug_struct("FormatArg")
            .field("display", &self.display)
            .field("debug", debug)
            .field("type_name", &self.type_name)
            .field("precision", &self.precision)
            .field("kind", &self.kind)
            .field("character", &self.character)
            .finish()
    }
}

impl From<&str> for FormatArg {
    fn from(value: &str) -> Self {
        Self::from(value.to_owned())
    }
}

impl From<&&str> for FormatArg {
    fn from(value: &&str) -> Self {
        Self::from(*value)
    }
}

impl From<&&String> for FormatArg {
    fn from(value: &&String) -> Self {
        Self::from(value.as_str())
    }
}

impl From<&String> for FormatArg {
    fn from(value: &String) -> Self {
        Self::from(value.as_str())
    }
}

impl From<String> for FormatArg {
    fn from(value: String) -> Self {
        Self {
            kind: FormatKind::String,
            // Go verbs quote the display string when required. Rust's Debug
            // representation also constructs its escaped form only on demand.
            ..Self::new(value, String::new(), "string")
        }
    }
}

macro_rules! integer_format_arg {
    ($($type:ty => $go_name:literal => $kind:ident),+ $(,)?) => {$(
        impl From<$type> for FormatArg {
            fn from(value: $type) -> Self {
                let kind = FormatKind::$kind;
                Self {
                    display: value.to_string(),
                    debug: if kind == FormatKind::Unsigned {
                        format!("0x{value:x}")
                    } else {
                        value.to_string()
                    },
                    type_name: $go_name.to_owned(),
                    precision: isize::try_from(value).ok(),
                    kind,
                    character: None,
                }
            }
        }
    )+};
}

integer_format_arg! {
    i8 => "int8" => Signed, i16 => "int16" => Signed, i32 => "int32" => Signed,
    i64 => "int64" => Signed, isize => "int" => Signed,
    u8 => "uint8" => Unsigned, u16 => "uint16" => Unsigned, u32 => "uint32" => Unsigned,
    u64 => "uint64" => Unsigned, usize => "uint" => Unsigned,
}

impl From<bool> for FormatArg {
    fn from(value: bool) -> Self {
        Self {
            kind: FormatKind::Bool,
            ..Self::new(value.to_string(), value.to_string(), "bool")
        }
    }
}

macro_rules! float_format_arg {
    ($($type:ty => $go_name:literal),+ $(,)?) => {$(
        impl From<$type> for FormatArg {
            fn from(value: $type) -> Self {
                let display = if value.is_nan() {
                    "NaN".to_owned()
                } else if value == <$type>::INFINITY {
                    "+Inf".to_owned()
                } else if value == <$type>::NEG_INFINITY {
                    "-Inf".to_owned()
                } else if value != 0.0 && (value.abs() >= 1e6 || value.abs() < 1e-4) {
                    let scientific = format!("{value:e}");
                    let (mantissa, exponent) = scientific
                        .split_once('e')
                        .expect("Rust scientific formatting contains e");
                    let exponent = exponent.parse::<i32>().expect("numeric exponent");
                    format!("{mantissa}e{exponent:+03}")
                } else {
                    value.to_string()
                };
                Self {
                    kind: FormatKind::Float,
                    ..Self::new(display.clone(), display, $go_name)
                }
            }
        }
    )+};
}
float_format_arg! { f32 => "float32", f64 => "float64" }

impl From<char> for FormatArg {
    fn from(value: char) -> Self {
        let codepoint = u32::from(value).to_string();
        Self {
            display: codepoint.clone(),
            debug: codepoint,
            type_name: "int32".to_owned(),
            precision: None,
            kind: FormatKind::Char,
            character: Some(value),
        }
    }
}

/// MySQL wire error information produced while executing SQL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlError {
    /// Protocol error number.
    pub code: u16,
    /// Rendered error message.
    pub message: String,
    /// Five-byte SQLSTATE string.
    pub state: &'static str,
    /// The Go `*terror.Error` this wire view was derived from, `None` for a
    /// plain `mysql.NewErr` error and for failures Go raises unclassified.
    ///
    /// Go's `terror.ToSQLError` drops the class, which is right for the wire
    /// but loses what `Error()` prints (`[<class>:<code>]<message>`) --
    /// `@@tidb_last_query_info`, persisted job errors and every embedded
    /// `err.Error()` read it. Rust passes this view between layers where Go
    /// passes the `error` value, so the view keeps the identity.
    pub identity: Option<tidb_terror_identity::TerrorIdentity>,
}

impl SqlError {
    /// Source NewErr constructor.
    pub fn new(code: u16, args: &[FormatArg]) -> Self {
        let message = message_by_code(code).map_or_else(
            || sprint(args),
            |entry| format_template(entry.raw, entry.redact_arg_pos, args),
        );
        Self {
            code,
            message,
            state: mysql_state(code),
            identity: None,
        }
    }

    /// Source NewErrf constructor.
    pub fn new_f(code: u16, format: &str, redact_arg_pos: &[usize], args: &[FormatArg]) -> Self {
        Self {
            code,
            message: format_template(format, redact_arg_pos, args),
            state: mysql_state(code),
            identity: None,
        }
    }
}

// fmt.Sprint inserts a space between adjacent operands only when neither one
// is a string. This subtle rule matters for unknown error codes.
fn sprint(args: &[FormatArg]) -> String {
    let mut output = String::new();
    let mut previous_was_string = false;
    for (index, argument) in args.iter().enumerate() {
        let is_string = argument.type_name == "string";
        if index != 0 && !previous_was_string && !is_string {
            output.push(' ');
        }
        output.push_str(&argument.display);
        previous_was_string = is_string;
    }
    output
}

impl fmt::Display for SqlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "ERROR {} ({}): {}",
            self.code, self.state, self.message
        )
    }
}

impl Error for SqlError {}

fn mismatch(verb: u8, argument: &FormatArg) -> String {
    if argument.kind == FormatKind::Nil {
        format!("%!{}(<nil>)", char::from(verb))
    } else {
        format!(
            "%!{}({}={})",
            char::from(verb),
            argument.type_name,
            argument.display
        )
    }
}

fn escaped_character(character: char, quote: char, ascii_only: bool) -> String {
    if ascii_only && !character.is_ascii() {
        return if u32::from(character) <= 0xffff {
            format!("\\u{:04x}", u32::from(character))
        } else {
            format!("\\U{:08x}", u32::from(character))
        };
    }
    let escaped = match character {
        '\u{7}' => "\\a".to_owned(),
        '\u{8}' => "\\b".to_owned(),
        '\u{c}' => "\\f".to_owned(),
        '\n' => "\\n".to_owned(),
        '\r' => "\\r".to_owned(),
        '\t' => "\\t".to_owned(),
        '\u{b}' => "\\v".to_owned(),
        '\\' => "\\\\".to_owned(),
        '\'' if quote == '\'' => "\\'".to_owned(),
        '"' if quote == '"' => "\\\"".to_owned(),
        value if u32::from(value) < 0x80 && !tidb_go_strconv::is_print(value) => {
            format!("\\x{:02x}", u32::from(value))
        }
        value if u32::from(value) <= 0xffff && !tidb_go_strconv::is_print(value) => {
            format!("\\u{:04x}", u32::from(value))
        }
        value if !tidb_go_strconv::is_print(value) => format!("\\U{:08x}", u32::from(value)),
        value => value.to_string(),
    };
    escaped
}

fn quoted_character_with_ascii(character: char, ascii_only: bool) -> String {
    format!("'{}'", escaped_character(character, '\'', ascii_only))
}

fn quoted_character(character: char) -> String {
    quoted_character_with_ascii(character, false)
}

fn go_can_backquote(character: char) -> bool {
    if !character.is_ascii() {
        return character != '\u{feff}';
    }
    character == '\t' || ((' '..='~').contains(&character) && character != '`')
}

fn quoted_string(value: &str, alternate: bool, ascii_only: bool) -> String {
    if alternate && value.chars().all(go_can_backquote) {
        return format!("`{value}`");
    }
    let mut rendered = String::with_capacity(value.len() + 2);
    rendered.push('"');
    for character in value.chars() {
        rendered.push_str(&escaped_character(character, '"', ascii_only));
    }
    rendered.push('"');
    rendered
}

/// Quotes a string exactly as Go `fmt.Sprintf("%q", value)` does.
///
/// This deliberately uses the checked-in Go `strconv.IsPrint` tables above
/// rather than Rust's host Unicode classification, whose printable set differs
/// for values such as U+0085 and U+200B.
pub fn go_quote_string(value: &str) -> String {
    go_quote_bytes(value.as_bytes())
}

/// Quotes arbitrary Go string bytes exactly as `fmt.Sprintf("%q", value)`
/// does, including the surrounding double quotes.
pub fn go_quote_bytes(value: &[u8]) -> String {
    let mut rendered = String::with_capacity(value.len() + 2);
    rendered.push('"');
    let mut remaining = value;
    while !remaining.is_empty() {
        let width = match remaining[0] {
            0x00..=0x7f => 1,
            0xc0..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf7 => 4,
            _ => 0,
        };
        let decoded = remaining
            .get(..width)
            .and_then(|candidate| std::str::from_utf8(candidate).ok())
            .and_then(|text| text.chars().next());
        if let Some(character) = decoded {
            rendered.push_str(&escaped_character(character, '"', false));
            remaining = &remaining[width..];
        } else {
            rendered.push_str(&format!("\\x{:02x}", remaining[0]));
            remaining = &remaining[1..];
        }
    }
    rendered.push('"');
    rendered
}

fn integer_character(argument: &FormatArg) -> char {
    let codepoint = match argument.kind {
        FormatKind::Signed => argument
            .display
            .parse::<i128>()
            .ok()
            .and_then(|value| u32::try_from(value).ok()),
        FormatKind::Unsigned => argument
            .display
            .parse::<u128>()
            .ok()
            .and_then(|value| u32::try_from(value).ok()),
        FormatKind::Char => argument.character.map(u32::from),
        _ => None,
    };
    codepoint
        .and_then(char::from_u32)
        .unwrap_or(char::REPLACEMENT_CHARACTER)
}

fn truncate(value: &str, precision: Option<usize>) -> String {
    truncate_str(value, precision).to_owned()
}

fn truncate_str(value: &str, precision: Option<usize>) -> &str {
    let Some(maximum) = precision.filter(|maximum| *maximum < value.len()) else {
        return value;
    };
    value
        .char_indices()
        .nth(maximum)
        .map_or(value, |(end, _)| &value[..end])
}

#[derive(Clone, Copy, Debug, Default)]
struct FormatSpec {
    alternate: bool,
    left: bool,
    plus: bool,
    space: bool,
    zero: bool,
    width: Option<usize>,
    precision: Option<usize>,
}

fn pad_width(value: String, spec: FormatSpec, numeric: bool) -> String {
    let Some(padding) = spec
        .width
        .map(|width| width.saturating_sub(value.chars().count()))
        .filter(|padding| *padding > 0)
    else {
        return value;
    };
    if spec.left {
        return format!("{value}{}", " ".repeat(padding));
    }
    if spec.zero {
        let prefix_length = if numeric {
            let sign_length = usize::from(value.starts_with(['+', '-', ' ']));
            let rest = &value[sign_length..];
            sign_length
                + if rest.starts_with("0x")
                    || rest.starts_with("0X")
                    || rest.starts_with("0b")
                    || rest.starts_with("0o")
                {
                    2
                } else {
                    0
                }
        } else {
            0
        };
        let (prefix, rest) = value.split_at(prefix_length);
        return format!("{prefix}{}{rest}", "0".repeat(padding));
    }
    format!("{}{value}", " ".repeat(padding))
}

fn pad_hex_float_width(value: String, spec: FormatSpec) -> String {
    let Some(padding) = spec
        .width
        .map(|width| width.saturating_sub(value.chars().count()))
        .filter(|padding| *padding > 0 && spec.zero && !spec.left)
    else {
        return pad_width(value, spec, true);
    };
    let sign_length = usize::from(value.starts_with(['+', '-', ' ']));
    let (sign, magnitude) = value.split_at(sign_length);
    format!("{sign}{}{magnitude}", "0".repeat(padding))
}

fn decimal_integer(argument: &FormatArg, spec: FormatSpec) -> String {
    let value = argument.display.as_str();
    let (negative, digits) = value
        .strip_prefix('-')
        .map_or((false, value), |digits| (true, digits));
    let sign = if negative {
        "-"
    } else if spec.plus {
        "+"
    } else if spec.space {
        " "
    } else {
        ""
    };
    let digits = if spec.precision == Some(0) && digits == "0" {
        ""
    } else {
        digits
    };
    let zeroes = spec
        .precision
        .map(|minimum| minimum.saturating_sub(digits.len()))
        .unwrap_or(0);
    let width_spec = FormatSpec {
        zero: spec.zero && spec.precision.is_none(),
        ..spec
    };
    pad_width(
        format!("{sign}{}{digits}", "0".repeat(zeroes)),
        width_spec,
        true,
    )
}

fn binary_float_hex(argument: &FormatArg, upper: bool, spec: FormatSpec) -> String {
    if let Some(value) = special_float(argument, spec) {
        return value;
    }
    let (negative, exponent_bits, fraction, stored_fraction_bits, bias, subnormal_exponent) =
        if argument.type_name == "float32" {
            let bits = argument
                .display
                .parse::<f32>()
                .expect("stored finite float32")
                .to_bits();
            (
                bits >> 31 != 0,
                u64::from((bits >> 23) & 0xff),
                u64::from(bits & 0x7f_ffff),
                23_u32,
                127_i32,
                -149_i32,
            )
        } else {
            let bits = argument
                .display
                .parse::<f64>()
                .expect("stored finite float64")
                .to_bits();
            (
                bits >> 63 != 0,
                (bits >> 52) & 0x7ff,
                bits & 0x000f_ffff_ffff_ffff,
                52_u32,
                1023_i32,
                -1074_i32,
            )
        };
    if exponent_bits == 0 && fraction == 0 {
        let fraction = spec.precision.map_or_else(
            || {
                if spec.alternate {
                    if upper {
                        ".".to_owned()
                    } else {
                        ".0000".to_owned()
                    }
                } else {
                    String::new()
                }
            },
            |precision| {
                if precision == 0 {
                    String::new()
                } else {
                    format!(".{}", "0".repeat(precision))
                }
            },
        );
        let sign = if negative {
            "-"
        } else if spec.plus {
            "+"
        } else if spec.space {
            " "
        } else {
            ""
        };
        let point = if spec.alternate && fraction.is_empty() {
            "."
        } else {
            &fraction
        };
        let raw = format!(
            "{sign}{}{point}{}+00",
            if upper { "0X0" } else { "0x0" },
            if upper { 'P' } else { 'p' }
        );
        return pad_hex_float_width(raw, spec);
    }
    let (mut exponent, fraction, fraction_bits) = if exponent_bits == 0 {
        let highest_bit = 63 - fraction.leading_zeros();
        let fraction_without_leader = fraction ^ (1_u64 << highest_bit);
        (
            subnormal_exponent + i32::try_from(highest_bit).expect("fraction bit index"),
            fraction_without_leader,
            highest_bit,
        )
    } else {
        (
            i32::try_from(exponent_bits).expect("small exponent") - bias,
            fraction,
            stored_fraction_bits,
        )
    };

    let exact_nibbles = fraction_bits.div_ceil(4);
    let aligned_fraction = fraction << (exact_nibbles * 4 - fraction_bits);
    let fraction = if let Some(precision) = spec.precision {
        let target_bits = precision.saturating_mul(4);
        if target_bits >= usize::try_from(fraction_bits).expect("small fraction width") {
            let exact_nibbles = usize::try_from(exact_nibbles).expect("small nibble count");
            let mut digits = if exact_nibbles == 0 {
                String::new()
            } else if upper {
                format!("{aligned_fraction:0exact_nibbles$X}")
            } else {
                format!("{aligned_fraction:0exact_nibbles$x}")
            };
            digits.push_str(&"0".repeat(precision.saturating_sub(exact_nibbles)));
            digits
        } else {
            let target_bits = u32::try_from(target_bits).expect("target below fraction width");
            let dropped = fraction_bits - target_bits;
            let significand = (1_u64 << fraction_bits) | fraction;
            let mut retained = significand >> dropped;
            let remainder = significand & ((1_u64 << dropped) - 1);
            let halfway = 1_u64 << (dropped - 1);
            if remainder > halfway || remainder == halfway && retained & 1 == 1 {
                retained += 1;
            }
            if retained == 2_u64 << target_bits {
                exponent += 1;
                retained = 1_u64 << target_bits;
            }
            let fraction = retained ^ (1_u64 << target_bits);
            if precision == 0 {
                String::new()
            } else if upper {
                format!("{fraction:0precision$X}")
            } else {
                format!("{fraction:0precision$x}")
            }
        }
    } else {
        let exact_nibbles = usize::try_from(exact_nibbles).expect("small nibble count");
        let mut digits = if upper {
            format!("{aligned_fraction:0exact_nibbles$X}")
        } else {
            format!("{aligned_fraction:0exact_nibbles$x}")
        };
        while digits.ends_with('0') {
            digits.pop();
        }
        digits
    };
    let fraction = if spec.alternate && !upper && spec.precision.is_none() && fraction.len() < 4 {
        format!("{fraction}{}", "0".repeat(4 - fraction.len()))
    } else {
        fraction
    };
    let point = if fraction.is_empty() && !spec.alternate {
        String::new()
    } else {
        format!(".{fraction}")
    };
    let prefix = if upper { "0X1" } else { "0x1" };
    let exponent_marker = if upper { 'P' } else { 'p' };
    let sign = if negative {
        "-"
    } else if spec.plus {
        "+"
    } else if spec.space {
        " "
    } else {
        ""
    };
    pad_hex_float_width(
        format!("{sign}{prefix}{point}{exponent_marker}{exponent:+03}"),
        spec,
    )
}

fn apply_float_sign(value: String, spec: FormatSpec) -> String {
    if value.starts_with(['+', '-']) || value == "NaN" {
        value
    } else if spec.plus {
        format!("+{value}")
    } else if spec.space {
        format!(" {value}")
    } else {
        value
    }
}

fn special_float(argument: &FormatArg, spec: FormatSpec) -> Option<String> {
    let value = match argument.display.as_str() {
        "+Inf" if spec.space && !spec.plus => " Inf".to_owned(),
        "+Inf" => "+Inf".to_owned(),
        "-Inf" => "-Inf".to_owned(),
        "NaN" if spec.plus => "+NaN".to_owned(),
        "NaN" if spec.space => " NaN".to_owned(),
        "NaN" => "NaN".to_owned(),
        _ => return None,
    };
    Some(pad_width(
        value,
        FormatSpec {
            zero: false,
            ..spec
        },
        true,
    ))
}

fn scientific_float(argument: &FormatArg, upper: bool, spec: FormatSpec) -> String {
    if let Some(value) = special_float(argument, spec) {
        return value;
    }
    let precision = spec.precision.unwrap_or(6);
    let raw = if argument.type_name == "float32" {
        let value = argument
            .display
            .parse::<f32>()
            .expect("stored finite float32");
        format!("{value:.precision$e}")
    } else {
        let value = argument
            .display
            .parse::<f64>()
            .expect("stored finite float64");
        format!("{value:.precision$e}")
    };
    let (mut mantissa, exponent) = raw.split_once('e').expect("scientific format exponent");
    let owned_mantissa;
    if spec.alternate && !mantissa.contains('.') {
        owned_mantissa = format!("{mantissa}.");
        mantissa = &owned_mantissa;
    }
    let exponent = exponent.parse::<i32>().expect("numeric exponent");
    let marker = if upper { 'E' } else { 'e' };
    pad_width(
        apply_float_sign(format!("{mantissa}{marker}{exponent:+03}"), spec),
        spec,
        true,
    )
}

fn general_float(argument: &FormatArg, upper: bool, spec: FormatSpec) -> String {
    if let Some(value) = special_float(argument, spec) {
        return value;
    }
    if spec.precision.is_none() && !spec.alternate {
        let rendered = if upper {
            argument.display.replace('e', "E")
        } else {
            argument.display.clone()
        };
        return pad_width(apply_float_sign(rendered, spec), spec, true);
    }
    let value = argument
        .display
        .parse::<f64>()
        .expect("stored finite float");
    let precision = spec.precision.unwrap_or(6).max(1);
    let exponent = if value == 0.0 {
        0
    } else {
        let significant_fraction = precision - 1;
        let rounded_scientific = if argument.type_name == "float32" {
            let value = argument.display.parse::<f32>().expect("stored float32");
            format!("{value:.significant_fraction$e}")
        } else {
            format!("{value:.significant_fraction$e}")
        };
        rounded_scientific
            .split_once('e')
            .expect("scientific exponent")
            .1
            .parse::<i32>()
            .expect("numeric exponent")
    };
    let mut rendered = if exponent < -4 || exponent >= i32::try_from(precision).unwrap_or(i32::MAX)
    {
        let scientific_spec = FormatSpec {
            width: None,
            plus: false,
            space: false,
            zero: false,
            left: false,
            precision: Some(precision - 1),
            ..spec
        };
        scientific_float(argument, upper, scientific_spec)
    } else {
        let decimal_places =
            usize::try_from(i32::try_from(precision).unwrap_or(i32::MAX) - exponent - 1)
                .unwrap_or(0);
        if argument.type_name == "float32" {
            let value = argument.display.parse::<f32>().expect("stored float32");
            format!("{value:.decimal_places$}")
        } else {
            format!("{value:.decimal_places$}")
        }
    };
    if !spec.alternate {
        let exponent = rendered.find(['e', 'E']);
        let suffix = exponent.map(|position| rendered.split_off(position));
        if rendered.contains('.') {
            while rendered.ends_with('0') {
                rendered.pop();
            }
            if rendered.ends_with('.') {
                rendered.pop();
            }
        }
        if let Some(suffix) = suffix {
            rendered.push_str(&suffix);
        }
    } else if !rendered.contains('.') {
        if let Some(position) = rendered.find(['e', 'E']) {
            rendered.insert(position, '.');
        } else {
            rendered.push('.');
        }
    }
    if upper {
        rendered = rendered.replace('e', "E");
    }
    pad_width(apply_float_sign(rendered, spec), spec, true)
}

fn binary_float_decimal(argument: &FormatArg, spec: FormatSpec) -> String {
    if let Some(value) = special_float(argument, spec) {
        return value;
    }
    let (negative, mantissa, exponent) = if argument.type_name == "float32" {
        let bits = argument
            .display
            .parse::<f32>()
            .expect("stored finite float32")
            .to_bits();
        let exponent_bits = (bits >> 23) & 0xff;
        let fraction = bits & 0x7f_ffff;
        if exponent_bits == 0 {
            (bits >> 31 != 0, u64::from(fraction), -149)
        } else {
            (
                bits >> 31 != 0,
                u64::from((1 << 23) | fraction),
                i32::try_from(exponent_bits).expect("8-bit exponent") - 127 - 23,
            )
        }
    } else {
        let bits = argument
            .display
            .parse::<f64>()
            .expect("stored finite float64")
            .to_bits();
        let exponent_bits = (bits >> 52) & 0x7ff;
        let fraction = bits & 0x000f_ffff_ffff_ffff;
        if exponent_bits == 0 {
            (bits >> 63 != 0, fraction, -1074)
        } else {
            (
                bits >> 63 != 0,
                (1_u64 << 52) | fraction,
                i32::try_from(exponent_bits).expect("11-bit exponent") - 1023 - 52,
            )
        }
    };
    let sign = if negative {
        "-"
    } else if spec.plus {
        "+"
    } else if spec.space {
        " "
    } else {
        ""
    };
    pad_width(format!("{sign}{mantissa}p{exponent:+}"), spec, true)
}

fn radix_integer(argument: &FormatArg, verb: u8, spec: FormatSpec) -> String {
    let (negative, magnitude) = if argument.kind == FormatKind::Signed {
        let value = argument
            .display
            .parse::<i128>()
            .expect("stored signed integer");
        (value < 0, value.unsigned_abs())
    } else if argument.kind == FormatKind::Char {
        (
            false,
            u128::from(u32::from(argument.character.expect("char argument"))),
        )
    } else {
        (
            false,
            argument
                .display
                .parse::<u128>()
                .expect("stored unsigned integer"),
        )
    };
    let mut digits = match verb {
        b'b' => format!("{magnitude:b}"),
        b'o' | b'O' => format!("{magnitude:o}"),
        b'x' => format!("{magnitude:x}"),
        b'X' => format!("{magnitude:X}"),
        _ => unreachable!("radix integer verb"),
    };
    if spec.precision == Some(0) && magnitude == 0 {
        digits.clear();
    } else if let Some(precision) = spec.precision {
        digits.insert_str(0, &"0".repeat(precision.saturating_sub(digits.len())));
    }
    if verb == b'o' && spec.alternate && !digits.is_empty() && !digits.starts_with('0') {
        digits.insert(0, '0');
    }
    if verb == b'O' && spec.alternate && magnitude != 0 && !digits.starts_with('0') {
        digits.insert(0, '0');
    }
    let prefix = match verb {
        b'b' if spec.alternate && !digits.is_empty() => "0b",
        b'O' if !digits.is_empty() => "0o",
        b'x' if spec.alternate && !digits.is_empty() => "0x",
        b'X' if spec.alternate && !digits.is_empty() => "0X",
        _ => "",
    };
    let sign = if digits.is_empty() {
        ""
    } else if negative {
        "-"
    } else if spec.plus {
        "+"
    } else if spec.space {
        " "
    } else {
        ""
    };
    let width_spec = FormatSpec {
        width: spec
            .width
            .map(|width| width + usize::from(spec.zero && spec.precision.is_none()) * prefix.len()),
        zero: spec.zero && spec.precision.is_none(),
        ..spec
    };
    pad_width(format!("{sign}{prefix}{digits}"), width_spec, true)
}

fn unicode_integer(argument: &FormatArg, spec: FormatSpec) -> String {
    let value = match argument.kind {
        FormatKind::Signed => {
            let value = argument
                .display
                .parse::<i128>()
                .expect("stored signed integer");
            if value < 0 {
                u128::from(value as u64)
            } else {
                u128::try_from(value).expect("nonnegative signed integer")
            }
        }
        FormatKind::Unsigned => argument
            .display
            .parse::<u128>()
            .expect("stored unsigned integer"),
        FormatKind::Char => u128::from(u32::from(argument.character.expect("char argument"))),
        _ => unreachable!("Unicode integer kind"),
    };
    let digits = spec.precision.unwrap_or(4).max(4);
    let rendered = format!("U+{value:0digits$X}");
    let character = u32::try_from(value).ok().and_then(char::from_u32);
    let rendered = if spec.alternate && character.is_some_and(tidb_go_strconv::is_print) {
        format!(
            "{rendered} {}",
            quoted_character(character.expect("checked printable character"))
        )
    } else {
        rendered
    };
    pad_width(
        rendered,
        FormatSpec {
            zero: false,
            ..spec
        },
        false,
    )
}

fn render_argument(verb: u8, spec: FormatSpec, argument: &FormatArg) -> String {
    match verb {
        b's' => match argument.kind {
            // `*errors.Error` implements `fmt.Formatter` and prints its own
            // text for `%s`, ignoring the template's width and precision.
            FormatKind::Custom if argument.type_name == "*errors.Error" => argument.display.clone(),
            FormatKind::String | FormatKind::Custom => {
                pad_width(truncate(&argument.display, spec.precision), spec, false)
            }
            _ => mismatch(verb, argument),
        },
        b'd' => match argument.kind {
            FormatKind::Signed | FormatKind::Unsigned | FormatKind::Char | FormatKind::Custom => {
                decimal_integer(argument, spec)
            }
            _ => mismatch(verb, argument),
        },
        b'q' => match argument.kind {
            FormatKind::String => pad_width(
                quoted_string(
                    &truncate(&argument.display, spec.precision),
                    spec.alternate,
                    spec.plus,
                ),
                spec,
                false,
            ),
            FormatKind::Signed | FormatKind::Unsigned | FormatKind::Char => pad_width(
                quoted_character_with_ascii(integer_character(argument), spec.plus),
                spec,
                false,
            ),
            _ => mismatch(verb, argument),
        },
        b'c' => match argument.kind {
            FormatKind::Signed | FormatKind::Unsigned | FormatKind::Char => {
                pad_width(integer_character(argument).to_string(), spec, false)
            }
            _ => mismatch(verb, argument),
        },
        b'v' => {
            let go_syntax = spec.alternate;
            let spec = FormatSpec {
                alternate: false,
                plus: false,
                ..spec
            };
            match argument.kind {
                FormatKind::String if go_syntax => pad_width(
                    quoted_string(&truncate(&argument.display, spec.precision), false, false),
                    spec,
                    false,
                ),
                FormatKind::String => {
                    pad_width(truncate(&argument.display, spec.precision), spec, false)
                }
                FormatKind::Unsigned if go_syntax => radix_integer(
                    argument,
                    b'x',
                    FormatSpec {
                        alternate: true,
                        ..spec
                    },
                ),
                FormatKind::Signed | FormatKind::Unsigned | FormatKind::Char => {
                    decimal_integer(argument, spec)
                }
                FormatKind::Float => general_float(argument, false, spec),
                FormatKind::Custom if go_syntax => {
                    pad_width(truncate(&argument.debug, spec.precision), spec, false)
                }
                FormatKind::Custom => {
                    pad_width(truncate(&argument.display, spec.precision), spec, false)
                }
                _ => pad_width(argument.display.clone(), spec, false),
            }
        }
        b'T' if argument.kind == FormatKind::Nil => {
            pad_width(argument.type_name.clone(), spec, false)
        }
        b'T' => pad_width(truncate(&argument.type_name, spec.precision), spec, false),
        b't' if argument.kind == FormatKind::Bool => {
            pad_width(argument.display.clone(), spec, false)
        }
        b'f' | b'F' if argument.kind == FormatKind::Float => {
            if let Some(value) = special_float(argument, spec) {
                value
            } else {
                let precision = spec.precision.unwrap_or(6);
                let mut rendered = if argument.type_name == "float32" {
                    argument.display.parse::<f32>().map_or_else(
                        |_| argument.display.clone(),
                        |value| format!("{value:.precision$}"),
                    )
                } else {
                    argument.display.parse::<f64>().map_or_else(
                        |_| argument.display.clone(),
                        |value| format!("{value:.precision$}"),
                    )
                };
                if spec.alternate && !rendered.contains('.') {
                    rendered.push('.');
                }
                pad_width(apply_float_sign(rendered, spec), spec, true)
            }
        }
        b'e' | b'E' if argument.kind == FormatKind::Float => {
            scientific_float(argument, verb == b'E', spec)
        }
        b'g' | b'G' if argument.kind == FormatKind::Float => {
            general_float(argument, verb == b'G', spec)
        }
        b'b' if argument.kind == FormatKind::Float => binary_float_decimal(argument, spec),
        b'b' | b'o' | b'O' | b'x' | b'X'
            if matches!(
                argument.kind,
                FormatKind::Signed | FormatKind::Unsigned | FormatKind::Char
            ) =>
        {
            radix_integer(argument, verb, spec)
        }
        b'U' if matches!(
            argument.kind,
            FormatKind::Signed | FormatKind::Unsigned | FormatKind::Char
        ) =>
        {
            unicode_integer(argument, spec)
        }
        b'x' | b'X' if argument.kind == FormatKind::String => {
            let upper = verb == b'X';
            let bytes = argument.display.as_bytes();
            let bytes = &bytes[..spec.precision.unwrap_or(bytes.len()).min(bytes.len())];
            let prefix = if spec.alternate {
                if upper {
                    "0X"
                } else {
                    "0x"
                }
            } else {
                ""
            };
            let digits = if upper {
                b"0123456789ABCDEF"
            } else {
                b"0123456789abcdef"
            };
            let separators = if spec.space {
                bytes.len().saturating_sub(1)
            } else {
                0
            };
            let prefixes = if spec.space {
                bytes.len()
            } else {
                usize::from(!bytes.is_empty())
            };
            let mut rendered =
                String::with_capacity(2 * bytes.len() + separators + prefixes * prefix.len());
            for (i, &byte) in bytes.iter().enumerate() {
                if i == 0 || spec.space {
                    if i != 0 {
                        rendered.push(' ');
                    }
                    rendered.push_str(prefix);
                }
                rendered.push(char::from(digits[usize::from(byte >> 4)]));
                rendered.push(char::from(digits[usize::from(byte & 15)]));
            }
            pad_width(rendered, spec, false)
        }
        b'x' | b'X' if argument.kind == FormatKind::Float => {
            binary_float_hex(argument, verb == b'X', spec)
        }
        _ => mismatch(verb, argument),
    }
}

/// Formats the Go error message template and applies its argument redaction.
pub fn format_template(template: &str, redact_positions: &[usize], args: &[FormatArg]) -> String {
    let bytes = template.as_bytes();
    let mut output = String::with_capacity(template.len());
    let mut cursor = 0;
    let mut argument_index = 0;

    while cursor < bytes.len() {
        if bytes[cursor] != b'%' {
            let next = bytes[cursor..]
                .iter()
                .position(|byte| *byte == b'%')
                .map_or(bytes.len(), |offset| cursor + offset);
            output.push_str(&template[cursor..next]);
            cursor = next;
            continue;
        }
        if bytes.get(cursor + 1) == Some(&b'%') {
            output.push('%');
            cursor += 2;
            continue;
        }

        cursor += 1;
        let mut spec = FormatSpec::default();
        while let Some(flag @ (b'#' | b'-' | b'+' | b' ' | b'0')) = bytes.get(cursor).copied() {
            match flag {
                b'#' => spec.alternate = true,
                b'-' => spec.left = true,
                b'+' => spec.plus = true,
                b' ' => spec.space = true,
                b'0' => spec.zero = true,
                _ => unreachable!(),
            }
            cursor += 1;
        }
        let width_start = cursor;
        while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
        }
        if cursor > width_start {
            spec.width = template[width_start..cursor].parse().ok();
        }

        let mut bad_precision = false;
        if bytes.get(cursor) == Some(&b'.') {
            cursor += 1;
            if bytes.get(cursor) == Some(&b'*') {
                let dynamic = args.get(argument_index).and_then(|arg| arg.precision);
                argument_index += 1;
                match dynamic {
                    Some(value) if value >= 0 => spec.precision = usize::try_from(value).ok(),
                    _ => bad_precision = true,
                }
                cursor += 1;
            } else {
                let start = cursor;
                while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
                    cursor += 1;
                }
                spec.precision = template[start..cursor].parse().ok();
            }
        }

        let Some(verb) = bytes.get(cursor).copied() else {
            output.push_str("%!(NOVERB)");
            break;
        };
        cursor += 1;
        if bad_precision {
            output.push_str("%!(BADPREC)");
        }
        let Some(argument) = args.get(argument_index) else {
            output.push_str("%!");
            output.push(char::from(verb));
            output.push_str("(MISSING)");
            continue;
        };
        let sensitive = redact_positions.contains(&argument_index);
        argument_index += 1;

        // Go redaction happens before fmt.Sprintf: Enabled replaces the
        // interface argument with the string "?". The original verb still
        // applies, including fmt's type-mismatch diagnostics and `%#v`
        // quoting. Marker mode instead wraps the original verb rendering.
        let redacted;
        let argument = if sensitive && redaction_mode() == RedactionMode::Enabled {
            redacted = FormatArg::from("?");
            &redacted
        } else {
            argument
        };
        let owned;
        let rendered = if argument.kind == FormatKind::String
            && spec.width.is_none()
            && (verb == b's' || (verb == b'v' && !spec.alternate))
        {
            truncate_str(&argument.display, spec.precision)
        } else {
            owned = render_argument(verb, spec, argument);
            &owned
        };
        match (sensitive, redaction_mode()) {
            (true, RedactionMode::Marker) => {
                output.push('‹');
                for character in rendered.chars() {
                    output.push(character);
                    if matches!(character, '‹' | '›') {
                        output.push(character);
                    }
                }
                output.push('›');
            }
            _ => output.push_str(rendered),
        }
    }

    if argument_index < args.len() {
        output.push_str("%!(EXTRA ");
        for (offset, argument) in args[argument_index..].iter().enumerate() {
            if offset != 0 {
                output.push_str(", ");
            }
            output.push_str(&argument.type_name);
            output.push('=');
            output.push_str(&argument.display);
        }
        output.push(')');
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::errcode::{ErrDupEntry, ErrNoDB};

    #[test]
    fn go_quote_accepts_arbitrary_string_bytes() {
        let bytes = [
            0xfa, 0x34, 0xe1, 0x09, 0x3c, 0xb4, 0x28, 0x48, 0x57, 0x34, 0xe3, 0x91, 0x7f, 0x00,
            0x00, 0x00,
        ];
        assert_eq!(
            go_quote_bytes(&bytes),
            r#""\xfa4\xe1\t<\xb4(HW4\xe3\x91\x7f\x00\x00\x00""#
        );
        assert_eq!(go_quote_bytes(b"a\tb\nc\rd"), r#""a\tb\nc\rd""#);
        assert_eq!(go_quote_bytes("日本".as_bytes()), r#""日本""#);
        assert_eq!(go_quote_bytes(&[0xe6, 0x97]), r#""\xe6\x97""#);
        assert_eq!(go_quote_string("\u{200b}"), r#""\u200b""#);
    }

    #[test]
    fn string_format_argument_preserves_rust_debug_and_go_quoting() {
        let text = "é\n";
        let argument = FormatArg::from(text);
        assert_eq!(argument, FormatArg::from(text.to_owned()));
        assert_eq!(
            format!("{argument:?}"),
            r#"FormatArg { display: "é\n", debug: "\"é\\n\"", type_name: "string", precision: None, kind: String, character: None }"#,
        );
        assert_eq!(
            format_template(
                "%.1s %q %#v",
                &[],
                &[argument.clone(), argument.clone(), argument]
            ),
            r#"é "é\n" "é\n""#,
        );
    }

    #[test]
    fn source_error_rendering_and_redaction() {
        assert_eq!(
            SqlError::new(ErrNoDB, &[]).to_string(),
            "ERROR 1046 (3D000): No database selected"
        );
        assert_eq!(
            SqlError::new_f(0, "customized error", &[], &[]).to_string(),
            "ERROR 0 (HY000): customized error"
        );

        set_redaction_mode(RedactionMode::Enabled);
        assert_eq!(
            SqlError::new_f(
                ErrDupEntry,
                "Duplicate entry '%-.64s' for key '%-.192s'",
                &[0],
                &[FormatArg::from("secret"), FormatArg::from("primary")]
            )
            .message,
            "Duplicate entry '?' for key 'primary'"
        );

        let arguments = [
            FormatArg::from("secret"),
            FormatArg::from(7_i64),
            FormatArg::from("value"),
            FormatArg::from("debug"),
        ];
        assert_eq!(
            SqlError::new_f(0, "%s %d %v %#v", &[0, 1, 2, 3], &arguments).message,
            "? %!d(string=?) ? \"?\""
        );

        set_redaction_mode(RedactionMode::Marker);
        assert_eq!(
            SqlError::new_f(0, "%s %d %v %#v", &[0, 1, 2, 3], &arguments).message,
            "‹secret› ‹7› ‹value› ‹\"debug\"›"
        );
        set_redaction_mode(RedactionMode::Disabled);
    }
}
