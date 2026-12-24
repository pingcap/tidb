//! Go `keywords_optional.go`: the `format` keyword.

use std::net::IpAddr;

use crate::mail;

/// Go `Format`: a name it has no check for accepts every string.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Format {
    DateTime,
    Date,
    Time,
    Email,
    Hostname,
    IdnHostname,
    Ipv4,
    Ipv6,
    Uri,
    UriReference,
    UriTemplate,
    JsonPointer,
    RelativeJsonPointer,
    Regex,
    Unknown,
}

impl Format {
    pub(crate) fn new(name: &str) -> Self {
        match name {
            "date-time" => Self::DateTime,
            "date" => Self::Date,
            "time" => Self::Time,
            "email" | "idn-email" => Self::Email,
            "hostname" => Self::Hostname,
            "idn-hostname" => Self::IdnHostname,
            "ipv4" => Self::Ipv4,
            "ipv6" => Self::Ipv6,
            "uri" | "iri" => Self::Uri,
            "uri-reference" | "iri-reference" => Self::UriReference,
            "uri-template" => Self::UriTemplate,
            "json-pointer" => Self::JsonPointer,
            "relative-json-pointer" => Self::RelativeJsonPointer,
            "regex" => Self::Regex,
            _ => Self::Unknown,
        }
    }

    /// Go `Format.ValidateKeyword`.
    pub(crate) fn is_valid(self, text: &str) -> bool {
        match self {
            Self::DateTime => is_date_time(text),
            Self::Date => is_date_time(&format!("{text}T08:30:06.283185Z")),
            Self::Time => is_date_time(&format!("1963-06-19T{text}")),
            Self::Email => mail::is_address(text),
            Self::Hostname => is_hostname(text),
            Self::IdnHostname => {
                text.len() <= 255 && !text.contains(|c| DISALLOWED_IDN_CHARS.contains(&c))
            }
            Self::Ipv4 => text.contains('.') && text.parse::<IpAddr>().is_ok(),
            Self::Ipv6 => text.contains(':') && text.parse::<IpAddr>().is_ok(),
            // Go `schemePrefixPattern`: something before the first colon.
            Self::Uri => {
                tidb_go_url::parse(text).is_ok() && text.find(':').is_some_and(|colon| colon > 0)
            }
            Self::UriReference => is_uri_reference(text),
            Self::UriTemplate => {
                let text = expand_uri_template(text);
                !text.contains(['{', '}']) && is_uri_reference(&text)
            }
            Self::JsonPointer => is_json_pointer(text),
            Self::RelativeJsonPointer => is_relative_json_pointer(text),
            Self::Regex => tidb_go_regexp::compile(text, true).is_ok(),
            Self::Unknown => true,
        }
    }
}

/// Go `time.Parse(time.RFC3339, strings.ToUpper(text))` succeeds.
fn is_date_time(text: &str) -> bool {
    let text = text.to_uppercase();
    let mut rest = text.as_bytes();
    parse_date_time(&mut rest).is_some() && rest.is_empty()
}

fn parse_date_time(rest: &mut &[u8]) -> Option<()> {
    let year = digits(rest, 4)?;
    literal(rest, b'-')?;
    let month = digits(rest, 2).filter(|month| (1..=12).contains(month))?;
    literal(rest, b'-')?;
    let day = digits(rest, 2)?;
    literal(rest, b'T')?;
    // Go `stdHour` takes one digit too.
    digits(rest, 2).or_else(|| digits(rest, 1)).filter(|hour| *hour < 24)?;
    literal(rest, b':')?;
    digits(rest, 2).filter(|minute| *minute < 60)?;
    literal(rest, b':')?;
    digits(rest, 2).filter(|second| *second < 60)?;
    // A fraction may follow the seconds although the layout has none.
    if let [b'.' | b',', b'0'..=b'9', ..] = rest {
        let count = rest[1..].iter().take_while(|byte| byte.is_ascii_digit()).count();
        *rest = &rest[1 + count..];
    }
    if literal(rest, b'Z').is_none() {
        literal(rest, b'+').or_else(|| literal(rest, b'-'))?;
        // Go tests with `>`: people write offsets of 24 hours or 60 minutes.
        digits(rest, 2).filter(|hour| *hour <= 24)?;
        literal(rest, b':')?;
        digits(rest, 2).filter(|minute| *minute <= 60)?;
    }
    (1..=days_in(month, year)).contains(&day).then_some(())
}

fn digits(rest: &mut &[u8], count: usize) -> Option<u32> {
    let (head, tail) = rest.split_at_checked(count)?;
    if !head.iter().all(u8::is_ascii_digit) {
        return None;
    }
    *rest = tail;
    Some(head.iter().fold(0, |value, digit| value * 10 + u32::from(digit - b'0')))
}

fn literal(rest: &mut &[u8], byte: u8) -> Option<()> {
    *rest = rest.strip_prefix(&[byte])?;
    Some(())
}

fn days_in(month: u32, year: u32) -> u32 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Go `hostnamePattern`.
fn is_hostname(text: &str) -> bool {
    text.len() <= 255
        && text.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && label.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        })
}

/// Go `isValidURIRef`.
fn is_uri_reference(text: &str) -> bool {
    tidb_go_url::parse(text).is_ok() && !text.contains('\\')
}

/// Go `uriTemplatePattern.ReplaceAllString(text, "aaa")`: each `{…}` without
/// a brace or backslash inside becomes a value.
fn expand_uri_template(text: &str) -> String {
    let mut expanded = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        expanded.push_str(&rest[..open]);
        rest = &rest[open + 1..];
        match rest.find(['{', '}', '\\']) {
            Some(end) if rest[end..].starts_with('}') => {
                expanded.push_str("aaa");
                rest = &rest[end + 1..];
            }
            _ => expanded.push('{'),
        }
    }
    expanded.push_str(rest);
    expanded
}

/// Go `isValidJSONPointer`.
fn is_json_pointer(text: &str) -> bool {
    match text.strip_prefix('/') {
        Some(text) => text.split('~').skip(1).all(|escaped| escaped.starts_with(['0', '1'])),
        None => text.is_empty(),
    }
}

/// Go `isValidRelJSONPointer`.
fn is_relative_json_pointer(text: &str) -> bool {
    let separator = if text.contains('/') { '/' } else { '#' };
    let first = text.split(separator).next().unwrap_or("");
    // Go `strconv.Atoi`.
    if !first.parse::<i64>().is_ok_and(|levels| levels >= 0) {
        return false;
    }
    let rest = &text[first.len()..];
    rest.starts_with('#') || is_json_pointer(rest)
}

const DISALLOWED_IDN_CHARS: &[char] = &[
    '\u{0020}', '\u{002D}', '\u{00A2}', '\u{00A3}', '\u{00A4}', '\u{00A5}', '\u{034F}', '\u{0640}',
    '\u{07FA}', '\u{180B}', '\u{180C}', '\u{180D}', '\u{200B}', '\u{2060}', '\u{2104}', '\u{2108}',
    '\u{2114}', '\u{2117}', '\u{2118}', '\u{211E}', '\u{211F}', '\u{2123}', '\u{2125}', '\u{2282}',
    '\u{2283}', '\u{2284}', '\u{2285}', '\u{2286}', '\u{2287}', '\u{2288}', '\u{2616}', '\u{2617}',
    '\u{2619}', '\u{262F}', '\u{2638}', '\u{266C}', '\u{266D}', '\u{266F}', '\u{2752}', '\u{2756}',
    '\u{2758}', '\u{275E}', '\u{2761}', '\u{2775}', '\u{2794}', '\u{2798}', '\u{27AF}', '\u{27B1}',
    '\u{27BE}', '\u{3004}', '\u{3012}', '\u{3013}', '\u{3020}', '\u{302E}', '\u{302F}', '\u{3031}',
    '\u{3032}', '\u{3035}', '\u{303B}', '\u{3164}', '\u{FFA0}',
];
