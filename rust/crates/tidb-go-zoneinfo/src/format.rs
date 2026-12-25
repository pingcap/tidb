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

//! Go `time.Parse` (`time/format.go`), element by element, with its error
//! texts.
//!
//! TiDB answers `time.ParseInLocation`'s error verbatim in many places.

use chrono::{DateTime, Datelike as _, FixedOffset, NaiveDate, NaiveDateTime, Offset as _, TimeZone as _, Timelike as _};

/// Go `time.RFC3339`.
pub const RFC3339: &str = "2006-01-02T15:04:05Z07:00";
/// Go `time.UnixDate`.
pub const UNIX_DATE: &str = "Mon Jan _2 15:04:05 MST 2006";

/// The zone a parsed text names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParsedZone {
    /// The layout has no zone: Go's default location applies.
    None,
    /// `Z` or `UTC`.
    Utc,
    /// A numeric offset east of UTC in seconds.
    Offset(i32),
    /// An abbreviation, which Go looks up in the local zone.
    Name(String),
}

/// A time Go parsed from a layout: the wall clock and the zone as written.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedTime {
    /// The wall clock; a field the layout lacks is year 0, January 1, 00:00:00.
    pub wall: NaiveDateTime,
    /// The zone.
    pub zone: ParsedZone,
}

impl ParsedTime {
    /// The instant Go `time.Parse` answers: UTC without a zone. An
    /// abbreviation is a zone of unknown offset, zero but for `GMT+n`.
    #[must_use]
    pub fn to_datetime(&self) -> DateTime<FixedOffset> {
        let offset = match &self.zone {
            ParsedZone::None | ParsedZone::Utc => 0,
            ParsedZone::Offset(offset) => *offset,
            ParsedZone::Name(name) => {
                let hours = name.strip_prefix("GMT").and_then(|hours| hours.parse::<i32>().ok());
                return FixedOffset::east_opt(hours.unwrap_or(0) * 3600)
                    .unwrap_or_else(|| FixedOffset::east_opt(0).expect("zero is an offset"))
                    .from_utc_datetime(&self.wall);
            }
        };
        let utc = self.wall - chrono::Duration::seconds(i64::from(offset));
        // Go takes an offset of up to 24:60, chrono one below a day; the
        // instant is the same.
        FixedOffset::east_opt(offset)
            .unwrap_or_else(|| FixedOffset::east_opt(0).expect("zero is an offset"))
            .from_utc_datetime(&utc)
    }
}

/// Go `time.Parse(time.RFC3339, value)`, which `Time.UnmarshalJSON` and
/// `Time.UnmarshalText` use as well.
pub fn parse_rfc3339(value: &str) -> Result<DateTime<FixedOffset>, String> {
    parse(RFC3339, value).map(|time| time.to_datetime())
}

/// A clock Go parsed from a layout.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ParsedClock {
    /// The hour, `0..24`.
    pub hour: u32,
    /// The minute, `0..60`.
    pub minute: u32,
    /// The second, `0..60`.
    pub second: u32,
    /// The numeric zone offset east of UTC in seconds, when the layout had
    /// one.
    pub zone_offset: Option<i32>,
}

/// [`parse`] of a layout with a clock and no date.
pub fn parse_clock(layout: &str, value: &str) -> Result<ParsedClock, String> {
    let time = parse(layout, value)?;
    Ok(ParsedClock {
        hour: time.wall.hour(),
        minute: time.wall.minute(),
        second: time.wall.second(),
        zone_offset: match time.zone {
            ParsedZone::Offset(offset) => Some(offset),
            ParsedZone::Utc => Some(0),
            ParsedZone::None | ParsedZone::Name(_) => None,
        },
    })
}

/// How a layout writes a numeric zone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Offset {
    /// `0700`
    Plain,
    /// `07`
    Short,
    /// `07:00`
    Colon,
    /// `070000`
    Seconds,
    /// `07:00:00`
    ColonSeconds,
}

/// Go's `std*` layout elements.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Std {
    LongMonth,
    Month,
    NumMonth,
    ZeroMonth,
    LongWeekDay,
    WeekDay,
    Day,
    UnderDay,
    ZeroDay,
    UnderYearDay,
    ZeroYearDay,
    Hour,
    Hour12,
    ZeroHour12,
    Minute,
    ZeroMinute,
    Second,
    ZeroSecond,
    LongYear,
    Year,
    UpperPm,
    LowerPm,
    Tz,
    /// `Z07:00` and its forms: `Z` for UTC.
    Iso8601Tz(Offset),
    NumTz(Offset),
    /// `.000`: this many digits.
    FracSecond0(usize),
    /// `.999`: any number of digits, or none.
    FracSecond9,
}

/// The numeric zone forms after the `-` or `Z` of a layout, the longest first.
const OFFSETS: [(&[u8], Offset); 5] = [
    (b"070000", Offset::Seconds),
    (b"07:00:00", Offset::ColonSeconds),
    (b"0700", Offset::Plain),
    (b"07:00", Offset::Colon),
    (b"07", Offset::Short),
];

/// Go `nextStdChunk`: the literal prefix, the element with its layout text,
/// and the rest of the layout.
fn next_std_chunk(layout: &[u8]) -> (&[u8], Option<(Std, &[u8])>, &[u8]) {
    for index in 0..layout.len() {
        let rest = &layout[index..];
        // `_2006` is really a literal `_`, followed by the long year.
        let is_word = |word: &[u8]| {
            rest.starts_with(word) && !rest.get(word.len()).is_some_and(u8::is_ascii_lowercase)
        };
        let found = match rest[0] {
            b'J' if rest.starts_with(b"January") => Some((Std::LongMonth, 7)),
            b'J' if is_word(b"Jan") => Some((Std::Month, 3)),
            b'M' if rest.starts_with(b"Monday") => Some((Std::LongWeekDay, 6)),
            b'M' if is_word(b"Mon") => Some((Std::WeekDay, 3)),
            b'M' if rest.starts_with(b"MST") => Some((Std::Tz, 3)),
            b'0' => match rest.get(1) {
                Some(b'1') => Some((Std::ZeroMonth, 2)),
                Some(b'2') => Some((Std::ZeroDay, 2)),
                Some(b'3') => Some((Std::ZeroHour12, 2)),
                Some(b'4') => Some((Std::ZeroMinute, 2)),
                Some(b'5') => Some((Std::ZeroSecond, 2)),
                Some(b'6') => Some((Std::Year, 2)),
                Some(b'0') if rest.get(2) == Some(&b'2') => Some((Std::ZeroYearDay, 3)),
                _ => None,
            },
            b'1' if rest.get(1) == Some(&b'5') => Some((Std::Hour, 2)),
            b'1' => Some((Std::NumMonth, 1)),
            b'2' if rest.starts_with(b"2006") => Some((Std::LongYear, 4)),
            b'2' => Some((Std::Day, 1)),
            b'_' if rest.starts_with(b"_2") && !rest.starts_with(b"_2006") => Some((Std::UnderDay, 2)),
            b'_' if rest.starts_with(b"__2") => Some((Std::UnderYearDay, 3)),
            b'3' => Some((Std::Hour12, 1)),
            b'4' => Some((Std::Minute, 1)),
            b'5' => Some((Std::Second, 1)),
            b'P' if rest.starts_with(b"PM") => Some((Std::UpperPm, 2)),
            b'p' if rest.starts_with(b"pm") => Some((Std::LowerPm, 2)),
            sign @ (b'-' | b'Z') => OFFSETS.iter().find(|(text, _)| rest[1..].starts_with(text)).map(
                |&(text, offset)| {
                    let std = if sign == b'Z' { Std::Iso8601Tz(offset) } else { Std::NumTz(offset) };
                    (std, 1 + text.len())
                },
            ),
            b'.' | b',' => match rest.get(1) {
                Some(&digit @ (b'0' | b'9')) => {
                    let digits = rest[1..].iter().take_while(|&&byte| byte == digit).count();
                    // The digits must end here: a fraction is all digits.
                    let ends = !rest.get(1 + digits).is_some_and(u8::is_ascii_digit);
                    let std = if digit == b'0' { Std::FracSecond0(digits) } else { Std::FracSecond9 };
                    ends.then_some((std, 1 + digits))
                }
                _ => None,
            },
            _ => None,
        };
        if let Some((std, width)) = found {
            return (&layout[..index], Some((std, &rest[..width])), &rest[width..]);
        }
    }
    (layout, None, b"")
}

/// Go `newParseError(layout, value, elem, value_elem, "").Error()`.
#[cold]
fn parse_error(layout: &[u8], value: &[u8], layout_elem: &[u8], value_elem: &[u8]) -> String {
    let mut out = parse_error_prefix(value, layout.len() + layout_elem.len() + value_elem.len() + 32);
    out.push_str(" as ");
    push_time_quote(&mut out, layout);
    out.push_str(": cannot parse ");
    push_time_quote(&mut out, value_elem);
    out.push_str(" as ");
    push_time_quote(&mut out, layout_elem);
    out
}

/// Go `newParseError(..., ": "+field+" out of range").Error()`.
#[cold]
fn message_error(value: &[u8], message: &str) -> String {
    let mut out = parse_error_prefix(value, 2 + message.len());
    out.push_str(": ");
    out.push_str(message);
    out
}

/// Go `getnum`: one or two leading digits; `fixed` demands two.
fn getnum(value: &[u8], fixed: bool) -> Option<(u32, &[u8])> {
    let digit = |byte: u8| u32::from(byte - b'0');
    match value {
        [tens @ b'0'..=b'9', ones @ b'0'..=b'9', rest @ ..] => Some((digit(*tens) * 10 + digit(*ones), rest)),
        [ones @ b'0'..=b'9', rest @ ..] if !fixed => Some((digit(*ones), rest)),
        _ => None,
    }
}

/// Go `getnum3`: one to three leading digits; `fixed` demands three.
fn getnum3(value: &[u8], fixed: bool) -> Option<(u32, &[u8])> {
    let digits = value.iter().take(3).take_while(|byte| byte.is_ascii_digit()).count();
    if digits == 0 || (fixed && digits != 3) {
        return None;
    }
    let number = value[..digits].iter().fold(0, |number, byte| number * 10 + u32::from(byte - b'0'));
    Some((number, &value[digits..]))
}

/// Go `atoi` of at most nine digits: a sign, then digits alone.
fn atoi(text: &[u8]) -> Option<i32> {
    let (negative, digits) = match text {
        [b'-', digits @ ..] => (true, digits),
        [b'+', digits @ ..] => (false, digits),
        digits => (false, digits),
    };
    let mut number = 0;
    for byte in digits {
        if !byte.is_ascii_digit() {
            return None;
        }
        number = number * 10 + i32::from(byte - b'0');
    }
    Some(if negative { -number } else { number })
}

/// Go `lookup`: the index of the name `value` starts with, in any case.
fn lookup<'a>(names: &[&str], long: bool, value: &'a [u8]) -> Option<(u32, &'a [u8])> {
    names.iter().zip(0..).find_map(|(name, index)| {
        let name = if long { name } else { &name[..3] };
        let (head, rest) = value.split_at_checked(name.len())?;
        head.eq_ignore_ascii_case(name.as_bytes()).then_some((index, rest))
    })
}

const MONTHS: [&str; 12] = [
    "January", "February", "March", "April", "May", "June", "July", "August", "September",
    "October", "November", "December",
];
const WEEK_DAYS: [&str; 7] =
    ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

/// Go `cutspace`.
fn cutspace(text: &[u8]) -> &[u8] {
    &text[text.iter().take_while(|&&byte| byte == b' ').count()..]
}

/// Go `skip`: consumes `prefix` from `value`, a space matching any run of
/// spaces. On a mismatch, answers the value where matching stopped.
fn skip<'a>(mut value: &'a [u8], mut prefix: &[u8]) -> Result<&'a [u8], &'a [u8]> {
    while let Some((&first, rest_prefix)) = prefix.split_first() {
        if first == b' ' {
            if value.first().is_some_and(|&byte| byte != b' ') {
                return Err(value);
            }
            prefix = cutspace(prefix);
            value = cutspace(value);
            continue;
        }
        match value.split_first() {
            Some((&byte, rest)) if byte == first => value = rest,
            _ => return Err(value),
        }
        prefix = rest_prefix;
    }
    Ok(value)
}

/// Go `parseNanoseconds` of a separator and digits; a negative count is out
/// of range.
fn parse_nanoseconds(value: &[u8]) -> Option<i32> {
    if !matches!(value.first(), Some(b'.' | b',')) {
        return None;
    }
    // Digits past the ninth are ignored.
    let digits = &value[1..value.len().min(10)];
    Some(atoi(digits)? * 10_i32.pow(9 - digits.len() as u32))
}

/// The standard library's `parseTimeZone`: the length of the abbreviation `value` starts with.
fn parse_zone_abbreviation(value: &[u8]) -> Option<usize> {
    if value.len() < 3 {
        return None;
    }
    // ChST and MeST are the only zones with a lower-case letter.
    if value.starts_with(b"ChST") || value.starts_with(b"MeST") {
        return Some(4);
    }
    // GMT may have an hour offset.
    if let Some(offset) = value.strip_prefix(b"GMT") {
        return Some(3 + parse_signed_offset(offset));
    }
    // Some zones are not named, but have a +00 form.
    if matches!(value[0], b'+' | b'-') {
        return Some(parse_signed_offset(value)).filter(|&length| length > 0);
    }
    match value.iter().take(6).take_while(|byte| byte.is_ascii_uppercase()).count() {
        // Must end in T to match.
        5 if value[4] == b'T' => Some(5),
        // Must end in T, except one special case.
        4 if value[3] == b'T' || value.starts_with(b"WITA") => Some(4),
        3 => Some(3),
        _ => None,
    }
}

/// Go `parseSignedOffset`: the length of a sign and an hour below 24, or 0.
fn parse_signed_offset(value: &[u8]) -> usize {
    let [b'+' | b'-', digits @ ..] = value else {
        return 0;
    };
    let count = digits.iter().take_while(|byte| byte.is_ascii_digit()).count();
    let hours = digits[..count]
        .iter()
        .fold(0_u32, |hours, byte| hours.saturating_mul(10).saturating_add(u32::from(byte - b'0')));
    if count == 0 || hours > 23 {
        return 0;
    }
    1 + count
}

/// One numeric zone: the sign, the hour, minute and second texts, and the rest.
type OffsetTexts<'a> = (u8, &'a [u8], &'a [u8], &'a [u8], &'a [u8]);

/// The parts of a numeric zone written as `offset`.
fn split_offset(value: &[u8], offset: Offset) -> Option<OffsetTexts<'_>> {
    let width = match offset {
        Offset::Short => 3,
        Offset::Plain => 5,
        Offset::Colon => 6,
        Offset::Seconds => 7,
        Offset::ColonSeconds => 9,
    };
    let (text, rest) = value.split_at_checked(width)?;
    let (minute, second): (&[u8], &[u8]) = match offset {
        Offset::Short => (b"00", b"00"),
        Offset::Plain => (&text[3..5], b"00"),
        Offset::Seconds => (&text[3..5], &text[5..7]),
        Offset::Colon if text[3] == b':' => (&text[4..6], b"00"),
        Offset::ColonSeconds if text[3] == b':' && text[6] == b':' => (&text[4..6], &text[7..9]),
        Offset::Colon | Offset::ColonSeconds => return None,
    };
    Some((text[0], &text[1..3], minute, second, rest))
}

/// Why one element did not parse.
enum Bad {
    /// Go `errBad`: the element's text is not one.
    Syntax,
    /// Go `rangeErrString`.
    Range(&'static str),
}

/// The fields Go's `parse` collects.
#[derive(Default)]
struct Fields {
    year: i32,
    month: Option<u32>,
    day: Option<u32>,
    year_day: Option<u32>,
    hour: u32,
    minute: u32,
    second: u32,
    nanosecond: u32,
    /// `Some(true)` after `PM`, `Some(false)` after `AM`.
    pm: Option<bool>,
    zone: Option<ParsedZone>,
    zone_name: Option<String>,
}

impl Fields {
    /// Reads one element from `value` and answers what follows it. `layout`
    /// is the layout after the element.
    fn read<'a>(&mut self, std: Std, value: &'a [u8], layout: &[u8]) -> Result<&'a [u8], Bad> {
        let below = |number: u32, limit: u32, name| if number < limit { Ok(number) } else { Err(Bad::Range(name)) };
        Ok(match std {
            Std::Year => {
                let (digits, rest) = value.split_at_checked(2).ok_or(Bad::Syntax)?;
                let year = atoi(digits).ok_or(Bad::Syntax)?;
                self.year = year + if year >= 69 { 1900 } else { 2000 };
                rest
            }
            Std::LongYear => {
                let (digits, rest) = value.split_at_checked(4).ok_or(Bad::Syntax)?;
                self.year = atoi(digits).filter(|_| digits[0].is_ascii_digit()).ok_or(Bad::Syntax)?;
                rest
            }
            Std::Month | Std::LongMonth => {
                let (index, rest) = lookup(&MONTHS, std == Std::LongMonth, value).ok_or(Bad::Syntax)?;
                self.month = Some(index + 1);
                rest
            }
            Std::NumMonth | Std::ZeroMonth => {
                let (month, rest) = getnum(value, std == Std::ZeroMonth).ok_or(Bad::Syntax)?;
                if !(1..=12).contains(&month) {
                    return Err(Bad::Range("month"));
                }
                self.month = Some(month);
                rest
            }
            // The weekday is only checked.
            Std::WeekDay | Std::LongWeekDay => {
                lookup(&WEEK_DAYS, std == Std::LongWeekDay, value).ok_or(Bad::Syntax)?.1
            }
            Std::Day | Std::UnderDay | Std::ZeroDay => {
                let value = match value {
                    [b' ', rest @ ..] if std == Std::UnderDay => rest,
                    value => value,
                };
                // Checked against the month at the end.
                let (day, rest) = getnum(value, std == Std::ZeroDay).ok_or(Bad::Syntax)?;
                self.day = Some(day);
                rest
            }
            Std::UnderYearDay | Std::ZeroYearDay => {
                let spaces = if std == Std::UnderYearDay {
                    value.iter().take(2).take_while(|&&byte| byte == b' ').count()
                } else {
                    0
                };
                let (day, rest) = getnum3(&value[spaces..], std == Std::ZeroYearDay).ok_or(Bad::Syntax)?;
                self.year_day = Some(day);
                rest
            }
            Std::Hour => {
                let (hour, rest) = getnum(value, false).ok_or(Bad::Syntax)?;
                self.hour = below(hour, 24, "hour")?;
                rest
            }
            Std::Hour12 | Std::ZeroHour12 => {
                let (hour, rest) = getnum(value, std == Std::ZeroHour12).ok_or(Bad::Syntax)?;
                self.hour = below(hour, 13, "hour")?;
                rest
            }
            Std::Minute | Std::ZeroMinute => {
                let (minute, rest) = getnum(value, std == Std::ZeroMinute).ok_or(Bad::Syntax)?;
                self.minute = below(minute, 60, "minute")?;
                rest
            }
            Std::Second | Std::ZeroSecond => {
                let (second, rest) = getnum(value, std == Std::ZeroSecond).ok_or(Bad::Syntax)?;
                self.second = below(second, 60, "second")?;
                // A fraction the layout does not ask for is taken as well.
                if matches!(next_std_chunk(layout).1, Some((Std::FracSecond0(_) | Std::FracSecond9, _))) {
                    rest
                } else {
                    self.read_fraction(rest)
                }
            }
            Std::FracSecond9 => self.read_fraction(value),
            Std::FracSecond0(digits) => {
                let (text, rest) = value.split_at_checked(1 + digits).ok_or(Bad::Syntax)?;
                let nanosecond = parse_nanoseconds(text).ok_or(Bad::Syntax)?;
                self.nanosecond = u32::try_from(nanosecond).map_err(|_| Bad::Range("fractional second"))?;
                rest
            }
            Std::UpperPm | Std::LowerPm => {
                let (text, rest) = value.split_at_checked(2).ok_or(Bad::Syntax)?;
                self.pm = Some(match (std, text) {
                    (Std::UpperPm, b"PM") | (Std::LowerPm, b"pm") => true,
                    (Std::UpperPm, b"AM") | (Std::LowerPm, b"am") => false,
                    _ => return Err(Bad::Syntax),
                });
                rest
            }
            Std::Iso8601Tz(_) if value.first() == Some(&b'Z') => {
                self.zone = Some(ParsedZone::Utc);
                &value[1..]
            }
            Std::Iso8601Tz(offset) | Std::NumTz(offset) => {
                let (sign, hour, minute, second, rest) = split_offset(value, offset).ok_or(Bad::Syntax)?;
                let number = |text| getnum(text, true).map(|(number, _)| number);
                let (hour, minute, second) = (number(hour), number(minute), number(second));
                // Go reports a range error before an error in the text. It
                // stops at the first text that is no number.
                let minute = hour.and(minute);
                let second = minute.and(second);
                for (part, limit, name) in [
                    (second, 60, "time zone offset second"),
                    (minute, 60, "time zone offset minute"),
                    (hour, 24, "time zone offset hour"),
                ] {
                    // `>`: people do write offsets of 24 hours or 60 minutes.
                    if part.is_some_and(|part| part > limit) {
                        return Err(Bad::Range(name));
                    }
                }
                let (Some(hour), Some(minute), Some(second)) = (hour, minute, second) else {
                    return Err(Bad::Syntax);
                };
                let offset = ((hour * 60 + minute) * 60 + second) as i32;
                self.zone.get_or_insert(ParsedZone::Offset(match sign {
                    b'+' => offset,
                    b'-' => -offset,
                    _ => return Err(Bad::Syntax),
                }));
                rest
            }
            Std::Tz => {
                if let Some(rest) = value.strip_prefix(b"UTC") {
                    self.zone = Some(ParsedZone::Utc);
                    return Ok(rest);
                }
                let (name, rest) = value.split_at(parse_zone_abbreviation(value).ok_or(Bad::Syntax)?);
                // Letters, digits and signs.
                self.zone_name = Some(String::from_utf8_lossy(name).into_owned());
                rest
            }
        })
    }

    /// An optional fraction of a second, of any number of digits.
    fn read_fraction<'a>(&mut self, value: &'a [u8]) -> &'a [u8] {
        let [b'.' | b',', b'0'..=b'9', ..] = value else {
            return value;
        };
        let digits = value[1..].iter().take_while(|byte| byte.is_ascii_digit()).count();
        let (text, rest) = value.split_at(1 + digits);
        self.nanosecond = parse_nanoseconds(text).map_or(0, i32::unsigned_abs);
        rest
    }

    /// The month and day, from the day of the year when the layout has one.
    fn date(&self) -> Result<NaiveDate, &'static str> {
        let Some(year_day) = self.year_day else {
            return NaiveDate::from_ymd_opt(self.year, self.month.unwrap_or(1), self.day.unwrap_or(1))
                .ok_or("day out of range");
        };
        use chrono::Datelike as _;
        let date = NaiveDate::from_yo_opt(self.year, year_day).ok_or("day-of-year out of range")?;
        if self.month.is_some_and(|month| month != date.month()) {
            return Err("day-of-year does not match month");
        }
        if self.day.is_some_and(|day| day != date.day()) {
            return Err("day-of-year does not match day");
        }
        Ok(date)
    }
}

/// Go `time.Parse(layout, value)`, or its error text.
pub fn parse(layout: &str, value: &str) -> Result<ParsedTime, String> {
    let (whole_layout, whole_value) = (layout.as_bytes(), value.as_bytes());
    let (mut layout, mut value) = (whole_layout, whole_value);
    let mut fields = Fields::default();
    loop {
        let (prefix, std, suffix) = next_std_chunk(layout);
        value = skip(value, prefix).map_err(|at| parse_error(whole_layout, whole_value, prefix, at))?;
        let Some((std, element)) = std else {
            break;
        };
        layout = suffix;
        value = fields.read(std, value, layout).map_err(|bad| match bad {
            Bad::Syntax => parse_error(whole_layout, whole_value, element, value),
            Bad::Range(field) => message_error(whole_value, &format!("{field} out of range")),
        })?;
    }
    if !value.is_empty() {
        let mut out = message_error(whole_value, "extra text: ");
        push_time_quote(&mut out, value);
        return Err(out);
    }
    let hour = match fields.pm {
        Some(true) if fields.hour < 12 => fields.hour + 12,
        Some(false) if fields.hour == 12 => 0,
        _ => fields.hour,
    };
    let wall = fields
        .date()
        .map_err(|message| message_error(whole_value, message))?
        .and_hms_nano_opt(hour, fields.minute, fields.second, fields.nanosecond)
        .expect("every field was checked");
    let zone = match (fields.zone, fields.zone_name) {
        (Some(zone), _) => zone,
        (None, Some(name)) => ParsedZone::Name(name),
        (None, None) => ParsedZone::None,
    };
    Ok(ParsedTime { wall, zone })
}

/// Go `time.quote`.
#[must_use]
pub fn go_time_quote(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    push_time_quote(&mut quoted, text.as_bytes());
    quoted
}

fn push_time_quote(out: &mut String, text: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    let mut start = 0;
    if text.len() >= 32 {
        start = plain_quote_prefix(text);
        if start != 0 {
            out.push_str(std::str::from_utf8(&text[..start]).expect("plain quote prefix is ASCII"));
        }
    }
    for &byte in &text[start..] {
        match byte {
            b'"' | b'\\' => {
                out.push('\\');
                out.push(char::from(byte));
            }
            b' '..=0x7f => out.push(char::from(byte)),
            _ => {
                out.push_str("\\x");
                out.push(char::from(HEX[usize::from(byte >> 4)]));
                out.push(char::from(HEX[usize::from(byte & 15)]));
            }
        }
    }
    out.push('"');
}

fn plain_quote_prefix(text: &[u8]) -> usize {
    // Go's quote passes DEL through as well as printable ASCII.
    text.as_chunks::<16>()
        .0
        .iter()
        .take_while(|block| {
            block.map(|byte| {
                u8::from((b' '..=0x7f).contains(&byte) & (byte != b'"') & (byte != b'\\'))
            }) == [1; 16]
        })
        .count()
        * 16
}

fn parse_error_prefix(value: &[u8], suffix_len: usize) -> String {
    const PREFIX: &str = "parsing time ";
    let mut out = String::with_capacity(PREFIX.len() + 2 + value.len() + suffix_len);
    out.push_str(PREFIX);
    push_time_quote(&mut out, value);
    out
}

/// Go `Time.Format(time.RFC3339Nano)`: the fraction without its trailing
/// zeros, `Z` at offset zero, and an offset's seconds dropped.
#[must_use]
pub fn format_rfc3339_nano<Tz: chrono::TimeZone>(time: &chrono::DateTime<Tz>) -> String {
    let offset = time.offset().fix();
    let local = time.naive_utc() + offset;
    let mut out = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        local.year(),
        local.month(),
        local.day(),
        local.hour(),
        local.minute(),
        local.second()
    );
    let nanos = local.nanosecond() % 1_000_000_000;
    if nanos != 0 {
        out.push('.');
        out.push_str(format!("{nanos:09}").trim_end_matches('0'));
    }
    let seconds = offset.local_minus_utc();
    if seconds == 0 {
        out.push('Z');
    } else {
        let minutes = seconds / 60;
        let (sign, minutes) = if minutes < 0 { ('-', -minutes) } else { ('+', minutes) };
        out.push_str(&format!("{sign}{:02}:{:02}", minutes / 60, minutes % 60));
    }
    out
}

#[cfg(test)]
mod tests;
