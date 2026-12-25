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

//! Go `time/zoneinfo_read.go`: finds and reads a zone file.

use std::io::Read as _;
use std::path::Path;

use crate::{Extend, Period, Rule, RuleDay, Rules, SECONDS_PER_DAY, Zone, ZoneTrans};

/// Go `zoneinfo_unix.go`'s `platformZoneSources`.
const PLATFORM_ZONE_SOURCES: [&str; 4] = [
    "/usr/share/zoneinfo/",
    "/usr/share/lib/zoneinfo/",
    "/usr/lib/locale/TZ/",
    "/etc/zoneinfo",
];

/// Go's `maxFileSize`.
const MAX_FILE_SIZE: u64 = 10 << 20;

/// Go `time.LoadLocation` for a name other than `UTC` and `Local`. A `.zip`
/// `$ZONEINFO` (Go `loadTzinfoFromZip`) is not read.
pub(crate) fn load(name: &str) -> Option<Rules> {
    // No valid IANA zone name contains a dot dot or begins with a slash.
    if name.is_empty() || name.contains("..") || name.starts_with(['/', '\\']) {
        return None;
    }
    let zoneinfo = std::env::var_os("ZONEINFO").filter(|dir| !dir.is_empty());
    let sources = zoneinfo
        .iter()
        .map(Path::new)
        .chain(PLATFORM_ZONE_SOURCES.iter().map(Path::new));
    load_from(name, sources)
}

/// Go `loadLocation`: the first source with a well-formed file, then the table
/// in the binary.
pub(crate) fn load_from<'a>(
    name: &str,
    sources: impl Iterator<Item = &'a Path>,
) -> Option<Rules> {
    sources
        .into_iter()
        .find_map(|source| parse(name, &read_file(&source.join(name))?))
        .or_else(|| {
            let (embedded, data) = jiff_tzdb::get(name)?;
            // That lookup ignores the case, which Go's does not.
            (embedded == name).then(|| parse(name, data)).flatten()
        })
}

fn read_file(path: &Path) -> Option<Vec<u8>> {
    let mut data = Vec::new();
    let file = std::fs::File::open(path).ok()?;
    file.take(MAX_FILE_SIZE).read_to_end(&mut data).ok()?;
    Some(data)
}

/// Splits `count` bytes off the front of `data`.
fn take<'a>(data: &mut &'a [u8], count: usize) -> Option<&'a [u8]> {
    let (taken, rest) = data.split_at_checked(count)?;
    *data = rest;
    Some(taken)
}

/// The six counts of a header, in the file's order.
struct Header {
    utc_local: usize,
    std_wall: usize,
    leap: usize,
    time: usize,
    zone: usize,
    char: usize,
}

impl Header {
    fn read(data: &mut &[u8]) -> Option<Self> {
        let mut next = || Some(u32::from_be_bytes(take(data, 4)?.try_into().ok()?) as usize);
        Some(Self {
            utc_local: next()?,
            std_wall: next()?,
            leap: next()?,
            time: next()?,
            zone: next()?,
            char: next()?,
        })
    }

    /// The length of the block that follows, whose times take `size` bytes.
    fn block(&self, size: usize) -> usize {
        self.time * (size + 1)
            + self.zone * 6
            + self.char
            + self.leap * (size + 4)
            + self.std_wall
            + self.utc_local
    }
}

/// Go `LoadLocationFromTZData`; `None` is its `errBadData`.
pub(crate) fn parse(name: &str, mut data: &[u8]) -> Option<Rules> {
    let data = &mut data;
    if take(data, 4)? != b"TZif" {
        return None;
    }
    let wide = match take(data, 16)?[0] {
        0 => false,
        b'2' | b'3' => true,
        _ => return None,
    };
    let mut header = Header::read(data)?;
    let mut size = 4;
    if wide {
        // The same data again with 64-bit times, behind a second magic,
        // version and header.
        let first = header.block(4);
        take(data, first + 4 + 16)?;
        header = Header::read(data)?;
        size = 8;
    }
    let times = take(data, header.time * size)?;
    let time_zones = take(data, header.time)?;
    let zone_data = take(data, header.zone * 6)?;
    // A zone lives as long as the process, and so do its names.
    let abbreviations: &'static str =
        std::str::from_utf8(take(data, header.char)?).ok()?.to_owned().leak();
    take(data, header.leap * (size + 4) + header.std_wall + header.utc_local)?;

    let zones = zone_data
        .chunks_exact(6)
        .map(|zone| {
            Some(Zone {
                name: abbreviations.get(usize::from(zone[5])..)?.split('\0').next()?,
                offset: checked_offset(i32::from_be_bytes(zone[..4].try_into().ok()?).into())?,
                is_dst: zone[4] != 0,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let mut tx = times
        .chunks_exact(size)
        .zip(time_zones)
        .map(|(time, zone)| {
            Some(ZoneTrans {
                when: match size {
                    4 => i32::from_be_bytes(time.try_into().ok()?).into(),
                    _ => i64::from_be_bytes(time.try_into().ok()?),
                },
                zone: *zones.get(usize::from(*zone))?,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let first_zone = first_zone(&zones, time_zones)?;
    if tx.is_empty() {
        tx.push(ZoneTrans {
            when: i64::MIN,
            zone: *zones.first()?,
        });
    }
    let extend = data
        .strip_prefix(b"\n")
        .and_then(|text| text.strip_suffix(b"\n"))
        .and_then(|text| std::str::from_utf8(text).ok())
        .and_then(|text| parse_extend(text.to_owned().leak()));

    let mut rules = Rules {
        name: name.to_owned().leak(),
        first_zone,
        tx,
        extend,
        cache: Period {
            zone: first_zone,
            start: 0,
            end: 0,
        },
    };
    rules.cache = rules.search(chrono::Utc::now().timestamp());
    Some(rules)
}

/// Go `Location.lookupFirstZone`: the zone before the first transition.
fn first_zone(zones: &[Zone], time_zones: &[u8]) -> Option<Zone> {
    // A first zone that no transition uses is there for this.
    if !time_zones.contains(&0) {
        return zones.first().copied();
    }
    // The nearest standard zone listed before a first transition to daylight
    // time, else the first standard zone.
    let first = usize::from(time_zones[0]);
    let before = zones[first].is_dst.then(|| &zones[..first]);
    before
        .and_then(|before| before.iter().rfind(|zone| !zone.is_dst))
        .or_else(|| zones.iter().find(|zone| !zone.is_dst))
        .or_else(|| zones.first())
        .copied()
}

/// An offset that a clock can have: less than a day either way.
fn checked_offset(seconds: i64) -> Option<i32> {
    (seconds.abs() < SECONDS_PER_DAY).then_some(seconds as i32)
}

/// The text of Go's `tzset`, such as `CET-1CEST,M3.5.0,M10.5.0/3`.
pub(crate) fn parse_extend(text: &'static str) -> Option<Extend> {
    let mut text = text;
    let name = zone_name(&mut text)?;
    // The text counts offsets west of UTC.
    let standard = Zone {
        name,
        offset: checked_offset(-offset(&mut text)?)?,
        is_dst: false,
    };
    if text.is_empty() || text.starts_with(',') {
        return Some(Extend::Standard(standard));
    }
    let name = zone_name(&mut text)?;
    let seconds = if text.is_empty() || text.starts_with(',') {
        i64::from(standard.offset) + 3600
    } else {
        -offset(&mut text)?
    };
    let daylight = Zone {
        name,
        offset: checked_offset(seconds)?,
        is_dst: true,
    };
    if text.is_empty() {
        // The default rules of tzcode.
        text = ",M3.2.0,M11.1.0";
    }
    let mut rules = text.strip_prefix([',', ';'])?;
    let start = rule(&mut rules)?;
    rules = rules.strip_prefix(',')?;
    let end = rule(&mut rules)?;
    rules.is_empty().then_some(Extend::Alternating {
        standard,
        daylight,
        start,
        end,
    })
}

/// Go `tzsetName`: three letters or more, or any text in angle brackets.
fn zone_name(text: &mut &'static str) -> Option<&'static str> {
    if let Some(quoted) = text.strip_prefix('<') {
        let (name, rest) = quoted.split_once('>')?;
        *text = rest;
        return Some(name);
    }
    let end = text
        .find(|c: char| c.is_ascii_digit() || matches!(c, ',' | '-' | '+'))
        .unwrap_or(text.len());
    let (name, rest) = text.split_at(end);
    *text = rest;
    (name.len() >= 3).then_some(name)
}

/// Go `tzsetOffset`: `[+-]hh[:mm[:ss]]` in seconds.
fn offset(text: &mut &str) -> Option<i64> {
    let negative = text.starts_with('-');
    *text = text.strip_prefix(['+', '-']).unwrap_or(text);
    let mut seconds = number(text, 0, 24 * 7)? * 3600;
    for unit in [60, 1] {
        let Some(rest) = text.strip_prefix(':') else {
            break;
        };
        *text = rest;
        seconds += number(text, 0, 59)? * unit;
    }
    Some(if negative { -seconds } else { seconds })
}

/// Go `tzsetRule`: a day, and the time of that day (02:00 without one).
fn rule(text: &mut &str) -> Option<Rule> {
    let day = if let Some(rest) = text.strip_prefix('J') {
        *text = rest;
        RuleDay::Julian(number(text, 1, 365)?)
    } else if let Some(rest) = text.strip_prefix('M') {
        *text = rest;
        let month = number(text, 1, 12)? as u32;
        *text = text.strip_prefix('.')?;
        let week = number(text, 1, 5)? as u32;
        *text = text.strip_prefix('.')?;
        let day = number(text, 0, 6)? as u32;
        RuleDay::MonthWeekDay { month, week, day }
    } else {
        RuleDay::DayOfYear(number(text, 0, 365)?)
    };
    let time = match text.strip_prefix('/') {
        Some(rest) => {
            *text = rest;
            offset(text)?
        }
        None => 2 * 3600,
    };
    Some(Rule { day, time })
}

/// Go `tzsetNum`: a decimal number from `min` to `max`.
fn number(text: &mut &str, min: i64, max: i64) -> Option<i64> {
    let end = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, rest) = text.split_at(end);
    *text = rest;
    let value = digits.parse().ok()?;
    (min..=max).contains(&value).then_some(value)
}
