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

use std::path::{Path, PathBuf};

use chrono::Utc;

use super::*;

fn clock(text: &str) -> NaiveDateTime {
    NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").unwrap()
}

/// The zone from the table in the binary, whatever the host has.
fn embedded(name: &str) -> Location {
    let rules = zoneinfo_read::load_from(name, std::iter::empty()).unwrap();
    Location(Box::leak(Box::new(rules)))
}

/// The clock that `zone` shows at an instant given in UTC, and the zone's
/// abbreviation.
fn shown(zone: Location, utc: &str) -> String {
    let time = Utc.from_utc_datetime(&clock(utc)).with_timezone(&zone);
    format!("{} {}", time.naive_local(), time.offset())
}

/// Answers of Go's `time` package.
#[test]
fn instants_have_the_offset_go_gives() {
    let paris = embedded("Europe/Paris");
    // Before the first transition, in the middle of the table, and past its
    // end, where the text of the file goes on.
    assert_eq!(shown(paris, "1800-01-01 00:00:00"), "1800-01-01 00:09:21 LMT");
    assert_eq!(shown(paris, "1945-06-01 00:00:00"), "1945-06-01 02:00:00 WEMT");
    assert_eq!(shown(paris, "2025-03-30 00:59:59"), "2025-03-30 01:59:59 CET");
    assert_eq!(shown(paris, "2025-03-30 01:00:00"), "2025-03-30 03:00:00 CEST");
    assert_eq!(shown(paris, "2500-07-01 00:00:00"), "2500-07-01 02:00:00 CEST");
    assert_eq!(shown(paris, "9999-12-31 23:30:00"), "+10000-01-01 00:30:00 CET");
    // The daylight time that spans the new year.
    let sydney = embedded("Australia/Sydney");
    assert_eq!(shown(sydney, "2100-01-01 00:00:00"), "2100-01-01 11:00:00 AEDT");
    assert_eq!(shown(sydney, "2100-07-01 00:00:00"), "2100-07-01 10:00:00 AEST");
    // The last day of a leap year.
    assert_eq!(shown(sydney, "2104-12-31 12:00:00"), "2104-12-31 23:00:00 AEDT");
    let sao_paulo = embedded("America/Sao_Paulo");
    assert_eq!(shown(sao_paulo, "2030-01-01 00:00:00"), "2029-12-31 21:00:00 -03");
}

#[test]
fn clocks_in_gaps_and_folds() {
    let offsets = |zone: Location, local: &str| match zone.offset_from_local_datetime(&clock(local))
    {
        LocalResult::None => vec![],
        LocalResult::Single(only) => vec![only.abbreviation()],
        LocalResult::Ambiguous(first, second) => vec![first.abbreviation(), second.abbreviation()],
    };
    let new_york = embedded("America/New_York");
    // In the table, and by the rules past its end.
    for year in [2025, 2036] {
        let (gap, fold) = match year {
            2025 => ("2025-03-09", "2025-11-02"),
            _ => ("2036-03-09", "2036-11-02"),
        };
        assert_eq!(offsets(new_york, &format!("{gap} 01:59:59")), ["EST"]);
        assert!(offsets(new_york, &format!("{gap} 02:00:00")).is_empty());
        assert!(offsets(new_york, &format!("{gap} 02:59:59")).is_empty());
        assert_eq!(offsets(new_york, &format!("{gap} 03:00:00")), ["EDT"]);
        assert_eq!(offsets(new_york, &format!("{fold} 00:59:59")), ["EDT"]);
        assert_eq!(offsets(new_york, &format!("{fold} 01:00:00")), ["EDT", "EST"]);
        assert_eq!(offsets(new_york, &format!("{fold} 02:00:00")), ["EST"]);
    }
    // Samoa had no December 30 in 2011.
    let apia = embedded("Pacific/Apia");
    assert!(offsets(apia, "2011-12-30 12:00:00").is_empty());
    assert_eq!(offsets(apia, "2011-12-31 00:00:00"), ["+14"]);
    // The new year is no transition, in a leap year either.
    for local in ["2104-12-31 23:30:00", "2105-01-01 00:00:00"] {
        assert_eq!(offsets(new_york, local), ["EST"]);
    }
    assert_eq!(offsets(Location::UTC, "2025-03-09 02:30:00"), ["UTC"]);
}

/// Go's `time.Date`: the second look decides between two instants.
#[test]
fn a_repeated_clock_is_the_instant_go_picks() {
    for (zone, local, utc) in [
        ("America/Los_Angeles", "2021-11-07 01:30:00", "2021-11-07 08:30:00"),
        ("Europe/London", "2021-10-31 01:30:00", "2021-10-31 01:30:00"),
        ("Europe/Paris", "2025-10-26 02:30:00", "2025-10-26 01:30:00"),
        ("Australia/Sydney", "2021-04-04 02:30:00", "2021-04-03 16:30:00"),
        // A skipped clock.
        ("Europe/Paris", "2025-03-30 02:30:00", "2025-03-30 01:30:00"),
        ("America/New_York", "2025-03-09 02:30:00", "2025-03-09 06:30:00"),
        ("Asia/Tokyo", "9999-12-31 23:59:59", "9999-12-31 14:59:59"),
    ] {
        assert_eq!(date(&embedded(zone), clock(local)).naive_utc(), clock(utc), "{zone} {local}");
    }
}

/// Go's cases of `TestTzset` (`time/zoneinfo_test.go`): the text, the last
/// transition, the instant, and the name, offset, start and end in force.
#[test]
fn the_text_at_the_end_of_a_file() {
    const PST: &str = "PST8PDT,M3.2.0,M11.1.0";
    for (text, instant, want) in [
        ("PST8PDT", 2_159_200_800, Some(("PDT", -7 * 3600, 2_152_173_600, 2_172_733_200))),
        (PST, 2_152_173_599, Some(("PST", -8 * 3600, 2_145_916_800, 2_152_173_600))),
        (PST, 2_152_173_600, Some(("PDT", -7 * 3600, 2_152_173_600, 2_172_733_200))),
        (PST, 2_152_173_601, Some(("PDT", -7 * 3600, 2_152_173_600, 2_172_733_200))),
        (PST, 2_172_733_199, Some(("PDT", -7 * 3600, 2_152_173_600, 2_172_733_200))),
        (PST, 2_172_733_200, Some(("PST", -8 * 3600, 2_172_733_200, 2_177_452_800))),
        (PST, 2_172_733_201, Some(("PST", -8 * 3600, 2_172_733_200, 2_177_452_800))),
        ("KST-9", 1_677_246_697, Some(("KST", 9 * 3600, 0, i64::MAX))),
        ("", 2_159_200_800, None),
        ("PS8PDT", 2_159_200_800, None),
        ("PST8PDT,M13.2.0,M11.1.0", 2_159_200_800, None),
        ("PST8PDT,M3.2.0", 2_159_200_800, None),
        ("PST8PDT,M3.2.0,M11.1.0x", 2_159_200_800, None),
    ] {
        let period = zoneinfo_read::parse_extend(text).and_then(|text| text.lookup(0, instant));
        let got = period.map(|p| (p.zone.name, p.zone.offset, p.start, p.end));
        assert_eq!(got, want, "{text} at {instant}");
    }
}

/// Go's cases of `TestTzsetRule`.
#[test]
fn rules_of_the_text() {
    let start = |rule: &str| {
        match zoneinfo_read::parse_extend(format!("AAA0BBB,{rule},J1").leak()) {
            Some(Extend::Alternating { start, .. }) => Some((start.day, start.time)),
            _ => None,
        }
    };
    let month = |month, week, day| RuleDay::MonthWeekDay { month, week, day };
    assert_eq!(start(""), None);
    assert_eq!(start("X"), None);
    assert_eq!(start("J10"), Some((RuleDay::Julian(10), 7200)));
    assert_eq!(start("20"), Some((RuleDay::DayOfYear(20), 7200)));
    assert_eq!(start("M1.2.3"), Some((month(1, 2, 3), 7200)));
    assert_eq!(start("30/03:00:00"), Some((RuleDay::DayOfYear(30), 10_800)));
    assert_eq!(start("M4.5.6/03:00:00"), Some((month(4, 5, 6), 10_800)));
    assert_eq!(start("M4.5.7/03:00:00"), None);
    assert_eq!(start("M4.5.6/-04"), Some((month(4, 5, 6), -14_400)));
}

struct ZoneDir(PathBuf);

impl ZoneDir {
    fn new(test: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("tidb-zoneinfo-{test}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for ZoneDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The host's file decides, not the table in the binary: a zone whose rules
/// changed after the build is right once the system's tzdata is updated. A
/// source without a usable file is passed over.
#[test]
fn the_hosts_zone_file_comes_first() {
    let dir = ZoneDir::new("first");
    let (_, tokyo) = jiff_tzdb::get("Asia/Tokyo").unwrap();
    std::fs::write(dir.0.join("Factory"), tokyo).unwrap();
    std::fs::write(dir.0.join("UTC"), b"not a zone file").unwrap();
    std::fs::create_dir(dir.0.join("America")).unwrap();
    let load = |name: &str| {
        let sources = [Path::new("/no/such/directory"), dir.0.as_path()];
        zoneinfo_read::load_from(name, sources.into_iter()).map(|rules| {
            assert_eq!(rules.name, name);
            rules.lookup(1_700_000_000).zone.offset
        })
    };
    assert_eq!(load("Factory"), Some(9 * 3600));
    assert_eq!(load("UTC"), Some(0));
    assert_eq!(load("Asia/Shanghai"), Some(8 * 3600));
    assert_eq!(load("America"), None);
    assert_eq!(load("No/Such"), None);
}

#[test]
fn a_zone_has_one_identity() {
    assert_eq!(Location::load("UTC"), Ok(Location::UTC));
    assert_eq!(Location::load("Asia/Tokyo"), Location::load("Asia/Tokyo"));
    assert_ne!(Location::load("Asia/Tokyo"), Location::load("Asia/Seoul"));
    assert_eq!(Location::load("Asia/Tokyo").unwrap().name(), "Asia/Tokyo");
    for name in ["", "../zoneinfo/UTC", "/usr/share/zoneinfo/UTC", "\\UTC", "Not/AZone"] {
        assert_eq!(Location::load(name), Err(UnknownZone(name.to_owned())));
    }
}
