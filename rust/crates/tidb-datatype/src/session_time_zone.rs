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

//! The session's `time_zone` as a value the temporal code can convert with:
//! the Rust shape of the `*time.Location` Go threads out of
//! `SessionVars.Location()` (`pkg/sessionctx/variable/session.go`) and into
//! `types.Context` (`pkg/types/context.go`).
//!
//! # Why it lives here and implements `chrono::TimeZone`
//!
//! Go has exactly ONE zone type. `time.FixedZone("+08:00", 8*3600)` and
//! `time.LoadLocation("America/Los_Angeles")` are both `*time.Location`, so
//! every function that takes a zone -- `Time.ConvertTimeZone`,
//! `tablecodec.flatten`/`unflatten`, `codec.EncodeKey`, `ParseTime` --
//! takes the same parameter and needs no case analysis.
//!
//! Rust's `chrono` splits the two: a fixed offset is `FixedOffset` and an
//! IANA zone is `tidb_go_zoneinfo::Location`, and they are distinct types. Matching on
//! the pair at each call site would put a two-arm `match` in front of every
//! conversion in the engine -- and, worse, would let a call site silently
//! handle only one arm. Implementing [`TimeZone`] for the union once
//! restores Go's shape: there is one zone type, it goes anywhere a zone
//! goes, and the DST-aware arm cannot be forgotten.
//!
//! The type sits in `tidb-datatype` rather than beside the session because
//! the storage codecs (`tidb-codec`, `tidb-tablecodec`) are the code that
//! needs it most and they are BELOW the session in the crate graph, exactly
//! as Go's `tablecodec` is below `sessionctx`.

use chrono::{FixedOffset, Local, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeZone};
use tidb_go_zoneinfo::Location;

/// The session `time_zone`: a fixed offset (Go `time.FixedZone`) or a named
/// IANA zone (Go `time.LoadLocation`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionTimeZone {
    /// Go `time.Local`, used when TiDB's `SystemLocation` cannot be resolved
    /// to an IANA name. Unlike a fixed snapshot, this retains historical and
    /// future daylight-saving transitions.
    Local,
    /// A fixed offset east of UTC with its display name.
    Fixed {
        /// The zone's display name (borrowed for the zones the code names,
        /// so a clone or a `UTC` copies no text).
        name: std::borrow::Cow<'static, str>,
        /// Seconds east of UTC.
        offset_secs: i32,
    },
    /// A named IANA zone.
    Named(Location),
}

impl SessionTimeZone {
    /// UTC, the zone stored `TIMESTAMP` values are held in.
    #[must_use]
    pub fn utc() -> Self {
        Self::Fixed {
            name: std::borrow::Cow::Borrowed("UTC"),
            offset_secs: 0,
        }
    }

    /// [`Self::utc`], borrowed: for a caller that only reads the zone (no
    /// allocation per use).
    #[must_use]
    pub fn utc_ref() -> &'static Self {
        static UTC: std::sync::LazyLock<SessionTimeZone> = std::sync::LazyLock::new(SessionTimeZone::utc);
        &UTC
    }

    /// Go `timeutil.Zone`: the `(TimeZoneName, TimeZoneOffset)` pair a
    /// coprocessor request carries, which is how the REGION is told which
    /// zone to evaluate a pushed condition in.
    ///
    /// The two halves are not redundant. TiKV prefers the NAME when it is
    /// non-empty, because only a named zone carries daylight saving, and
    /// falls back to the offset when it is empty. Go therefore sends an empty
    /// name for a fixed offset: `timeutil.ParseTimeZone`'s `+HH:MM` branch
    /// builds `time.FixedZone("", ofst)`, whose `String()` -- the very value
    /// `Zone` returns -- is the empty string. Sending `"+08:00"` as a zone
    /// NAME instead would be a name no zone database can load.
    ///
    /// A named zone's offset is a property of the INSTANT (daylight saving),
    /// so Go takes it at `time.Now()` and so does this.
    #[must_use]
    pub fn zone(&self) -> (String, i64) {
        let name = match self {
            // Go's `SystemLocation()` keeps its own name, which `Zone`
            // rewrites from `"Local"` to `"System"`; every other fixed zone
            // this session builds is the anonymous offset one.
            Self::Local => "System".to_owned(),
            Self::Fixed { name, .. } if name.starts_with(['+', '-']) => String::new(),
            zone => zone.name().to_owned(),
        };
        (name, self.offset_now())
    }

    /// Go `Location.String`: the zone's name, `Local` for the process's own.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Local => "Local",
            Self::Fixed { name, .. } => name,
            Self::Named(zone) => zone.name(),
        }
    }

    /// Seconds east of UTC at this moment ([`Self::zone`]'s offset).
    #[must_use]
    pub fn offset_now(&self) -> i64 {
        i64::from(match self {
            Self::Local => Local::now().offset().fix().local_minus_utc(),
            Self::Fixed { offset_secs, .. } => *offset_secs,
            Self::Named(zone) => zone
                .offset_from_utc_datetime(&chrono::Utc::now().naive_utc())
                .fix()
                .local_minus_utc(),
        })
    }

    /// Whether this zone is UTC, which is what lets the storage codecs skip
    /// the conversion exactly where Go's `loc != time.UTC` guard does.
    #[must_use]
    pub fn is_utc(&self) -> bool {
        match self {
            Self::Local => false,
            Self::Fixed { name, offset_secs } => name == "UTC" && *offset_secs == 0,
            Self::Named(zone) => *zone == Location::UTC,
        }
    }
}

impl Default for SessionTimeZone {
    fn default() -> Self {
        Self::utc()
    }
}

/// The resolved offset of a [`SessionTimeZone`] at one instant.
///
/// `chrono` requires a zone's offset to be its own type; this carries the
/// zone back so `Offset::from_offset` can reconstruct it, which is what lets
/// a `DateTime<SessionTimeZone>` be re-projected into another zone.
#[derive(Clone, Debug, PartialEq, Eq, Copy)]
pub struct SessionTimeZoneOffset {
    fixed: FixedOffset,
}

impl Offset for SessionTimeZoneOffset {
    fn fix(&self) -> FixedOffset {
        self.fixed
    }
}

impl std::fmt::Display for SessionTimeZoneOffset {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.fixed.fmt(formatter)
    }
}

/// Lifts a `LocalResult` over one zone's offset into this zone's offset,
/// keeping the ambiguity/gap verdict intact -- a local time that does not
/// exist in a named zone must stay `LocalResult::None` here, because that is
/// the DST-gap error Go reports for a `TIMESTAMP` written during a spring
/// forward.
fn lift<O: Offset>(result: LocalResult<O>) -> LocalResult<SessionTimeZoneOffset> {
    match result {
        LocalResult::None => LocalResult::None,
        LocalResult::Single(offset) => LocalResult::Single(SessionTimeZoneOffset {
            fixed: offset.fix(),
        }),
        LocalResult::Ambiguous(earliest, latest) => LocalResult::Ambiguous(
            SessionTimeZoneOffset {
                fixed: earliest.fix(),
            },
            SessionTimeZoneOffset {
                fixed: latest.fix(),
            },
        ),
    }
}

impl TimeZone for SessionTimeZone {
    type Offset = SessionTimeZoneOffset;

    fn from_offset(offset: &Self::Offset) -> Self {
        Self::Fixed {
            name: offset.fixed.to_string().into(),
            offset_secs: offset.fixed.local_minus_utc(),
        }
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> LocalResult<Self::Offset> {
        match self {
            Self::Local => lift(Local.offset_from_local_date(local)),
            Self::Fixed { offset_secs, .. } => {
                lift(fixed(*offset_secs).offset_from_local_date(local))
            }
            Self::Named(zone) => lift(zone.offset_from_local_date(local)),
        }
    }

    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> LocalResult<Self::Offset> {
        match self {
            Self::Local => lift(Local.offset_from_local_datetime(local)),
            Self::Fixed { offset_secs, .. } => {
                lift(fixed(*offset_secs).offset_from_local_datetime(local))
            }
            Self::Named(zone) => lift(zone.offset_from_local_datetime(local)),
        }
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> Self::Offset {
        match self {
            Self::Local => SessionTimeZoneOffset {
                fixed: Local.offset_from_utc_date(utc).fix(),
            },
            Self::Fixed { offset_secs, .. } => SessionTimeZoneOffset {
                fixed: fixed(*offset_secs).offset_from_utc_date(utc).fix(),
            },
            Self::Named(zone) => SessionTimeZoneOffset {
                fixed: zone.offset_from_utc_date(utc).fix(),
            },
        }
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> Self::Offset {
        match self {
            Self::Local => SessionTimeZoneOffset {
                fixed: Local.offset_from_utc_datetime(utc).fix(),
            },
            Self::Fixed { offset_secs, .. } => SessionTimeZoneOffset {
                fixed: fixed(*offset_secs).offset_from_utc_datetime(utc).fix(),
            },
            Self::Named(zone) => SessionTimeZoneOffset {
                fixed: zone.offset_from_utc_datetime(utc).fix(),
            },
        }
    }
}

/// The `FixedOffset` for `offset_secs`, clamped into `chrono`'s representable
/// range. MySQL's own `time_zone` grammar caps the offset far inside it
/// (`-14:00`..`+14:00`), so the clamp is unreachable from SQL.
fn fixed(offset_secs: i32) -> FixedOffset {
    FixedOffset::east_opt(offset_secs.clamp(-86_399, 86_399)).expect("clamped into range")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn naive(text: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").expect("parsable")
    }

    #[test]
    fn fixed_zone_projects_like_its_offset() {
        let zone = SessionTimeZone::Fixed {
            name: "+08:00".into(),
            offset_secs: 8 * 3600,
        };
        let utc = naive("2020-01-03 07:16:59");
        let local = chrono::Utc
            .from_utc_datetime(&utc)
            .with_timezone(&zone)
            .naive_local();
        assert_eq!(local, naive("2020-01-03 15:16:59"));
    }

    /// The whole reason the named arm exists: a fixed offset would answer
    /// the same hour on both sides of a DST boundary.
    #[test]
    fn named_zone_follows_daylight_saving() {
        let zone = SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap());
        let before = chrono::Utc
            .from_utc_datetime(&naive("2021-03-14 09:30:00"))
            .with_timezone(&zone)
            .naive_local();
        let after = chrono::Utc
            .from_utc_datetime(&naive("2021-03-14 11:30:00"))
            .with_timezone(&zone)
            .naive_local();
        assert_eq!(before, naive("2021-03-14 01:30:00"));
        assert_eq!(after, naive("2021-03-14 04:30:00"));
    }

    /// A local time inside the spring-forward gap does not exist, and the
    /// verdict has to survive the lift or the DST diagnostic is lost.
    #[test]
    fn nonexistent_local_time_stays_none() {
        let zone = SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap());
        assert!(matches!(
            zone.offset_from_local_datetime(&naive("2021-03-14 02:30:00")),
            LocalResult::None
        ));
    }

    /// A local time the fall-back repeats is ambiguous, and `chrono`'s
    /// earliest-wins resolution is what Go's `time.Date` picks too.
    #[test]
    fn repeated_local_time_stays_ambiguous() {
        let zone = SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap());
        assert!(matches!(
            zone.offset_from_local_datetime(&naive("2021-11-07 01:30:00")),
            LocalResult::Ambiguous(_, _)
        ));
    }

    #[test]
    fn utc_is_recognised_in_both_spellings() {
        assert!(SessionTimeZone::utc().is_utc());
        assert!(SessionTimeZone::Named(tidb_go_zoneinfo::Location::UTC).is_utc());
        assert!(!SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap()).is_utc());
        assert!(!SessionTimeZone::Fixed {
            name: "+00:00".into(),
            offset_secs: 0,
        }
        .is_utc());
        assert!(!SessionTimeZone::Fixed {
            name: "+08:00".into(),
            offset_secs: 8 * 3600,
        }
        .is_utc());
    }

    #[test]
    fn dates_project_through_both_arms() {
        let day = NaiveDate::from_ymd_opt(2021, 7, 1).expect("valid date");
        for zone in [
            SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap()),
            SessionTimeZone::Fixed {
                name: "-07:00".into(),
                offset_secs: -7 * 3600,
            },
        ] {
            assert_eq!(
                zone.offset_from_utc_date(&day).fix().local_minus_utc(),
                -7 * 3600
            );
            assert!(matches!(
                zone.offset_from_local_date(&day),
                LocalResult::Single(_) | LocalResult::Ambiguous(_, _)
            ));
        }
    }
}
