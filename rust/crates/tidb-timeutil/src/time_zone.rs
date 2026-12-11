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

//! Time-zone inference, loading, construction, and parsing.

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::sync::{LazyLock, Once, RwLock};

use chrono::{Local, Offset, TimeZone as _, Utc};
use chrono_tz::Tz;

use super::ERR_UNKNOWN_TIME_ZONE;
use tidb_terror::TerrorError;

/// The Rust shape of Go's `*time.Location`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TimeZone {
    /// Go `time.Local` — the process-local zone (`"System"` to MySQL).
    Local,
    /// An IANA zone (Go `time.LoadLocation`), backed by `chrono-tz`.
    Named(Tz),
    /// Go `time.FixedZone(name, offset)`.
    Fixed {
        /// The zone's display name; empty for pure-offset zones.
        name: String,
        /// Seconds east of UTC.
        offset_secs: i32,
    },
}

/// Error mirroring the source's `fmt.Errorf` failures (`GetSystemTZ`,
/// `LoadLocation`); the SQL-typed unknown-timezone error is
/// [`super::ERR_UNKNOWN_TIME_ZONE`].
#[derive(Debug, Clone)]
pub struct TimeZoneError(pub String);

impl fmt::Display for TimeZoneError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TimeZoneError {}

/// Go's package-level `systemTZ` (an `atomic.String`, initialized "System").
static SYSTEM_TZ: RwLock<Option<String>> = RwLock::new(None);
static SET_SYS_TZ_ONCE: Once = Once::new();

/// Stores `systemTZ` directly, bypassing the once-guard — the equivalent of
/// the Go tests' direct `systemTZ.Store` (crate-visible for tests).
pub(crate) fn store_system_tz(name: &str) {
    *SYSTEM_TZ.write().unwrap() = Some(name.to_string());
}

/// Sets `systemTZ` by the value loaded from `mysql.tidb`; only the first call
/// takes effect (Go `SetSystemTZ` with `sync.Once`).
pub fn set_system_tz(name: &str) {
    SET_SYS_TZ_ONCE.call_once(|| store_system_tz(name));
}

/// Gets `systemTZ`; an error when it is not properly set (Go `GetSystemTZ`).
pub fn get_system_tz() -> Result<String, TimeZoneError> {
    match SYSTEM_TZ.read().unwrap().as_deref() {
        None | Some("System" | "") => Err(TimeZoneError(
            "variable `systemTZ` is not properly set".to_owned(),
        )),
        Some(name) => Ok(name.to_owned()),
    }
}

/// Reads one symlink step for the path — unlike full resolution, which chases
/// links to the end (Go `inferOneStepLinkForPath`).
fn infer_one_step_link_for_path(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return std::fs::read_link(path);
    }
    Ok(path.to_path_buf())
}

/// Gets the IANA name from a zoneinfo path (Go `inferTZNameFromFileName`),
/// including the macOS Mojave `zoneinfo.default` layout.
fn infer_tz_name_from_file_name(path: &str) -> Result<String, TimeZoneError> {
    const SUBSTR: &str = "zoneinfo";
    const SUBSTR_MOJAVE: &str = "zoneinfo.default";

    if let Some(idx) = path.find(SUBSTR_MOJAVE) {
        return Ok(path[idx + SUBSTR_MOJAVE.len() + 1..].to_string());
    }
    if let Some(idx) = path.find(SUBSTR) {
        return Ok(path[idx + SUBSTR.len() + 1..].to_string());
    }
    Err(TimeZoneError(format!("path {path} is not supported")))
}

/// Reads the system timezone from `$TZ`, then the `/etc/localtime` symlink;
/// falls back to `"UTC"` (Go `InferSystemTZ`). Exported for bootstrap only,
/// like the source.
pub fn infer_system_tz() -> String {
    match std::env::var("TZ") {
        Err(std::env::VarError::NotPresent) => {
            // No $TZ: consult /etc/localtime.
            match std::fs::canonicalize("/etc/localtime") {
                Ok(path) => {
                    let mut path_str = path.to_string_lossy().to_string();
                    if path_str.contains("posixrules") {
                        match infer_one_step_link_for_path(std::path::Path::new("/etc/localtime")) {
                            Ok(one_step) => path_str = one_step.to_string_lossy().to_string(),
                            Err(err) => {
                                tracing::error!(%err, "locate timezone files failed");
                                return String::new();
                            }
                        }
                    }
                    match infer_tz_name_from_file_name(&path_str) {
                        Ok(name) => return name,
                        Err(err) => tracing::error!(%err, "infer timezone failed"),
                    }
                }
                Err(err) => tracing::error!(%err, "locate timezone files failed"),
            }
        }
        Ok(tz) if !tz.is_empty() && tz != "UTC" && (tz == "Local" || Tz::from_str(&tz).is_ok()) => {
            return tz;
        }
        _ => {} // $TZ="" or "UTC" (or an unloadable name) means UTC.
    }
    "UTC".to_string()
}

// Go's location cache remembers successful lookups. Canonical IANA names
// already use chrono-tz's static lookup table.
static FILE_ZONES: LazyLock<RwLock<HashMap<String, Tz>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Loads a [`TimeZone`] by IANA name (Go `LoadLocation`; `"System"` is the
/// local zone).
pub fn load_location(name: &str) -> Result<TimeZone, TimeZoneError> {
    match name {
        "" | "UTC" => return Ok(TimeZone::Named(Tz::UTC)),
        "Local" | "System" => return Ok(TimeZone::Local),
        _ => {}
    }
    Tz::from_str(name)
        .ok()
        .or_else(|| {
            if let Some(zone) = FILE_ZONES.read().unwrap().get(name).copied() {
                return Some(zone);
            }
            let zone = zoneinfo_file_zone(name)?;
            let mut zones = FILE_ZONES.write().unwrap();
            Some(*zones.entry(name.to_owned()).or_insert(zone))
        })
        .map(TimeZone::Named)
        .ok_or_else(|| TimeZoneError(format!("invalid name for timezone {name}")))
}

/// Go `zoneinfo_unix.go`'s `platformZoneSources`.
const PLATFORM_ZONE_SOURCES: &[&str] = &[
    "/usr/share/zoneinfo/",
    "/usr/share/lib/zoneinfo/",
    "/usr/lib/locale/TZ/",
    "/etc/zoneinfo",
];

/// Go `LoadLocation` reads the zone from the file `$ZONEINFO/<name>`, then
/// from each of [`PLATFORM_ZONE_SOURCES`], so a name resolves wherever the
/// file system opens a file by it -- `utc` on a case-insensitive macOS
/// volume, never on a case-sensitive one. The rules here come from
/// `chrono-tz`, so this answers the zone of the file the file system opened,
/// by its on-disk name.
fn zoneinfo_file_zone(name: &str) -> Option<Tz> {
    // Go: "No valid IANA Time Zone name contains a single dot, much less dot
    // dot. Likewise, none begin with a slash."
    if name.contains("..") || name.starts_with('/') || name.starts_with('\\') {
        return None;
    }
    let zoneinfo = std::env::var("ZONEINFO").unwrap_or_default();
    // A `.zip` $ZONEINFO (Go `loadTzinfoFromZip`) is not read here.
    let env_source =
        (!zoneinfo.is_empty() && !zoneinfo.ends_with(".zip")).then_some(zoneinfo.as_str());
    env_source
        .into_iter()
        .chain(PLATFORM_ZONE_SOURCES.iter().copied())
        .find_map(|source| file_zone_in(std::path::Path::new(source), name))
}

fn file_zone_in(dir: &std::path::Path, name: &str) -> Option<Tz> {
    let path = dir.join(name);
    let metadata = std::fs::symlink_metadata(&path).ok()?;
    if metadata.is_file() {
        if let Some(zone) = canonical_file_zone(dir, &path, name) {
            return Some(zone);
        }
    } else if !metadata.is_symlink() || !path.is_file() {
        return None;
    }
    on_disk_zone_name(dir, name).and_then(|actual| Tz::from_str(&actual).ok())
}

/// Recovers a regular file's spelling without crossing any symlink between
/// it and the zone directory. A symlink can name a different IANA zone.
fn canonical_file_zone(dir: &std::path::Path, path: &std::path::Path, name: &str) -> Option<Tz> {
    let actual = std::fs::canonicalize(path).ok()?;
    let mut prefix = actual.as_path();
    for _ in name.split('/') {
        prefix = prefix.parent()?;
    }
    let suffix = actual.strip_prefix(prefix).ok()?.to_str()?;
    if !suffix.eq_ignore_ascii_case(name) {
        return None;
    }
    let zone = Tz::from_str(suffix).ok()?;
    // The zoneinfo directory itself can be a link. Only the spelling of
    // its descendants matters, and their symlinks go through the fallback.
    for parent in path.ancestors().skip(1).take_while(|&parent| parent != dir) {
        if std::fs::symlink_metadata(parent).ok()?.is_symlink() {
            return None;
        }
    }
    Some(zone)
}

/// The on-disk spelling of `dir/name`, component by component: the entry
/// spelled exactly so, or else the differently-cased entry that is the same
/// file the file system opened.
fn on_disk_zone_name(dir: &std::path::Path, name: &str) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    let mut current = dir.to_path_buf();
    let mut parts = Vec::new();
    for component in name.split('/') {
        let opened = std::fs::metadata(current.join(component)).ok()?;
        let entries = std::fs::read_dir(&current)
            .ok()?
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok());
        let mut actual = None;
        for entry in entries {
            if entry == component {
                actual = Some(entry);
                break;
            }
            if actual.is_none()
                && entry.eq_ignore_ascii_case(component)
                && std::fs::metadata(current.join(&entry))
                    .is_ok_and(|meta| meta.dev() == opened.dev() && meta.ino() == opened.ino())
            {
                actual = Some(entry);
            }
        }
        let actual = actual?;
        current.push(&actual);
        parts.push(actual);
    }
    Some(parts.join("/"))
}

/// Returns TiDB's global timezone location (Go `SystemLocation`), the local
/// zone if `systemTZ` doesn't resolve.
pub fn system_location() -> TimeZone {
    let name = SYSTEM_TZ.read().unwrap();
    load_location(name.as_deref().unwrap_or("System")).unwrap_or(TimeZone::Local)
}

/// Returns the timezone name and its offset in seconds at the present moment
/// (Go `Zone`); the local zone reports as `"System"` for MySQL compatibility.
pub fn zone(loc: &TimeZone) -> (String, i64) {
    match loc {
        TimeZone::Local => (
            "System".to_string(),
            i64::from(Local::now().offset().fix().local_minus_utc()),
        ),
        TimeZone::Named(Tz::UTC) => ("UTC".to_owned(), 0),
        TimeZone::Named(tz) => {
            let offset = tz
                .offset_from_utc_datetime(&Utc::now().naive_utc())
                .fix()
                .local_minus_utc();
            (tz.name().to_string(), i64::from(offset))
        }
        TimeZone::Fixed { name, offset_secs } => (name.clone(), i64::from(*offset_secs)),
    }
}

/// Returns the zone name, or `"+08:00"`-style offset text when the name is
/// empty, "including seconds when nonzero" (Go master `ZoneName`). As in the
/// source, a *named* fixed zone returns its name directly, which may not be
/// re-parsable by [`parse_time_zone`].
pub fn zone_name(loc: &TimeZone) -> String {
    let offset = match loc {
        TimeZone::Local => return "System".to_owned(),
        TimeZone::Named(tz) => return tz.name().to_owned(),
        TimeZone::Fixed { name, .. } if !name.is_empty() => return name.clone(),
        TimeZone::Fixed { offset_secs, .. } => i64::from(*offset_secs),
    };
    let (sign, offset) = if offset < 0 {
        ('-', -offset)
    } else {
        ('+', offset)
    };
    let hours = offset / 3600;
    let minutes = offset % 3600 / 60;
    let seconds = offset % 60;
    if seconds != 0 {
        return format!("{sign}{hours:02}:{minutes:02}:{seconds:02}");
    }
    format!("{sign}{hours:02}:{minutes:02}")
}

/// Constructs a timezone by name when set (daylight saving handled by the
/// named zone), otherwise by the offset in seconds east of UTC (Go
/// `ConstructTimeZone`).
pub fn construct_time_zone(name: &str, offset_secs: i32) -> Result<TimeZone, TimeZoneError> {
    if !name.is_empty() {
        return load_location(name);
    }
    Ok(TimeZone::Fixed {
        name: String::new(),
        offset_secs,
    })
}

/// Tests whether `now` is between `start` and `end`, comparing only the UTC
/// hour:minute and handling windows that cross midnight (Go
/// `WithinDayTimePeriod`).
pub fn within_day_time_period(
    start: chrono::DateTime<Utc>,
    end: chrono::DateTime<Utc>,
    now: chrono::DateTime<Utc>,
) -> bool {
    use chrono::Timelike;
    let minutes = |t: chrono::DateTime<Utc>| i64::from(t.hour()) * 60 + i64::from(t.minute());
    let (start, end, now) = (minutes(start), minutes(end), minutes(now));
    // for cases like from 00:00 to 06:00
    if end - start >= 0 {
        now - start >= 0 && now - end <= 0
    } else {
        // for cases like from 22:00 to 06:00
        now - end <= 0 || now - start >= 0
    }
}

/// Parses a time-zone string: `SYSTEM`, an IANA name, or a `'+10:00'`-style
/// offset within `[-12:59, +14:00]` (Go `ParseTimeZone`).
pub fn parse_time_zone(s: &str) -> Result<TimeZone, TerrorError> {
    if s.eq_ignore_ascii_case("SYSTEM") {
        return Ok(system_location());
    }

    if let Ok(location) = load_location(s) {
        return Ok(location);
    }

    if let Some(rest) = s.strip_prefix('+').or_else(|| s.strip_prefix('-')) {
        if let Some(secs) = parse_duration_hms(rest) {
            let negative = s.starts_with('-');
            let limit = if negative {
                12 * 3600 + 59 * 60
            } else {
                14 * 3600
            };
            if secs > limit {
                return Err(unknown_time_zone(s));
            }
            let offset = if negative {
                -(secs as i32)
            } else {
                secs as i32
            };
            return Ok(TimeZone::Fixed {
                name: String::new(),
                offset_secs: offset,
            });
        }
    }

    Err(unknown_time_zone(s))
}

fn unknown_time_zone(s: &str) -> TerrorError {
    ERR_UNKNOWN_TIME_ZONE.gen_with_stack(format!("Unknown or incorrect time zone: '{s}'"))
}

/// Parses the same MySQL duration grammar used by Go `ParseTimeZone` and
/// returns whole seconds. Any warning-producing parse is an error here because
/// the source accepts the duration only when `types.ParseDuration` returns a
/// nil error.
fn parse_duration_hms(s: &str) -> Option<i64> {
    let parsed = tidb_datatype::parse_mysql_duration(s, 0, &Utc, false, false).ok()?;
    if parsed.event().is_some() {
        return None;
    }
    Some(parsed.nanoseconds() / 1_000_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    // $TZ and the system-tz global are process-wide; serialize the tests that
    // touch them (Go runs its package tests in one process too).
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    /// Source: `pkg/util/timeutil/time_zone_test.go::TestGetTZNameFromFileName`.
    #[test]
    fn test_get_tz_name_from_file_name() {
        assert_eq!(
            infer_tz_name_from_file_name("/usr/share/zoneinfo/Asia/Shanghai").unwrap(),
            "Asia/Shanghai"
        );
        assert_eq!(
            infer_tz_name_from_file_name("/usr/share/zoneinfo.default/Asia/Shanghai").unwrap(),
            "Asia/Shanghai"
        );
    }

    /// Source: `pkg/util/timeutil/time_zone_test.go::TestLocal`.
    #[test]
    fn test_local() {
        let _guard = ENV_LOCK.lock().unwrap();
        // SAFETY-adjacent: env mutation is process-global; serialized above.
        std::env::set_var("TZ", "Asia/Shanghai");
        store_system_tz(&infer_system_tz());
        assert_eq!(get_system_tz().unwrap(), "Asia/Shanghai");
        assert_eq!(zone(&system_location()).0, "Asia/Shanghai");

        std::env::set_var("TZ", "UTC");
        store_system_tz(&infer_system_tz());
        assert_eq!(zone(&system_location()).0, "UTC");

        std::env::set_var("TZ", "");
        store_system_tz(&infer_system_tz());
        assert_eq!(zone(&system_location()).0, "UTC");
        std::env::remove_var("TZ");
    }

    /// Source: `pkg/util/timeutil/time_zone_test.go::TestInferOneStepLinkForPath`.
    #[test]
    fn test_infer_one_step_link_for_path() {
        let dir = std::env::temp_dir();
        let l1 = dir.join("tidbrs_testlink1");
        let l2 = dir.join("tidbrs_testlink2");
        let l3 = dir.join("tidbrs_testlink3");
        let _ = std::fs::remove_file(&l3);
        let _ = std::fs::remove_file(&l2);
        let _ = std::fs::remove_file(&l1);
        std::fs::File::create(&l1).unwrap();
        std::os::unix::fs::symlink(&l1, &l2).unwrap();
        std::os::unix::fs::symlink(&l2, &l3).unwrap();

        // One step resolves l3 -> l2 only.
        assert_eq!(infer_one_step_link_for_path(&l3).unwrap(), l2);
        // Full resolution reaches l1.
        assert!(std::fs::canonicalize(&l3)
            .unwrap()
            .to_string_lossy()
            .contains("tidbrs_testlink1"));

        let _ = std::fs::remove_file(&l3);
        let _ = std::fs::remove_file(&l2);
        let _ = std::fs::remove_file(&l1);
    }

    /// Source: `pkg/util/timeutil/time_zone_test.go::TestParseTimeZone`.
    #[test]
    fn test_parse_time_zone() {
        let _guard = ENV_LOCK.lock().unwrap();
        store_system_tz("Asia/Tokyo");

        let cases: &[(&str, i64)] = &[
            ("SYSTEM", 9 * 3600),
            ("system", 9 * 3600),
            ("Asia/Shanghai", 8 * 3600),
            ("Pacific/Honolulu", -10 * 3600),
            ("-07:00", -7 * 3600),
            ("+02:00", 2 * 3600),
        ];
        for (name, want_offset) in cases {
            let loc = parse_time_zone(name).unwrap_or_else(|e| panic!("{name}: {e}"));
            let (_, offset) = zone(&loc);
            assert_eq!(offset, *want_offset, "{name}");
        }

        let err = parse_time_zone("aa").unwrap_err();
        assert_eq!(err.code(), ERR_UNKNOWN_TIME_ZONE.code());
    }

    /// Go `LoadLocation` opens `/usr/share/zoneinfo/<name>`, so a name loads
    /// exactly when that file opens: `utc` and `asia/shanghai` load on a
    /// case-insensitive volume (macOS, where corpus `table/time_zone_labels`
    /// was recorded) and are unknown on a case-sensitive one; a name that
    /// climbs out of the directory never loads.
    #[test]
    fn test_load_location_opens_the_zoneinfo_file() {
        let opens = |name: &str| {
            std::path::Path::new("/usr/share/zoneinfo")
                .join(name)
                .is_file()
        };
        assert_eq!(
            load_location("utc").ok(),
            opens("utc").then_some(TimeZone::Named(Tz::UTC))
        );
        assert_eq!(
            load_location("asia/shanghai").ok(),
            opens("asia/shanghai").then_some(TimeZone::Named(Tz::Asia__Shanghai))
        );
        assert!(load_location("../zoneinfo/UTC").is_err());
        assert!(load_location("no_such/zone").is_err());
        let _guard = ENV_LOCK.lock().unwrap();
        store_system_tz("Asia/Tokyo");
        if opens("utc") {
            assert_eq!(zone(&parse_time_zone("utc").unwrap()).1, 0);
        } else {
            assert_eq!(
                parse_time_zone("utc").unwrap_err().code(),
                ERR_UNKNOWN_TIME_ZONE.code()
            );
        }
    }

    #[test]
    fn zoneinfo_symlink_keeps_the_alias_name() {
        let dir = std::env::temp_dir().join(format!("tidb-zoneinfo-alias-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("UTC"), b"").unwrap();
        std::os::unix::fs::symlink("UTC", dir.join("GMT")).unwrap();
        let zone = file_zone_in(&dir, "UTC");
        let symlink_zone = file_zone_in(&dir, "GMT");
        std::fs::remove_dir_all(&dir).unwrap();

        assert_eq!(zone, Some(Tz::UTC));
        assert_eq!(symlink_zone, Some(Tz::GMT));
    }

    /// Source: `pkg/util/timeutil/time_zone_test.go::TestZoneName`.
    #[test]
    fn test_zone_name() {
        assert_eq!(zone_name(&TimeZone::Named(Tz::UTC)), "UTC");
        assert_eq!(
            zone_name(&TimeZone::Fixed {
                name: String::new(),
                offset_secs: 8 * 3600 + 30 * 60
            }),
            "+08:30"
        );
        assert_eq!(
            zone_name(&TimeZone::Fixed {
                name: String::new(),
                offset_secs: -(6 * 3600 + 15 * 60)
            }),
            "-06:15"
        );
        assert_eq!(
            zone_name(&TimeZone::Fixed {
                name: String::new(),
                offset_secs: 0
            }),
            "+00:00"
        );
        for (offset_secs, expected) in [
            (30, "+00:00:30"),
            (-30, "-00:00:30"),
            (8 * 3600 + 30 * 60 + 45, "+08:30:45"),
            (-(6 * 3600 + 15 * 60 + 45), "-06:15:45"),
        ] {
            assert_eq!(
                zone_name(&TimeZone::Fixed {
                    name: String::new(),
                    offset_secs
                }),
                expected
            );
            // Go: an unnamed zone's name parses back to its offset.
            assert_eq!(
                zone(&parse_time_zone(expected).unwrap()).1,
                i64::from(offset_secs),
                "{expected}"
            );
        }
        assert_eq!(
            zone_name(&TimeZone::Fixed {
                name: "UTC+8".to_string(),
                offset_secs: 8 * 3600
            }),
            "UTC+8"
        );
    }

    /// Source: `pkg/util/timeutil/time_zone_test.go::TestConstructTimeZone`.
    #[test]
    fn test_construct_time_zone() {
        use chrono::TimeZone as _;

        let to_utc = |loc: &TimeZone, y: i32, mo: u32, d: u32, h: u32| -> chrono::DateTime<Utc> {
            let naive = chrono::NaiveDate::from_ymd_opt(y, mo, d)
                .unwrap()
                .and_hms_opt(h, 0, 0)
                .unwrap();
            match loc {
                TimeZone::Fixed { offset_secs, .. } => {
                    let off = chrono::FixedOffset::east_opt(*offset_secs).unwrap();
                    off.from_local_datetime(&naive).unwrap().with_timezone(&Utc)
                }
                TimeZone::Named(tz) => tz.from_local_datetime(&naive).unwrap().with_timezone(&Utc),
                TimeZone::Local => unreachable!(),
            }
        };

        let loc = construct_time_zone("", 8 * 3600).unwrap();
        assert_eq!(
            to_utc(&loc, 2018, 8, 15, 20),
            Utc.with_ymd_and_hms(2018, 8, 15, 12, 0, 0).unwrap()
        );

        let loc = construct_time_zone("", -8 * 3600).unwrap();
        assert_eq!(
            to_utc(&loc, 2018, 8, 15, 12),
            Utc.with_ymd_and_hms(2018, 8, 15, 20, 0, 0).unwrap()
        );

        let loc = construct_time_zone("", 0).unwrap();
        assert_eq!(
            to_utc(&loc, 2018, 8, 15, 20),
            Utc.with_ymd_and_hms(2018, 8, 15, 20, 0, 0).unwrap()
        );

        for offset in [23 * 3600, -23 * 3600, 0] {
            let loc = construct_time_zone("UTC", offset).unwrap();
            assert_eq!(
                to_utc(&loc, 2018, 8, 15, 12),
                Utc.with_ymd_and_hms(2018, 8, 15, 12, 0, 0).unwrap()
            );
        }

        for offset in [-23 * 3600, 23 * 3600, 0] {
            let loc = construct_time_zone("Asia/Shanghai", offset).unwrap();
            assert_eq!(
                to_utc(&loc, 2018, 8, 15, 20),
                Utc.with_ymd_and_hms(2018, 8, 15, 12, 0, 0).unwrap()
            );
        }

        let err = construct_time_zone("asia/not-exist", 0).unwrap_err();
        assert_eq!(err.to_string(), "invalid name for timezone asia/not-exist");
    }
}
