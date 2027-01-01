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

//! Callable region-location coverage validation used by child-task construction.

use tikv_client::RegionWithLeader;

use crate::cop_paging::log_fields::{format_ranges, key_field, range_issues_field, stack};
use crate::key_ranges::KeyRanges;
use crate::range_diagnostics::range_issues_for_key_ranges;
use crate::region_task::CopTask;

/// Region-cache location boundaries needed before constructing child tasks.
///
/// This is the dependency-closed subset of client-go's `tikv.KeyLocation`
/// consumed by `validateLocationCoverage`. Region lookup, cache lifetime, PD
/// access, and retry state deliberately remain outside this value.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RegionTaskLocation {
    /// Region identifier retained for diagnostics and eventual task metadata.
    pub region_id: u64,
    /// The region epoch's version, for diagnostics.
    pub region_version: u64,
    /// Inclusive region boundary. Empty means the beginning of keyspace.
    pub start_key: Vec<u8>,
    /// Exclusive region boundary. Empty means the end of keyspace.
    pub end_key: Vec<u8>,
}

impl CopTask {
    /// Validates region-location coverage for a future task builder.
    ///
    /// This is a direct translation of
    /// `pkg/store/copr/region_cache.go::validateLocationCoverage`. It checks
    /// the same three properties: locations are strictly ordered and do not
    /// overlap, every request range is covered without a gap, and every
    /// non-null location participates in at least one request range. The task
    /// construction path now enforces the equivalent coverage invariant over
    /// its normalized region/bucket topology before producing wire envelopes.
    #[must_use]
    pub fn locations_cover_ranges(&self, locations: &[Option<RegionTaskLocation>]) -> bool {
        validate_location_coverage(&self.ranges, locations)
    }
}

fn compare_key_range_boundary(a: &[u8], b: &[u8], a_is_start: bool, b_is_start: bool) -> i8 {
    match (a.is_empty() && !a_is_start, b.is_empty() && !b_is_start) {
        (true, true) => 0,
        (true, false) => 1,
        (false, true) => -1,
        (false, false) => match a.cmp(b) {
            std::cmp::Ordering::Less => -1,
            std::cmp::Ordering::Equal => 0,
            std::cmp::Ordering::Greater => 1,
        },
    }
}

fn location_contains_start_key(location: &RegionTaskLocation, key: &[u8]) -> bool {
    compare_key_range_boundary(key, &location.start_key, true, true) >= 0
        && (location.end_key.is_empty() || key < location.end_key.as_slice())
}

fn location_covers_end_key(location: &RegionTaskLocation, end_key: &[u8]) -> bool {
    if !end_key.is_empty()
        && !location.start_key.is_empty()
        && end_key <= location.start_key.as_slice()
    {
        return false;
    }
    if end_key.is_empty() {
        return location.end_key.is_empty();
    }
    location.end_key.is_empty() || end_key <= location.end_key.as_slice()
}

fn warn(message: &str, fields: &[tidb_log::Field]) {
    tidb_logutil::bg_logger().warn(&format!("[validateLocationCoverage] {message}"), fields);
}

/// Go `checkLocationsOrdered`.
fn locations_are_ordered(locations: &[Option<RegionTaskLocation>]) -> bool {
    let mut valid = true;
    for (index, current) in locations.iter().enumerate() {
        let Some(current) = current else {
            warn("nil location", &[tidb_log::Field::int("index", index)]);
            valid = false;
            continue;
        };
        if index == 0 {
            continue;
        }
        let Some(previous) = &locations[index - 1] else {
            continue;
        };
        if compare_key_range_boundary(&previous.start_key, &current.start_key, true, true) >= 0 {
            warn(
                "locations not ordered",
                &[
                    tidb_log::Field::int("index", index),
                    tidb_log::Field::uint("prevRegionID", previous.region_id),
                    tidb_log::Field::uint("currRegionID", current.region_id),
                    key_field("prevStart", &previous.start_key),
                    key_field("currStart", &current.start_key),
                ],
            );
            valid = false;
        }
        if compare_key_range_boundary(&previous.end_key, &current.start_key, false, true) > 0 {
            warn(
                "locations overlap",
                &[
                    tidb_log::Field::int("index", index),
                    tidb_log::Field::uint("prevRegionID", previous.region_id),
                    tidb_log::Field::uint("currRegionID", current.region_id),
                    key_field("prevEnd", &previous.end_key),
                    key_field("currStart", &current.start_key),
                ],
            );
            valid = false;
        }
    }
    valid
}

/// Go `checkRangesCovered`: which locations the ranges use, and whether they
/// cover every range.
fn ranges_are_covered(ranges: &KeyRanges, locations: &[Option<RegionTaskLocation>]) -> (Vec<bool>, bool) {
    let mut valid = true;
    let mut used = vec![false; locations.len()];
    let mut location_index = 0;

    for (range_index, range) in ranges.iter().enumerate() {
        let range_fields = || {
            vec![
                tidb_log::Field::int("rangeIndex", range_index),
                key_field("rangeStart", &range.start_key),
                key_field("rangeEnd", &range.end_key),
            ]
        };
        // The first location that might contain the range's start.
        while location_index < locations.len() {
            let before = match &locations[location_index] {
                None => true,
                Some(location) => {
                    !location.end_key.is_empty()
                        && compare_key_range_boundary(&location.end_key, &range.start_key, false, true) <= 0
                }
            };
            if !before {
                break;
            }
            location_index += 1;
        }
        let next = locations.get(location_index).and_then(Option::as_ref);
        let Some(mut cover) = next.filter(|location| location_contains_start_key(location, &range.start_key))
        else {
            let mut fields = range_fields();
            fields.extend([tidb_log::Field::int("locIndex", location_index), tidb_log::Field::int("totalLocs", locations.len())]);
            warn("range start not covered", &fields);
            if let Some(next) = next {
                warn(
                    "next location",
                    &[
                        tidb_log::Field::uint("regionID", next.region_id),
                        key_field("locStart", &next.start_key),
                        key_field("locEnd", &next.end_key),
                    ],
                );
            }
            valid = false;
            continue;
        };

        // Walk through locations until the range's end is covered.
        let mut cover_index = location_index;
        used[cover_index] = true;
        while !location_covers_end_key(cover, &range.end_key) {
            let next = locations
                .iter()
                .enumerate()
                .skip(cover_index + 1)
                .find_map(|(index, location)| location.as_ref().map(|location| (index, location)));
            let Some((next_index, next)) = next else {
                let mut fields = range_fields();
                fields.extend([
                    tidb_log::Field::int("lastLocIndex", cover_index),
                    tidb_log::Field::uint("lastLocRegionID", cover.region_id),
                    key_field("lastLocEnd", &cover.end_key),
                ]);
                warn("range end not covered (ran out of locations)", &fields);
                valid = false;
                break;
            };
            if cover.end_key != next.start_key {
                let mut fields = range_fields();
                fields.extend([
                    tidb_log::Field::int("prevLocIndex", cover_index),
                    tidb_log::Field::uint("prevLocRegionID", cover.region_id),
                    key_field("prevLocEnd", &cover.end_key),
                    tidb_log::Field::int("nextLocIndex", next_index),
                    tidb_log::Field::uint("nextLocRegionID", next.region_id),
                    key_field("nextLocStart", &next.start_key),
                ]);
                warn("gap between locations", &fields);
                valid = false;
                break;
            }
            (cover_index, cover) = (next_index, next);
            used[cover_index] = true;
        }
    }
    (used, valid)
}

/// Go `validateLocationCoverage`: locations are ordered and do not overlap,
/// they cover every range, and each covers some range. A failure is logged
/// with everything that led to it.
fn validate_location_coverage(ranges: &KeyRanges, locations: &[Option<RegionTaskLocation>]) -> bool {
    if ranges.is_empty() {
        return locations.is_empty();
    }
    if locations.is_empty() {
        warn("no locations but ranges exist", &[tidb_log::Field::int("rangeCount", ranges.len())]);
        return false;
    }

    let ordered = locations_are_ordered(locations);
    let (used, covered) = ranges_are_covered(ranges, locations);
    let mut valid = ordered && covered;
    for (index, location) in locations.iter().enumerate() {
        let Some(location) = location.as_ref().filter(|_| !used[index]) else {
            continue;
        };
        warn(
            "location does not cover any range",
            &[
                tidb_log::Field::int("locIndex", index),
                tidb_log::Field::uint("regionID", location.region_id),
                key_field("locStart", &location.start_key),
                key_field("locEnd", &location.end_key),
            ],
        );
        valid = false;
    }
    if !valid {
        dump_validation_state(ranges, locations, &used);
    }
    valid
}

/// Go `dumpValidationState`.
#[cold]
fn dump_validation_state(ranges: &KeyRanges, locations: &[Option<RegionTaskLocation>], used: &[bool]) {
    warn(
        "validation failed - dumping full state",
        &[tidb_log::Field::int("rangeCount", ranges.len()), tidb_log::Field::int("locationCount", locations.len())],
    );
    for (index, range) in ranges.iter().enumerate() {
        warn(
            "range",
            &[
                tidb_log::Field::int("index", index),
                key_field("start", &range.start_key),
                key_field("end", &range.end_key),
            ],
        );
    }
    for (index, location) in locations.iter().enumerate() {
        match location {
            None => warn("location (nil)", &[tidb_log::Field::int("index", index)]),
            Some(location) => warn(
                "location",
                &[
                    tidb_log::Field::int("index", index),
                    tidb_log::Field::uint("regionID", location.region_id),
                    tidb_log::Field::uint("regionVer", location.region_version),
                    key_field("start", &location.start_key),
                    key_field("end", &location.end_key),
                    tidb_log::Field::bool("used", used[index]),
                ],
            ),
        }
    }
}

/// Go `validateSkipBucketsLocations`' check of the regions located for a
/// build without buckets: diagnostics only, the build goes on.
#[cold]
pub(crate) fn validate_skip_buckets_coverage(ranges: &KeyRanges, regions: &[RegionWithLeader]) {
    let locations: Vec<_> = regions
        .iter()
        .map(|region| {
            Some(RegionTaskLocation {
                region_id: region.region.id,
                region_version: region.region.region_epoch.as_ref().map_or(0, |epoch| epoch.version),
                start_key: region.region.start_key.clone(),
                end_key: region.region.end_key.clone(),
            })
        })
        .collect();
    if !validate_location_coverage(ranges, &locations) {
        tidb_logutil::bg_logger().error(
            "skip-buckets SplitKeyRangesByLocations produced invalid location coverage",
            &[
                tidb_log::Field::int("locationCount", regions.len()),
                tidb_log::Field::int("rangeCount", ranges.len()),
                range_issues_field("rangeIssues", range_issues_for_key_ranges(ranges)),
                format_ranges(ranges),
                stack(),
            ],
        );
    }
}
