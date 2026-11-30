#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Generate Rust simple-rune casing from Go's exact unicode.CaseRanges and caseOrbit."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT = REPO_ROOT / "rust/crates/tidb-mysql/src/simple_case.rs"
ORACLE = REPO_ROOT / "rust/crates/tidb-ast/tests/data/parser_format_simple_case.tsv"
VERSION_RE = re.compile(r'^const Version = "([^"]+)"$', re.MULTILINE)
ROW_RE = re.compile(
    r"^\s*\{(0x[0-9A-F]+), (0x[0-9A-F]+), d\{([^}]+)\}\},\s*$"
)
ORBIT_RE = re.compile(r"^\s*\{(0x[0-9A-F]+), (0x[0-9A-F]+)\},\s*$")


def go_root(explicit: Path | None) -> Path:
    if explicit is not None:
        return explicit.resolve()
    result = subprocess.run(
        ["go", "env", "GOROOT"],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    return Path(result.stdout.strip()).resolve()


def parse_case_ranges(table_source: str) -> tuple[str, list[tuple[int, int, str, str]]]:
    version_match = VERSION_RE.search(table_source)
    if version_match is None:
        raise ValueError("Go unicode table has no Version constant")

    marker = "var _CaseRanges = []CaseRange{"
    try:
        block = table_source.split(marker, 1)[1]
    except IndexError as error:
        raise ValueError("Go unicode table has no _CaseRanges block") from error

    rows: list[tuple[int, int, str, str]] = []
    for line in block.splitlines():
        if line == "}":
            break
        match = ROW_RE.match(line)
        if match is None:
            if line.strip():
                raise ValueError(f"unrecognized Go CaseRange row: {line}")
            continue
        lo, hi, deltas = match.groups()
        values = [value.strip() for value in deltas.split(",")]
        if len(values) != 3:
            raise ValueError(f"CaseRange does not have three deltas: {line}")
        rows.append((int(lo, 16), int(hi, 16), values[0], values[1]))

    if not rows:
        raise ValueError("Go unicode table has an empty _CaseRanges block")
    return version_match.group(1), rows


def parse_case_orbit(table_source: str) -> list[tuple[int, int]]:
    marker = "var caseOrbit = []foldPair{"
    try:
        block = table_source.split(marker, 1)[1]
    except IndexError as error:
        raise ValueError("Go unicode table has no caseOrbit block") from error

    rows: list[tuple[int, int]] = []
    for line in block.splitlines():
        if line == "}":
            break
        match = ORBIT_RE.match(line)
        if match is None:
            if line.strip():
                raise ValueError(f"unrecognized Go foldPair row: {line}")
            continue
        rows.append((int(match.group(1), 16), int(match.group(2), 16)))

    if not rows:
        raise ValueError("Go unicode table has an empty caseOrbit block")
    return rows


def rust_delta(value: str) -> str:
    return "UPPER_LOWER" if value == "UpperLower" else value


def map_codepoint(codepoint: int, lo: int, delta: str, case: int) -> int:
    if delta == "UpperLower":
        return lo + (((codepoint - lo) & ~1) | (case & 1))
    return codepoint + int(delta)


def render_oracle(version: str, rows: list[tuple[int, int, str, str]]) -> str:
    output = [
        f"# Go unicode.CaseRanges simple mappings; Unicode {version}.",
        "# codepoint\tuppercase\tlowercase",
    ]
    for lo, hi, upper_delta, lower_delta in rows:
        for codepoint in range(lo, hi + 1):
            upper = map_codepoint(codepoint, lo, upper_delta, 0)
            lower = map_codepoint(codepoint, lo, lower_delta, 1)
            if upper != codepoint or lower != codepoint:
                output.append(f"{codepoint:X}\t{upper:X}\t{lower:X}")
    return "\n".join(output) + "\n"


def render(
    version: str,
    rows: list[tuple[int, int, str, str]],
    orbit: list[tuple[int, int]],
) -> str:
    entries = "\n".join(
        "    CaseRange { "
        f"lo: 0x{lo:04X}, hi: 0x{hi:04X}, "
        f"upper: {rust_delta(upper)}, lower: {rust_delta(lower)} "
        "},"
        for lo, hi, upper, lower in rows
    )
    orbit_entries = "\n".join(
        f"    FoldPair {{ from: 0x{source:04X}, to: 0x{target:04X} }},"
        for source, target in orbit
    )
    return f'''// Copyright 2026 PingCAP, Inc.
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

// Code generated by scripts/generate-go-simple-case.py; DO NOT EDIT.
// Source: Go unicode.CaseRanges and caseOrbit, Unicode {version}.

use std::borrow::Cow;

/// Unicode version behind Go's exact simple-rune case mappings.
pub const GO_UNICODE_VERSION: &str = "{version}";

const UPPER_CASE: u8 = 0;
const LOWER_CASE: u8 = 1;
const UPPER_LOWER: i32 = 0x110000;

#[derive(Clone, Copy)]
struct CaseRange {{
    lo: u32,
    hi: u32,
    upper: i32,
    lower: i32,
}}

#[rustfmt::skip]
const CASE_RANGES: &[CaseRange] = &[
{entries}
];

#[derive(Clone, Copy)]
struct FoldPair {{
    from: u32,
    to: u32,
}}

/// Go `caseOrbit`: the simple-fold orbits `CaseRanges` cannot describe.
#[rustfmt::skip]
const CASE_ORBIT: &[FoldPair] = &[
{orbit_entries}
];

/// Applies Go `strings.ToUpper` simple-rune mappings without full-case expansion.
pub fn to_uppercase(value: &str) -> String {{
    if value.is_ascii() {{
        value.to_ascii_uppercase()
    }} else {{
        map_non_ascii::<UPPER_CASE, true>(value).into_owned()
    }}
}}

/// Applies Go `strings.ToLower` simple-rune mappings without full-case expansion.
pub fn to_lowercase(value: &str) -> String {{
    if value.is_ascii() {{
        value.to_ascii_lowercase()
    }} else {{
        map_non_ascii::<LOWER_CASE, true>(value).into_owned()
    }}
}}

/// Applies Go simple uppercase, borrowing the original text when unchanged.
#[inline]
pub fn to_uppercase_cow(value: &str) -> Cow<'_, str> {{
    map_string::<UPPER_CASE, true>(value)
}}

/// Applies Go simple lowercase, borrowing the original text when unchanged.
#[inline]
pub fn to_lowercase_cow(value: &str) -> Cow<'_, str> {{
    map_string::<LOWER_CASE, true>(value)
}}

/// Applies Go simple case mapping to decoded UTF-8, including literal
/// private-use code points that coincide with the internal raw-byte escapes.
#[inline]
pub fn utf8_to_case_cow<const UPPER: bool>(value: &str) -> Cow<'_, str> {{
    if UPPER {{
        map_string::<UPPER_CASE, false>(value)
    }} else {{
        map_string::<LOWER_CASE, false>(value)
    }}
}}

/// Applies Go's Unicode case mapping for one decoded scalar value.
#[inline]
pub fn simple_case_char<const UPPER: bool>(character: char) -> char {{
    map_character(character, if UPPER {{ UPPER_CASE }} else {{ LOWER_CASE }})
}}

#[inline]
fn map_string<const CASE: u8, const RAW_ESCAPES: bool>(value: &str) -> Cow<'_, str> {{
    let needs_mapping = |byte: u8| {{
        if CASE == UPPER_CASE {{
            byte.is_ascii_lowercase()
        }} else {{
            byte.is_ascii_uppercase()
        }}
    }};
    if value.len() < 16 && value.bytes().all(|byte| byte.is_ascii() && !needs_mapping(byte)) {{
        return Cow::Borrowed(value);
    }}
    // Go strings.ToUpper/ToLower handles ASCII without Unicode table searches.
    if value.is_ascii() {{
        let (blocks, tail) = value.as_bytes().as_chunks::<16>();
        let changed = value.len() < 16 || blocks.iter().any(|block| {{
            block.iter().fold(false, |changed, &byte| changed | needs_mapping(byte))
        }}) || tail.iter().copied().any(needs_mapping);
        return if !changed {{
            Cow::Borrowed(value)
        }} else if CASE == UPPER_CASE {{
            Cow::Owned(value.to_ascii_uppercase())
        }} else {{
            Cow::Owned(value.to_ascii_lowercase())
        }};
    }}
    map_non_ascii::<CASE, RAW_ESCAPES>(value)
}}

fn map_non_ascii<const CASE: u8, const RAW_ESCAPES: bool>(value: &str) -> Cow<'_, str> {{
    let Some((start, _)) = value.char_indices().find(|&(_, character)| {{
        (RAW_ESCAPES && character as u32 >= RAW_BYTE_ESCAPE_BASE + 0x80)
            || map_character(character, CASE) != character
    }}) else {{
        return Cow::Borrowed(value);
    }};
    let (mut output, start) = map_two_byte_prefix::<CASE>(value, start).unwrap_or_else(|| {{
        let mut output = String::with_capacity(value.len());
        output.push_str(&value[..start]);
        (output, start)
    }});
    let mut raw = Vec::new();
    for character in value[start..].chars() {{
        if RAW_ESCAPES && character as u32 >= RAW_BYTE_ESCAPE_BASE + 0x80 {{
            raw.push((character as u32 - RAW_BYTE_ESCAPE_BASE) as u8);
            continue;
        }}
        if !raw.is_empty() {{
            push_raw_bytes(&mut output, &mut raw);
        }}
        output.push(map_character(character, CASE));
    }}
    push_raw_bytes(&mut output, &mut raw);
    Cow::Owned(output)
}}

// Rewrite a run of two-byte UTF-8 scalars in place while their mapped
// lengths stay the same. The generic mapper resumes at the first other width.
fn map_two_byte_prefix<const CASE: u8>(value: &str, start: usize) -> Option<(String, usize)> {{
    let first = value.as_bytes()[start..].first_chunk::<16>()?;
    if !first.chunks_exact(2).all(|pair| pair[0] & 0xe0 == 0xc0) {{
        return None;
    }}
    let mut bytes = value.as_bytes().to_vec();
    let mut end = start;
    for pair in bytes[start..].chunks_exact_mut(2) {{
        if pair[0] & 0xe0 != 0xc0 {{
            break;
        }}
        // The input is valid UTF-8 and each preceding pair was a whole scalar.
        let code = (usize::from(pair[0] & 31) << 6) | usize::from(pair[1] & 63);
        let mapped = TWO_BYTE_MAPPINGS[usize::from(CASE)][code - 0x80];
        if !(0x80..0x800).contains(&mapped) {{
            break;
        }}
        pair[0] = 0xc0 | (mapped >> 6) as u8;
        pair[1] = 0x80 | (mapped & 63) as u8;
        end += 2;
    }}
    bytes.truncate(end);
    Some((String::from_utf8(bytes).expect("mapped complete UTF-8 pairs"), end))
}}

/// The character `tidb_hack::raw_bytes` carries Go string byte `b` (not part
/// of valid UTF-8) in is `U+10FF00 + b`, for `b` in `0x80..=0xFF`.
const RAW_BYTE_ESCAPE_BASE: u32 = 0x10FF00;

/// Go `strings.Map` over the bytes a run of raw-byte escapes stands for: a
/// byte that is not part of valid UTF-8 reads as `utf8.RuneError` and is
/// written as U+FFFD; a valid character (only one in the escape range is
/// ever escaped) has no case mapping and stays escaped.
fn push_raw_bytes(output: &mut String, raw: &mut Vec<u8>) {{
    for chunk in raw.utf8_chunks() {{
        for byte in chunk.valid().bytes() {{
            output.push(
                char::from_u32(RAW_BYTE_ESCAPE_BASE + u32::from(byte))
                    .expect("the raw-byte escapes are Unicode scalars"),
            );
        }}
        for _ in chunk.invalid() {{
            output.push(char::REPLACEMENT_CHARACTER);
        }}
    }}
    raw.clear();
}}

const PAGE_COUNT: usize = (CASE_RANGES[CASE_RANGES.len() - 1].hi as usize >> 8) + 1;

// Each page contains the CaseRanges that intersect its 256 code points.
// Empty pages and unmapped planes skip the range search entirely.
static CASE_PAGES: [[u16; 2]; PAGE_COUNT] = case_pages();

const fn case_pages() -> [[u16; 2]; PAGE_COUNT] {{
    assert!(CASE_RANGES.len() <= u16::MAX as usize);
    let mut result = [[0, 0]; PAGE_COUNT];
    let (mut low, mut high) = (0, 0);
    let mut page = 0;
    while page < PAGE_COUNT {{
        let start = (page as u32) << 8;
        let end = start + 255;
        while low < CASE_RANGES.len() && CASE_RANGES[low].hi < start {{
            low += 1;
        }}
        while high < CASE_RANGES.len() && CASE_RANGES[high].lo <= end {{
            high += 1;
        }}
        result[page] = [low as u16, high as u16];
        page += 1;
    }}
    result
}}

fn map_character(character: char, case: u8) -> char {{
    // Go unicode.ToUpper/ToLower keeps ASCII cheap inside mixed UTF-8 too.
    if character.is_ascii() {{
        return if case == UPPER_CASE {{
            character.to_ascii_uppercase()
        }} else {{
            character.to_ascii_lowercase()
        }};
    }}
    let codepoint = character as u32;
    let Some(&[lo, hi]) = CASE_PAGES.get((codepoint >> 8) as usize) else {{
        return character;
    }};
    if lo == hi {{
        return character;
    }}
    let mapped = if codepoint < 0x800 {{
        u32::from(TWO_BYTE_MAPPINGS[usize::from(case)][codepoint as usize - 0x80])
    }} else {{
        map_in_page(codepoint, case, lo, hi)
    }};
    char::from_u32(mapped).expect("Go CaseRanges must map to a Unicode scalar")
}}

// The 1,920 non-ASCII scalars encoded in two UTF-8 bytes need only 7.5 KiB
// for both cases. Longer encodings use the sparse Unicode page index.
static TWO_BYTE_MAPPINGS: [[u16; 0x780]; 2] = {{
    let mut tables = [[0; 0x780]; 2];
    let mut case = 0;
    while case < 2 {{
        let mut i = 0;
        while i < 0x780 {{
            let codepoint = 0x80 + i as u32;
            let [lo, hi] = CASE_PAGES[(codepoint >> 8) as usize];
            let mapped = map_in_page(codepoint, case as u8, lo, hi);
            assert!(mapped <= u16::MAX as u32);
            tables[case][i] = mapped as u16;
            i += 1;
        }}
        case += 1;
    }}
    tables
}};

const fn map_in_page(codepoint: u32, case: u8, low: u16, high: u16) -> u32 {{
    let (mut low, mut high) = (low as usize, high as usize);
    while low < high {{
        let middle = low + (high - low) / 2;
        let range = CASE_RANGES[middle];
        if codepoint < range.lo {{
            high = middle;
        }} else if codepoint > range.hi {{
            low = middle + 1;
        }} else {{
            let delta = if case == UPPER_CASE {{
                range.upper
            }} else {{
                range.lower
            }};
            return if delta == UPPER_LOWER {{
                range.lo + ((codepoint - range.lo) & !1 | (case & 1) as u32)
            }} else {{
                codepoint.wrapping_add_signed(delta)
            }};
        }}
    }}
    codepoint
}}

/// Go `strings.ToLower(left) == strings.ToLower(right)`: the comparison two
/// `ast.CIStr.L`s (or a `CIStr.L` and a lowered written name) make. Unlike
/// [`equal_fold`], `İ` names `i` and `ſ` does not name `s`.
pub fn lowercase_equal(left: &str, right: &str) -> bool {{
    compare_case(left, right, |left, right| {{
        map_character(left, LOWER_CASE) == map_character(right, LOWER_CASE)
    }})
}}

/// Go `unicode.SimpleFold`: the next rune after `character` in its
/// simple-fold orbit, wrapping around to the smallest.
pub fn simple_fold(character: char) -> char {{
    let codepoint = character as u32;
    if let Ok(index) = CASE_ORBIT.binary_search_by_key(&codepoint, |pair| pair.from) {{
        return char::from_u32(CASE_ORBIT[index].to).expect("Go caseOrbit holds Unicode scalars");
    }}
    // No folding specified: the orbit is the rune with its ToLower and
    // ToUpper.
    let lower = map_character(character, LOWER_CASE);
    if lower != character {{
        return lower;
    }}
    map_character(character, UPPER_CASE)
}}

/// Returns a hash-map key for Go `strings.EqualFold` equality. Each rune
/// maps to the smallest member of its SimpleFold orbit, lowercased for ASCII.
pub fn equal_fold_key(value: &str) -> Cow<'_, str> {{
    if value.is_ascii() {{
        return to_lowercase_cow(value);
    }}
    let mut key = String::with_capacity(value.len());
    let mut chars = value.chars();
    while !chars.as_str().is_empty() {{
        let rest = chars.as_str();
        if rest
            .as_bytes()
            .first_chunk::<32>()
            .is_some_and(|block| block.is_ascii())
        {{
            let start = key.len();
            key.push_str(&rest[..32]);
            key[start..].make_ascii_lowercase();
            chars = rest[32..].chars();
            continue;
        }}
        let mut c = next_go_rune(&mut chars).expect("nonempty input");
        if !c.is_ascii() {{
            loop {{
                let next = simple_fold(c);
                if next <= c {{
                    c = next;
                    break;
                }}
                c = next;
            }}
        }}
        key.push(c.to_ascii_lowercase());
    }}
    Cow::Owned(key)
}}

/// Go `strings.EqualFold`: equality under Unicode simple folding, which is
/// not `ToLower` equality (`ſ` folds with `s`, `İ` folds with nothing). A
/// byte that is not part of valid UTF-8 reads as `utf8.RuneError`.
pub fn equal_fold(left: &str, right: &str) -> bool {{
    compare_case(left, right, |left, right| {{
        let (small, large) = if left < right {{
            (left, right)
        }} else {{
            (right, left)
        }};
        if large.is_ascii() {{
            return small.eq_ignore_ascii_case(&large);
        }}
        // SimpleFold(x) returns the next equivalent rune > x or wraps
        // around to smaller values.
        let mut folded = simple_fold(small);
        while folded != small && folded < large {{
            folded = simple_fold(folded);
        }}
        folded == large
    }})
}}

fn compare_case(left: &str, right: &str, compare: impl Fn(char, char) -> bool) -> bool {{
    // As in Go EqualFold, compare the ASCII prefix without decoding the suffix.
    let mut prefix = 0;
    let (left_blocks, _) = left.as_bytes().as_chunks::<128>();
    let (right_blocks, _) = right.as_bytes().as_chunks::<128>();
    for (left, right) in left_blocks.iter().zip(right_blocks) {{
        if !left[0].eq_ignore_ascii_case(&right[0]) || !left.is_ascii() || !right.is_ascii() {{
            break;
        }}
        if !left.eq_ignore_ascii_case(right) {{
            return false;
        }}
        prefix += left.len();
    }}
    for (&left, &right) in left.as_bytes()[prefix..]
        .iter()
        .zip(&right.as_bytes()[prefix..])
    {{
        if !(left | right).is_ascii() {{
            break;
        }}
        if !left.eq_ignore_ascii_case(&right) {{
            return false;
        }}
        prefix += 1;
    }}
    let (left, right) = (&left[prefix..], &right[prefix..]);
    if left == right {{
        return true;
    }}

    let (mut left, mut right) = (left.chars(), right.chars());
    loop {{
        // An identifier can return to ASCII after a Unicode character.
        // Resume the block comparison without cutting through a Go rune.
        let (l, r) = (left.as_str(), right.as_str());
        if let (Some(a), Some(b)) = (
            l.as_bytes().first_chunk::<64>(),
            r.as_bytes().first_chunk::<64>(),
        ) {{
            if (a[0] | b[0]).is_ascii() && a.is_ascii() && b.is_ascii() {{
                if !a.eq_ignore_ascii_case(b) {{
                    return false;
                }}
                left = l[64..].chars();
                right = r[64..].chars();
                continue;
            }}
        }}
        match (next_go_rune(&mut left), next_go_rune(&mut right)) {{
            (Some(left), Some(right)) if left == right || compare(left, right) => {{}}
            (None, None) => return true,
            _ => return false,
        }}
    }}
}}

const FIRST_RAW_BYTE_ESCAPE: u32 = RAW_BYTE_ESCAPE_BASE + 0x80;

/// Decode the bytes represented by the carrier string, with Go's one-byte
/// advance on malformed UTF-8.
fn next_go_rune(chars: &mut std::str::Chars<'_>) -> Option<char> {{
    let character = chars.next()?;
    if (character as u32) < FIRST_RAW_BYTE_ESCAPE {{
        return Some(character);
    }}
    Some(decode_escaped_rune(character, chars))
}}

#[cold]
fn decode_escaped_rune(first: char, chars: &mut std::str::Chars<'_>) -> char {{
    let first = (first as u32 - RAW_BYTE_ESCAPE_BASE) as u8;
    let width = match first {{
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => return char::REPLACEMENT_CHARACTER,
    }};
    let mut bytes = [first, 0, 0, 0];
    let mut rest = chars.clone();
    for byte in &mut bytes[1..width] {{
        match rest.next() {{
            Some(character) if character as u32 >= FIRST_RAW_BYTE_ESCAPE => {{
                *byte = (character as u32 - RAW_BYTE_ESCAPE_BASE) as u8;
            }}
            _ => return char::REPLACEMENT_CHARACTER,
        }}
    }}
    match std::str::from_utf8(&bytes[..width]) {{
        Ok(rune) => {{
            *chars = rest;
            rune.chars().next().expect("decoded one rune")
        }}
        Err(_) => char::REPLACEMENT_CHARACTER,
    }}
}}
'''


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--go-root", type=Path)
    args = parser.parse_args()

    source = (go_root(args.go_root) / "src/unicode/tables.go").read_text(
        encoding="utf-8"
    )
    version, rows = parse_case_ranges(source)
    orbit = parse_case_orbit(source)
    generated = render(version, rows, orbit)
    oracle = render_oracle(version, rows)
    if args.check:
        for path, expected in ((OUTPUT, generated), (ORACLE, oracle)):
            if not path.is_file() or path.read_text(encoding="utf-8") != expected:
                print(
                    f"{path.relative_to(REPO_ROOT)} is stale; regenerate with "
                    "python3 rust/scripts/generate-go-simple-case.py",
                    file=sys.stderr,
                )
                return 1
        return 0

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(generated, encoding="utf-8")
    ORACLE.parent.mkdir(parents=True, exist_ok=True)
    ORACLE.write_text(oracle, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
