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

//! Complete registry from `pkg/parser/charset/charset.go`.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU8, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::OnceLock;
use tidb_goruntime::sync::Mutex;

use tidb_mysql::to_lowercase as go_simple_lowercase;

/// Serializes the tests that change the process-wide charset registry.
#[cfg(test)]
pub static REGISTRY_TEST_LOCK: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());

/// Trailing spaces are insignificant.
pub const PAD_SPACE: &str = "PAD SPACE";
/// Trailing spaces are significant.
pub const PAD_NONE: &str = "NO PAD";

/// Immutable charset/collation spelling. A built-in name is its enum value;
/// any other spelling is kept as written and shared across metadata clones.
#[derive(Clone)]
pub struct CharsetName(NameBacking);

#[derive(Clone)]
enum NameBacking {
    Charset(Charset),
    Collation(Collation),
    Shared(std::sync::Arc<Box<str>>),
    Empty,
}

impl Default for CharsetName {
    fn default() -> Self {
        Self(NameBacking::Empty)
    }
}

impl From<Charset> for CharsetName {
    fn from(charset: Charset) -> Self {
        Self(NameBacking::Charset(charset))
    }
}

impl From<Collation> for CharsetName {
    fn from(collation: Collation) -> Self {
        Self(NameBacking::Collation(collation))
    }
}

impl From<&str> for CharsetName {
    fn from(name: &str) -> Self {
        if name.is_empty() {
            return Self::default();
        }
        if let Some(charset) = exact_charset(name) {
            return charset.into();
        }
        if let Some(collation) = exact_new_collation(name) {
            return collation.into();
        }
        Self(NameBacking::Shared(std::sync::Arc::new(name.into())))
    }
}

impl From<&CharsetName> for CharsetName {
    fn from(name: &CharsetName) -> Self {
        name.clone()
    }
}

impl From<&String> for CharsetName {
    fn from(name: &String) -> Self {
        Self::from(name.as_str())
    }
}

impl CharsetName {
    /// The supported charset this spells, as [`Charset::from_name`] finds it.
    #[must_use]
    pub fn charset(&self) -> Option<Charset> {
        match &self.0 {
            NameBacking::Charset(charset) => Some(*charset),
            NameBacking::Empty => None,
            NameBacking::Collation(_) | NameBacking::Shared(_) => Charset::from_name(self),
        }
    }

    /// The collation this spells exactly, as [`exact_new_collation`] finds it.
    #[must_use]
    pub fn exact_collation(&self) -> Option<Collation> {
        match &self.0 {
            NameBacking::Collation(collation) => Some(*collation),
            NameBacking::Charset(_) | NameBacking::Shared(_) => exact_new_collation(self),
            NameBacking::Empty => None,
        }
    }
}

impl From<String> for CharsetName {
    fn from(name: String) -> Self {
        Self::from(name.as_str())
    }
}

impl std::ops::Deref for CharsetName {
    type Target = str;

    fn deref(&self) -> &str {
        match &self.0 {
            NameBacking::Charset(charset) => charset.name(),
            NameBacking::Collation(collation) => collation.name(),
            NameBacking::Shared(name) => name,
            NameBacking::Empty => "",
        }
    }
}

impl AsRef<str> for CharsetName {
    fn as_ref(&self) -> &str {
        self
    }
}

impl PartialEq for CharsetName {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        let left = self.as_ref();
        let right = other.as_ref();
        left.len() == right.len() && (left.as_ptr() == right.as_ptr() || left == right)
    }
}

impl Eq for CharsetName {}

impl PartialEq<str> for CharsetName {
    fn eq(&self, other: &str) -> bool {
        &**self == other
    }
}

impl PartialEq<&str> for CharsetName {
    fn eq(&self, other: &&str) -> bool {
        &**self == *other
    }
}

impl PartialEq<String> for CharsetName {
    fn eq(&self, other: &String) -> bool {
        &**self == other.as_str()
    }
}

impl std::hash::Hash for CharsetName {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(self.as_ref(), state);
    }
}

impl fmt::Debug for CharsetName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_ref(), f)
    }
}

impl fmt::Display for CharsetName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.as_ref(), f)
    }
}

/// The charset-name set exported by Go as `TiFlashSupportedCharsets`.
pub const TIFLASH_SUPPORTED_CHARSETS: &[&str] = &["utf8", "utf8mb4", "ascii", "latin1", "binary"];

/// A charset fully supported by TiDB's parser charset package.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Charset {
    /// MySQL's byte-oriented pseudo-character-set.
    Binary,
    /// Seven-bit ASCII.
    Ascii,
    /// TiDB's backward-compatible Latin-1 behavior.
    Latin1,
    /// Legacy three-byte UTF-8.
    Utf8,
    /// Four-byte UTF-8.
    Utf8Mb4,
    /// GBK/CP936.
    Gbk,
    /// GB18030-2022.
    Gb18030,
}

impl Charset {
    /// Returns the canonical registry name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Binary => "binary",
            Self::Ascii => "ascii",
            Self::Latin1 => "latin1",
            Self::Utf8 => "utf8",
            Self::Utf8Mb4 => "utf8mb4",
            Self::Gbk => "gbk",
            Self::Gb18030 => "gb18030",
        }
    }

    /// Resolves a supported name, including the `utf8mb3` alias.
    ///
    /// Case-insensitive without allocating: this sits on the per-row
    /// evaluation path (`ScalarFunction::derived_collation`), where Go reads
    /// an enum field and this used to build a lowered `String` per call.
    pub fn from_name(name: &str) -> Option<Self> {
        let eq = |canonical: &str| name.eq_ignore_ascii_case(canonical);
        if eq("binary") {
            Some(Self::Binary)
        } else if eq("ascii") {
            Some(Self::Ascii)
        } else if eq("latin1") {
            Some(Self::Latin1)
        } else if eq("utf8") || eq("utf8mb3") {
            Some(Self::Utf8)
        } else if eq("utf8mb4") {
            Some(Self::Utf8Mb4)
        } else if eq("gbk") {
            Some(Self::Gbk)
        } else if eq("gb18030") {
            Some(Self::Gb18030)
        } else {
            None
        }
    }

    /// Resolves a collation ID to a supported charset without copying its names.
    pub fn from_collation_id(id: i32) -> Option<Self> {
        if id == 46 {
            return Some(Self::Utf8Mb4);
        }
        let state = registry_state();
        if let Some(slot) = state.charset_ids.get(id as usize) {
            return CHARSET_TAGS
                .get(usize::from(slot.load(AtomicOrdering::Acquire)))
                .copied();
        }
        let guard = state.data.load();
        let collation = guard.collations_by_id.get(&id)?;
        Self::from_name(&collation.charset_name)
    }

    /// Returns the charset's maximum bytes per character, which is what turns
    /// a column's character length into its `CHARACTER_OCTET_LENGTH`.
    pub const fn maxlen(self) -> i64 {
        match self {
            Self::Binary | Self::Ascii | Self::Latin1 => 1,
            Self::Gbk => 2,
            Self::Utf8 => 3,
            Self::Utf8Mb4 | Self::Gb18030 => 4,
        }
    }

    /// Returns the parser package's default collation.
    pub fn default_collation(self) -> Collation {
        self.default_collation_in_mode(new_collation_enabled())
    }

    fn default_collation_in_mode(self, enabled: bool) -> Collation {
        match self {
            Self::Binary => Collation::Binary,
            Self::Ascii => Collation::AsciiBin,
            Self::Latin1 => Collation::Latin1Bin,
            Self::Utf8 => Collation::Utf8Bin,
            Self::Utf8Mb4 => Collation::Utf8Mb4Bin,
            Self::Gbk if enabled => Collation::GbkChineseCi,
            Self::Gbk => Collation::GbkBin,
            Self::Gb18030 if enabled => {
                Collation::Gb18030ChineseCi
            }
            Self::Gb18030 => Collation::Gb18030Bin,
        }
    }
}

impl fmt::Display for Charset {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name())
    }
}

/// Collations represented directly in shared typed metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Collation {
    /// Binary collation.
    Binary,
    /// ASCII binary collation.
    AsciiBin,
    /// Latin-1 binary collation.
    Latin1Bin,
    /// UTF-8 binary collation.
    Utf8Bin,
    /// UTF-8 general CI collation.
    Utf8GeneralCi,
    /// UTF-8 Unicode CI collation.
    Utf8UnicodeCi,
    /// UTF8MB4 binary collation.
    Utf8Mb4Bin,
    /// UTF8MB4 general CI collation.
    Utf8Mb4GeneralCi,
    /// UTF8MB4 Unicode CI collation.
    Utf8Mb4UnicodeCi,
    /// UTF8MB4 Unicode 9.0 accent-insensitive/case-insensitive collation.
    Utf8Mb40900AiCi,
    /// UTF8MB4 Unicode 9.0 binary collation.
    Utf8Mb40900Bin,
    /// TiDB's reserved pinyin collation stub.
    Utf8Mb4ZhPinyinTiDbAsCs,
    /// GBK binary collation.
    GbkBin,
    /// GBK Chinese case-insensitive collation.
    GbkChineseCi,
    /// GB18030 binary collation.
    Gb18030Bin,
    /// GB18030 Chinese case-insensitive collation.
    Gb18030ChineseCi,
}

impl Collation {
    /// TiDB's default collation.
    pub const DEFAULT: Self = Self::Utf8Mb4Bin;

    /// Returns the source parser registry ID.
    pub const fn id(self) -> i32 {
        match self {
            Self::Binary => 63,
            Self::AsciiBin => 65,
            Self::Latin1Bin => 47,
            Self::Utf8Bin => 83,
            Self::Utf8GeneralCi => 33,
            Self::Utf8UnicodeCi => 192,
            Self::Utf8Mb4Bin => 46,
            Self::Utf8Mb4GeneralCi => 45,
            Self::Utf8Mb4UnicodeCi => 224,
            Self::Utf8Mb40900AiCi => 255,
            Self::Utf8Mb40900Bin => 309,
            Self::Utf8Mb4ZhPinyinTiDbAsCs => 2048,
            Self::GbkBin => 87,
            Self::GbkChineseCi => 28,
            Self::Gb18030Bin => 249,
            Self::Gb18030ChineseCi => 248,
        }
    }

    /// Returns the canonical name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Binary => "binary",
            Self::AsciiBin => "ascii_bin",
            Self::Latin1Bin => "latin1_bin",
            Self::Utf8Bin => "utf8_bin",
            Self::Utf8GeneralCi => "utf8_general_ci",
            Self::Utf8UnicodeCi => "utf8_unicode_ci",
            Self::Utf8Mb4Bin => "utf8mb4_bin",
            Self::Utf8Mb4GeneralCi => "utf8mb4_general_ci",
            Self::Utf8Mb4UnicodeCi => "utf8mb4_unicode_ci",
            Self::Utf8Mb40900AiCi => "utf8mb4_0900_ai_ci",
            Self::Utf8Mb40900Bin => "utf8mb4_0900_bin",
            Self::Utf8Mb4ZhPinyinTiDbAsCs => "utf8mb4_zh_pinyin_tidb_as_cs",
            Self::GbkBin => "gbk_bin",
            Self::GbkChineseCi => "gbk_chinese_ci",
            Self::Gb18030Bin => "gb18030_bin",
            Self::Gb18030ChineseCi => "gb18030_chinese_ci",
        }
    }

    /// Returns the owning supported charset.
    pub const fn charset(self) -> Charset {
        match self {
            Self::Binary => Charset::Binary,
            Self::AsciiBin => Charset::Ascii,
            Self::Latin1Bin => Charset::Latin1,
            Self::Utf8Bin | Self::Utf8GeneralCi | Self::Utf8UnicodeCi => Charset::Utf8,
            Self::Utf8Mb4Bin
            | Self::Utf8Mb4GeneralCi
            | Self::Utf8Mb4UnicodeCi
            | Self::Utf8Mb40900AiCi
            | Self::Utf8Mb40900Bin
            | Self::Utf8Mb4ZhPinyinTiDbAsCs => Charset::Utf8Mb4,
            Self::GbkBin | Self::GbkChineseCi => Charset::Gbk,
            Self::Gb18030Bin | Self::Gb18030ChineseCi => Charset::Gb18030,
        }
    }

    /// Resolves a typed collation, including UTF8MB3 aliases.
    ///
    /// Case-insensitive without a heap allocation: this sits on the per-row
    /// evaluation path (`ScalarFunction::derived_collation`), where Go reads
    /// its collator from an enum and this used to build a lowered `String`
    /// per call. The name folds into a stack buffer instead; names longer
    /// than any registry entry cannot match and fall through unchanged.
    pub fn from_name(name: &str) -> Option<Self> {
        const MAX_COLLATION_NAME_LEN: usize = 64;
        let mut fold_buf = [0u8; MAX_COLLATION_NAME_LEN];
        let lowered = match try_lower_ascii_into(name, &mut fold_buf) {
            Some(folded) => folded,
            None => {
                // Longer than every canonical name: no arm can match either
                // way, so the unfolded name behaves identically.
                name
            }
        };
        match utf8_alias(lowered) {
            "binary" => Some(Self::Binary),
            "ascii_bin" => Some(Self::AsciiBin),
            "latin1_bin" => Some(Self::Latin1Bin),
            "utf8_bin" => Some(Self::Utf8Bin),
            "utf8_general_ci" => Some(Self::Utf8GeneralCi),
            "utf8_unicode_ci" => Some(Self::Utf8UnicodeCi),
            "utf8mb4_bin" => Some(Self::Utf8Mb4Bin),
            "utf8mb4_general_ci" => Some(Self::Utf8Mb4GeneralCi),
            "utf8mb4_unicode_ci" => Some(Self::Utf8Mb4UnicodeCi),
            "utf8mb4_0900_ai_ci" => Some(Self::Utf8Mb40900AiCi),
            "utf8mb4_0900_bin" => Some(Self::Utf8Mb40900Bin),
            "utf8mb4_zh_pinyin_tidb_as_cs" => Some(Self::Utf8Mb4ZhPinyinTiDbAsCs),
            "gbk_bin" => Some(Self::GbkBin),
            "gbk_chinese_ci" => Some(Self::GbkChineseCi),
            "gb18030_bin" => Some(Self::Gb18030Bin),
            "gb18030_chinese_ci" => Some(Self::Gb18030ChineseCi),
            _ => None,
        }
    }
}

impl fmt::Display for Collation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name())
    }
}

/// Full charset metadata, including custom parser registrations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CharsetInfo {
    /// Canonical name.
    pub name: String,
    /// Default collation name.
    pub default_collation: String,
    /// Collations keyed by canonical name.
    pub collations: HashMap<String, CollationInfo>,
    /// Human-readable MySQL description.
    pub description: String,
    /// Maximum encoded bytes per character.
    pub maxlen: usize,
}

/// Full collation metadata from MySQL's registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollationInfo {
    /// Numeric collation ID.
    pub id: i32,
    /// Owning charset name.
    pub charset_name: String,
    /// Canonical collation name.
    pub name: String,
    /// Whether this row is the source table's default.
    pub is_default: bool,
    /// Source sort length.
    pub sortlen: usize,
    /// `PAD SPACE` or `NO PAD`.
    pub pad_attribute: String,
}

/// Registry lookup error with source-compatible text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CharsetError {
    /// Name exists in MySQL's table but TiDB does not support it.
    UnsupportedCharset(String),
    /// Name is absent from MySQL's table.
    UnknownCharset(String),
    /// Collation name is unknown.
    UnknownCollation(String),
    /// Collation ID is unknown.
    UnknownCollationId(i32),
}

impl fmt::Display for CharsetError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedCharset(name) => write!(formatter, "Unsupported charset {name}"),
            Self::UnknownCharset(name) => write!(formatter, "Unknown charset {name}"),
            Self::UnknownCollation(name) => {
                write!(formatter, "[ddl:1273]Unknown collation: '{name}'")
            }
            Self::UnknownCollationId(id) => write!(formatter, "Unknown collation id {id}"),
        }
    }
}

impl std::error::Error for CharsetError {}

pub(crate) struct StaticCharsetInfo {
    name: &'static str,
    default_collation: &'static str,
    description: &'static str,
    maxlen: usize,
}

pub(crate) struct StaticCollationInfo {
    id: i32,
    charset: &'static str,
    name: &'static str,
    is_default: bool,
    sortlen: usize,
    pad_space: bool,
}

#[allow(dead_code)]
pub(crate) struct CaseRange {
    pub(crate) lo: u32,
    pub(crate) hi: u32,
    pub(crate) upper: i32,
    pub(crate) lower: i32,
    pub(crate) title: i32,
}

include!("charset_data.rs");

#[derive(Clone)]
struct Registry {
    supported: HashMap<String, CharsetInfo>,
    known: HashMap<String, CharsetInfo>,
    collations_by_id: HashMap<i32, CollationInfo>,
    collations_by_name: HashMap<String, CollationInfo>,
    supported_collations: Vec<CollationInfo>,
}

fn blank_charset(name: &str, default: &str, description: &str, maxlen: usize) -> CharsetInfo {
    CharsetInfo {
        name: name.to_owned(),
        default_collation: default.to_owned(),
        collations: HashMap::new(),
        description: description.to_owned(),
        maxlen,
    }
}

impl Registry {
    fn source() -> Self {
        let known = KNOWN_CHARSETS
            .iter()
            .map(|row| {
                (
                    row.name.to_owned(),
                    blank_charset(row.name, row.default_collation, row.description, row.maxlen),
                )
            })
            .collect();
        let mut registry = Self {
            supported: HashMap::new(),
            known,
            collations_by_id: HashMap::new(),
            collations_by_name: HashMap::new(),
            supported_collations: Vec::new(),
        };
        for (name, default, description, maxlen) in [
            ("utf8", "utf8_bin", "UTF-8 Unicode", 3),
            ("utf8mb4", "utf8mb4_bin", "UTF-8 Unicode", 4),
            ("ascii", "ascii_bin", "US ASCII", 1),
            ("latin1", "latin1_bin", "Latin1", 1),
            ("binary", "binary", "binary", 1),
            ("gbk", "gbk_bin", "Chinese Internal Code Specification", 2),
            (
                "gb18030",
                "gb18030_bin",
                "China National Standard GB18030",
                4,
            ),
        ] {
            registry.supported.insert(
                name.to_owned(),
                blank_charset(name, default, description, maxlen),
            );
        }
        for row in ALL_COLLATIONS {
            registry.add_collation(CollationInfo {
                id: row.id,
                charset_name: row.charset.to_owned(),
                name: row.name.to_owned(),
                is_default: row.is_default,
                sortlen: row.sortlen,
                pad_attribute: if row.pad_space { PAD_SPACE } else { PAD_NONE }.to_owned(),
            });
        }
        // Go's `collate` package init runs `switchDefaultCollation(
        // NewCollationEnabled())` (`util/collate/charset.go:20-32`) before any
        // consumer reads a default, flipping the Chinese charsets' defaults
        // between the `_bin` and `_chinese_ci` spellings. The static tables
        // above are Go's DISABLED-state source; production runs with the new
        // collations enabled, so apply the same switch here.
        apply_new_collation_defaults(
            &mut registry,
            new_collation_enabled(),
        );
        registry
    }

    fn add_collation(&mut self, collation: CollationInfo) {
        self.collations_by_id
            .insert(collation.id, collation.clone());
        self.collations_by_name
            .insert(collation.name.clone(), collation.clone());
        if matches!(
            collation.name.as_str(),
            "utf8_bin"
                | "utf8mb4_bin"
                | "ascii_bin"
                | "latin1_bin"
                | "binary"
                | "gbk_bin"
                | "gb18030_bin"
        ) {
            self.supported_collations.push(collation.clone());
        }
        if let Some(charset) = self.supported.get_mut(&collation.charset_name) {
            charset
                .collations
                .insert(collation.name.clone(), collation.clone());
        }
        if let Some(charset) = self.known.get_mut(&collation.charset_name) {
            charset.collations.insert(collation.name.clone(), collation);
        }
    }
}

// The built-in collation IDs fit through 2048. Custom IDs outside this
// range use the registry. The table only resolves supported charset enums.
const CHARSET_ID_SLOTS: usize = 2049;
const CHARSET_TAGS: [Charset; 7] = [
    Charset::Binary,
    Charset::Ascii,
    Charset::Latin1,
    Charset::Utf8,
    Charset::Utf8Mb4,
    Charset::Gbk,
    Charset::Gb18030,
];

fn charset_tag(name: &str) -> u8 {
    Charset::from_name(name)
        .and_then(|charset| CHARSET_TAGS.iter().position(|&tag| tag == charset))
        .map_or(u8::MAX, |tag| tag as u8)
}

struct RegistryState {
    /// The registry as of its last change. Every statement reads it (a
    /// column's charset or collation by ID or name), so a reader loads the
    /// current image without writing a shared count, as Go reads its maps;
    /// the rare writers (bootstrap, the new-collation switch, tests) copy,
    /// change and store it under `writer`.
    data: arc_swap::ArcSwap<Registry>,
    writer: Mutex<()>,
    charset_ids: [AtomicU8; CHARSET_ID_SLOTS],
    builtin_widths: [AtomicUsize; CHARSET_TAGS.len()],
    // A built-in default can be the legacy default (0), new default (1),
    // or a custom/missing registration requiring the map (2).
    builtin_defaults: [AtomicU8; CHARSET_TAGS.len()],
    // A set bit means the registered charset or ID differs from the typed row.
    changed_collation_names: AtomicU16,
}

impl RegistryState {
    fn set_builtin_charset(&self, name: &str, width: usize, default: Option<&str>) {
        // Registration stores the exact key. An uppercase spelling or
        // utf8mb3 alias must not replace the canonical registry entry.
        if let Some(tag) = Charset::from_name(name).filter(|tag| tag.name() == name) {
            self.builtin_widths[tag as usize].store(width, AtomicOrdering::Release);
            self.builtin_defaults[tag as usize].store(default_mode(tag, default), AtomicOrdering::Release);
        }
    }
}

fn default_mode(tag: Charset, default: Option<&str>) -> u8 {
    if default == Some(tag.default_collation_in_mode(false).name()) {
        0
    } else if default == Some(tag.default_collation_in_mode(true).name()) {
        1
    } else {
        2
    }
}

fn registry_state() -> &'static RegistryState {
    static REGISTRY: OnceLock<RegistryState> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let registry = Registry::source();
        let charset_ids = [const { AtomicU8::new(u8::MAX) }; CHARSET_ID_SLOTS];
        for collation in registry.collations_by_id.values() {
            if let Some(slot) = charset_ids.get(collation.id as usize) {
                slot.store(charset_tag(&collation.charset_name), AtomicOrdering::Relaxed);
            }
        }
        let builtin_widths = [const { AtomicUsize::new(usize::MAX) }; CHARSET_TAGS.len()];
        let builtin_defaults = [const { AtomicU8::new(2) }; CHARSET_TAGS.len()];
        for tag in CHARSET_TAGS {
            let default = &registry.supported[tag.name()].default_collation;
            builtin_defaults[tag as usize].store(default_mode(tag, Some(default)), AtomicOrdering::Relaxed);
            builtin_widths[tag as usize].store(registry.supported[tag.name()].maxlen, AtomicOrdering::Relaxed);
        }
        RegistryState {
            builtin_defaults,
            changed_collation_names: Default::default(),
            builtin_widths,
            data: arc_swap::ArcSwap::from_pointee(registry),
            writer: Mutex::new(()),
            charset_ids,
        }
    })
}

fn registry() -> &'static arc_swap::ArcSwap<Registry> {
    &registry_state().data
}

impl RegistryState {
    /// Changes the registry: a copy, changed by `change`, replaces it.
    fn update<R>(&self, change: impl FnOnce(&mut Registry) -> R) -> R {
        let _writer = self.writer.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut next = Registry::clone(&self.data.load());
        let result = change(&mut next);
        self.data.store(std::sync::Arc::new(next));
        result
    }
}

// Go initializes this to enabled in `pkg/util/collate.init`; bootstrap later
// replaces it with the cluster's persisted compatibility setting.
static NEW_COLLATION_ENABLED: AtomicBool = AtomicBool::new(true);

/// Go `collate.NewCollationEnabled()`: whether new collations are enabled,
/// which also picks the Chinese charsets' default collations.
pub fn new_collation_enabled() -> bool {
    NEW_COLLATION_ENABLED.load(AtomicOrdering::SeqCst)
}

/// Go `collate.SetNewCollationEnabledForTest` and its
/// `switchDefaultCollation`. Callers must serialize changes.
pub fn set_new_collation_enabled_for_test(enabled: bool) {
    set_new_collation_defaults(enabled);
    NEW_COLLATION_ENABLED.store(enabled, AtomicOrdering::SeqCst);
}

fn set_new_collation_defaults(enabled: bool) {
    let state = registry_state();
    state.update(|registry| {
        apply_new_collation_defaults(registry, enabled);
        for tag in [Charset::Gbk, Charset::Gb18030] {
            if registry.supported.contains_key(tag.name()) {
                state.builtin_defaults[tag as usize].store(u8::from(enabled), AtomicOrdering::Release);
            }
        }
    });
}

/// Source `collate.switchDefaultCollation`: the Chinese charsets' default
/// collation follows the new-collation flag, and nothing else in the registry
/// moves with it.
fn apply_new_collation_defaults(guard: &mut Registry, enabled: bool) {
    for (charset_name, binary, chinese_ci) in [
        ("gbk", "gbk_bin", "gbk_chinese_ci"),
        ("gb18030", "gb18030_bin", "gb18030_chinese_ci"),
    ] {
        let default = if enabled { chinese_ci } else { binary };
        if let Some(charset) = guard.supported.get_mut(charset_name) {
            charset.default_collation = default.to_owned();
            for collation in charset.collations.values_mut() {
                collation.is_default = collation.name == default;
            }
        }
        if let Some(charset) = guard.known.get_mut(charset_name) {
            charset.default_collation = default.to_owned();
            for collation in charset.collations.values_mut() {
                collation.is_default = collation.name == default;
            }
        }
        for collation in guard.collations_by_name.values_mut() {
            if collation.charset_name == charset_name {
                collation.is_default = collation.name == default;
            }
        }
        for collation in guard.collations_by_id.values_mut() {
            if collation.charset_name == charset_name {
                collation.is_default = collation.name == default;
            }
        }
        for collation in &mut guard.supported_collations {
            if collation.charset_name == charset_name {
                collation.is_default = collation.name == default;
            }
        }
    }
}

/// Folds `name` into `buf` with Go's ASCII-only lowercasing and returns the
/// folded slice, or `None` when the name does not fit. Non-ASCII bytes pass
/// through untouched, so a valid UTF-8 input stays valid UTF-8.
fn try_lower_ascii_into<'a>(name: &'a str, buf: &'a mut [u8]) -> Option<&'a str> {
    if name.len() > buf.len() {
        return None;
    }
    for (out, byte) in buf.iter_mut().zip(name.as_bytes()) {
        *out = byte.to_ascii_lowercase();
    }
    std::str::from_utf8(&buf[..name.len()]).ok()
}

fn utf8_alias(name: &str) -> &str {
    match name {
        "utf8mb3_bin" => "utf8_bin",
        "utf8mb3_unicode_ci" => "utf8_unicode_ci",
        "utf8mb3_general_ci" => "utf8_general_ci",
        _ => name,
    }
}

/// Returns all supported charsets sorted by name.
pub fn get_supported_charsets() -> Vec<CharsetInfo> {
    let guard = registry().load();
    let mut result: Vec<_> = guard.supported.values().cloned().collect();
    result.sort_by(|left, right| left.name.cmp(&right.name));
    result
}

/// Returns the source-ordered supported collation list.
pub fn get_supported_collations() -> Vec<CollationInfo> {
    registry()
        .load()
        .supported_collations
        .clone()
}

/// Checks a supported charset/collation pair.
pub fn valid_charset_and_collation(charset: &str, collation: &str) -> bool {
    let charset = if charset.is_empty() || charset.eq_ignore_ascii_case("utf8mb3") {
        "utf8"
    } else {
        charset
    };
    with_charset_info(charset, |info| {
        collation.is_empty()
            || info
                .collations
                .contains_key(utf8_alias(&lookup_name(collation)))
    })
    .unwrap_or(false)
}

/// Returns the legacy parser default; GBK and GB18030 are deliberately absent.
pub fn get_default_collation_legacy(charset: &str) -> Result<String, CharsetError> {
    let lower = go_simple_lowercase(charset);
    match lower.as_str() {
        "utf8mb3" => get_default_collation("utf8"),
        "utf8" | "utf8mb4" | "ascii" | "latin1" | "binary" => get_default_collation(&lower),
        _ => Err(CharsetError::UnknownCharset(charset.to_owned())),
    }
}

/// Returns a supported charset's default collation.
pub fn get_default_collation(charset: &str) -> Result<String, CharsetError> {
    default_collation_name(charset).map(Cow::into_owned)
}

/// Returns the current registered default, borrowing a built-in name when possible.
pub fn default_collation_name(charset: &str) -> Result<Cow<'static, str>, CharsetError> {
    if let Some((_, default)) = builtin_charset_names(charset) {
        return Ok(Cow::Borrowed(default));
    }
    with_charset_info(charset, |info| Cow::Owned(info.default_collation.clone()))
}

/// Returns TiDB's default charset and collation.
pub const fn get_default_charset_and_collate() -> (&'static str, &'static str) {
    ("utf8mb4", "utf8mb4_bin")
}

/// Returns whether the live registry supports this charset, case-insensitively.
#[must_use]
pub fn charset_known(name: &str) -> bool {
    with_charset_info(name, |_| ()).is_ok()
}

/// Looks up supported charset information and distinguishes unsupported names.
pub fn get_charset_info(charset: &str) -> Result<CharsetInfo, CharsetError> {
    with_charset_info(charset, Clone::clone)
}

/// Returns the registered canonical name and default collation together.
pub fn charset_names(name: &str) -> Result<(Cow<'static, str>, Cow<'static, str>), CharsetError> {
    if let Some((charset, default)) = builtin_charset_names(name) {
        return Ok((Cow::Borrowed(charset), Cow::Borrowed(default)));
    }
    with_charset_info(name, |info| {
        (Cow::Owned(info.name.clone()), Cow::Owned(info.default_collation.clone()))
    })
}

fn builtin_charset_names(name: &str) -> Option<(&'static str, &'static str)> {
    let tag = Charset::from_name(name)?;
    let mode = registry_state().builtin_defaults[tag as usize].load(AtomicOrdering::Acquire);
    (mode <= 1).then(|| (tag.name(), tag.default_collation_in_mode(mode == 1).name()))
}

/// Returns the typed collation when its registered ID and names still match
/// the built-in definition. Other spellings and overrides use normal lookup.
pub fn builtin_collation_by_name(name: &str) -> Option<Collation> {
    let tag = exact_new_collation(name)?;
    let changed = registry_state().changed_collation_names.load(AtomicOrdering::Acquire);
    (changed & (1 << tag as usize) == 0).then_some(tag)
}

/// Reads the maximum byte width without cloning the charset's collations.
pub fn get_charset_maxlen(charset: &str) -> Result<usize, CharsetError> {
    if let Some(tag) = Charset::from_name(charset) {
        let width = registry_state().builtin_widths[tag as usize].load(AtomicOrdering::Acquire);
        if width != usize::MAX {
            return Ok(width);
        }
    }
    with_charset_info(charset, |info| info.maxlen)
}

// Most lookup keys already have their canonical ASCII spelling.
fn lookup_name(name: &str) -> Cow<'_, str> {
    if name
        .bytes()
        .all(|b| b.is_ascii() && !b.is_ascii_uppercase())
    {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(go_simple_lowercase(name))
    }
}

fn with_charset_info<T>(
    charset: &str,
    read: impl FnOnce(&CharsetInfo) -> T,
) -> Result<T, CharsetError> {
    let canonical = if let Some(known) = Charset::from_name(charset) {
        Cow::Borrowed(known.name())
    } else {
        lookup_name(charset)
    };
    let guard = registry().load();
    if let Some(info) = guard.supported.get(canonical.as_ref()) {
        return Ok(read(info));
    }
    if guard.known.contains_key(canonical.as_ref()) {
        return Err(CharsetError::UnsupportedCharset(charset.to_owned()));
    }
    Err(CharsetError::UnknownCharset(charset.to_owned()))
}

/// Looks up a collation ID, returning TiDB defaults alongside an error when unknown.
pub fn get_charset_info_by_id(id: i32) -> (String, String, Option<CharsetError>) {
    if id == 46 {
        return ("utf8mb4".to_owned(), "utf8mb4_bin".to_owned(), None);
    }
    if let Some(collation) = registry()
        .load()
        .collations_by_id
        .get(&id)
        .cloned()
    {
        return (collation.charset_name, collation.name, None);
    }
    (
        "utf8mb4".to_owned(),
        "utf8mb4_bin".to_owned(),
        Some(CharsetError::UnknownCollationId(id)),
    )
}

/// Go `GetCharsetInfo(cs)`'s charset name when it returns a charset: a
/// supported one, or a known one it also reports as unsupported (`cs, _ :=`,
/// as the lexer's `_charset` introducer reads it). `utf8mb3` is `utf8`.
#[must_use]
pub fn known_charset_name(cs: &str) -> Option<&'static str> {
    let lower = go_simple_lowercase(cs);
    let lower = if lower == "utf8mb3" { "utf8" } else { lower.as_str() };
    KNOWN_CHARSETS.iter().find(|charset| charset.name == lower).map(|charset| charset.name)
}

/// Go `GetCollationByName(name)`'s collation name when it finds one, over
/// every collation Go declares (`collationsNameMap`).
#[must_use]
pub fn collation_name(name: &str) -> Option<&'static str> {
    static NAMES: OnceLock<HashSet<&'static str>> = OnceLock::new();
    let names = NAMES.get_or_init(|| ALL_COLLATIONS.iter().map(|row| row.name).collect());
    names.get(utf8_alias(&lookup_name(name))).copied()
}

/// Looks up any registered collation name.
pub fn get_collation_by_name(name: &str) -> Result<CollationInfo, CharsetError> {
    with_collation_by_name(name, CollationInfo::clone)
        .ok_or_else(|| CharsetError::UnknownCollation(name.to_owned()))
}

/// Looks up the ID of a registered collation without copying its metadata.
#[must_use]
pub fn get_collation_id_by_name(name: &str) -> Option<i32> {
    with_collation_by_name(name, |collation| collation.id)
}

fn with_collation_by_name<T>(name: &str, read: impl FnOnce(&CollationInfo) -> T) -> Option<T> {
    let name = lookup_name(name);
    registry()
        .load()
        .collations_by_name
        .get(utf8_alias(&name))
        .map(read)
}

/// Go `newCollatorIDMap`'s keys (`pkg/util/collate/collate.go`): the
/// collations that carry a new-collation implementation. With the new
/// collation framework enabled, `GetCollationByName` refuses every other
/// collation with 1273 `Unsupported collation when new collation is enabled`.
const NEW_COLLATION_SUPPORTED: &[&str] = &[
    "binary",
    "ascii_bin",
    "latin1_bin",
    "utf8mb4_bin",
    "utf8_bin",
    "utf8mb4_0900_bin",
    "utf8mb4_general_ci",
    "utf8_general_ci",
    "utf8mb4_unicode_ci",
    "utf8mb4_0900_ai_ci",
    "utf8_unicode_ci",
    "utf8mb4_zh_pinyin_tidb_as_cs",
    "gbk_bin",
    "gbk_chinese_ci",
    "gb18030_bin",
    "gb18030_chinese_ci",
];

/// Whether the named collation carries a new-collation implementation (go
/// `collate.GetCollationByName`'s `newCollatorIDMap` membership check).
#[must_use]
pub fn is_new_collation_supported(name: &str) -> bool {
    NEW_COLLATION_SUPPORTED
        .iter()
        .any(|supported| supported.eq_ignore_ascii_case(name))
}

/// Looks up any registered collation ID.
pub fn get_collation_by_id(id: i32) -> Result<CollationInfo, CharsetError> {
    registry()
        .load()
        .collations_by_id
        .get(&id)
        .cloned()
        .ok_or(CharsetError::UnknownCollationId(id))
}

/// Adds a custom supported charset.
pub fn add_charset(charset: CharsetInfo) {
    let state = registry_state();
    state.update(|registry| {
        state.set_builtin_charset(&charset.name, charset.maxlen, Some(&charset.default_collation));
        registry.supported.insert(charset.name.clone(), charset);
    });
}

/// Removes a custom supported charset.
pub fn remove_charset(name: &str) {
    let state = registry_state();
    let bounds_panic = state.update(|registry| {
        registry.supported.remove(name);
        state.set_builtin_charset(name, usize::MAX, None);
        // Preserve both the source's name comparison and its range-over-original-
        // length mutation behavior exactly.
        let original_len = registry.supported_collations.len();
        for index in 0..original_len {
            if index >= registry.supported_collations.len() {
                return Some((index, registry.supported_collations.len()));
            }
            if registry.supported_collations[index].name == name {
                registry.supported_collations.remove(index);
            }
        }
        None
    });
    if let Some((index, len)) = bounds_panic {
        panic!("runtime error: index out of range [{index}] with length {len}");
    }
}

/// Adds a collation to every applicable registry view.
pub fn add_collation(collation: CollationInfo) {
    let state = registry_state();
    let slot = state.charset_ids.get(collation.id as usize);
    let tag = charset_tag(&collation.charset_name);
    state.update(|registry| {
        if let Some(builtin) = exact_new_collation(&collation.name) {
            let bit = 1 << builtin as usize;
            if builtin.id() == collation.id && builtin.charset().name() == collation.charset_name {
                state.changed_collation_names.fetch_and(!bit, AtomicOrdering::Release);
            } else {
                state.changed_collation_names.fetch_or(bit, AtomicOrdering::Release);
            }
        }
        registry.add_collation(collation);
        if let Some(slot) = slot {
            slot.store(tag, AtomicOrdering::Release);
        }
    });
}

/// Appends a collation to the supported list.
pub fn add_supported_collation(collation: CollationInfo) {
    registry_state().update(|registry| registry.supported_collations.push(collation));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every statement looks columns' charsets and collations up: the
    /// lookups take no lock (a shared reader count every core would write),
    /// as Go reads its charset maps.
    #[test]
    fn charset_and_collation_lookups_take_no_lock() {
        let _ = get_collation_by_id(46);
        let before = tidb_goruntime::lock_count::thread_locks();
        for _ in 0..10 {
            let _ = get_charset_info_by_id(45);
            let _ = get_collation_id_by_name("utf8mb4_general_ci");
            let _ = get_collation_by_id(63);
            let _ = get_charset_info("utf8mb4");
        }
        assert_eq!(tidb_goruntime::lock_count::thread_locks() - before, 0);
    }

    #[test]
    fn enabled_registry_defaults_and_full_inventory() {
        let _guard = REGISTRY_TEST_LOCK
            .lock()
            .expect("charset test lock poisoned");
        // New collations are ENABLED: the Chinese charsets' defaults are the
        // `_chinese_ci` spellings (Go switchDefaultCollation(true); live
        // master SHOW CHARSET prints gbk_chinese_ci / gb18030_chinese_ci).
        assert_eq!(get_default_collation("gbk").unwrap(), "gbk_chinese_ci");
        assert_eq!(
            get_default_collation("gb18030").unwrap(),
            "gb18030_chinese_ci"
        );
        for row in ALL_COLLATIONS {
            assert_eq!(get_collation_by_name(row.name).unwrap().id, row.id);
            assert_eq!(get_collation_id_by_name(row.name), Some(row.id));
        }
        assert_eq!(get_collation_id_by_name("UTF8MB3_BIN"), Some(83));
        assert_eq!(get_collation_id_by_name("not_a_collation"), None);
    }

    #[test]
    fn charset_names_and_width_track_registry_changes_and_aliases() {
        let _guard = REGISTRY_TEST_LOCK.lock().unwrap();
        let original = get_charset_info("utf8").unwrap();
        let mut replacement = original.clone();
        replacement.maxlen = 8;
        replacement.default_collation = "utf8_custom".to_owned();
        add_charset(replacement.clone());
        assert_eq!(get_charset_maxlen("UTF8MB3"), Ok(8));
        assert_eq!(charset_names("UTF8MB3").unwrap().1, "utf8_custom");

        replacement.name = "UTF8".to_owned();
        replacement.maxlen = 16;
        add_charset(replacement);
        assert_eq!(get_charset_maxlen("UTF8"), Ok(8));
        remove_charset("UTF8");

        remove_charset("utf8");
        assert!(charset_names("utf8mb3").is_err());
        assert_eq!(
            get_charset_maxlen("utf8mb3"),
            Err(CharsetError::UnsupportedCharset("utf8mb3".to_owned()))
        );
        add_charset(original);
        assert_eq!(get_charset_maxlen("utf8mb3"), Ok(3));
        assert_eq!(charset_names("UTF8MB3").unwrap().1, "utf8_bin");
    }

    #[test]
    fn charset_lookup_tracks_builtin_and_custom_collation_ids() {
        let _guard = REGISTRY_TEST_LOCK.lock().unwrap();
        for row in ALL_COLLATIONS {
            let (name, _, error) = get_charset_info_by_id(row.id);
            assert!(error.is_none(), "id {}", row.id);
            assert_eq!(Charset::from_collation_id(row.id), Charset::from_name(&name));
        }
        for id in [2000, 50_000] {
            assert_eq!(Charset::from_collation_id(id), None);
            for (name, charset) in [
                ("GBK", Some(Charset::Gbk)),
                ("ascii", Some(Charset::Ascii)),
                ("unsupported", None),
            ] {
                add_collation(CollationInfo {
                    id,
                    charset_name: name.to_owned(),
                    name: format!("test_charset_lookup_{id}"),
                    is_default: false,
                    sortlen: 1,
                    pad_attribute: PAD_SPACE.to_owned(),
                });
                assert_eq!(
                    get_collation_id_by_name(&format!("TEST_CHARSET_LOOKUP_{id}")),
                    Some(id)
                );
                assert_eq!(Charset::from_collation_id(id), charset);
            }
        }
    }

    #[test]
    fn collation_from_name_is_case_insensitive_without_allocating() {
        // Every canonical spelling resolves from any ASCII casing, including
        // the UTF8MB3 aliases Go accepts.
        for (name, expected) in [
            ("utf8mb4_bin", Collation::Utf8Mb4Bin),
            ("UTF8MB4_BIN", Collation::Utf8Mb4Bin),
            ("Utf8Mb4_Bin", Collation::Utf8Mb4Bin),
            ("utf8mb3_bin", Collation::Utf8Bin),
            ("UTF8MB3_UNICODE_CI", Collation::Utf8UnicodeCi),
            ("utf8_general_ci", Collation::Utf8GeneralCi),
            ("binary", Collation::Binary),
            ("BINARY", Collation::Binary),
            ("gbk_chinese_ci", Collation::GbkChineseCi),
            ("GB18030_BIN", Collation::Gb18030Bin),
        ] {
            assert_eq!(Collation::from_name(name), Some(expected), "{name}");
        }
        // Unknown and over-long names resolve to nothing, exactly as the
        // allocating lowercase did.
        assert_eq!(Collation::from_name("not_a_collation"), None);
        assert_eq!(
            Collation::from_name(&"x".repeat(65)),
            None,
            "names longer than the fold buffer must stay unmatched"
        );
    }

    #[test]
    fn charset_from_name_is_case_insensitive() {
        for (name, expected) in [
            ("utf8mb4", Charset::Utf8Mb4),
            ("UTF8MB4", Charset::Utf8Mb4),
            ("utf8mb3", Charset::Utf8),
            ("Utf8", Charset::Utf8),
            ("gb18030", Charset::Gb18030),
        ] {
            assert_eq!(Charset::from_name(name), Some(expected), "{name}");
        }
        assert_eq!(Charset::from_name("not_a_charset"), None);
        assert_eq!(Charset::from_name(&"y".repeat(65)), None);
    }
}


/// The charset a spelling names, if it names one exactly.
fn exact_charset(name: &str) -> Option<Charset> {
    Some(match name {
        "binary" => Charset::Binary,
        "ascii" => Charset::Ascii,
        "latin1" => Charset::Latin1,
        "utf8" => Charset::Utf8,
        "utf8mb4" => Charset::Utf8Mb4,
        "gbk" => Charset::Gbk,
        "gb18030" => Charset::Gb18030,
        _ => return None,
    })
}

/// Go `collate`'s exact name lookup under new collations: the collation a
/// spelling names, if it names one exactly.
pub fn exact_new_collation(name: &str) -> Option<Collation> {
    Some(match name {
        "binary" => Collation::Binary,
        "ascii_bin" => Collation::AsciiBin,
        "latin1_bin" => Collation::Latin1Bin,
        "utf8_bin" => Collation::Utf8Bin,
        "utf8_general_ci" => Collation::Utf8GeneralCi,
        "utf8_unicode_ci" => Collation::Utf8UnicodeCi,
        "utf8mb4_bin" => Collation::Utf8Mb4Bin,
        "utf8mb4_general_ci" => Collation::Utf8Mb4GeneralCi,
        "utf8mb4_unicode_ci" => Collation::Utf8Mb4UnicodeCi,
        "utf8mb4_0900_ai_ci" => Collation::Utf8Mb40900AiCi,
        "utf8mb4_0900_bin" => Collation::Utf8Mb40900Bin,
        "utf8mb4_zh_pinyin_tidb_as_cs" => Collation::Utf8Mb4ZhPinyinTiDbAsCs,
        "gbk_bin" => Collation::GbkBin,
        "gbk_chinese_ci" => Collation::GbkChineseCi,
        "gb18030_bin" => Collation::Gb18030Bin,
        "gb18030_chinese_ci" => Collation::Gb18030ChineseCi,
        _ => return None,
    })
}

/// Whether a storage sort key is byte-identical to its raw input.
pub fn is_bin_collation(name: &str) -> bool {
    matches!(
        name,
        "ascii_bin" | "latin1_bin" | "utf8_bin" | "utf8mb4_bin" | "binary" | "utf8mb4_0900_bin"
    )
}

#[cfg(test)]
mod collation_name_tests {
    use super::collation_name as canonical_collation;

    #[test]
    fn canonical_collation_matches_go_lookup_boundary() {
        assert_eq!(
            canonical_collation("UTF8MB4_0900_AI_CI"),
            Some("utf8mb4_0900_ai_ci")
        );
        assert_eq!(
            canonical_collation("utf8mb3_general_ci"),
            Some("utf8_general_ci")
        );
        assert_eq!(canonical_collation("UTF8MB3_BIN"), Some("utf8_bin"));
        assert_eq!(canonical_collation("utf8bin"), None);
    }

    /// Go folds the name with strings.ToLower before the table lookup, and
    /// strings.ToLower maps U+0130 to a plain ASCII `i`. An ASCII-only fold
    /// would leave the name unrecognized where Go accepts it.
    #[test]
    fn lookup_folds_non_ascii_with_gos_simple_case_mapping() {
        assert_eq!(
            canonical_collation("UTF8MB4_B\u{130}N"),
            Some("utf8mb4_bin")
        );
    }

    /// Go: pkg/parser/charset/charset_test.go::TestGetCollationByName
    ///
    /// Go asserts each entry of its `collations` table resolves to itself and
    /// that an unknown name fails with `[ddl:1273]Unknown collation: 'non_exist'`.
    /// This crate stores names rather than `*Collation` records, so identity of
    /// resolution is pinned through the canonicalizer; the error text is a Go
    /// error-string boundary not carried here.
    #[test]
    fn test_get_collation_by_name() {
        for name in super::ALL_COLLATIONS.iter().map(|collation| collation.name) {
            assert_eq!(
                super::collation_name(name),
                Some(name),
                "collation={name}"
            );
        }
        assert_eq!(super::collation_name("non_exist"), None);
    }
}
