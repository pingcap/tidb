//! Go `net/url`'s `Values`, `ParseQuery` and `Values.Encode`.

use crate::escape::{append_escaped, query_unescape_cow, Encoding};
use crate::parse::cut;
use crate::Error;
use memchr::{memchr, memchr_iter};
use std::collections::BTreeMap;

/// Go `url.Values`. Go's map has no order; this one iterates by key, the
/// order `Values.Encode` sorts into.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Values(pub BTreeMap<Vec<u8>, Vec<Vec<u8>>>);

impl Values {
    /// Go `Values.Get`: the first value of `key`, or empty.
    pub fn get(&self, key: impl AsRef<[u8]>) -> &[u8] {
        self.0
            .get(key.as_ref())
            .and_then(|values| values.first())
            .map_or(b"", Vec::as_slice)
    }

    /// Go `Values.Set`.
    pub fn set(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        self.0.insert(key.into(), vec![value.into()]);
    }

    /// Go `Values.Add`.
    pub fn add(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        self.0.entry(key.into()).or_default().push(value.into());
    }

    /// Go `Values.Del`.
    pub fn del(&mut self, key: impl AsRef<[u8]>) {
        self.0.remove(key.as_ref());
    }

    /// Go `Values.Has`.
    pub fn has(&self, key: impl AsRef<[u8]>) -> bool {
        self.0.contains_key(key.as_ref())
    }

    /// Go `Values.Encode`: `key=value` pairs sorted by key.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut encoded_key = Vec::new();
        for (key, values) in &self.0 {
            encoded_key.clear();
            append_escaped(&mut encoded_key, key, Encoding::QueryComponent);
            for value in values {
                if !buf.is_empty() {
                    buf.push(b'&');
                }
                buf.extend_from_slice(&encoded_key);
                buf.push(b'=');
                append_escaped(&mut buf, value, Encoding::QueryComponent);
            }
        }
        buf
    }
}

/// Go `defaultMaxParams`. Go's `urlmaxqueryparams` GODEBUG override has no
/// counterpart in this process.
const DEFAULT_MAX_PARAMS: usize = 10000;

/// Go `url.ParseQuery`: every valid pair, and the first decoding error.
pub fn parse_query(query: impl AsRef<[u8]>) -> (Values, Option<Error>) {
    let query = query.as_ref();
    // Count in blocks so an over-limit query can stop at the first block
    // that proves the limit was exceeded. Short queries build the map directly.
    let mut separators = 0;
    if query.len() >= 512 {
        for chunk in query.chunks(16 * 1024) {
            separators += memchr_iter(b'&', chunk).count();
            if separators >= DEFAULT_MAX_PARAMS {
                return (
                    Values::default(),
                    Some(Error::Other(
                        "number of URL query parameters exceeded limit".into(),
                    )),
                );
            }
        }
    }
    if separators == query.len() {
        return (Values::default(), None);
    }
    let mut rest = query;
    let pairs = std::iter::from_fn(move || {
        while let Some(tail) = rest.strip_prefix(b"&") {
            rest = tail;
        }
        if rest.is_empty() {
            return None;
        }
        let (pair, tail, _) = cut(rest, b'&');
        rest = tail;
        Some(pair)
    });
    if memchr::memchr3(b'%', b'+', b';', query).is_none() {
        return (
            collect_pairs(
                pairs.map(|raw| {
                    let (key, value, _) = cut(raw, b'=');
                    (key, value)
                }),
                separators,
            ),
            None,
        );
    }

    let mut err = None;
    let pairs = pairs.filter_map(|raw| {
        if memchr(b';', raw).is_some() {
            // Go overwrites any earlier error here.
            err = Some(Error::Other("invalid semicolon separator in query".into()));
            return None;
        }
        let (key, value, _) = cut(raw, b'=');
        match query_unescape_cow(key)
            .and_then(|key| query_unescape_cow(value).map(|value| (key, value)))
        {
            Ok(pair) => Some(pair),
            Err(e) => {
                err.get_or_insert(e);
                None
            }
        }
    });
    (collect_pairs(pairs, separators), err)
}

// Bulk-load the ordered map once for large queries. Stable sorting keeps
// repeated values in arrival order after their keys have been decoded.
fn collect_pairs<K, V>(pairs: impl Iterator<Item = (K, V)>, separators: usize) -> Values
where
    K: AsRef<[u8]> + Into<Vec<u8>> + Default,
    V: Into<Vec<u8>> + Default,
{
    if separators < 64 {
        let mut map = Values::default();
        for (key, value) in pairs {
            map.add(key, value);
        }
        return map;
    }
    // A run keeps one decoded key. Its values stay in input order even when
    // runs for the same key are separated by other keys in the query.
    let mut sorted: Vec<(K, std::ops::Range<usize>)> = Vec::new();
    let mut input_values = Vec::with_capacity((separators + 1).min(256));
    for (key, value) in pairs {
        let index = input_values.len();
        input_values.push(value);
        if let Some((last, range)) = sorted.last_mut() {
            if last.as_ref() == key.as_ref() {
                range.end = index + 1;
                continue;
            }
        }
        sorted.push((key, index..index + 1));
    }
    if !sorted.is_sorted_by(|a, b| a.0.as_ref() <= b.0.as_ref()) {
        // Skip the shared prefix before ordering keys. Seven remaining bytes
        // and their length fit in a word and distinguish even trailing NULs.
        let mut common = sorted[0].0.as_ref();
        for (key, _) in &sorted[1..] {
            if !key.as_ref().starts_with(common) {
                let same = common
                    .iter()
                    .zip(key.as_ref())
                    .take_while(|(a, b)| a == b)
                    .count();
                common = &common[..same];
                if same == 0 {
                    break;
                }
            }
        }
        let offset = common.len();
        let all_short = sorted
            .iter()
            .all(|(key, _)| key.as_ref().len() - offset <= 7);
        sorted.sort_by_cached_key(|(key, _)| {
            let key = &key.as_ref()[offset..];
            let mut prefix = [0; 8];
            let n = key.len().min(7);
            prefix[..n].copy_from_slice(&key[..n]);
            prefix[7] = key.len().min(8) as u8;
            u64::from_be_bytes(prefix)
        });
        if !all_short {
            sorted.sort_by(|a, b| a.0.as_ref()[offset..].cmp(&b.0.as_ref()[offset..]));
        }
    }
    Values(
        sorted
            .chunk_by_mut(|a, b| a.0.as_ref() == b.0.as_ref())
            .map(|group| {
                let key = std::mem::take(&mut group[0].0).into();
                let mut values = Vec::with_capacity(group.iter().map(|(_, r)| r.len()).sum());
                for (_, range) in group {
                    values.extend(
                        input_values[range.clone()]
                            .iter_mut()
                            .map(|v| std::mem::take(v).into()),
                    );
                }
                (key, values)
            })
            .collect(),
    )
}
