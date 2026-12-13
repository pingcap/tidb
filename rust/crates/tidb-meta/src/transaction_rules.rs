use memchr::{memchr, memmem::find};

/// Go `splitRangeInt64Max`.
pub fn split_range_int64_max(count: i64) -> Vec<(String, String)> {
    assert!(count >= 0, "negative split range count");
    let mut ranges = Vec::with_capacity(count as usize);
    // Go reaches this division after successfully allocating a zero-length
    // slice, so count zero intentionally panics here.
    let batch = 9_999_999_999_999_999_999_u64 / count as u64;
    for index in 0..count as u64 {
        let start = batch * index;
        let end = batch * (index + 1);
        ranges.push((
            if index == 0 {
                "0".to_owned()
            } else {
                format!("{start:019}")
            },
            format!("{end:019}"),
        ));
    }
    ranges
}

/// Go `IterAllTables`: streams every table field over bounded database-key
/// ranges using between one and fifteen independent snapshots. The callback is
/// serialized exactly as Go's `mu.Lock` region, while decoding and scanning
/// remain concurrent.
pub fn iter_all_tables<S, C, F>(
    store: &S,
    start_ts: u64,
    concurrency: i32,
    cancelled: &C,
    visit: F,
) -> Result<()>
where
    S: MetaSnapshotStore,
    C: Fn() -> bool + Sync,
    F: FnMut(&TableInfo) -> Result<()> + Send,
{
    let concurrency = concurrency.clamp(1, 15);
    let ranges = split_range_int64_max(i64::from(concurrency));
    let callback = Mutex::new(visit);
    let stop = AtomicBool::new(false);
    let first_error = Mutex::new(None::<MetaError>);

    // Go creates and tags every snapshot in the parent goroutine before
    // starting the corresponding worker.
    let snapshots: Vec<_> = (0..concurrency)
        .map(|_| {
            let mut snapshot = store.snapshot(start_ts);
            snapshot.mark_internal_meta_request();
            snapshot
        })
        .collect();

    tidb_goruntime::thread::scope(|scope| {
        for (mut snapshot, (range_start, range_end)) in snapshots.into_iter().zip(ranges) {
            let callback = &callback;
            let stop = &stop;
            let first_error = &first_error;
            scope.spawn(move || {
                let worker = catch_unwind(AssertUnwindSafe(|| {
                    let mut logical_start = b"DB:".to_vec();
                    tidb_codec::encode_bytes(&mut logical_start, range_start.as_bytes());
                    let mut logical_end = b"DB:".to_vec();
                    tidb_codec::encode_bytes(&mut logical_end, range_end.as_bytes());
                    let encoded_start = tidb_tablecodec::table_key::encode_meta_key_prefix(&logical_start);
                    let encoded_end = tidb_tablecodec::table_key::encode_meta_key_prefix(&logical_end);

                    snapshot.iterate_range(
                        &encoded_start,
                        &encoded_end,
                        &mut |encoded_key, encoded_value| {
                            // An error from another worker cancels this worker;
                            // the originating error remains the one returned.
                            if stop.load(Ordering::Acquire) {
                                return Ok(());
                            }
                            if cancelled() {
                                return Err(MetaError::Cancelled);
                            }
                            // Go deliberately skips malformed unrelated keys
                            // inside the bounded raw range.
                            let Ok((database_key, field)) =
                                tidb_tablecodec::table_key::decode_meta_key(encoded_key)
                            else {
                                return Ok(());
                            };
                            if !field.starts_with(key::TABLE_PREFIX.as_bytes()) {
                                return Ok(());
                            }
                            let database_id = key::parse_db_key(&database_key)?;
                            let table = value::parse_table_info(encoded_value, database_id)?;
                            let mut callback = callback.lock().map_err(|_| {
                                MetaError::Storage("IterAllTables callback mutex poisoned".into())
                            })?;
                            callback(&table)
                        },
                    )
                }));

                let result = match worker {
                    Ok(result) => result,
                    Err(_) => Err(MetaError::Storage(
                        "panic recovered in IterAllTables worker".into(),
                    )),
                };
                if let Err(error) = result {
                    stop.store(true, Ordering::Release);
                    let mut first = first_error.lock().expect("error mutex is never exposed");
                    if first.is_none() {
                        *first = Some(error);
                    }
                }
            });
        }
    });

    first_error
        .into_inner()
        .expect("error mutex is never exposed")
        .map_or(Ok(()), Err)
}

/// Go `isTableInfoMustLoad` with an explicit filter list.
#[must_use]
pub fn table_info_must_load_with_filters(
    mut json: &[u8],
    check_foreign_keys_in_order: bool,
    filters: &[MustLoadFilterAttr<'_>],
) -> bool {
    if check_foreign_keys_in_order {
        let Some(suffix) = foreign_key_suffix(json) else {
            return true;
        };
        json = suffix;
    }
    for filter in filters {
        let Some(index) = find_filter(json, filter.attr) else {
            if filter.load_if_missing {
                return true;
            }
            continue;
        };
        if !filter.load_if_missing {
            return true;
        }
        json = &json[index..];
    }
    false
}

// The first byte of a serialized attribute is usually a quote. Check the
// second byte first. Bound the candidate checks before switching to the
// general substring search when the same byte occurs frequently.
fn find_filter(data: &[u8], attr: &[u8]) -> Option<usize> {
    let Some(&second) = attr.get(1) else {
        return find(data, attr);
    };
    let mut candidates = memchr::memchr_iter(second, data.get(1..)?);
    let mut start = 0;
    for _ in 0..8 {
        let at = candidates.next()?;
        if data[at..].starts_with(attr) {
            return Some(at);
        }
        start = at + 1;
    }
    find(&data[start..], attr).map(|at| start + at)
}

// Go checks the null form before the empty array, even if both are present.
fn foreign_key_suffix(json: &[u8]) -> Option<&[u8]> {
    if json.len() < FOREIGN_KEY_ATTRIBUTES_ZERO.len() {
        return None;
    }
    // Both spellings contain 'k' at offset two. Skip a column list that
    // cannot contain either marker before doing the full substring searches.
    let start = memchr(b'k', json)?.saturating_sub(2);
    let json = &json[start..];
    if json.starts_with(FOREIGN_KEY_ATTRIBUTES_NIL) {
        return Some(json);
    }
    let pos = find_filter(json, FOREIGN_KEY_ATTRIBUTES_NIL)
        .or_else(|| find_filter(json, FOREIGN_KEY_ATTRIBUTES_ZERO))?;
    Some(&json[pos..])
}

/// Go `IsTableInfoMustLoad`.
pub fn is_table_info_must_load(json: &[u8]) -> bool {
    table_info_must_load_with_filters(json, true, TABLE_INFO_MUST_LOAD_FILTERS)
}

/// Go `Unescape`; replacements are deliberately ordered.
#[inline]
pub fn unescape_name(value: &str) -> String {
    let Some(first) = first_escape(value.as_bytes()) else {
        return value.to_owned();
    };
    String::from_utf8(unescape_from(value.as_bytes(), first)).expect("unescaping preserves UTF-8")
}

/// Byte-string form of Go `Unescape`. Go strings can contain invalid UTF-8,
/// so the fast metadata path returns byte keys rather than silently rejecting
/// bytes that `regexp` and `strings.ReplaceAll` accept.
#[must_use]
#[inline]
pub fn unescape_name_bytes(value: &[u8]) -> Vec<u8> {
    let Some(first) = first_escape(value) else {
        return value.to_vec();
    };
    unescape_from(value, first)
}

#[inline]
fn first_escape(value: &[u8]) -> Option<usize> {
    let first = memchr(b'\\', value)?;
    let rest = &value[first + 1..];
    if matches!(rest.first(), Some(b'\\' | b'"')) {
        return Some(first);
    }
    let next = if rest.len() <= 32 {
        rest.windows(2)
            .position(|p| p[0] == b'\\' && matches!(p[1], b'\\' | b'"'))
    } else {
        let quote = find(rest, br#"\""#);
        // A backslash pair may end at the beginning of the quoted escape.
        let prefix = &rest[..quote.map_or(rest.len(), |at| at + 1)];
        find(prefix, br#"\\"#).or(quote)
    }?;
    Some(first + 1 + next)
}

fn unescape_from(value: &[u8], first: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.len());
    out.extend_from_slice(&value[..first]);
    out.push(value[first + 1]);
    let mut rest = &value[first + 2..];
    while let Some((&byte, tail)) = rest.split_first() {
        if byte == b'\\' {
            // In a run before a quote, Go removes the last backslash first,
            // then collapses pairs. Consuming pairs from the left is equivalent.
            if let Some((&escaped @ (b'\\' | b'"'), tail)) = tail.split_first() {
                out.push(escaped);
                rest = tail;
            } else {
                out.push(byte);
                rest = tail;
            }
        } else {
            let end = memchr(b'\\', tail).map_or(rest.len(), |n| n + 1);
            out.extend_from_slice(&rest[..end]);
            rest = &rest[end..];
        }
    }
    out
}

/// Go `FastUnmarshalTableNameInfo` over the partial-JSON extractor.
pub fn fast_unmarshal_table_name_info(data: &[u8]) -> Result<TableNameInfo> {
    let members = extract_top_level_members(data, TABLE_NAME_INFO_FIELDS)
        .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
    let id_tokens = &members["id"];
    let [JsonToken::Number(number)] = id_tokens.as_slice() else {
        return Err(MetaError::InvalidJson("unexpected id field in JSON".to_owned()));
    };
    let id = number
        .parse::<i64>()
        .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
    let name_tokens = &members["name"];
    if name_tokens.len() != 6 {
        return Err(MetaError::InvalidJson("unexpected name field in JSON".to_owned()));
    }
    let JsonToken::String(original) = &name_tokens[2] else {
        return Err(MetaError::InvalidJson("unexpected name field in JSON".to_owned()));
    };
    Ok(TableNameInfo {
        id,
        name: CiString::from_utf8(original),
    })
}

/// Go `ExtractSchemaAndTableNameFromJob`.
pub fn extract_schema_and_table_name_from_job(data: &[u8]) -> Result<(String, String)> {
    let members = extract_top_level_members(data, JOB_EXTRACT_FIELDS)
        .map_err(|error| MetaError::InvalidJson(error.to_string()))?;
    let [JsonToken::String(schema)] = members["schema_name"].as_slice() else {
        return Err(MetaError::InvalidJson("unexpected name field in JSON".to_owned()));
    };
    let [JsonToken::String(table)] = members["table_name"].as_slice() else {
        return Err(MetaError::InvalidJson("unexpected name field in JSON".to_owned()));
    };
    Ok((schema.clone(), table.clone()))
}

/// Go `IsJobMatch`: the job's schema passes the schema filter AND its table
/// passes the table filter (an empty filter passes everything; Go master
/// #72918 parenthesized the table half).
pub fn is_job_match(
    job: &[u8],
    schema_names: &BTreeSet<String>,
    table_names: &BTreeSet<String>,
) -> Result<bool> {
    if schema_names.is_empty() && table_names.is_empty() {
        return Ok(true);
    }
    let (schema_name, table_name) = extract_schema_and_table_name_from_job(job)?;
    Ok((schema_names.is_empty() || schema_names.contains(&schema_name))
        && (table_names.is_empty() || table_names.contains(&table_name)))
}

/// Go `DefaultGroupMeta4Test`.
pub fn default_group_meta_4_test() -> Arc<ResourceGroupInfo> {
    Arc::clone(DEFAULT_RESOURCE_GROUP.get_or_init(|| {
        Arc::new(ResourceGroupInfo {
            settings: Some(Box::new(ResourceGroupSettings {
                ru_rate: i32::MAX as u64,
                priority: MEDIUM_PRIORITY_VALUE,
                burst_limit: -1,
                ..ResourceGroupSettings::default()
            })),
            id: DEFAULT_RESOURCE_GROUP_ID,
            name: CiString::new("default"),
            state: SchemaState::PUBLIC,
        })
    }))
}

fn encode_resource_group(group: &ResourceGroupInfo) -> Result<Vec<u8>> {
    tidb_model::serde_helpers::to_go_json(group)
        .map_err(|error| MetaError::InvalidJson(error.to_string()))
}

fn decode_resource_group(encoded: &[u8]) -> Result<ResourceGroupInfo> {
    serde_json::from_slice(encoded).map_err(|error| MetaError::InvalidJson(error.to_string()))
}

/// Go `GetSchemaDiffCommitTS`: the commit ts of an existing schema diff
/// (written in the same transaction as the schema change).
pub fn get_schema_diff_commit_ts(
    store: &dyn tidb_kv::kv_storage::Storage,
    version: i64,
    start_ts: u64,
) -> Result<u64> {
    let helper = store
        .as_helper_storage()
        .ok_or_else(|| MetaError::Helper("cannot get store from domain".to_owned()))?;
    let response = helper
        .get_mvcc_by_encoded_key_with_ts(&key::schema_diff_kv_key(version), start_ts)
        .map_err(MetaError::Helper)?;
    response
        .info
        .and_then(|info| info.writes.first().map(|write| write.commit_ts))
        .ok_or_else(|| MetaError::Helper("There is no Write MVCC info for the schema version".to_owned()))
}

/// Go `GetOldestSchemaVersion`: the oldest schema version at the GC safe
/// point, read from the schema version key's MVCC info.
pub fn get_oldest_schema_version(helper: &dyn tidb_kv::kv_storage::HelperStorage) -> Result<i64> {
    let response = helper
        .get_mvcc_by_encoded_key_with_ts(&key::schema_version_kv_key(), u64::MAX)
        .map_err(MetaError::Helper)?;
    let write = response
        .info
        .as_ref()
        .and_then(|info| info.writes.last())
        .ok_or(MetaError::NoSchemaVersionWrite)?;
    value::parse_int_value(&write.short_value)
}

fn check_global_id(generated: i64) -> Result<()> {
    if generated > MAX_USER_GLOBAL_ID {
        return Err(MetaError::GlobalIdExceedsLimit {
            generated,
            limit: MAX_USER_GLOBAL_ID,
        });
    }
    Ok(())
}

fn go_fixed_two(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "+Inf".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        format!("{value:.2}")
    }
}

fn is_zero_f64(value: &f64) -> bool {
    *value == 0.0
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// Go `time.Time.MarshalJSON`: RFC 3339 with nanoseconds and the value's own
/// offset (`Z` at UTC).
fn serialize_go_time<S: serde::Serializer>(
    value: &DateTime<FixedOffset>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&value.to_rfc3339_opts(SecondsFormat::AutoSi, true))
}

fn deserialize_go_time<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<DateTime<FixedOffset>, D::Error> {
    let value = String::deserialize(deserializer)?;
    DateTime::parse_from_rfc3339(&value).map_err(serde::de::Error::custom)
}
