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

//! Source-backed tests for the approximate table-count cache boundary.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::time::Duration;

use tidb_pdhelper::{approximate_table_count_key, ApproximateTableCountCache};

fn load_count(
    cache: &mut ApproximateTableCountCache,
    now: Duration,
    table_id: i64,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
    miss_count: &mut usize,
) -> (f64, bool) {
    let key = approximate_table_count_key(table_id, db_name, table_name, partition_name);
    if let Some(value) = cache.get(&key, now) {
        return (value, true);
    }
    *miss_count += 1;
    cache.insert(key, now, 1.0);
    (1.0, true)
}

#[test]
fn ttl_cache_hit_miss_capacity_and_expiry_match_source() {
    // Source: pkg/executor/internal/pdhelper/pd.go:69-85.
    // Direct Go coverage: pkg/executor/internal/pdhelper/pd_test.go:42
    // (TestTTLCache), capacity=2 and TTL=100ms.
    let mut cache = ApproximateTableCountCache::new(2, Duration::from_millis(100));
    let mut miss_count = 0;

    let now = Duration::ZERO;
    assert_eq!(
        load_count(
            &mut cache,
            now,
            1,
            "db",
            "table",
            "partition",
            &mut miss_count,
        ),
        (1.0, true)
    );
    assert_eq!(miss_count, 1);
    assert_eq!(
        load_count(
            &mut cache,
            now,
            1,
            "db",
            "table",
            "partition",
            &mut miss_count,
        ),
        (1.0, true)
    );
    assert_eq!(miss_count, 1);

    assert_eq!(
        load_count(
            &mut cache,
            now,
            2,
            "db1",
            "table1",
            "partition",
            &mut miss_count,
        ),
        (1.0, true)
    );
    assert_eq!(
        load_count(
            &mut cache,
            now,
            3,
            "db2",
            "table2",
            "partition",
            &mut miss_count,
        ),
        (1.0, true)
    );
    // Capacity eviction is LRU: the first key was touched before key 2 and
    // key 3 arrived, so looking it up again is a miss.
    assert_eq!(
        load_count(
            &mut cache,
            now,
            1,
            "db",
            "table",
            "partition",
            &mut miss_count,
        ),
        (1.0, true)
    );
    assert_eq!(
        load_count(
            &mut cache,
            now,
            3,
            "db2",
            "table2",
            "partition",
            &mut miss_count,
        ),
        (1.0, true)
    );
    assert_eq!(miss_count, 4);

    let expired = Duration::from_millis(200);
    for (id, db, table) in [
        (1, "db", "table"),
        (2, "db1", "table1"),
        (3, "db2", "table2"),
    ] {
        assert_eq!(
            load_count(
                &mut cache,
                expired,
                id,
                db,
                table,
                "partition",
                &mut miss_count,
            ),
            (1.0, true)
        );
    }
    assert_eq!(miss_count, 7);
}

#[test]
fn approximate_table_count_key_preserves_source_join() {
    // Source: pkg/executor/internal/pdhelper/pd.go:69-70.
    // Direct Go coverage: pkg/executor/internal/pdhelper/pd_test.go:42
    // (TestTTLCache), whose distinct table IDs exercise cache identity.
    assert_eq!(
        approximate_table_count_key(42, "db", "table", "p0"),
        "42_db_table_p0"
    );
    assert_eq!(
        approximate_table_count_key(-1, "db_with_under", "table", ""),
        "-1_db_with_under_table_"
    );
}

#[test]
fn cleanup_worker_primitives_delete_expired_entries_at_the_next_deadline() {
    let mut cache = ApproximateTableCountCache::new(2, Duration::from_millis(100));
    cache.insert("first".to_owned(), Duration::from_millis(10), 1.0);
    cache.insert("second".to_owned(), Duration::from_millis(40), 2.0);

    assert_eq!(
        cache.next_expiration_delay(Duration::from_millis(50)),
        Duration::from_millis(60)
    );
    cache.delete_expired(Duration::from_millis(110));
    assert_eq!(cache.get("first", Duration::from_millis(110)), None);
    assert_eq!(cache.get("second", Duration::from_millis(110)), Some(2.0));
    cache.delete_expired(Duration::from_millis(140));
    assert_eq!(cache.get("second", Duration::from_millis(140)), None);
}
