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

//! Go `tests/realtikvtest/importintotest`, over [`crate::realtikvtest`]. Go
//! reads the source files from a fake GCS server; here they are local.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tidb_executor_importer::table_import::CHECK_DISK_QUOTA_INTERVAL_MS;

/// Go `importer.CheckDiskQuotaInterval` set for a test, restored on drop.
struct CheckDiskQuotaInterval(u64);

impl CheckDiskQuotaInterval {
    fn set(milliseconds: u64) -> Self {
        Self(CHECK_DISK_QUOTA_INTERVAL_MS.swap(milliseconds, Ordering::SeqCst))
    }
}

impl Drop for CheckDiskQuotaInterval {
    fn drop(&mut self) {
        CHECK_DISK_QUOTA_INTERVAL_MS.store(self.0, Ordering::SeqCst);
    }
}

/// Counts the engines that the quota check imported.
fn on_disk_quota_import(imported: &Arc<AtomicBool>) -> impl Drop {
    let imported = Arc::clone(imported);
    tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/executor/importer/afterDiskQuotaImport",
        move |_| imported.store(true, Ordering::SeqCst),
    )
}

/// Go `TestDiskQuota`.
#[test]
fn test_disk_quota() {
    let store = realtikv!();
    let mut tk = store.new_tk();
    tk.must_exec("DROP DATABASE IF EXISTS load_test_disk_quota;");
    tk.must_exec("CREATE DATABASE load_test_disk_quota;");
    tk.must_exec("CREATE TABLE load_test_disk_quota.t(a int, b int)");

    let line_count = 10000;
    let data: String = (0..line_count).map(|i| format!("{i},{i}\n")).collect();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("diskquota-test.csv");
    std::fs::write(&file, data).unwrap();

    let _interval = CheckDiskQuotaInterval::set(1);
    let disk_quota_imported = Arc::new(AtomicBool::new(false));
    let _hook = on_disk_quota_import(&disk_quota_imported);

    // the encoded KV size is about 347440 bytes
    tk.must_query(&format!("IMPORT INTO load_test_disk_quota.t FROM '{}' with disk_quota='1b'", file.display()));
    tk.check("SELECT count(1), sum(a), sum(b) FROM load_test_disk_quota.t;", &["10000 49995000 49995000"]);
    assert!(disk_quota_imported.load(Ordering::SeqCst));
}

/// Go `TestDiskQuotaFromSelect`.
#[test]
fn test_disk_quota_from_select() {
    let store = realtikv!();
    let mut tk = store.new_tk();
    tk.must_exec("DROP DATABASE IF EXISTS load_test_disk_quota_select;");
    tk.must_exec("CREATE DATABASE load_test_disk_quota_select;");
    tk.must_exec("USE load_test_disk_quota_select;");
    tk.must_exec("CREATE TABLE src(a int, b int)");
    tk.must_exec("CREATE TABLE dst(a int, b int)");

    let line_count = 10000;
    for i in (0..line_count).step_by(100) {
        let values: Vec<String> = (i..i + 100).map(|v| format!("({v},{v})")).collect();
        tk.must_exec(&format!("INSERT INTO src VALUES {}", values.join(",")));
    }

    let _interval = CheckDiskQuotaInterval::set(1);
    for fail_import in [true, false] {
        tk.must_exec("TRUNCATE TABLE dst");
        let _fail = fail_import.then(|| {
            tidb_failpoint::enable_for_test(
                "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockUnsafeImportAndResetError",
                "return",
            )
        });
        // Only successful quota imports should trigger the hook. A final engine
        // import can still populate dst even if every quota import failed.
        let disk_quota_imported = Arc::new(AtomicBool::new(false));
        let _hook = on_disk_quota_import(&disk_quota_imported);

        tk.must_exec("IMPORT INTO dst FROM SELECT * FROM src WITH disk_quota='819B'");
        tk.check("SELECT count(1) FROM dst", &["10000"]);
        assert_eq!(!fail_import, disk_quota_imported.load(Ordering::SeqCst), "only successful quota imports should trigger the hook");
    }
}
