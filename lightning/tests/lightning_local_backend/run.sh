#!/bin/sh
#
# Copyright 2020 PingCAP, Inc.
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

set -eux

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
check_cluster_version 4 0 0 'local backend' || exit 0

# Each fixture table has two data engines. FailIfStatusBecomes does not interrupt index engines.
DATA_ENGINE_COUNT=4

# Test check table contains data
rm -f "/tmp/tidb_lightning_checkpoint_local_backend_test.pb"
rm -rf $TEST_DIR/lightning.log
run_sql 'DROP DATABASE IF EXISTS cpeng;'
run_sql 'CREATE DATABASE cpeng;'
run_sql 'CREATE TABLE cpeng.a (c int);'
run_sql 'CREATE TABLE cpeng.b (c int);'
run_sql "INSERT INTO cpeng.a values (1), (2);"
run_sql "INSERT INTO cpeng.b values (3);"
! run_lightning --backend local --enable-checkpoint=0
grep -Fq 'table(s) [`cpeng`.`a`, `cpeng`.`b`] are not empty' $TEST_DIR/lightning.log


# First, verify that inject with not leader error is fine.
export GO_FAILPOINTS='github.com/pingcap/tidb/pkg/lightning/backend/local/FailIngestMeta=1*return("notleader");github.com/pingcap/tidb/br/pkg/restore/split/failToSplit=5*return("");github.com/pingcap/tidb/pkg/lightning/backend/local/failToSplit=5*return("")'
rm -f "$TEST_DIR/lightning-local.log"
run_sql 'DROP DATABASE IF EXISTS cpeng;'
run_lightning --backend local --enable-checkpoint=1 --log-file "$TEST_DIR/lightning-local.log" --config "$CUR/config.toml" -L debug
grep -q "retryable error" "$TEST_DIR/lightning-local.log"

# Check read-only variables during fresh encoding; checkpoint resumption can skip encoding entirely.
check_not_contains 'failed to set system var' "$TEST_DIR/lightning-local.log"
check_not_contains 'unknown system var' "$TEST_DIR/lightning-local.log"
check_contains 'skip read-only variable' "$TEST_DIR/lightning-local.log"
check_contains 'lc_time_names' "$TEST_DIR/lightning-local.log"

# Check that everything is correctly imported
run_sql 'SELECT count(*), sum(c) FROM cpeng.a'
check_contains 'count(*): 4'
check_contains 'sum(c): 10'

run_sql 'SELECT count(*), sum(c) FROM cpeng.b'
check_contains 'count(*): 4'
check_contains 'sum(c): 46'

# Now, verify it works with epoch not match as well.
run_sql 'DROP DATABASE cpeng;'
rm -f "/tmp/tidb_lightning_checkpoint_local_backend_test.pb"

export GO_FAILPOINTS='github.com/pingcap/tidb/pkg/lightning/backend/local/FailIngestMeta=2*return("epochnotmatch");github.com/pingcap/tidb/pkg/lightning/backend/local/NoLeader=1*return()'

run_lightning --backend local --enable-checkpoint=1 --log-file "$TEST_DIR/lightning-local.log" --config "$CUR/config.toml"

run_sql 'SELECT count(*), sum(c) FROM cpeng.a'
check_contains 'count(*): 4'
check_contains 'sum(c): 10'

run_sql 'SELECT count(*), sum(c) FROM cpeng.b'
check_contains 'count(*): 4'
check_contains 'sum(c): 46'


importer_pkg=github.com/pingcap/tidb/lightning/pkg/importer
interrupted_output="$TEST_DIR/lightning-interrupted.output"
ctl_output="$TEST_DIR/lightning_ctl.output"
sorted_dir="$TEST_DIR/$TEST_NAME.sorted"

expect_interrupted_import() {
    local failpoints="$1" panic_message="$2" config="$3"
    if GO_FAILPOINTS="$failpoints" run_lightning --backend local --enable-checkpoint=1 \
        --log-file "$TEST_DIR/lightning-local.log" --config "$config" >"$interrupted_output" 2>&1; then
        echo "Expected Lightning to stop at: $panic_message" >&2
        return 1
    fi
    if ! grep -Fq "$panic_message" "$interrupted_output"; then
        cat "$interrupted_output" >&2
        return 1
    fi
}

check_local_storage() {
    run_lightning_ctl --check-local-storage --backend local --enable-checkpoint=1 \
        --config="$1" >"$ctl_output" 2>&1
}

expect_local_storage_ok() {
    # A successful exit with no checkpoint would not exercise the storage check.
    if ! check_local_storage "$1" || ! grep -Fxq 'All local intermediate files required by the checkpoint exist' "$ctl_output"; then
        cat "$ctl_output" >&2
        return 1
    fi
}

# Interrupt after closing each data engine, then resume from the saved checkpoints and verify both tables.
run_sql 'DROP DATABASE cpeng;'
rm -f "/tmp/tidb_lightning_checkpoint_local_backend_test.pb"
unset GO_FAILPOINTS

for i in $(seq "$DATA_ENGINE_COUNT"); do
    echo "******** Importing Table Now (step $i/$DATA_ENGINE_COUNT) ********"
    expect_interrupted_import "$importer_pkg/FailIfStatusBecomes=return(90)" \
        'panic: forcing failure due to FailIfStatusBecomes' "$CUR/config.toml"
done

run_lightning --backend local --enable-checkpoint=1 --config "$CUR/config.toml" --log-file "$TEST_DIR/lightning-resume.log"

run_sql 'SELECT count(*), sum(c) FROM cpeng.a'
check_contains 'count(*): 4'
check_contains 'sum(c): 10'

run_sql 'SELECT count(*), sum(c) FROM cpeng.b'
check_contains 'count(*): 4'
check_contains 'sum(c): 46'

# Limit each storage-check scenario to one table so the failpoint targets a single import.
for ckpt in mysql file; do
    ckpt_config="$CUR/$ckpt.toml"
    run_sql 'DROP DATABASE IF EXISTS cpeng;'
    run_sql 'DROP DATABASE IF EXISTS tidb_lightning_checkpoint_local_backend_test'
    rm -f "/tmp/tidb_lightning_checkpoint_local_backend_test.pb"

    # Before chunk progress is persisted, missing local files must not prevent a retry.
    expect_interrupted_import "$importer_pkg/FailAfterWriteRows=panic(\"FailAfterWriteRows\")" \
        'panic: failpoint panic: FailAfterWriteRows' "$ckpt_config"
    rm -r "$sorted_dir"
    expect_local_storage_ok "$ckpt_config"

    run_sql 'DROP DATABASE IF EXISTS cpeng;'
    run_sql 'DROP DATABASE IF EXISTS tidb_lightning_checkpoint_local_backend_test'
    rm -f "/tmp/tidb_lightning_checkpoint_local_backend_test.pb"

    # Once chunk progress is persisted, the same checkpoint must reject missing engine files.
    expect_interrupted_import "$importer_pkg/FailIfImportedChunk=return" \
        'panic: forcing failure due to FailIfImportedChunk' "$ckpt_config"
    expect_local_storage_ok "$ckpt_config"
    mv "$sorted_dir" "$sorted_dir.saved"
    if check_local_storage "$ckpt_config" || ! grep -Fq '[Lightning:Restore:ErrCheckLocalFile]' "$ctl_output"; then
        cat "$ctl_output" >&2
        exit 1
    fi
    mv "$sorted_dir.saved" "$sorted_dir"

    # Resume with the files restored. After index import is checkpointed, the files are no longer needed.
    expect_interrupted_import "$importer_pkg/FailIfIndexEngineImported=return(1)" \
        'panic: forcing failure due to FailIfIndexEngineImported' "$ckpt_config"
    rm -r "$sorted_dir"
    expect_local_storage_ok "$ckpt_config"
done
