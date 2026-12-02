#!/bin/sh
#
# Copyright 2019 PingCAP, Inc.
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
# clean env
rm -f "$TEST_DIR/lightning-checkpoint-dirty-tableid.log"
run_sql 'DROP DATABASE IF EXISTS tidb_lightning_checkpoint'

export GO_FAILPOINTS="github.com/pingcap/tidb/lightning/pkg/importer/InitializeCheckpointExit=return(true)"
run_lightning --enable-checkpoint=1 --log-file "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" --config "$CUR/mysql.toml" -d "$CUR/data"

run_sql 'DROP DATABASE IF EXISTS cpdt'

export GO_FAILPOINTS=""
set +e
# put stdout to log file for next grep
run_lightning --enable-checkpoint=1 --log-file "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" --config "$CUR/mysql.toml" -d "$CUR/data" >> "$TEST_DIR/lightning-checkpoint-dirty-tableid.log"
set -e

# some msg will split into two lines when put them into chart.
ILLEGAL_CP_COUNT=$(grep "TiDB Lightning has detected tables with illegal checkpoints. To prevent data loss, this run will stop now." "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" | wc -l)
TABLE_SUGGEST=$(grep "checkpoint-remove=" "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" | wc -l)

# we got same errors in three place:
# 1. run failed in step 2
# 2. the whole procedure failed
# 3. main
[ $ILLEGAL_CP_COUNT -eq 3 ]
[ $TABLE_SUGGEST -eq 3 ]

# Try again with the file checkpoints

# clean env
run_sql 'DROP DATABASE IF EXISTS cpdt'
rm -f "$TEST_DIR/lightning-checkpoint-dirty-tableid.log"
rm -f "/tmp/tidb_lightning_checkpoint.pb"

export GO_FAILPOINTS="github.com/pingcap/tidb/lightning/pkg/importer/InitializeCheckpointExit=return(true)"
run_lightning --enable-checkpoint=1 --log-file "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" --config "$CUR/file.toml" -d "$CUR/data"

run_sql 'DROP DATABASE IF EXISTS cpdt'

export GO_FAILPOINTS=""
set +e
# put stdout to log file for next grep
run_lightning --enable-checkpoint=1 --log-file "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" --config "$CUR/file.toml" -d "$CUR/data" >> "$TEST_DIR/lightning-checkpoint-dirty-tableid.log"
set -e

# some msg will split into two lines when put them into chart.
ILLEGAL_CP_COUNT=$(grep "TiDB Lightning has detected tables with illegal checkpoints. To prevent data loss, this run will stop now." "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" | wc -l)
TABLE_SUGGEST=$(grep "checkpoint-remove=" "$TEST_DIR/lightning-checkpoint-dirty-tableid.log" | wc -l)

# we got same errors in three place:
# 1. run failed in step 2
# 2. the whole procedure failed
# 3. main
[ $ILLEGAL_CP_COUNT -eq 3 ]
[ $TABLE_SUGGEST -eq 3 ]

# Retain completed SQL-backend checkpoints to detect target table recreation.
export GO_FAILPOINTS=""
checkpoint_path="$TEST_DIR/checkpoint-dirty-tableid-tidb.pb"
for driver in file mysql; do
    run_sql 'DROP DATABASE IF EXISTS cpdt'
    driver_config="$CUR/tidb-$driver.toml"
    if [ "$driver" = file ]; then
        rm -f "$checkpoint_path"
        driver_config="$TEST_DIR/checkpoint-dirty-tableid-tidb-file.toml"
        cp "$CUR/tidb-file.toml" "$driver_config"
        printf '\ndsn = "%s"\n' "$checkpoint_path" >> "$driver_config"
    else
        run_sql 'DROP DATABASE IF EXISTS tidb_lightning_checkpoint_cpdt_tidb'
    fi

    run_lightning --enable-checkpoint=1 --config "$driver_config" -d "$CUR/data"
    run_sql 'SELECT count(*) AS c FROM cpdt.t'
    check_contains 'c: 1'

    # This table has no unique key, so replaying its INSERT would duplicate the row.
    run_lightning --enable-checkpoint=1 --config "$driver_config" -d "$CUR/data"
    run_sql 'SELECT count(*) AS c FROM cpdt.t'
    check_contains 'c: 1'

    if [ "$driver" = mysql ]; then
        run_sql "SELECT (cp.table_id > 0 AND cp.table_id = t.tidb_table_id AND cp.status >= 200) AS valid_identity
            FROM tidb_lightning_checkpoint_cpdt_tidb.table_v10 AS cp
            JOIN information_schema.tables AS t ON t.table_schema = 'cpdt' AND t.table_name = 't'
            WHERE cp.table_name = '\`cpdt\`.\`t\`'"
        check_contains 'valid_identity: 1'
    fi

    run_sql 'DROP TABLE cpdt.t'
    run_sql 'CREATE TABLE cpdt.t (x timestamp NOT NULL)'
    run_sql 'SELECT count(*) AS c FROM cpdt.t'
    check_contains 'c: 0'

    attempt_log="$TEST_DIR/lightning-checkpoint-dirty-tableid-tidb-$driver.log"
    if run_lightning --enable-checkpoint=1 --config "$driver_config" -d "$CUR/data" > "$attempt_log" 2>&1; then
        echo 'SQL-backend import unexpectedly accepted a checkpoint for a recreated table'
        exit 1
    fi
    check_contains 'TiDB Lightning has detected tables with illegal checkpoints.' "$attempt_log"
    check_contains 'checkpoint-remove=' "$attempt_log"
    run_sql 'SELECT count(*) AS c FROM cpdt.t'
    check_contains 'c: 0'

    # The recreated target is empty, so explicitly discarding its checkpoint is safe.
    run_lightning_ctl --enable-checkpoint=1 --config "$driver_config" --checkpoint-remove='`cpdt`.`t`'
    run_lightning --enable-checkpoint=1 --config "$driver_config" -d "$CUR/data"
    run_sql 'SELECT count(*) AS c FROM cpdt.t'
    check_contains 'c: 1'

    if [ "$driver" = file ]; then
        rm -f "$checkpoint_path"
    else
        run_sql 'DROP DATABASE IF EXISTS tidb_lightning_checkpoint_cpdt_tidb'
    fi
    run_sql 'DROP DATABASE cpdt'
done
