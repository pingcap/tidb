#!/bin/bash
#
# Copyright 2021 PingCAP, Inc.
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

set -eu
DB="$TEST_NAME"

# example
#    "cluster_id": 6931331682760961243
expected_cluster_id=`run_curl "https://$PD_ADDR/pd/api/v1/members" | grep "cluster_id"`
# example
#4.0.10
expected_cluster_version=`run_curl "https://$PD_ADDR/pd/api/v1/config/cluster-version" | tr -d '"'`
unset BR_LOG_TO_TERM

function decode_field() {
    folder=$1
    field=$2
    run_br -s "local://$TEST_DIR/$folder" debug decode --field "$field" |
        grep -v INFO |
        grep -v log |
        grep -v '^PASS$' |
        grep -v '^coverage:' |
        sed -n -e '1p'
}

function check_version() {
    folder=$1
    expected_br_version=$2
    # FIXME we had strange log here, ignore it temporary
    # [INFO] [data_slow_query.go:144] ["Telemetry slow query stats initialized"] [currentSQBInfo={xxx}]
    br_version=`decode_field "$folder" "BrVersion"`
    case "$br_version" in
        *"$expected_br_version"*) ;;
        *)
            echo "unexpected BR version: expected to contain '$expected_br_version', got '$br_version'"
            exit 1
            ;;
    esac
    cluster_version=`decode_field "$folder" "ClusterVersion"`
    if [ "$cluster_version" != "$expected_cluster_version" ]; then
        echo "unexpected cluster version: expected '$expected_cluster_version', got '$cluster_version'"
        exit 1
    fi
    cluster_id=`decode_field "$folder" "ClusterId"`
    [[ $expected_cluster_id =~ $cluster_id ]]
}

# backup empty using BR
echo "backup start..."
run_br --pd $PD_ADDR backup full -s "local://$TEST_DIR/br_version_1"
if [ $? -ne 0 ]; then
    echo "TEST: [$TEST_NAME] failed on backup empty cluster version!"
    exit 1
fi

check_version "br_version_1" "BR"

# backup empty using BR via SQL
echo "backup start..."
run_sql "BACKUP DATABASE $DB TO \"local://$TEST_DIR/br_version_2\""

# FIXME: uncomment this after TiDB updates this BR dependency
# check_version "br_version_2" "TiDB"

# create a database and insert some data
run_sql "CREATE DATABASE $DB;"
run_sql "CREATE TABLE $DB.usertable1 ( \
  YCSB_KEY varchar(64) NOT NULL, \
  FIELD0 varchar(1) DEFAULT NULL, \
  PRIMARY KEY (YCSB_KEY) \
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;"
# insert one row to make sure table is restored.
run_sql "INSERT INTO $DB.usertable1 VALUES (\"a\", \"b\");"

# backup tables using BR
echo "backup start..."
run_br --pd $PD_ADDR backup full -s "local://$TEST_DIR/br_version_3"
if [ $? -ne 0 ]; then
    echo "TEST: [$TEST_NAME] failed on backup empty cluster version!"
    exit 1
fi

check_version "br_version_3" "BR"

# backup tables using BR via SQL
echo "backup start..."
run_sql "BACKUP DATABASE $DB TO \"local://$TEST_DIR/br_version_4\""

# FIXME: uncomment this after TiDB updates this BR dependency
# check_version "br_version_4" "TiDB"

run_sql "DROP DATABASE $DB"
echo "TEST: [$TEST_NAME] successed!"
