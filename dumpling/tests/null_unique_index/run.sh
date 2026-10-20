#!/bin/sh
#
# Copyright 2020 PingCAP, Inc. Licensed under Apache-2.0.

set -eu
cur=$(cd `dirname $0`; pwd)

DB_NAME="null_unique_key"

# drop database on mysql
run_sql "drop database if exists \`$DB_NAME\`;"

# build data on mysql
run_sql "create database \`$DB_NAME\` DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;"
run_sql "create table \`$DB_NAME\`.\`t\` (a int unique key, b int);"
run_sql "insert into \`$DB_NAME\`.\`t\` values (1, 2), (NULL, 1);"


# dumping
export DUMPLING_TEST_DATABASE=$DB_NAME
run_dumpling -r 1

data="NULL"
data_file_num=$(find "$DUMPLING_OUTPUT_DIR" -maxdepth 1 -type f -name "$DB_NAME.t.*.sql" | wc -l | tr -d '[:space:]')
if [ "$data_file_num" -eq 0 ]; then
  echo "no data files found for $DB_NAME.t in $DUMPLING_OUTPUT_DIR" && exit 1
fi

# TiDB region splits may leave early chunks empty, and Dumpling skips files for
# empty chunks, so count across every emitted data chunk instead of pinning
# this assertion to the first chunk filename.
cnt=$(find "$DUMPLING_OUTPUT_DIR" -maxdepth 1 -type f -name "$DB_NAME.t.*.sql" \
  -exec sed "s/$data/$data\n/g" {} + | grep -c "$data") || true
[ "$cnt" = 1 ]
