#!/bin/sh
#
# Copyright 2020 PingCAP, Inc. Licensed under Apache-2.0.

set -eu
cur=$(cd `dirname $0`; pwd)

DB_NAME="rows"
TABLE_NAME="t"

check_dumped_data_files() {
  expected_file_num="$1"
  file_num=$(find "$DUMPLING_OUTPUT_DIR" -maxdepth 1 -iname "$DB_NAME.$TABLE_NAME.*.sql" | wc -l | tr -d '[:space:]')

  if [ "${TIDBX_ULTRA_DUMPLING:-0}" = "1" ]; then
    # TiDB sources split --rows by TABLESAMPLE/regions instead of by the
    # requested row count, so the exact file count is not stable for ultra.
    if [ "$file_num" -lt 1 ]; then
      echo "obtain file number: $file_num, but expect at least 1" && exit 1
    fi
    return
  fi

  if [ "$file_num" -ne "$expected_file_num" ]; then
    echo "obtain file number: $file_num, but expect: $expected_file_num" && exit 1
  fi
}

# drop database on tidb
export DUMPLING_TEST_PORT=4000
run_sql "drop database if exists \`$DB_NAME\`;"

# drop database on mysql
export DUMPLING_TEST_PORT=3306
run_sql "drop database if exists \`$DB_NAME\`;"

# build data on mysql
run_sql "create database \`$DB_NAME\` DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;"
run_sql "create table \`$DB_NAME\`.\`$TABLE_NAME\` (id int unsigned not null auto_increment primary key, a varchar(24));"

# insert 100 records
run_sql_file "$cur/data/rows.t.000000000.sql"

# make sure the estimated count is accurate
run_sql "analyze table \`$DB_NAME\`.\`$TABLE_NAME\`"

# dumping
export DUMPLING_TEST_DATABASE=$DB_NAME
run_dumpling --rows 10 --loglevel debug

# The MySQL source path expects 10 files for insertion. Ultra uses a TiDB
# source, where --rows is region-based, so check_dumped_data_files relaxes only
# the ultra file-count assertion while keeping the import/diff verification.
check_dumped_data_files 10

cat "$cur/conf/lightning.toml"
# use lightning import data to tidb
run_lightning $cur/conf/lightning.toml

# check mysql and tidb data
check_sync_diff $cur/conf/diff_config.toml

# test dumpling with both rows and filesize
rm -rf "$DUMPLING_OUTPUT_DIR"
run_dumpling --rows 10 --filesize 140B --loglevel debug
# The MySQL source path expects 50 files for insertion.
check_dumped_data_files 50

# TiDB TABLESAMPLE/region splits do not promise the MySQL-style file sequence
# below. The following exact-name assertion remains valuable for non-ultra
# MySQL sources, while ultra validates correctness through Lightning and diff.
if [ "${TIDBX_ULTRA_DUMPLING:-0}" != "1" ]; then
  for i in `seq 0 9`
  do
    r=$(printf "%02d" $i)
    for j in `seq 0 4`
    do
      file_name="$DUMPLING_OUTPUT_DIR/$DB_NAME.$TABLE_NAME.0000000${r}000${j}.sql"
      if [ ! -f "$file_name" ]; then
        echo "file $file_name doesn't exist, which is not expected" && exit 1
      fi
    done
  done
fi

# drop database on tidb
export DUMPLING_TEST_PORT=4000
run_sql "drop database if exists \`$DB_NAME\`;"

cat "$cur/conf/lightning.toml"
# use lightning import data to tidb
run_lightning $cur/conf/lightning.toml

# check mysql and tidb data
check_sync_diff $cur/conf/diff_config.toml
