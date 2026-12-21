#!/bin/sh
#
# Copyright 2024 PingCAP, Inc. Licensed under Apache-2.0.

set -eu

export DUMPLING_TEST_PORT=4000

run_sql "drop database if exists partition_table"
run_sql "create database partition_table DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
export DUMPLING_TEST_DATABASE=partition_table

for data in "$DUMPLING_BASE_NAME"/data/*; do
  run_sql_file "$data"
done

run_dumpling

for file_path in "$DUMPLING_BASE_NAME"/data/*; do
  base_name=$(basename "$file_path")
  table_name="${base_name%.sql}"
  file_should_exist "$DUMPLING_BASE_NAME/result/$table_name.sql"
  file_should_exist "$DUMPLING_OUTPUT_DIR/partition_table.$table_name.000000000.sql"
  file_should_exist "$DUMPLING_OUTPUT_DIR/partition_table.$table_name-schema.sql"
  diff "$DUMPLING_BASE_NAME/result/$table_name.sql" "$DUMPLING_OUTPUT_DIR/partition_table.$table_name.000000000.sql"
  diff "$DUMPLING_BASE_NAME/result/$table_name-schema.sql" "$DUMPLING_OUTPUT_DIR/partition_table.$table_name-schema.sql"
done

# Each partition supplies a sample key. The prefixes 'A' and 'a' compare equal in TiDB.
export DUMPLING_TEST_DATABASE=""
run_sql "drop database if exists partition_table_ci"
run_sql "create database partition_table_ci"
export DUMPLING_TEST_DATABASE=partition_table_ci
run_sql "create table t (
  k varchar(8) character set utf8mb4 collate utf8mb4_general_ci not null,
  id int not null, v int, primary key (k, id) clustered
) partition by hash(id) partitions 2"
run_sql "insert into t values ('A',1,10),('a',2,30)"

rm -rf "$DUMPLING_OUTPUT_DIR"
run_dumpling --rows 1 --column-filter '{ matcher = ["partition_table_ci.t"], columns = ["id","v"] }'

set -- "$DUMPLING_OUTPUT_DIR"/partition_table_ci.t.[0-9]*.sql
[ "$#" -eq 2 ]
awk '/^INSERT INTO|^\(/' "$@" > "$DUMPLING_OUTPUT_DIR/actual"
diff -u - "$DUMPLING_OUTPUT_DIR/actual" <<'EOF'
INSERT INTO `t` (`id`,`v`) VALUES
(1,10);
INSERT INTO `t` (`id`,`v`) VALUES
(2,30);
EOF

# Distinct GBK samples for 中, 文 and 新 must not collapse into one prefix.
run_sql "create table t_gbk (
  k varchar(8) character set utf8mb4 collate utf8mb4_general_ci not null,
  id int not null, primary key (k, id) clustered
) partition by hash(id) partitions 3"
run_sql "insert into t_gbk values ('中',0),('中',3),('文',4),('新',2)"
check_charset() {
  client=$1
  results=$2
  shift 2
  out="$DUMPLING_OUTPUT_DIR/$client-$results"
  mkdir -p "$out"
  printf '%s\n' "$@" | sort > "$out/expected"
  set -- --params "character_set_client=$client,character_set_connection=$client,character_set_results=$results"
  if [ "$client" = "$results" ]; then
    set -- "$@" --column-filter '{ matcher = ["partition_table_ci.t_gbk"], columns = ["id"] }'
  fi
  DUMPLING_OUTPUT_DIR="$out/split" run_dumpling "$@" --rows 1
  DUMPLING_OUTPUT_DIR="$out/sequential" run_dumpling "$@"
  set -- "$out/split"/partition_table_ci.t_gbk.[0-9]*.sql
  [ "$#" -gt 1 ]
  for mode in split sequential; do
    awk '/^\(/ { sub(/[,;]$/, ""); print }' "$out/$mode"/partition_table_ci.t_gbk.[0-9]*.sql | sort > "$out/$mode/actual"
    diff -u "$out/expected" "$out/$mode/actual"
  done
}
check_charset gbk gbk '(0)' '(2)' '(3)' '(4)'

# Reading the sampled bytes in the wrong charset reverses these boundaries.
run_sql "truncate table t_gbk"
run_sql "insert into t_gbk values ('山文',0),('川文',1)"
check_charset gbk utf8mb4 "('山文',0)" "('川文',1)"
run_sql "truncate table t_gbk"
run_sql "insert into t_gbk values ('姘存枃',0),('鍖椾含',1)"
# The GBK result bytes for these keys spell 水文 and 北京 in UTF-8.
check_charset utf8mb4 gbk "('水文',0)" "('北京',1)"

# User SQL must still see the requested session charsets.
params='character_set_client=gbk,character_set_connection=gbk,character_set_results=utf8mb4'
matches="@@character_set_client='gbk' and @@character_set_connection='gbk' and @@character_set_results='utf8mb4'"
DUMPLING_OUTPUT_DIR="$DUMPLING_OUTPUT_DIR/where" run_dumpling --params "$params" --where "$matches and id=1"
[ "$(grep -h '^(' "$DUMPLING_OUTPUT_DIR/where"/partition_table_ci.t_gbk.[0-9]*.sql)" = "('鍖椾含',1);" ]
DUMPLING_OUTPUT_DIR="$DUMPLING_OUTPUT_DIR/sql" run_dumpling --params "$params" --sql "select $matches"
[ "$(sed -n '2p' "$DUMPLING_OUTPUT_DIR/sql/result.000000000.csv" | tr -d '\r')" = 1 ]

# A client/results mismatch must not disable splitting when a predicate is present.
DUMPLING_OUTPUT_DIR="$DUMPLING_OUTPUT_DIR/where-split" run_dumpling --params "$params" --where "$matches" --rows 1
set -- "$DUMPLING_OUTPUT_DIR/where-split"/partition_table_ci.t_gbk.[0-9]*.sql
[ "$#" -eq 2 ]
awk '/^\(/' "$@" | sort > "$DUMPLING_OUTPUT_DIR/where-split/actual"
printf "%s\n" "('姘存枃',0);" "('鍖椾含',1);" | sort | diff -u - "$DUMPLING_OUTPUT_DIR/where-split/actual"

# The header and the value must both contain the GBK bytes D6 D0 for 中.
run_sql 'create table t_header (`中` varchar(8) character set gbk primary key clustered)'
run_sql "insert into t_header values ('中')"
DUMPLING_OUTPUT_DIR="$DUMPLING_OUTPUT_DIR/header" run_dumpling --filetype csv \
  --params 'character_set_client=gbk,character_set_connection=gbk,character_set_results=gbk'
printf '"\326\320"\r\n"\326\320"\r\n' | diff -u - "$DUMPLING_OUTPUT_DIR/header/partition_table_ci.t_header.000000000.csv"

run_sql "drop database partition_table_ci"
