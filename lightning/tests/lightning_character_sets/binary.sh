#!/bin/bash
#
# Copyright 2026 PingCAP, Inc.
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

for source_charset in latin1 gbk gb18030; do
    case "$source_charset" in
        latin1)
            text_bytes='caf\xe9'
            text_value='café'
            text_hex='636166C3A9'
            binary_bytes='\xe9\x8f\xff'
            binary_hex='E98FFF'
            fixed_hex='E98FFF0000000000'
            ;;
        gbk)
            text_bytes='\xd6\xd0\xce\xc4'
            text_value='中文'
            text_hex='E4B8ADE69687'
            # 0x5c is part of a GBK character, not an escape before the following n.
            binary_bytes='\x81\x5cn\xff'
            binary_hex='815C6EFF'
            fixed_hex='815C6EFF00000000'
            ;;
        gb18030)
            text_bytes='\xd6\xd0\xce\xc4\x81\x39\xee\x39'
            text_value='中文㐀'
            text_hex='E4B8ADE69687E39080'
            # Include a four-byte character, a GBK character ending in 0x5c, and an invalid byte.
            binary_bytes='\x81\x39\xee\x39\x81\x5cn\xff'
            binary_hex='8139EE39815C6EFF'
            fixed_hex='8139EE39815C6EFF'
            ;;
    esac

    case_dir="$TEST_DIR/charsets-binary/$source_charset"
    data_dir="$case_dir/data"
    mkdir -p "$data_dir"
    cat > "$data_dir/charsets_binary-schema-create.sql" <<'SQL'
CREATE DATABASE charsets_binary;
SQL
    cat > "$data_dir/charsets_binary.mixed-schema.sql" <<'SQL'
CREATE TABLE mixed (
    id INT PRIMARY KEY,
    text_value VARCHAR(32),
    blob_value BLOB,
    varbinary_value VARBINARY(16),
    binary_value BINARY(8),
    bit_value BIT(64)
) DEFAULT CHARSET=utf8mb4;
SQL
    {
        # Source order differs from table order, and the first field has no target column.
        printf 'ignored,bit_value,blob_value,id,binary_value,text_value,varbinary_value\n'
        # The BLOB also contains CSV escapes for NUL, newline, a quote, and a backslash.
        printf 'discard,"\xff","%b\\0\\n""\\\\",1,"%b","%b","%b"\n' \
            "$binary_bytes" "$binary_bytes" "$text_bytes" "$binary_bytes"
        printf 'discard,\\N,\\N,2,\\N,\\N,\\N\n'
        printf 'discard,"","",3,"","",""\n'
    } > "$data_dir/charsets_binary.mixed.csv"

    for import_mode in local tidb tidb-prepared; do
        backend="$import_mode"
        prepared=false
        if [ "$import_mode" = tidb-prepared ]; then
            backend=tidb
            prepared=true
        fi
        config_file="$case_dir/$import_mode.toml"
        cat > "$config_file" <<TOML
[lightning]
table-concurrency = 1

[tikv-importer]
backend = "$backend"
logical-import-prep-stmt = $prepared

[mydumper]
character-set = "utf8mb4"
data-character-set = "$source_charset"
data-invalid-char-replace = "?"

[mydumper.csv]
header = true
header-schema-match = true
separator = ','
delimiter = '"'
not-null = false
null = '\N'
backslash-escape = true

[[mydumper.ignore-columns]]
db = "charsets_binary"
table = "mixed"
columns = ["ignored"]
TOML

        run_sql 'DROP DATABASE IF EXISTS charsets_binary;'
        run_lightning --config "$config_file" -d "$data_dir"
        run_sql 'SELECT COUNT(*) AS row_count FROM charsets_binary.mixed;'
        check_contains 'row_count: 3'

        run_sql "SELECT text_value, HEX(text_value) AS text_hex,
            CONCAT('[', HEX(blob_value), ']') AS blob_hex,
            CONCAT('[', HEX(varbinary_value), ']') AS var_hex,
            CONCAT('[', HEX(binary_value), ']') AS fixed_hex,
            CONCAT('[', HEX(bit_value), ']') AS bit_hex
            FROM charsets_binary.mixed WHERE id = 1;"
        check_contains "text_value: $text_value"
        check_contains "text_hex: $text_hex"
        check_contains "blob_hex: [${binary_hex}000A225C]"
        check_contains "var_hex: [$binary_hex]"
        check_contains "fixed_hex: [$fixed_hex]"
        check_contains 'bit_hex: [FF]'

        run_sql 'SELECT COUNT(*) AS null_rows FROM charsets_binary.mixed WHERE id = 2
            AND text_value IS NULL AND blob_value IS NULL AND varbinary_value IS NULL
            AND binary_value IS NULL AND bit_value IS NULL;'
        check_contains 'null_rows: 1'
        run_sql "SELECT COUNT(*) AS empty_rows FROM charsets_binary.mixed WHERE id = 3
            AND text_value = '' AND blob_value = x'' AND varbinary_value = x''
            AND HEX(binary_value) = '0000000000000000' AND bit_value = 0;"
        check_contains 'empty_rows: 1'
    done
done

run_sql 'DROP DATABASE IF EXISTS charsets_binary;'
