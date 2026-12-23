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

# Keep the source tables across target database drops in every import mode.
run_sql 'DROP DATABASE IF EXISTS charsets_outfile_source; CREATE DATABASE charsets_outfile_source;'

for source_charset in latin1 gbk gb18030; do
    case "$source_charset" in
        latin1)
            # TiDB's legacy latin1 encoder is a no-op, so use ASCII text while
            # retaining non-ASCII and invalid latin1 bytes in the binary columns.
            text_source_hex='63616665'
            text_utf8_hex='63616665'
            binary_hex='E98FFF'
            ;;
        gbk)
            text_source_hex='D6D0CEC4'
            text_utf8_hex='E4B8ADE69687'
            # Include a GBK trailing backslash followed by n, plus an invalid byte.
            binary_hex='815C6EFF'
            ;;
        gb18030)
            text_source_hex='D6D0CEC48139EE39'
            text_utf8_hex='E4B8ADE69687E39080'
            binary_hex='8139EE39815C6EFF'
            ;;
    esac

    case_dir="$TEST_DIR/charsets-outfile/$source_charset"
    data_dir="$case_dir/data"
    if [ -d "$case_dir" ]; then
        rm -r "$case_dir"
    fi
    mkdir -p "$data_dir"
    cat > "$data_dir/charsets_outfile-schema-create.sql" <<'SQL'
CREATE DATABASE charsets_outfile;
SQL
    cat > "$data_dir/charsets_outfile.mixed-schema.sql" <<'SQL'
CREATE TABLE mixed (
    id INT PRIMARY KEY,
    text_value VARCHAR(32),
    blob_value BLOB,
    varbinary_value VARBINARY(32),
    binary_value BINARY(16),
    bit_value BIT(64)
) DEFAULT CHARSET=utf8mb4;
SQL

    # Include invalid charset bytes, NUL, newline, tab, quote, backslash and comma,
    # plus separate NULL, empty, and literal null-marker values.
    run_sql "CREATE TABLE charsets_outfile_source.$source_charset (
        id INT PRIMARY KEY,
        text_value VARCHAR(32) CHARACTER SET $source_charset,
        blob_value BLOB,
        varbinary_value VARBINARY(32),
        binary_value BINARY(16),
        bit_value BIT(64)
    );
    INSERT INTO charsets_outfile_source.$source_charset VALUES
        (1, CONVERT(x'$text_utf8_hex' USING utf8mb4),
            x'${binary_hex}000A09225C2C', x'${binary_hex}000A09225C2C',
            x'${binary_hex}000A09225C2C', x'FF000A09225C2C1A'),
        (2, NULL, NULL, NULL, NULL, NULL),
        (3, '', x'', x'', x'', b'0'),
        (4, 'NULL', x'5C4E', x'5C4E', x'5C4E', x'4E554C4C');"
    run_sql "SELECT HEX(CONVERT(text_value USING binary)) AS source_text_hex,
        HEX(CONVERT(text_value USING utf8mb4)) AS utf8_text_hex
        FROM charsets_outfile_source.$source_charset WHERE id = 1;"
    check_contains "source_text_hex: $text_source_hex"
    check_contains "utf8_text_hex: $text_utf8_hex"

    # Text columns use UTF-8 internally. Encode the typed source text explicitly
    # before the server writes the CSV, and use the same charset for escaping.
    outfile="$data_dir/charsets_outfile.mixed.csv"
    outfile_sql_path=${outfile//\\/\\\\}
    outfile_sql_path=${outfile_sql_path//\'/\'\'}
    run_sql "SET character_set_client = '$source_charset';
        SELECT id, CONVERT(text_value USING binary), blob_value, varbinary_value, binary_value, bit_value
        FROM charsets_outfile_source.$source_charset ORDER BY id
        INTO OUTFILE '$outfile_sql_path'
        FIELDS TERMINATED BY ',' ENCLOSED BY '\"' ESCAPED BY '\\\\'
        LINES TERMINATED BY '\\n';"
    test -s "$outfile"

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
header = false
separator = ','
delimiter = '"'
terminator = "\n"
not-null = false
null = '\N'
backslash-escape = true
TOML

        run_sql 'DROP DATABASE IF EXISTS charsets_outfile;'
        run_lightning --config "$config_file" -d "$data_dir"
        run_sql "SELECT
            (SELECT COUNT(*) FROM charsets_outfile_source.$source_charset) AS source_rows,
            (SELECT COUNT(*) FROM charsets_outfile.mixed) AS imported_rows;"
        check_contains 'source_rows: 4'
        check_contains 'imported_rows: 4'

        run_sql "SELECT COUNT(*) AS mismatched_rows
            FROM charsets_outfile_source.$source_charset s
            LEFT JOIN charsets_outfile.mixed t ON s.id = t.id
            WHERE t.id IS NULL OR NOT (
                HEX(CONVERT(s.text_value USING utf8mb4)) <=> HEX(t.text_value)
                AND HEX(s.blob_value) <=> HEX(t.blob_value)
                AND HEX(s.varbinary_value) <=> HEX(t.varbinary_value)
                AND HEX(s.binary_value) <=> HEX(t.binary_value)
                AND HEX(s.bit_value) <=> HEX(t.bit_value));"
        check_contains 'mismatched_rows: 0'
        run_sql 'SELECT HEX(text_value) AS text_hex FROM charsets_outfile.mixed WHERE id = 1;'
        check_contains "text_hex: $text_utf8_hex"
    done
done

run_sql 'DROP DATABASE IF EXISTS charsets_outfile; DROP DATABASE IF EXISTS charsets_outfile_source;'
