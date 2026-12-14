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

package importer

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"strconv"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestFastRowEncoderByteIdentical(t *testing.T) {
	p := parser.New()
	stmt, err := p.ParseOneStmt(
		"CREATE TABLE t (id BIGINT PRIMARY KEY, k1 BIGINT NOT NULL, k2 BIGINT UNSIGNED NOT NULL, k3 INT NOT NULL, k4 VARCHAR(16) NOT NULL, v VARCHAR(16), u BIGINT, d DOUBLE, d2 DOUBLE(10,2), vb VARBINARY(16), KEY idx_k1 (k1), KEY idx_k2 (k2), KEY idx_k3 (k3, k1), KEY idx_k4 (k4), UNIQUE KEY uk_u (u), UNIQUE KEY uk_k4 (k4))",
		"", "",
	)
	require.NoError(t, err)
	tblInfo, err := ddl.BuildTableInfoFromAST(metabuild.NewContext(), stmt.(*ast.CreateTableStmt))
	require.NoError(t, err)
	tblInfo.ID = 100
	tblInfo.State = model.StatePublic
	for _, col := range tblInfo.Columns {
		col.State = model.StatePublic
	}
	for _, idx := range tblInfo.Indices {
		idx.State = model.StatePublic
	}

	tbl, err := tables.TableFromMeta(kv.NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
	require.NoError(t, err)

	var mappings []*FieldMapping
	for _, col := range tbl.Cols() {
		mappings = append(mappings, &FieldMapping{Column: col})
	}
	ctrl := &LoadDataController{
		Plan: &Plan{
			TableInfo: tblInfo,
		},
		ASTArgs:       &ASTArgs{},
		Table:         tbl,
		FieldMappings: mappings,
		InsertColumns: tbl.Cols(),
	}
	mode, err := mysql.GetSQLMode(mysql.DefaultSQLMode)
	require.NoError(t, err)
	cfg := &encode.EncodingConfig{
		SessionOptions: encode.SessionOptions{
			SQLMode: mode,
			SysVars: map[string]string{
				"tidb_row_format_version": "2",
			},
		},
		Table:  tbl,
		Logger: log.L(),
	}

	fastEn, err := NewTableKVEncoder(cfg, ctrl)
	require.NoError(t, err)
	defer fastEn.Close()
	require.NotNil(t, fastEn.fastEnc)
	fastEn.SkipRowIDEncode = true

	slowEn, err := NewTableKVEncoder(cfg, ctrl)
	require.NoError(t, err)
	defer slowEn.Close()
	slowEn.fastEnc = nil
	slowEn.SkipRowIDEncode = true

	rows := [][]types.Datum{
		types.MakeDatums("1", "123456789", "987654", "42", "key_100", "val_1", "100", "123.456", "12.34", "bin1"),
		types.MakeDatums("2", "0", "18446744073709551615", "-2147483648", "", nil, nil, "-0.25", "99.99", ""),
		types.MakeDatums("3", "-9223372036854775808", "100", "7", "trailing ", "utf8_中文", "-55", "0", "0.00", "abc "),
	}
	// Verify Go-only float syntax ("1_000") is rejected by fastCastStringDatum so it falls back to SQL cast.
	_, ok := fastCastStringDatum(types.NewStringDatum("1_000"), &tblInfo.Columns[7].FieldType, fastEn.fastEnc.loc)
	require.False(t, ok)
	slowBatch := newEncodedKVGroupBatch(nil, len(rows))
	fastBatch := newEncodedKVGroupBatch(nil, len(rows))
	for idx, row := range rows {
		fastKVs, err := fastEn.Encode(row, int64(idx+1))
		require.NoError(t, err)
		slowKVs, err := slowEn.Encode(row, int64(idx+1))
		require.NoError(t, err)
		require.Equal(t, len(slowKVs.Pairs), len(fastKVs.Pairs), "row %d pair count mismatch", idx)
		for i := range slowKVs.Pairs {
			require.Equal(t, slowKVs.Pairs[i].Key, fastKVs.Pairs[i].Key, "row %d pair %d key mismatch", idx, i)
			require.Equal(t, slowKVs.Pairs[i].Val, fastKVs.Pairs[i].Val, "row %d pair %d val mismatch", idx, i)
		}
		_, err = slowBatch.add(slowKVs)
		require.NoError(t, err)
		_, err = fastEn.EncodeIntoBatch(row, int64(idx+1), fastBatch)
		require.NoError(t, err)
	}
	fastBatch.finalizeFastIndices()
	require.Equal(t, slowBatch.dataKVs, fastBatch.dataKVs)
	require.Equal(t, slowBatch.indexKVs, fastBatch.indexKVs)
	require.Equal(t, slowBatch.groupChecksum.MergedChecksum(), fastBatch.groupChecksum.MergedChecksum())
	slowBatch.reset()
	fastBatch.reset()
}

func TestFastRowEncoderAutoIncAndCommonHandle(t *testing.T) {
	testCases := []struct {
		name      string
		ddl       string
		rows      [][]types.Datum
		checkAuto autoid.AllocatorType
		wantBase  int64
	}{
		{
			name: "AutoIncrementSignedAndUnsigned",
			ddl:  "CREATE TABLE t_ai (id BIGINT AUTO_INCREMENT PRIMARY KEY, k BIGINT NOT NULL, c CHAR(16) NOT NULL, v VARCHAR(32), KEY idx_k (k), UNIQUE KEY uk_c (c))",
			rows: [][]types.Datum{
				types.MakeDatums("10", "100", "alpha", "hello"),
				types.MakeDatums("500", "200", "beta", nil),
				types.MakeDatums(nil, "300", "gamma", "fallback_null_autoinc"),
				types.MakeDatums("250", "400", "delta ", "trailing_char"),
			},
			checkAuto: autoid.AutoIncrementType,
			wantBase:  500,
		},
		{
			name: "AutoRandomPK",
			ddl:  "CREATE TABLE t_ar (id BIGINT PRIMARY KEY AUTO_RANDOM(5), v VARCHAR(32) NOT NULL, KEY idx_v (v))",
			rows: [][]types.Datum{
				types.MakeDatums("42", "row1"),
				types.MakeDatums("1000", "row2"),
				types.MakeDatums(nil, "row3_auto"),
			},
			checkAuto: autoid.AutoRandomType,
			wantBase:  1000,
		},
		{
			name: "CommonHandleCompositeIntPK",
			ddl:  "CREATE TABLE t_ch_int (w_id INT NOT NULL, d_id INT NOT NULL, o_id BIGINT NOT NULL, ol_num INT NOT NULL, qty INT NOT NULL, tag CHAR(12) NOT NULL, note VARCHAR(32), PRIMARY KEY (w_id, d_id, o_id, ol_num) CLUSTERED, KEY idx_qty (qty), UNIQUE KEY uk_tag (tag))",
			rows: [][]types.Datum{
				types.MakeDatums("1", "2", "100", "1", "5", "tag1", "note1"),
				types.MakeDatums("1", "2", "100", "2", "10", "tag2", nil),
				types.MakeDatums("3", "9", "99999", "15", "-1", "tag3 ", "utf8_数据"),
			},
		},
		{
			name: "CommonHandleVarcharPKNewCollate",
			ddl:  "CREATE TABLE t_ch_str (k1 VARCHAR(32) COLLATE utf8mb4_general_ci NOT NULL, k2 VARCHAR(16) COLLATE utf8mb4_bin NOT NULL, v1 VARCHAR(32) COLLATE utf8mb4_general_ci, v2 VARCHAR(16) COLLATE utf8mb4_bin, n BIGINT, PRIMARY KEY (k1, k2) CLUSTERED, KEY idx_v1 (v1), KEY idx_v2_k1 (v2, k1), UNIQUE KEY uk_n (n), UNIQUE KEY uk_v1 (v1))",
			rows: [][]types.Datum{
				types.MakeDatums("AbC", "x1", "Hello", "b1", "10"),
				types.MakeDatums("def", "x2 ", "World ", "b2  ", "20"),
				types.MakeDatums("ghi", "x3", nil, nil, nil),
			},
		},
		{
			name: "DecimalDateDatetimeTimestamp",
			ddl:  "CREATE TABLE t_dt (id BIGINT PRIMARY KEY, amt DECIMAL(12,2) NOT NULL, uamt DECIMAL(10,4) UNSIGNED, dt DATE NOT NULL, ts DATETIME NOT NULL, ts3 DATETIME(3), utc_ts TIMESTAMP, utc_ts6 TIMESTAMP(6), KEY idx_amt (amt), KEY idx_dt (dt), KEY idx_ts (ts))",
			rows: [][]types.Datum{
				types.MakeDatums("1", "12345.67", "99.5", "2026-02-28", "2026-12-12 23:59:59", "2024-02-29 12:34:56.78", "2025-06-15 08:30:00", "2025-06-15 08:30:00.123456"),
				types.MakeDatums("2", "-0.05", "0.0000", "2024-02-29", "2000-01-01 00:00:00", "2026-01-01 01:02:03", "1971-01-01 00:00:01", "2037-12-31 23:59:59.999999"),
				types.MakeDatums("3", "0", nil, "1999-12-31", "2026-05-01 10:20:30", nil, nil, nil),
				// Edge cases that should seamlessly fall back to slow path (rounding decimal, extra frac digits):
				types.MakeDatums("4", "12.345", "1.23456", "2026-03-15", "2026-03-15 09:08:07", "2026-03-15 09:08:07.12345", "1970-01-02 00:00:00", "2026-03-15 09:08:07"),
			},
		},
	}

	p := parser.New()
	mode, err := mysql.GetSQLMode(mysql.DefaultSQLMode)
	require.NoError(t, err)
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := p.ParseOneStmt(tc.ddl, "", "")
			require.NoError(t, err)
			tblInfo, err := ddl.BuildTableInfoFromAST(metabuild.NewContext(), stmt.(*ast.CreateTableStmt))
			require.NoError(t, err)
			tblInfo.ID = 200
			tblInfo.State = model.StatePublic
			for _, col := range tblInfo.Columns {
				col.State = model.StatePublic
			}
			for _, idx := range tblInfo.Indices {
				idx.State = model.StatePublic
			}

			makeEncoder := func(fast bool) (*TableKVEncoder, autoid.Allocators) {
				allocs := kv.NewPanickingAllocators(tblInfo.SepAutoInc())
				tbl, err := tables.TableFromMeta(allocs, tblInfo)
				require.NoError(t, err)
				var mappings []*FieldMapping
				for _, col := range tbl.Cols() {
					mappings = append(mappings, &FieldMapping{Column: col})
				}
				ctrl := &LoadDataController{
					Plan:          &Plan{TableInfo: tblInfo},
					ASTArgs:       &ASTArgs{},
					Table:         tbl,
					FieldMappings: mappings,
					InsertColumns: tbl.Cols(),
				}
				cfg := &encode.EncodingConfig{
					SessionOptions: encode.SessionOptions{
						SQLMode:        mode,
						SysVars:        map[string]string{"tidb_row_format_version": "2"},
						AutoRandomSeed: 42,
					},
					Table:  tbl,
					Logger: log.L(),
				}
				en, err := NewTableKVEncoder(cfg, ctrl)
				require.NoError(t, err)
				en.SkipRowIDEncode = true
				if fast {
					require.NotNil(t, en.fastEnc, "expected fastRowEncoder to be enabled for %s", tc.name)
				} else {
					en.fastEnc = nil
				}
				return en, allocs
			}

			fastEn, fastAllocs := makeEncoder(true)
			slowEn, slowAllocs := makeEncoder(false)

			slowBatch := newEncodedKVGroupBatch(nil, len(tc.rows))
			fastBatch := newEncodedKVGroupBatch(nil, len(tc.rows))
			for idx, row := range tc.rows {
				slowKVs, err := slowEn.Encode(row, int64(idx+1))
				require.NoError(t, err)
				_, err = slowBatch.add(slowKVs)
				require.NoError(t, err)

				_, err = fastEn.EncodeIntoBatch(row, int64(idx+1), fastBatch)
				require.NoError(t, err)
			}
			require.NoError(t, fastEn.Close())
			require.NoError(t, slowEn.Close())

			fastBatch.finalizeFastIndices()
			require.Equal(t, slowBatch.dataKVs, fastBatch.dataKVs)
			require.Equal(t, len(slowBatch.indexKVs), len(fastBatch.indexKVs))
			for idxID, slowPairs := range slowBatch.indexKVs {
				require.ElementsMatch(t, slowPairs, fastBatch.indexKVs[idxID], "index %d KV mismatch", idxID)
			}
			require.Equal(t, slowBatch.groupChecksum.MergedChecksum(), fastBatch.groupChecksum.MergedChecksum())
			if tc.wantBase > 0 {
				require.Equal(t, slowAllocs.Get(tc.checkAuto).Base(), fastAllocs.Get(tc.checkAuto).Base())
				require.GreaterOrEqual(t, fastAllocs.Get(tc.checkAuto).Base(), tc.wantBase)
			}
			slowBatch.reset()
			fastBatch.reset()
		})
	}
}

type bytesReadSeekCloser struct {
	*bytes.Reader
}

func (bytesReadSeekCloser) Close() error { return nil }

func BenchmarkImportPipeline(b *testing.B) {
	runBench := func(b *testing.B, ddlSQL string, csvBytes []byte, fast bool) {
		p := parser.New()
		stmt, err := p.ParseOneStmt(ddlSQL, "", "")
		require.NoError(b, err)
		tblInfo, err := ddl.BuildTableInfoFromAST(metabuild.NewContext(), stmt.(*ast.CreateTableStmt))
		require.NoError(b, err)
		tblInfo.ID = 100
		tblInfo.State = model.StatePublic
		for _, col := range tblInfo.Columns {
			col.State = model.StatePublic
		}
		for _, idx := range tblInfo.Indices {
			idx.State = model.StatePublic
		}
		tbl, err := tables.TableFromMeta(kv.NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
		require.NoError(b, err)
		var mappings []*FieldMapping
		for _, col := range tbl.Cols() {
			mappings = append(mappings, &FieldMapping{Column: col})
		}
		ctrl := &LoadDataController{
			Plan:          &Plan{TableInfo: tblInfo},
			ASTArgs:       &ASTArgs{},
			Table:         tbl,
			FieldMappings: mappings,
			InsertColumns: tbl.Cols(),
		}
		mode, err := mysql.GetSQLMode(mysql.DefaultSQLMode)
		require.NoError(b, err)
		cfg := &encode.EncodingConfig{
			SessionOptions: encode.SessionOptions{
				SQLMode: mode,
				SysVars: map[string]string{"tidb_row_format_version": "2"},
			},
			Table:  tbl,
			Logger: log.L(),
		}
		csvCfg := &config.CSVConfig{
			FieldsTerminatedBy: ",",
			FieldsEnclosedBy:   `"`,
			LinesTerminatedBy:  "\n",
			FieldNullDefinedBy: []string{`\N`},
		}
		b.ResetTimer()
		for range b.N {
			en, err := NewTableKVEncoder(cfg, ctrl)
			require.NoError(b, err)
			en.SkipRowIDEncode = true
			if !fast {
				en.fastEnc = nil
			}
			csvP, err := mydump.NewCSVParser(context.Background(), csvCfg, bytesReadSeekCloser{bytes.NewReader(csvBytes)}, 256*1024, nil, false, nil)
			require.NoError(b, err)
			var rowID int64
			batch := newEncodedKVGroupBatch(nil, 512)
			var batchBytes int64
			var batchRows int
			for {
				err := csvP.ReadRow()
				if errors.Cause(err) == io.EOF {
					break
				}
				require.NoError(b, err)
				rowID++
				r := csvP.LastRow()
				sz, err := en.EncodeIntoBatch(r.Row, rowID, batch)
				require.NoError(b, err)
				csvP.RecycleRow(r)
				batchBytes += sz
				batchRows++
				if uint64(batchBytes) >= DefaultMinDeliverBytes || batchRows >= DefaultMinDeliverRowCnt {
					batch.finalizeFastIndices()
					batch.reset()
					batch = newEncodedKVGroupBatch(nil, min(DefaultMinDeliverRowCnt, max(64, batchRows+32)))
					batchBytes = 0
					batchRows = 0
				}
			}
			batch.finalizeFastIndices()
			batch.reset()
			_ = en.Close()
		}
	}

	// Build 100k narrow 4-index CSV (~5 MiB)
	var narrowBuf bytes.Buffer
	rng := rand.New(rand.NewSource(1001))
	for id := int64(1); id <= 100_000; id++ {
		fmt.Fprintf(&narrowBuf, "%d,%d,%d,%d,key_%d,val_%d\n",
			id, rng.Int63n(100_000_000), rng.Int63n(100_000_000), rng.Intn(1_000_000), rng.Intn(500_000), id%100000)
	}
	narrowDDL := "CREATE TABLE t (id BIGINT PRIMARY KEY, k1 BIGINT NOT NULL, k2 BIGINT NOT NULL, k3 INT NOT NULL, k4 VARCHAR(16) NOT NULL, v VARCHAR(16) NOT NULL, KEY idx_k1 (k1), KEY idx_k2 (k2), KEY idx_k3 (k3, k1), KEY idx_k4 (k4))"

	// Build 50k wide 1-index CSV (~20 MiB)
	var wideBuf bytes.Buffer
	pad50 := "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMN"
	for id := int64(1); id <= 50_000; id++ {
		c1 := rng.Int63n(100_000_000)
		c2 := rng.Intn(1_000_000)
		wideBuf.WriteString(strconv.FormatInt(id, 10))
		wideBuf.WriteByte(',')
		wideBuf.WriteString(strconv.FormatInt(c1, 10))
		wideBuf.WriteByte(',')
		wideBuf.WriteString(strconv.Itoa(c2))
		wideBuf.WriteString(",12345.6789,tag_")
		wideBuf.WriteString(strconv.Itoa(c2 % 100000))
		for j := range 6 {
			wideBuf.WriteByte(',')
			wideBuf.WriteString(pad50)
			wideBuf.WriteString(strconv.FormatInt((id+int64(j))%100000000, 10))
		}
		wideBuf.WriteByte('\n')
	}
	wideDDL := "CREATE TABLE tw (id BIGINT PRIMARY KEY, c1 BIGINT NOT NULL, c2 INT NOT NULL, c3 DOUBLE NOT NULL, c4 VARCHAR(32) NOT NULL, c5 VARCHAR(64) NOT NULL, c6 VARCHAR(64) NOT NULL, c7 VARCHAR(64) NOT NULL, c8 VARCHAR(64) NOT NULL, c9 VARCHAR(64) NOT NULL, c10 VARCHAR(64) NOT NULL, KEY idx_c1 (c1))"

	b.Run("W1_Narrow4Idx_Slow", func(b *testing.B) { runBench(b, narrowDDL, narrowBuf.Bytes(), false) })
	b.Run("W1_Narrow4Idx_Fast", func(b *testing.B) { runBench(b, narrowDDL, narrowBuf.Bytes(), true) })
	b.Run("W3_Wide1Idx_Slow", func(b *testing.B) { runBench(b, wideDDL, wideBuf.Bytes(), false) })
	b.Run("W3_Wide1Idx_Fast", func(b *testing.B) { runBench(b, wideDDL, wideBuf.Bytes(), true) })
}
