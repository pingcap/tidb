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

package kv_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	lkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func buildTestTable(t testing.TB, createSQL string, newCollation bool) table.Table {
	t.Helper()
	stmt, err := parser.New().ParseOneStmt(createSQL, "", "")
	require.NoError(t, err)
	sctx := mock.NewContext()
	sctx.GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeOn
	tblInfo, err := ddl.BuildTableInfoFromAST(ddl.NewMetaBuildContextWithSctx(sctx), stmt.(*ast.CreateTableStmt))
	require.NoError(t, err)
	tblInfo.ID = 100
	tblInfo.State = model.StatePublic
	if tblInfo.Partition != nil {
		tblInfo.Partition.DDLState = model.StatePublic
		for i := range tblInfo.Partition.Definitions {
			tblInfo.Partition.Definitions[i].ID = 101 + int64(i)
		}
	}
	tbl, err := tables.TableFromMetaWithCollate(newCollation, lkv.NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
	require.NoError(t, err)
	return tbl
}

func newDirectAndRefEncoders(t testing.TB, tbl table.Table) (encode.Encoder, encode.Encoder, []int) {
	t.Helper()
	makeEnc := func() encode.Encoder {
		worker, err := tables.TableFromMetaWithCollate(tbl.UseNewCollate(), lkv.NewPanickingAllocators(tbl.Meta().SepAutoInc()), tbl.Meta())
		require.NoError(t, err)
		en, err := lkv.NewTableKVEncoder(&encode.EncodingConfig{
			Table:  worker,
			Logger: log.L(),
			SessionOptions: encode.SessionOptions{
				Timestamp: 1234567890,
				SQLMode:   mysql.ModeStrictAllTables,
				SysVars:   map[string]string{"tidb_row_format_version": "2"},
			},
		}, nil)
		require.NoError(t, err)
		t.Cleanup(en.Close)
		return en
	}
	cols := tbl.Cols()
	perm := make([]int, len(cols)+1)
	inputIdx := 0
	for i, c := range cols {
		if c.IsGenerated() {
			perm[i] = -1
			continue
		}
		perm[i] = inputIdx
		inputIdx++
	}
	perm[len(cols)] = -1

	fast := makeEnc()
	ref := makeEnc()
	lkv.DisableDirectRowEncoderForTest(ref)
	return fast, ref, perm
}

func assertTableEncoderParity(t *testing.T, tbl table.Table, rows [][]types.Datum) {
	t.Helper()
	fast, ref, perm := newDirectAndRefEncoders(t, tbl)
	require.True(t, lkv.HasDirectRowEncoderForTest(fast))
	var firstGot, firstWant *lkv.Pairs
	for i, row := range rows {
		rowID := int64(100 + i)
		wantRaw, werr := ref.Encode(row, rowID, perm, 0)
		gotRaw, gerr := fast.Encode(row, rowID, perm, 0)
		if werr != nil {
			require.EqualError(t, gerr, werr.Error())
			continue
		}
		require.NoError(t, gerr)
		want, got := wantRaw.(*lkv.Pairs), gotRaw.(*lkv.Pairs)
		require.Equal(t, want.Pairs, got.Pairs)
		if firstGot == nil {
			firstGot, firstWant = got, want
		}
	}
	if firstGot != nil {
		// Verify earlier returned pairs were not mutated by subsequent Encode calls.
		require.Equal(t, firstWant.Pairs, firstGot.Pairs)
	}
}

func TestDirectRowEncoderParity(t *testing.T) {
	oldCheck := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheck) })

	tests := []struct {
		name   string
		schema string
		rows   [][]types.Datum
	}{
		{"record only, implicit row ID", "a int", [][]types.Datum{types.MakeDatums("42"), types.MakeDatums(nil)}},
		{"record only, int PK", "id bigint primary key clustered", [][]types.Datum{types.MakeDatums("-42"), types.MakeDatums("1")}},
		{"unsigned PK and nonclustered", "id bigint unsigned primary key clustered, s varchar(32), key(s)",
			[][]types.Datum{types.MakeDatums("18446744073709551615", "a"), types.MakeDatums("9223372036854775808", nil)}},
		{"nonclustered PK", "id varchar(32) primary key nonclustered, v float, key(v)",
			[][]types.Datum{types.MakeDatums("abc", "3.5"), types.MakeDatums("xyz", "0")}},
		{"overlapping, prefix, partial, generated, FK",
			`id bigint primary key clustered, a varchar(32), b decimal(12,3), x int default 5,
			 v int as (x+1), s int as (x+2) stored,
			 unique key(a,b), key(a(2)), key(v), key(s), key(x) where x is not null,
			 foreign key (x) references parent(id)`,
			[][]types.Datum{
				types.MakeDatums("-2", "杭州É  ", "-123.450", "5"),
				types.MakeDatums("2", nil, "0.000", nil),
			}},
		{"multi-valued index", "id bigint primary key clustered, j json, n int, index((cast(j as signed array))), key(n)",
			[][]types.Datum{
				types.MakeDatums("1", "[1,2,2,3]", "1"),
				types.MakeDatums("2", "[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70]", "2"),
				types.MakeDatums("3", "[]", "3"),
				types.MakeDatums("4", "[4]", "4"),
			}},
		{"enforced and unenforced check",
			"id bigint primary key clustered, a int, key(a), constraint positive check (a > 0), constraint soft check (a < 10) not enforced",
			[][]types.Datum{types.MakeDatums("1", "5"), types.MakeDatums("2", "-1"), types.MakeDatums("3", "20")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tbl := buildTestTable(t, "create table t("+tc.schema+") charset=utf8mb4 collate=utf8mb4_general_ci", true)
			assertTableEncoderParity(t, tbl, tc.rows)
		})
	}

	t.Run("row level checksum", func(t *testing.T) {
		oldChecksum := vardef.EnableRowLevelChecksum.Swap(true)
		t.Cleanup(func() { vardef.EnableRowLevelChecksum.Store(oldChecksum) })
		tbl := buildTestTable(t, "create table t(id bigint primary key clustered, a varchar(32), key(a)) charset=utf8mb4 collate=utf8mb4_general_ci", true)
		assertTableEncoderParity(t, tbl, [][]types.Datum{types.MakeDatums("1", "杭州É  "), types.MakeDatums("2", nil)})
	})

	t.Run("common handle v0 and v1", func(t *testing.T) {
		baseTbl := buildTestTable(t, `create table t(
			seq bigint, code varchar(32), label varchar(32), n int, j json,
			primary key (code(3), seq, label) clustered,
			unique key(n), key(label,seq), key(code(2)), key(n,code) where n is not null,
			key((cast(j as signed array)))) charset=utf8mb4 collate=utf8mb4_general_ci`, true)
		rows := [][]types.Datum{
			types.MakeDatums("-1", "杭州Élong", "AbC  ", "3", "[1,2,2]"),
			types.MakeDatums("2", "résumé", "É", nil, "[]"),
		}
		for _, ver := range []uint16{0, 1} {
			for _, newCollate := range []bool{false, true} {
				t.Run(fmt.Sprintf("v%d/newCollate=%t", ver, newCollate), func(t *testing.T) {
					meta := baseTbl.Meta().Clone()
					meta.CommonHandleVersion = ver
					tbl, err := tables.TableFromMetaWithCollate(newCollate, lkv.NewPanickingAllocators(false), meta)
					require.NoError(t, err)
					assertTableEncoderParity(t, tbl, rows)
				})
			}
		}
	})
}

func TestDirectRowEncoderPartitioned(t *testing.T) {
	oldCheck := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheck) })

	tests := []struct {
		name string
		ddl  string
		rows [][]types.Datum
	}{
		{
			"range with local indexes and check",
			`create table t(
				id bigint primary key clustered, a varchar(32), b int, j json,
				key(a, b), unique key(id, a), key(a(2)), index((cast(j as signed array))),
				constraint positive check (b is null or b > 0)
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by range (id) (partition p0 values less than (10), partition p1 values less than (100))`,
			[][]types.Datum{
				types.MakeDatums("1", "杭州É", "5", "[1,2]"),
				types.MakeDatums("50", "AbC  ", "-1", "[]"), // CHECK violation
				types.MakeDatums("500", nil, "-1", "[3]"),   // no matching partition (must fail before CHECK)
			},
		},
		{
			"hash with global unique and non-unique",
			`create table t(
				id bigint primary key clustered, a varchar(32), b int,
				unique key idx_u(a) global, key idx_g(b, a) global, key idx_l(a)
			) charset=utf8mb4 collate=utf8mb4_general_ci partition by hash (id) partitions 4`,
			[][]types.Datum{types.MakeDatums("1", "alpha", "10"), types.MakeDatums("2", nil, "20")},
		},
		{
			"implicit rowid with global v1",
			`create table t(
				id int, a varchar(32), b int,
				unique key idx_u(a) global, key idx_g(b) global, key idx_l(a, b)
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by range (id) (partition p0 values less than (10), partition p1 values less than (100))`,
			[][]types.Datum{types.MakeDatums("5", "x", "1"), types.MakeDatums("55", nil, "2")},
		},
		{
			"common handle PK with global index",
			`create table t(
				id bigint, code varchar(32), label varchar(32),
				primary key (id, code(3)) clustered, unique key idx_u(label) global, key idx_l(code, label)
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by range (id) (partition p0 values less than (10), partition p1 values less than (100))`,
			[][]types.Datum{types.MakeDatums("3", "杭州Élong", "L1"), types.MakeDatums("42", "résumé", nil)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tbl := buildTestTable(t, tc.ddl, true)
			require.NotNil(t, tbl.Meta().Partition)
			assertTableEncoderParity(t, tbl, tc.rows)
		})
	}

	t.Run("fallback during partition DDL", func(t *testing.T) {
		baseTbl := buildTestTable(t, `create table t(id int primary key clustered, a int, key(a))
			partition by range (id) (partition p0 values less than (10), partition p1 values less than (100))`, true)
		for _, mutate := range []func(*model.TableInfo){
			func(m *model.TableInfo) { m.Partition.DDLState = model.StateWriteReorganization },
			func(m *model.TableInfo) { m.Partition.NewTableID = 999 },
			func(m *model.TableInfo) { m.ExchangePartitionInfo = &model.ExchangePartitionInfo{ExchangePartitionDefID: 1} },
		} {
			meta := baseTbl.Meta().Clone()
			mutate(meta)
			tbl, err := tables.TableFromMetaWithCollate(true, lkv.NewPanickingAllocators(false), meta)
			require.NoError(t, err)
			en, err := lkv.NewBaseKVEncoder(&encode.EncodingConfig{Table: tbl, Logger: log.L()})
			require.NoError(t, err)
			require.False(t, en.BaseHasDirectRowEncoderForTest())
			en.SessionCtx.Close()
		}
	})
}

type recordingSink struct {
	records []common.KvPair
	indexes map[int64][]common.KvPair
	failAt  int
	calls   int
}

func newRecordingSink() *recordingSink {
	return &recordingSink{indexes: make(map[int64][]common.KvPair)}
}

func (s *recordingSink) OnFullBuf(memBuf *lkv.MemBuf, fullBuf *lkv.BytesBuf) {
	memBuf.Recycle(fullBuf)
}

func (s *recordingSink) EmitRecord(pair common.KvPair) error {
	s.calls++
	if s.failAt > 0 && s.calls == s.failAt {
		return errors.New("sink record error")
	}
	s.records = append(s.records, common.KvPair{Key: slices.Clone(pair.Key), Val: slices.Clone(pair.Val), RowID: slices.Clone(pair.RowID)})
	return nil
}

func (s *recordingSink) EmitIndex(indexID int64, pair common.KvPair) error {
	s.calls++
	if s.failAt > 0 && s.calls == s.failAt {
		return errors.New("sink index error")
	}
	s.indexes[indexID] = append(s.indexes[indexID], common.KvPair{Key: slices.Clone(pair.Key), Val: slices.Clone(pair.Val), RowID: slices.Clone(pair.RowID)})
	return nil
}

func TestDirectRowEncoderSinkParity(t *testing.T) {
	tbl := buildTestTable(t, `create table t(
		id bigint primary key clustered, a varchar(32), b int,
		unique key idx_u(a) global, key idx_g(b, a) global, key idx_l(a)
	) charset=utf8mb4 collate=utf8mb4_general_ci partition by hash (id) partitions 4`, true)

	makeBase := func() *lkv.BaseKVEncoder {
		worker, err := tables.TableFromMetaWithCollate(true, lkv.NewPanickingAllocators(false), tbl.Meta())
		require.NoError(t, err)
		en, err := lkv.NewBaseKVEncoder(&encode.EncodingConfig{
			Table: worker, Logger: log.L(),
			SessionOptions: encode.SessionOptions{Timestamp: 1234567890, SQLMode: mysql.ModeStrictAllTables},
		})
		require.NoError(t, err)
		t.Cleanup(en.SessionCtx.Close)
		return en
	}
	directEnc, refEnc := makeBase(), makeBase()
	require.True(t, directEnc.BaseHasDirectRowEncoderForTest())
	lkv.DisableBaseDirectRowEncoderForTest(refEnc)

	rows := [][]types.Datum{
		types.MakeDatums(int64(1), "alpha", int64(10)),
		types.MakeDatums(int64(2), nil, int64(20)),
	}
	directSink, fallbackSink := newRecordingSink(), newRecordingSink()
	var wantRecords []common.KvPair
	wantIndexes := make(map[int64][]common.KvPair)

	for i, row := range rows {
		rowID := int64(10 + i)
		wantPairs, err := refEnc.Record2KV(row, row, rowID)
		require.NoError(t, err)
		require.NoError(t, directEnc.Record2KVSink(row, row, rowID, directSink))
		require.NoError(t, refEnc.Record2KVSink(row, row, rowID, fallbackSink))
		for _, p := range wantPairs.Pairs {
			cp := common.KvPair{Key: slices.Clone(p.Key), Val: slices.Clone(p.Val), RowID: slices.Clone(p.RowID)}
			if tablecodec.IsRecordKey(p.Key) {
				wantRecords = append(wantRecords, cp)
			} else {
				idxID, err := tablecodec.DecodeIndexID(p.Key)
				require.NoError(t, err)
				wantIndexes[idxID] = append(wantIndexes[idxID], cp)
			}
		}
		wantPairs.Clear()
	}
	require.Equal(t, wantRecords, directSink.records)
	require.Equal(t, wantIndexes, directSink.indexes)
	require.Equal(t, wantRecords, fallbackSink.records)
	require.Equal(t, wantIndexes, fallbackSink.indexes)

	for failAt, msg := range map[int]string{1: "sink record error", 2: "sink index error"} {
		errSink := newRecordingSink()
		errSink.failAt = failAt
		require.ErrorContains(t, directEnc.Record2KVSink(rows[0], rows[0], 1, errSink), msg)
	}
}

func BenchmarkDirectRowEncoder(b *testing.B) {
	tbl := buildTestTable(b, `create table t(id bigint primary key clustered,
		a varchar(64), b varchar(64), c bigint, key(a,b), key(b,c), key(a,c)) charset=utf8mb4 collate=utf8mb4_general_ci`, true)
	row := types.MakeDatums("42", "杭州-region-001", "customer-004", "12345")
	run := func(b *testing.B, en encode.Encoder, perm []int) {
		b.ReportAllocs()
		for b.Loop() {
			pairs, err := en.Encode(row, 42, perm, 0)
			if err != nil {
				b.Fatal(err)
			}
			pairs.(*lkv.Pairs).Clear()
		}
	}
	b.Run("table", func(b *testing.B) {
		_, ref, perm := newDirectAndRefEncoders(b, tbl)
		run(b, ref, perm)
	})
	b.Run("direct", func(b *testing.B) {
		fast, _, perm := newDirectAndRefEncoders(b, tbl)
		run(b, fast, perm)
	})
}
