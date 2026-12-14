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

func newDirectAndRefEncoders(t testing.TB, tbl table.Table, mode mysql.SQLMode, sysVars map[string]string) (encode.Encoder, encode.Encoder) {
	t.Helper()
	if sysVars == nil {
		sysVars = map[string]string{"tidb_row_format_version": "2"}
	}
	makeEnc := func() encode.Encoder {
		// Rebuild worker table from TableInfo to keep per-encoder state independent.
		worker, err := tables.TableFromMetaWithCollate(tbl.UseNewCollate(), lkv.NewPanickingAllocators(tbl.Meta().SepAutoInc()), tbl.Meta())
		require.NoError(t, err)
		cfg := &encode.EncodingConfig{
			Table:  worker,
			Logger: log.L(),
			SessionOptions: encode.SessionOptions{
				Timestamp: 1234567890,
				SQLMode:   mode,
				SysVars:   sysVars,
			},
		}
		en, err := lkv.NewTableKVEncoder(cfg, nil)
		require.NoError(t, err)
		t.Cleanup(en.Close)
		return en
	}
	fast := makeEnc()
	ref := makeEnc()
	lkv.DisableDirectRowEncoderForTest(ref)
	return fast, ref
}

func identityColumnPermutation(tbl table.Table) []int {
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
	return perm
}

func assertTableEncoderParity(t *testing.T, tbl table.Table, rows [][]types.Datum, expectDirect bool, mode mysql.SQLMode, sysVars map[string]string) {
	t.Helper()
	fast, ref := newDirectAndRefEncoders(t, tbl, mode, sysVars)
	require.Equal(t, expectDirect, lkv.HasDirectRowEncoderForTest(fast))
	perm := identityColumnPermutation(tbl)
	var firstGot, firstWant *lkv.Pairs
	for i, row := range rows {
		rowID := int64(100 + i)
		wantRaw, werr := ref.Encode(row, rowID, perm, 0)
		gotRaw, gerr := fast.Encode(row, rowID, perm, 0)
		if werr != nil {
			require.Error(t, gerr)
			require.EqualError(t, gerr, werr.Error())
			continue
		}
		require.NoError(t, gerr)
		want := wantRaw.(*lkv.Pairs)
		got := gotRaw.(*lkv.Pairs)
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
	tests := []struct {
		name   string
		schema string
		rows   [][]types.Datum
	}{
		{
			"record only, implicit row ID",
			"a int",
			[][]types.Datum{types.MakeDatums("42"), types.MakeDatums(nil)},
		},
		{
			"record only, integer PK",
			"id bigint primary key clustered",
			[][]types.Datum{types.MakeDatums("-42"), types.MakeDatums("1")},
		},
		{
			"record only, common handle",
			"s varchar(32), id bigint, a int, primary key(s(2),id) clustered",
			[][]types.Datum{types.MakeDatums("杭州É", "-1", nil), types.MakeDatums("Ab  ", "42", "7")},
		},
		{
			"overlapping indexes",
			"id bigint primary key clustered, a varchar(32), b decimal(12,3), d datetime, n int not null default 7, unique key(a,b), key(d,a), key(b,n)",
			[][]types.Datum{
				types.MakeDatums("-2", "杭州É  ", "-123.450", "2024-02-29 20:13:54", "5"),
				types.MakeDatums("2", nil, "0.000", nil, "6"),
			},
		},
		{
			"unsigned clustered",
			"id bigint unsigned primary key clustered, s varchar(32), key(s)",
			[][]types.Datum{types.MakeDatums("18446744073709551615", "a"), types.MakeDatums("9223372036854775808", "b")},
		},
		{
			"nonclustered primary",
			"id varchar(32) primary key nonclustered, v float, key(v)",
			[][]types.Datum{types.MakeDatums("abc", "3.5"), types.MakeDatums("xyz", "0")},
		},
		{
			"generated columns",
			"id bigint primary key clustered, x int default 5, v int as (x+1), s int as (x+2) stored, key(v), key(s)",
			[][]types.Datum{types.MakeDatums("42", "3"), types.MakeDatums("7", "10")},
		},
		{
			"mixed prefix partial and ordinary indexes",
			"id bigint primary key clustered, s varchar(32), n int, key(s,n), unique key(s(2)), key(n) where n is not null",
			[][]types.Datum{
				types.MakeDatums("1", "杭州abc", "2"),
				types.MakeDatums("2", "杭州xyz", nil),
				types.MakeDatums("3", nil, "4"),
			},
		},
		{
			"multi-valued index",
			"id bigint primary key clustered, j json, n int, index((cast(j as signed array))), key(n)",
			[][]types.Datum{
				types.MakeDatums("1", "[1,2,2,3]", "1"),
				types.MakeDatums("2", "[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70]", "2"),
				types.MakeDatums("3", "[]", "3"),
				types.MakeDatums("4", "[4]", "4"),
			},
		},
		{
			"foreign key",
			"id bigint primary key clustered, a int, key(a), foreign key (a) references parent(id)",
			[][]types.Datum{types.MakeDatums("1", "-1"), types.MakeDatums("2", "10")},
		},
	}

	oldChecksum := vardef.EnableRowLevelChecksum.Load()
	t.Cleanup(func() { vardef.EnableRowLevelChecksum.Store(oldChecksum) })

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tbl := buildTestTable(t, "create table t("+tc.schema+") charset=utf8mb4 collate=utf8mb4_general_ci", true)
			for _, checksum := range []bool{false, true} {
				vardef.EnableRowLevelChecksum.Store(checksum)
				assertTableEncoderParity(t, tbl, tc.rows, true, mysql.ModeStrictAllTables, map[string]string{"tidb_row_format_version": "2"})
			}
		})
	}
}

func TestDirectRowEncoderCommonHandle(t *testing.T) {
	baseTbl := buildTestTable(t, `create table t(
		seq bigint, code varchar(32), label varchar(32), n int, j json,
		primary key (code(3), seq, label) clustered,
		unique key(n), key(label,seq), key(code(2)), key(n,code) where n is not null,
		key((cast(j as signed array)))) charset=utf8mb4 collate=utf8mb4_general_ci`, true)
	require.True(t, baseTbl.Meta().IsCommonHandle)
	rows := [][]types.Datum{
		types.MakeDatums("-1", "杭州Élong", "AbC  ", "3", "[1,2,2]"),
		types.MakeDatums("2", "résumé", "É", nil, "[]"),
	}
	for _, version := range []uint16{0, 1} {
		for _, newCollation := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/newCollation=%t", version, newCollation), func(t *testing.T) {
				meta := baseTbl.Meta().Clone()
				meta.CommonHandleVersion = version
				tbl, err := tables.TableFromMetaWithCollate(newCollation, lkv.NewPanickingAllocators(false), meta)
				require.NoError(t, err)
				assertTableEncoderParity(t, tbl, rows, true, mysql.ModeStrictAllTables, nil)
			})
		}
	}
}

func TestDirectRowEncoderCheckConstraint(t *testing.T) {
	oldCheckConstraint := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheckConstraint) })

	for _, tc := range []struct {
		name       string
		constraint string
		expectErr  bool
	}{
		{"enforced check", "constraint positive check (a > 0)", true},
		{"unenforced check", "constraint positive check (a > 0) not enforced", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := buildTestTable(t, "create table t(id bigint primary key clustered, a int, key(a), "+tc.constraint+")", true)
			require.NotEmpty(t, tbl.Meta().Constraints)
			rows := [][]types.Datum{
				types.MakeDatums("1", "5"),
				types.MakeDatums("2", "-1"),
				types.MakeDatums("3", "10"),
			}
			fast, ref := newDirectAndRefEncoders(t, tbl, mysql.ModeStrictAllTables, nil)
			require.True(t, lkv.HasDirectRowEncoderForTest(fast))
			perm := identityColumnPermutation(tbl)
			for i, row := range rows {
				wantRaw, werr := ref.Encode(row, int64(i+1), perm, 0)
				gotRaw, gerr := fast.Encode(row, int64(i+1), perm, 0)
				if tc.expectErr && i == 1 {
					require.ErrorContains(t, werr, "positive")
					require.EqualError(t, gerr, werr.Error())
					continue
				}
				require.NoError(t, werr)
				require.NoError(t, gerr)
				require.Equal(t, wantRaw.(*lkv.Pairs).Pairs, gotRaw.(*lkv.Pairs).Pairs)
			}
		})
	}
}

func TestDirectRowEncoderPartitioned(t *testing.T) {
	oldCheckConstraint := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheckConstraint) })

	tests := []struct {
		name string
		ddl  string
		rows [][]types.Datum
	}{
		{
			name: "range partition with local indexes",
			ddl: `create table t(
				id bigint primary key clustered,
				a varchar(32),
				b int,
				j json,
				key(a, b),
				unique key(id, a),
				key(a(2)),
				index((cast(j as signed array)))
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (100),
				partition p2 values less than maxvalue
			)`,
			rows: [][]types.Datum{
				types.MakeDatums("1", "杭州É", "5", "[1,2]"),
				types.MakeDatums("50", "AbC  ", nil, "[]"),
				types.MakeDatums("200", nil, "9", "[3,3,4]"),
			},
		},
		{
			name: "hash partition with global unique and non-unique indexes",
			ddl: `create table t(
				id bigint primary key clustered,
				a varchar(32),
				b int,
				unique key idx_u(a) global,
				key idx_g(b, a) global,
				key idx_l(a)
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by hash (id) partitions 4`,
			rows: [][]types.Datum{
				types.MakeDatums("1", "alpha", "10"),
				types.MakeDatums("2", nil, "20"),
				types.MakeDatums("3", "杭州É  ", nil),
				types.MakeDatums("4", "beta", "10"),
			},
		},
		{
			name: "range partition with implicit rowid and global v1 index",
			ddl: `create table t(
				id int,
				a varchar(32),
				b int,
				unique key idx_u(a) global,
				key idx_g(b) global,
				key idx_l(a, b)
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (100)
			)`,
			rows: [][]types.Datum{
				types.MakeDatums("5", "x", "1"),
				types.MakeDatums("55", nil, "2"),
				types.MakeDatums("60", "y", nil),
			},
		},
		{
			name: "range partition with common handle PK and global index",
			ddl: `create table t(
				id bigint,
				code varchar(32),
				label varchar(32),
				primary key (id, code(3)) clustered,
				unique key idx_u(label) global,
				key idx_l(code, label)
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (100)
			)`,
			rows: [][]types.Datum{
				types.MakeDatums("3", "杭州Élong", "L1"),
				types.MakeDatums("42", "résumé", nil),
			},
		},
		{
			name: "range partition with check constraint and no-matching-partition error",
			ddl: `create table t(
				id int primary key clustered,
				a int,
				key(a),
				constraint positive check (a > 0)
			) partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (100)
			)`,
			rows: [][]types.Datum{
				types.MakeDatums("5", "1"),
				types.MakeDatums("50", "-1"),  // violates CHECK constraint
				types.MakeDatums("500", "-1"), // matches no partition (must fail with partition error first)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tbl := buildTestTable(t, tc.ddl, true)
			require.NotNil(t, tbl.Meta().Partition)
			assertTableEncoderParity(t, tbl, tc.rows, true, mysql.ModeStrictAllTables, nil)
		})
	}

	t.Run("fallback during partition DDL reorganization", func(t *testing.T) {
		baseTbl := buildTestTable(t, `create table t(id int primary key clustered, a int, key(a))
			partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (100)
			)`, true)
		for _, mutate := range []struct {
			name string
			fn   func(*model.TableInfo)
		}{
			{"ddl state not public", func(m *model.TableInfo) { m.Partition.DDLState = model.StateWriteReorganization }},
			{"new table id set", func(m *model.TableInfo) { m.Partition.NewTableID = 999 }},
			{"exchange partition active", func(m *model.TableInfo) { m.ExchangePartitionInfo = &model.ExchangePartitionInfo{ExchangePartitionDefID: 1} }},
		} {
			t.Run(mutate.name, func(t *testing.T) {
				meta := baseTbl.Meta().Clone()
				mutate.fn(meta)
				tbl, err := tables.TableFromMetaWithCollate(true, lkv.NewPanickingAllocators(false), meta)
				require.NoError(t, err)
				en, err := lkv.NewBaseKVEncoder(&encode.EncodingConfig{Table: tbl, Logger: log.L()})
				require.NoError(t, err)
				t.Cleanup(func() { en.SessionCtx.Close() })
				require.False(t, en.BaseHasDirectRowEncoderForTest())
			})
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

func (s *recordingSink) EmitRecord(key, val, rowID []byte) error {
	s.calls++
	if s.failAt > 0 && s.calls == s.failAt {
		return errors.New("sink record error")
	}
	s.records = append(s.records, common.KvPair{
		Key:   slices.Clone(key),
		Val:   slices.Clone(val),
		RowID: slices.Clone(rowID),
	})
	return nil
}

func (s *recordingSink) EmitIndex(indexID int64, key, val, rowID []byte) error {
	s.calls++
	if s.failAt > 0 && s.calls == s.failAt {
		return errors.New("sink index error")
	}
	s.indexes[indexID] = append(s.indexes[indexID], common.KvPair{
		Key:   slices.Clone(key),
		Val:   slices.Clone(val),
		RowID: slices.Clone(rowID),
	})
	return nil
}

func TestDirectRowEncoderSinkParity(t *testing.T) {
	oldCheckConstraint := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheckConstraint) })

	tests := []struct {
		name string
		ddl  string
		rows [][]types.Datum
	}{
		{
			name: "mixed indexes and check constraint",
			ddl: `create table t(
				id bigint primary key clustered,
				s varchar(32),
				n int,
				j json,
				key(s, n),
				unique key(s(2)),
				key(n) where n is not null,
				index((cast(j as signed array))),
				constraint pos check (n is null or n > 0)
			) charset=utf8mb4 collate=utf8mb4_general_ci`,
			rows: [][]types.Datum{
				types.MakeDatums(int64(1), "杭州abc", int64(2), types.CreateBinaryJSON([]any{int64(1), int64(2)}), types.CreateBinaryJSON([]any{int64(1), int64(2)})),
				types.MakeDatums(int64(2), "杭州xyz", nil, types.CreateBinaryJSON([]any{}), types.CreateBinaryJSON([]any{})),
				types.MakeDatums(int64(3), "bad", int64(-1), types.CreateBinaryJSON([]any{int64(3)}), types.CreateBinaryJSON([]any{int64(3)})),
			},
		},
		{
			name: "partitioned with local and global indexes",
			ddl: `create table t(
				id bigint primary key clustered,
				a varchar(32),
				b int,
				unique key idx_u(a) global,
				key idx_g(b, a) global,
				key idx_l(a)
			) charset=utf8mb4 collate=utf8mb4_general_ci
			partition by hash (id) partitions 4`,
			rows: [][]types.Datum{
				types.MakeDatums(int64(1), "alpha", int64(10)),
				types.MakeDatums(int64(2), nil, int64(20)),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tbl := buildTestTable(t, tc.ddl, true)
			makeBase := func() *lkv.BaseKVEncoder {
				worker, err := tables.TableFromMetaWithCollate(tbl.UseNewCollate(), lkv.NewPanickingAllocators(tbl.Meta().SepAutoInc()), tbl.Meta())
				require.NoError(t, err)
				en, err := lkv.NewBaseKVEncoder(&encode.EncodingConfig{
					Table:  worker,
					Logger: log.L(),
					SessionOptions: encode.SessionOptions{
						Timestamp: 1234567890,
						SQLMode:   mysql.ModeStrictAllTables,
						SysVars:   map[string]string{"tidb_row_format_version": "2"},
					},
				})
				require.NoError(t, err)
				t.Cleanup(en.SessionCtx.Close)
				return en
			}
			directEnc := makeBase()
			require.True(t, directEnc.BaseHasDirectRowEncoderForTest())
			refEnc := makeBase()
			lkv.DisableBaseDirectRowEncoderForTest(refEnc)

			directSink := newRecordingSink()
			fallbackSink := newRecordingSink()
			var wantRecords []common.KvPair
			wantIndexes := make(map[int64][]common.KvPair)

			for i, row := range tc.rows {
				rowID := int64(10 + i)
				wantPairs, werr := refEnc.Record2KV(row, row, rowID)
				derr := directEnc.Record2KVSink(row, row, rowID, directSink)
				ferr := refEnc.Record2KVSink(row, row, rowID, fallbackSink)
				if werr != nil {
					require.EqualError(t, derr, werr.Error())
					require.EqualError(t, ferr, werr.Error())
					continue
				}
				require.NoError(t, derr)
				require.NoError(t, ferr)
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

			// Verify sink error propagation on both record and index emissions.
			errSink := newRecordingSink()
			errSink.failAt = 1
			require.ErrorContains(t, directEnc.Record2KVSink(tc.rows[0], tc.rows[0], 1, errSink), "sink record error")
			errSink = newRecordingSink()
			errSink.failAt = 2
			require.ErrorContains(t, directEnc.Record2KVSink(tc.rows[0], tc.rows[0], 1, errSink), "sink index error")
		})
	}
}

func BenchmarkDirectRowEncoder(b *testing.B) {
	tbl := buildTestTable(b, `create table t(id bigint primary key clustered,
		a varchar(64), b varchar(64), c bigint, key(a,b), key(b,c), key(a,c)) charset=utf8mb4 collate=utf8mb4_general_ci`, true)
	row := types.MakeDatums("42", "杭州-region-001", "customer-004", "12345")
	perm := identityColumnPermutation(tbl)
	run := func(b *testing.B, en encode.Encoder) {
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
		_, ref := newDirectAndRefEncoders(b, tbl, mysql.ModeStrictAllTables, nil)
		run(b, ref)
	})
	b.Run("direct", func(b *testing.B) {
		fast, _ := newDirectAndRefEncoders(b, tbl, mysql.ModeStrictAllTables, nil)
		require.True(b, lkv.HasDirectRowEncoderForTest(fast))
		run(b, fast)
	})
}
