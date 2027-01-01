// Copyright 2021 PingCAP, Inc.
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

package tables_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	lkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/table/tables/testutil"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/stretchr/testify/require"
)

func TestMultiColumnCommonHandle(t *testing.T) {
	tblInfo := buildTableInfo(t, "create table t (a int, b int, u varchar(64) unique, nu varchar(64), primary key (a, b), index nu (nu))")
	var idxUnique, idxNonUnique table.Index
	for _, idxInfo := range tblInfo.Indices {
		idx, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
		require.NoError(t, err)
		if idxInfo.Name.L == "u" {
			idxUnique = idx
		} else if idxInfo.Name.L == "nu" {
			idxNonUnique = idx
		}
	}
	var a, b *model.ColumnInfo
	for _, col := range tblInfo.Columns {
		if col.Name.String() == "a" {
			a = col
		} else if col.Name.String() == "b" {
			b = col
		}
	}
	require.NotNil(t, a)
	require.NotNil(t, b)

	store := testkit.CreateMockStore(t)
	txn, err := store.Begin()
	require.NoError(t, err)
	mockCtx := mock.NewContext()
	sc := mockCtx.GetSessionVars().StmtCtx
	// create index for "insert t values (3, 2, "abc", "abc")
	idxColVals := types.MakeDatums("abc")
	handleColVals := types.MakeDatums(3, 2)
	encodedHandle, err := codec.EncodeKey(sc.TimeZone(), nil, handleColVals...)
	require.NoError(t, err)
	commonHandle, err := kv.NewCommonHandle(encodedHandle)
	require.NoError(t, err)
	_ = idxNonUnique
	for _, idx := range []table.Index{idxUnique, idxNonUnique} {
		key, _, err := idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), idxColVals, commonHandle, nil)
		require.NoError(t, err)
		_, err = idx.Create(mockCtx.GetTableCtx(), txn, idxColVals, commonHandle, nil)
		require.NoError(t, err)
		val, err := kv.GetValue(context.Background(), txn, key)
		require.NoError(t, err)
		colInfo := tables.BuildRowcodecColInfoForIndexColumns(idx.Meta(), tblInfo)
		colInfo = append(colInfo, rowcodec.ColInfo{
			ID:         a.ID,
			IsPKHandle: false,
			Ft:         rowcodec.FieldTypeFromModelColumn(a),
		})
		colInfo = append(colInfo, rowcodec.ColInfo{
			ID:         b.ID,
			IsPKHandle: false,
			Ft:         rowcodec.FieldTypeFromModelColumn(b),
		})
		colVals, err := tablecodec.DecodeIndexKV(key, val, 1, tablecodec.HandleDefault, colInfo)
		require.NoError(t, err)
		require.Len(t, colVals, 3)
		_, d, err := codec.DecodeOne(colVals[0])
		require.NoError(t, err)
		require.Equal(t, "abc", d.GetString())
		_, d, err = codec.DecodeOne(colVals[1])
		require.NoError(t, err)
		require.Equal(t, int64(3), d.GetInt64())
		_, d, err = codec.DecodeOne(colVals[2])
		require.NoError(t, err)
		require.Equal(t, int64(2), d.GetInt64())
		handle, err := tablecodec.DecodeIndexHandle(key, val, 1)
		require.NoError(t, err)
		require.False(t, handle.IsInt())
		require.Equal(t, commonHandle.Encoded(), handle.Encoded())
	}
}

func TestSingleColumnCommonHandle(t *testing.T) {
	tblInfo := buildTableInfo(t, "create table t (a varchar(255) primary key, u int unique, nu int, index nu (nu))")
	var idxUnique, idxNonUnique table.Index
	for _, idxInfo := range tblInfo.Indices {
		idx, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
		require.NoError(t, err)
		if idxInfo.Name.L == "u" {
			idxUnique = idx
		} else if idxInfo.Name.L == "nu" {
			idxNonUnique = idx
		}
	}
	store := testkit.CreateMockStore(t)
	txn, err := store.Begin()
	require.NoError(t, err)

	mockCtx := mock.NewContext()
	sc := mockCtx.GetSessionVars().StmtCtx
	// create index for "insert t values ('abc', 1, 1)"
	idxColVals := types.MakeDatums(1)
	handleColVals := types.MakeDatums("abc")
	encodedHandle, err := codec.EncodeKey(sc.TimeZone(), nil, handleColVals...)
	require.NoError(t, err)
	commonHandle, err := kv.NewCommonHandle(encodedHandle)
	require.NoError(t, err)

	for _, idx := range []table.Index{idxUnique, idxNonUnique} {
		key, _, err := idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), idxColVals, commonHandle, nil)
		require.NoError(t, err)
		_, err = idx.Create(mockCtx.GetTableCtx(), txn, idxColVals, commonHandle, nil)
		require.NoError(t, err)
		val, err := kv.GetValue(context.Background(), txn, key)
		require.NoError(t, err)
		colVals, err := tablecodec.DecodeIndexKV(key, val, 1, tablecodec.HandleDefault,
			tables.BuildRowcodecColInfoForIndexColumns(idx.Meta(), tblInfo))
		require.NoError(t, err)
		require.Len(t, colVals, 2)
		_, d, err := codec.DecodeOne(colVals[0])
		require.NoError(t, err)
		require.Equal(t, int64(1), d.GetInt64())
		_, d, err = codec.DecodeOne(colVals[1])
		require.NoError(t, err)
		require.Equal(t, "abc", d.GetString())
		handle, err := tablecodec.DecodeIndexHandle(key, val, 1)
		require.NoError(t, err)
		require.False(t, handle.IsInt())
		require.Equal(t, commonHandle.Encoded(), handle.Encoded())

		unTouchedVal := append([]byte{1}, val[1:]...)
		unTouchedVal = append(unTouchedVal, kv.UnCommitIndexKVFlag)
		_, err = tablecodec.DecodeIndexKV(key, unTouchedVal, 1, tablecodec.HandleDefault,
			tables.BuildRowcodecColInfoForIndexColumns(idx.Meta(), tblInfo))
		require.NoError(t, err)
	}
}

func buildTableInfo(t testing.TB, sql string) *model.TableInfo {
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	tblInfo, err := ddl.BuildTableInfoFromAST(metabuild.NewContext(), stmt.(*ast.CreateTableStmt))
	require.NoError(t, err)
	return tblInfo
}

func newBinaryUniqueKeyEncoder(t testing.TB) (table.Table, *lkv.BaseKVEncoder, []types.Datum) {
	t.Helper()
	tblInfo := buildTableInfo(t, "create table t (id int primary key clustered, b varbinary(1024), unique key k (b))")
	tblInfo.State = model.StatePublic
	tbl, err := tables.TableFromMeta(lkv.NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
	require.NoError(t, err)
	encoder, err := lkv.NewBaseKVEncoder(&encode.EncodingConfig{Table: tbl})
	require.NoError(t, err)
	t.Cleanup(encoder.SessionCtx.Close)
	return tbl, encoder, types.MakeDatums(1, make([]byte, 1024))
}

func TestAddRecordBinaryUniqueKeyAllocations(t *testing.T) {
	tbl, encoder, record := newBinaryUniqueKeyEncoder(t)
	allocs := func(mode table.DupKeyCheckMode) float64 {
		return testing.AllocsPerRun(100, func() {
			_, err := tbl.AddRecord(encoder.SessionCtx.GetTableCtx(), encoder.SessionCtx.Txn(), record, mode)
			require.NoError(t, err)
			encoder.SessionCtx.TakeKvPairs().Clear()
		})
	}
	// The encoder's transaction always reports missing keys. Allow a small fixed
	// checking overhead, but no allocation of duplicate-key diagnostics on success.
	withoutCheck := allocs(table.DupKeyCheckSkip)
	withCheck := allocs(table.DupKeyCheckInPlace)
	require.LessOrEqual(t, withCheck, withoutCheck+2)
}

func BenchmarkAddRecordBinaryUniqueKey(b *testing.B) {
	tbl, encoder, record := newBinaryUniqueKeyEncoder(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, err := tbl.AddRecord(encoder.SessionCtx.GetTableCtx(), encoder.SessionCtx.Txn(), record, table.DupKeyCheckInPlace)
		if err != nil {
			b.Fatal(err)
		}
		encoder.SessionCtx.TakeKvPairs().Clear()
	}
}

func TestIndexKVGenerator(t *testing.T) {
	sc := mock.NewContext().GetSessionVars().StmtCtx
	for _, tc := range []struct {
		name   string
		sql    string
		values []types.Datum
		want   [][]types.Datum
	}{
		{"plain", "create table t (a int, unique index i(a))", types.MakeDatums(7), [][]types.Datum{types.MakeDatums(7)}},
		{"plain null", "create table t (a int, unique index i(a))", types.MakeDatums(nil), [][]types.Datum{types.MakeDatums(nil)}},
		{"multi", "create table t (a json, unique index i((cast(a as signed array))))", types.MakeDatums(types.CreateBinaryJSON([]any{int64(7), int64(8), int64(7)})), [][]types.Datum{types.MakeDatums(7), types.MakeDatums(8)}},
		{"empty", "create table t (a json, unique index i((cast(a as signed array))))", types.MakeDatums(types.CreateBinaryJSON([]any{})), nil},
		{"null", "create table t (a json, unique index i((cast(a as signed array))))", types.MakeDatums(nil), [][]types.Datum{types.MakeDatums(nil)}},
		{"composite", "create table t (a json, b int, unique index i(b, (cast(a as signed array))))", types.MakeDatums(3, types.CreateBinaryJSON([]any{int64(7), int64(8), int64(7)})), [][]types.Datum{types.MakeDatums(3, 7), types.MakeDatums(3, 8)}},
		{"composite prefix", "create table t (a json, b varchar(8), unique index i(b(2), (cast(a as signed array))))", types.MakeDatums("abcd", types.CreateBinaryJSON([]any{int64(7), int64(8)})), [][]types.Datum{types.MakeDatums("abcd", 7), types.MakeDatums("abcd", 8)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tblInfo := buildTableInfo(t, tc.sql)
			idx, err := tables.NewIndex(tblInfo.ID, tblInfo, tblInfo.Indices[0])
			require.NoError(t, err)
			iter := idx.GenIndexKVIter(sc.ErrCtx(), sc.TimeZone(), tc.values, kv.IntHandle(1), nil)
			var retained [][]types.Datum
			for _, want := range tc.want {
				require.True(t, iter.Valid())
				values := iter.PeekIndexedValues()
				require.Equal(t, want, values)
				require.Equal(t, values, iter.PeekIndexedValues()) // Access does not advance.
				retained = append(retained, values)
				wantKey, wantDistinct, err := idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), want, kv.IntHandle(1), nil)
				require.NoError(t, err)
				key, value, distinct, err := iter.Next(nil, nil)
				require.NoError(t, err)
				require.Equal(t, wantKey, key)
				require.Equal(t, wantDistinct, distinct)
				wantValue, err := idx.GenIndexValue(sc.ErrCtx(), sc.TimeZone(), distinct, false, want, kv.IntHandle(1), nil, nil)
				require.NoError(t, err)
				require.Equal(t, wantValue, value)
			}
			require.False(t, iter.Valid())
			require.Equal(t, tc.want, retained) // Advancing does not reuse entry slices.
		})
	}
}

type failingGeneratorIndex struct {
	table.Index
	keyErr, valueErr error
}

func (idx *failingGeneratorIndex) GenIndexKey(_ errctx.Context, _ *time.Location, _ []types.Datum, _ kv.Handle, _ []byte) ([]byte, bool, error) {
	return []byte("key"), true, idx.keyErr
}

func (idx *failingGeneratorIndex) GenIndexValue(_ errctx.Context, _ *time.Location, _, _ bool, _ []types.Datum, _ kv.Handle, _ []types.Datum, _ []byte) ([]byte, error) {
	return nil, idx.valueErr
}

func TestIndexKVGeneratorErrors(t *testing.T) {
	sc := mock.NewContext().GetSessionVars().StmtCtx
	keyErr, valueErr := fmt.Errorf("key error"), fmt.Errorf("value error")
	idx := &failingGeneratorIndex{keyErr: keyErr, valueErr: valueErr}
	values := types.MakeDatums(7)
	iter := table.NewPlainIndexKVGenerator(idx, sc.ErrCtx(), sc.TimeZone(), kv.IntHandle(1), nil, values)
	_, _, _, err := iter.Next(nil, nil)
	require.ErrorIs(t, err, keyErr)
	require.True(t, iter.Valid())
	require.Equal(t, values, iter.PeekIndexedValues())

	_, _, err = iter.NextKey(nil)
	require.ErrorIs(t, err, keyErr)
	require.True(t, iter.Valid())

	idx.keyErr = nil
	_, _, _, err = iter.Next(nil, nil)
	require.ErrorIs(t, err, valueErr)
	require.True(t, iter.Valid())
	require.Equal(t, values, iter.PeekIndexedValues())

	// Key-only iteration succeeds even though value encoding would fail.
	key, distinct, err := iter.NextKey(nil)
	require.NoError(t, err)
	require.Equal(t, []byte("key"), key)
	require.True(t, distinct)
	require.False(t, iter.Valid())
}

func TestGenIndexValueFromIndex(t *testing.T) {
	tblInfo := buildTableInfo(t, "create table a (a int primary key, b int not null, c text, unique key key_b(b));")
	tblInfo.State = model.StatePublic
	tbl, err := tables.TableFromMeta(lkv.NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
	require.NoError(t, err)

	sessionOpts := encode.SessionOptions{
		SQLMode:   mysql.ModeStrictAllTables,
		Timestamp: 1234567890,
	}

	encoder, err := lkv.NewBaseKVEncoder(&encode.EncodingConfig{
		Table:          tbl,
		SessionOptions: sessionOpts,
	})
	require.NoError(t, err)
	encoder.SessionCtx.GetTableCtx().GetRowEncodingConfig().RowEncoder.Enable = true

	data1 := []types.Datum{
		types.NewIntDatum(1),
		types.NewIntDatum(23),
		types.NewStringDatum("4.csv"),
	}
	_, err = encoder.AddRecord(data1)
	require.NoError(t, err)
	kvPairs := encoder.SessionCtx.TakeKvPairs()

	indexKey := kvPairs.Pairs[1].Key
	indexValue := kvPairs.Pairs[1].Val

	_, idxID, _, err := tablecodec.DecodeIndexKey(indexKey)
	require.NoError(t, err)

	idxInfo := model.FindIndexInfoByID(tbl.Meta().Indices, idxID)

	valueStr, err := tables.GenIndexValueFromIndex(indexKey, indexValue, tbl.Meta(), idxInfo)
	require.NoError(t, err)
	require.Equal(t, []string{"23"}, valueStr)
}

func TestGenIndexValueWithLargePaddingSize(t *testing.T) {
	// ref https://github.com/pingcap/tidb/issues/47115
	tblInfo := buildTableInfo(t, "create table t (a int, b int, k varchar(255), primary key (a, b), key (k))")
	var idx table.Index
	var err error
	for _, idxInfo := range tblInfo.Indices {
		if !idxInfo.Primary {
			idx, err = tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
			require.NoError(t, err)
			break
		}
	}
	var a, b *model.ColumnInfo
	for _, col := range tblInfo.Columns {
		if col.Name.String() == "a" {
			a = col
		} else if col.Name.String() == "b" {
			b = col
		}
	}
	require.NotNil(t, a)
	require.NotNil(t, b)

	store := testkit.CreateMockStore(t)
	txn, err := store.Begin()
	require.NoError(t, err)
	mockCtx := mock.NewContext()
	sc := mockCtx.GetSessionVars().StmtCtx
	padding := strings.Repeat(" ", 128)
	idxColVals := types.MakeDatums("abc" + padding)
	handleColVals := types.MakeDatums(1, 2)
	encodedHandle, err := codec.EncodeKey(sc.TimeZone(), nil, handleColVals...)
	require.NoError(t, err)
	commonHandle, err := kv.NewCommonHandle(encodedHandle)
	require.NoError(t, err)

	key, _, err := idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), idxColVals, commonHandle, nil)
	require.NoError(t, err)
	_, err = idx.Create(mockCtx.GetTableCtx(), txn, idxColVals, commonHandle, nil)
	require.NoError(t, err)
	val, err := kv.GetValue(context.Background(), txn, key)
	require.NoError(t, err)
	colInfo := tables.BuildRowcodecColInfoForIndexColumns(idx.Meta(), tblInfo)
	colInfo = append(colInfo, rowcodec.ColInfo{
		ID:         a.ID,
		IsPKHandle: false,
		Ft:         rowcodec.FieldTypeFromModelColumn(a),
	})
	colInfo = append(colInfo, rowcodec.ColInfo{
		ID:         b.ID,
		IsPKHandle: false,
		Ft:         rowcodec.FieldTypeFromModelColumn(b),
	})
	colVals, err := tablecodec.DecodeIndexKV(key, val, 1, tablecodec.HandleDefault, colInfo)
	require.NoError(t, err)
	require.Len(t, colVals, 3)
	_, d, err := codec.DecodeOne(colVals[0])
	require.NoError(t, err)
	require.Equal(t, "abc"+padding, d.GetString())
	_, d, err = codec.DecodeOne(colVals[1])
	require.NoError(t, err)
	require.Equal(t, int64(1), d.GetInt64())
	_, d, err = codec.DecodeOne(colVals[2])
	require.NoError(t, err)
	require.Equal(t, int64(2), d.GetInt64())
	handle, err := tablecodec.DecodeIndexHandle(key, val, 1)
	require.NoError(t, err)
	require.False(t, handle.IsInt())
	require.Equal(t, commonHandle.Encoded(), handle.Encoded())
}

// See issue: https://github.com/pingcap/tidb/issues/55313
func TestTableOperationsInDDLDropIndexWriteOnly(t *testing.T) {
	store, do := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, key a(a), key(b))")
	tk.MustExec("insert into t values(1, 1), (2, 2), (3, 3)")
	// use MDL to block drop index DDL in `StateWriteOnly`
	tk.MustExec("begin pessimistic")
	tk.MustQuery("select * from t order by a asc").Check(testkit.Rows("1 1", "2 2", "3 3"))
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	ch := make(chan struct{})
	go func() {
		defer close(ch)
		// run `DROP INDEX` in background, because a transaction is started,
		// the DDL will hang in state `StateWriteOnly` until all transactions are committed or rollback.
		tk3 := testkit.NewTestKit(t, store)
		tk3.MustExec("use test")
		tk3.MustExec("alter table t drop index a")
	}()

	defer func() {
		// after test case, clear transactions and wait background goroutine exit.
		tk.MustExec("rollback")
		tk2.MustExec("rollback")
		select {
		case <-ch:
		case <-time.After(time.Minute):
			require.FailNow(t, "timeout")
		}
	}()

	start := time.Now()
	for {
		time.Sleep(20 * time.Millisecond)
		// wait the DDL state change to `StateWriteOnly`
		tblInfo, err := do.InfoSchema().TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		if state := tblInfo.Indices[0].State; state != model.StatePublic {
			require.Equal(t, model.StateWriteOnly, state)
			break
		}
		if time.Since(start) > time.Minute {
			require.FailNow(t, "timeout")
		}
	}

	// tk2 is used to do some operations when DDL is in state `WriteOnly`.
	// In this state, the dropping index is still written.
	// We set `@@tidb_txn_assertion_level='STRICT'` to detect any inconsistency.
	tk2.MustExec("set @@tidb_txn_assertion_level='STRICT'")
	tk2.MustExec("begin pessimistic")
	// insert new values.
	tk2.MustExec("insert into t values(4, 4), (5, 5), (6, 6)")
	// delete some rows: 1 in storage, 1 in memory buffer.
	tk2.MustExec("delete from t where a in (1, 4)")
	// update some rows: 1 in storage, 1 in memory buffer.
	tk2.MustExec("update t set a = a + 10 where a in (2, 6)")
	// should be tested in `StateWriteOnly` state.
	tblInfo, err := tk2.Session().GetInfoSchema().TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Equal(t, model.StateWriteOnly, tblInfo.Indices[0].State)
	// commit should success without any assertion fail.
	tk2.MustExec("commit")
}

// See issue: https://github.com/pingcap/tidb/issues/62337
func TestForceLockNonUniqueIndexInDDLMergingTempIndex(t *testing.T) {
	tblInfo := buildTableInfo(t, "create table t (id int primary key, k int, key k(k))")

	var idxInfo *model.IndexInfo
	for _, info := range tblInfo.Indices {
		if info.Name.L == "k" {
			idxInfo = info
			break
		}
	}

	require.NotNil(t, idxInfo)
	cases := []struct {
		idxState      model.SchemaState
		backfillState model.BackfillState
		forceLock     bool
	}{
		{model.StateWriteReorganization, model.BackfillStateReadyToMerge, true},
		{model.StateWriteReorganization, model.BackfillStateMerging, true},
		{model.StatePublic, model.BackfillStateInapplicable, false},
	}

	mockCtx := mock.NewContext()
	store := testkit.CreateMockStore(t)
	h := kv.IntHandle(1)
	indexedValues := []types.Datum{types.NewIntDatum(100)}
	idx, err := tables.NewIndex(tblInfo.ID, tblInfo, idxInfo)
	require.NoError(t, err)
	indexKey, distinct, err := idx.GenIndexKey(mockCtx.ErrCtx(), time.UTC, indexedValues, h, nil)
	require.NoError(t, err)
	require.False(t, distinct)

	for _, c := range cases {
		idxInfo.State = c.idxState
		idxInfo.BackfillState = c.backfillState

		t.Run(fmt.Sprintf("DeleteIndex in %s-%s", c.idxState, c.backfillState), func(t *testing.T) {
			txn, err := store.Begin()
			require.NoError(t, err)
			defer func() {
				require.NoError(t, txn.Rollback())
			}()
			txn.SetOption(kv.Pessimistic, true)

			err = idx.Delete(mockCtx.GetTableCtx(), txn, []types.Datum{types.NewIntDatum(100)}, kv.IntHandle(1))
			require.NoError(t, err)
			flags, err := txn.GetMemBuffer().GetFlags(indexKey)
			require.NoError(t, err)
			require.Equal(t, c.forceLock, flags.HasNeedLocked())
		})

		t.Run(fmt.Sprintf("CreateIndex in %s-%s", c.idxState, c.backfillState), func(t *testing.T) {
			txn, err := store.Begin()
			require.NoError(t, err)
			defer func() {
				require.NoError(t, txn.Rollback())
			}()
			txn.SetOption(kv.Pessimistic, true)

			_, err = idx.Create(mockCtx.GetTableCtx(), txn, indexedValues, h, nil)
			require.NoError(t, err)
			flags, err := txn.GetMemBuffer().GetFlags(indexKey)
			require.NoError(t, err)
			require.Equal(t, c.forceLock, flags.HasNeedLocked())
		})
	}
}

func TestUniqueIndexMergeDeleteMarkerSameHandle(t *testing.T) {
	tblInfo := buildTableInfo(t, "create table t (id int primary key, b int, unique key idx(b))")
	var idxInfo *model.IndexInfo
	for _, info := range tblInfo.Indices {
		if info.Name.L == "idx" {
			idxInfo = info
			break
		}
	}
	require.NotNil(t, idxInfo)
	idxInfo.State = model.StateWriteReorganization

	newIndex := func(state model.BackfillState) table.Index {
		info := idxInfo.Clone()
		info.BackfillState = state
		idx, err := tables.NewIndex(tblInfo.ID, tblInfo, info)
		require.NoError(t, err)
		return idx
	}
	inapplicableIdx := newIndex(model.BackfillStateInapplicable)
	mergingIdx := newIndex(model.BackfillStateMerging)
	runningIdx := newIndex(model.BackfillStateRunning)
	deleteOnlyInfo := idxInfo.Clone()
	deleteOnlyInfo.State = model.StateDeleteOnly
	deleteOnlyInfo.BackfillState = model.BackfillStateRunning
	deleteOnlyIdx, err := tables.NewIndex(tblInfo.ID, tblInfo, deleteOnlyInfo)
	require.NoError(t, err)
	mockCtx := mock.NewContext()
	ctx := mockCtx.GetTableCtx()
	value := []types.Datum{types.NewIntDatum(1)}
	otherValue := []types.Datum{types.NewIntDatum(2)}
	h1, h2 := kv.IntHandle(1), kv.IntHandle(2)

	t.Run("merging delete followed by inapplicable reinsert", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		require.NoError(t, mergingIdx.Delete(ctx, txn, value, h1))
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		dupHandle, err := mergingIdx.Create(ctx, txn, value, h2, nil)
		require.ErrorIs(t, err, kv.ErrKeyExists)
		require.True(t, dupHandle.Equal(h1))
		require.NoError(t, txn.Rollback())
	})

	t.Run("running update leaves a stale normal key", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		require.NoError(t, runningIdx.Delete(ctx, txn, value, h1))
		_, err = runningIdx.Create(ctx, txn, otherValue, h1, nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		dupHandle, err := runningIdx.Create(ctx, txn, value, h2, nil)
		require.NoError(t, err)
		require.Nil(t, dupHandle)
		require.NoError(t, txn.Rollback())
	})

	for _, mode := range []table.DupKeyCheckMode{table.DupKeyCheckInPlace, table.DupKeyCheckSkip} {
		for _, states := range [][2]model.BackfillState{
			{model.BackfillStateRunning, model.BackfillStateRunning},
			{model.BackfillStateRunning, model.BackfillStateMerging},
			{model.BackfillStateMerging, model.BackfillStateMerging},
		} {
			t.Run(fmt.Sprintf("moved owner with another handle deleted/%d/%s/%s", mode, states[0], states[1]), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				txn, err := store.Begin()
				require.NoError(t, err)
				defer func() { require.NoError(t, txn.Rollback()) }()
				_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
				require.NoError(t, err)
				// The row still exists after moving to another indexed value.
				rowKey := tablecodec.EncodeRecordKey(tablecodec.GenTableRecordPrefix(tblInfo.ID), h1)
				require.NoError(t, txn.GetMemBuffer().Set(rowKey, []byte{1}))
				require.NoError(t, runningIdx.Delete(ctx, txn, value, h1))
				_, err = runningIdx.Create(ctx, txn, otherValue, h1, nil)
				require.NoError(t, err)
				_, err = newIndex(states[0]).Create(ctx, txn, value, h2, nil, mode)
				require.NoError(t, err)
				require.NoError(t, newIndex(states[1]).Delete(ctx, txn, value, h2))

				indexKey, _, err := mergingIdx.GenIndexKey(mockCtx.ErrCtx(), time.UTC, value, h1, nil)
				require.NoError(t, err)
				_, tempKey, _ := tables.GenTempIdxKeyByState(mergingIdx.Meta(), indexKey)
				dupHandle, oldValue, err := tables.FetchDuplicatedHandleForTempIndexKey(context.Background(), tempKey, txn, tablecodec.TempIndexKeyTypeMerge)
				require.NoError(t, err)
				require.Nil(t, dupHandle)
				history, err := tablecodec.DecodeTempIndexValue(oldValue)
				require.NoError(t, err)
				require.Len(t, history, 3)
				require.True(t, history[0].Delete)
				require.Equal(t, h1, history[0].Handle)
			})
		}
	}

	for _, tc := range []struct {
		name         string
		ownerVer     byte
		ownerDeleted bool
		readerVer    byte
		duplicated   kv.Handle
	}{
		{"latest owner insert supersedes old delete", tablecodec.TempIndexKeyTypeBackfill, false, tablecodec.TempIndexKeyTypeMerge, h1},
		{"owner pre-reorg delete is covered by backfill", tablecodec.TempIndexKeyTypeDelete, true, tablecodec.TempIndexKeyTypeMerge, h1},
		{"owner merging delete precedes normal reinsert", tablecodec.TempIndexKeyTypeMerge, true, tablecodec.TempIndexKeyTypeMerge, h1},
		{"owner rollback delete hides running normal key", tablecodec.TempIndexKeyTypeDelete, true, tablecodec.TempIndexKeyTypeBackfill, nil},
		{"live normal owner has no temporary history", tablecodec.TempIndexKeyTypeNone, false, tablecodec.TempIndexKeyTypeMerge, h1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			txn, err := store.Begin()
			require.NoError(t, err)
			defer func() { require.NoError(t, txn.Rollback()) }()
			_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
			require.NoError(t, err)
			rowKey := tablecodec.EncodeRecordKey(tablecodec.GenTableRecordPrefix(tblInfo.ID), h1)
			require.NoError(t, txn.GetMemBuffer().Set(rowKey, []byte{1}))
			indexKey, _, err := mergingIdx.GenIndexKey(mockCtx.ErrCtx(), time.UTC, value, h1, nil)
			require.NoError(t, err)
			_, tempKey, _ := tables.GenTempIdxKeyByState(mergingIdx.Meta(), indexKey)
			indexValue, err := mergingIdx.GenIndexValue(mockCtx.ErrCtx(), time.UTC, true, false, value, h1, nil, nil)
			require.NoError(t, err)
			var history []byte
			if tc.ownerVer != tablecodec.TempIndexKeyTypeNone {
				older := tablecodec.TempIndexValueElem{Handle: h1, KeyVer: tablecodec.TempIndexKeyTypeBackfill, Delete: true, Distinct: true}
				latest := tablecodec.TempIndexValueElem{Handle: h1, Value: indexValue, KeyVer: tc.ownerVer, Delete: tc.ownerDeleted, Distinct: true}
				history = latest.Encode(older.Encode(nil))
			}
			other := tablecodec.TempIndexValueElem{Handle: h2, KeyVer: tablecodec.TempIndexKeyTypeMerge, Delete: true, Distinct: true}
			history = other.Encode(history)
			require.NoError(t, txn.GetMemBuffer().Set(tempKey, history))
			dupHandle, oldValue, err := tables.FetchDuplicatedHandleForTempIndexKey(context.Background(), tempKey, txn, tc.readerVer)
			require.NoError(t, err)
			require.Equal(t, tc.duplicated, dupHandle)
			require.Equal(t, history, oldValue)
		})
	}

	t.Run("pending insert behind another handle's delete", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		defer func() { require.NoError(t, txn.Rollback()) }()
		_, err = runningIdx.Create(ctx, txn, value, h2, nil)
		require.NoError(t, err)
		require.NoError(t, runningIdx.Delete(ctx, txn, value, h1))
		dupHandle, err := runningIdx.Create(ctx, txn, value, kv.IntHandle(3), nil)
		require.ErrorIs(t, err, kv.ErrKeyExists)
		require.Equal(t, h2, dupHandle)

		// A legacy merge can leave the same history after the normal key is freed.
		indexKey, _, err := mergingIdx.GenIndexKey(mockCtx.ErrCtx(), time.UTC, value, h2, nil)
		require.NoError(t, err)
		_, tempKey, ver := tables.GenTempIdxKeyByState(mergingIdx.Meta(), indexKey)
		dupHandle, _, err = tables.FetchDuplicatedHandleForTempIndexKey(context.Background(), tempKey, txn, ver)
		require.NoError(t, err)
		require.Nil(t, dupHandle)

		require.NoError(t, runningIdx.Delete(ctx, txn, value, h2))
		_, err = runningIdx.Create(ctx, txn, value, kv.IntHandle(3), nil)
		require.NoError(t, err)
	})

	h3, h4 := kv.IntHandle(3), kv.IntHandle(4)
	for _, tc := range []struct {
		name      string
		puts      []kv.Handle
		deletes   []kv.Handle
		rowExists bool
		want      kv.Handle
	}{
		{"latest delete removes normal owner", []kv.Handle{h2}, []kv.Handle{h1}, false, h2},
		{"earlier delete moves normal owner", []kv.Handle{h2}, []kv.Handle{h1, h3}, true, h2},
		{"normal owner's row is missing", []kv.Handle{h2}, []kv.Handle{h3}, false, h2},
		{"live normal owner takes precedence", []kv.Handle{h2}, []kv.Handle{h3}, true, h1},
		{"missing row's own put is stale", []kv.Handle{h1}, []kv.Handle{h3}, false, nil},
		{"latest pending put wins", []kv.Handle{h2, h3}, []kv.Handle{h1}, false, h3},
		{"older put survives a later owner's delete", []kv.Handle{h2, h3}, []kv.Handle{h3, h1}, false, h2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			txn, err := store.Begin()
			require.NoError(t, err)
			defer func() { require.NoError(t, txn.Rollback()) }()
			for _, h := range tc.puts {
				_, err = runningIdx.Create(ctx, txn, value, h, nil, table.DupKeyCheckSkip)
				require.NoError(t, err)
			}
			for _, h := range tc.deletes {
				require.NoError(t, runningIdx.Delete(ctx, txn, value, h))
			}
			// Backfill ingests h1 from its snapshot after the temporary writes.
			_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
			require.NoError(t, err)
			if tc.rowExists {
				rowKey := tablecodec.EncodeRecordKey(tablecodec.GenTableRecordPrefix(tblInfo.ID), h1)
				require.NoError(t, txn.GetMemBuffer().Set(rowKey, []byte{1}))
			}

			dupHandle, err := runningIdx.Create(ctx, txn, value, h4, nil)
			if tc.want == nil {
				require.NoError(t, err)
				require.Nil(t, dupHandle)
				return
			}
			require.ErrorIs(t, err, kv.ErrKeyExists)
			require.Equal(t, tc.want, dupHandle)
			if tc.want != h1 {
				dupHandle, err = deleteOnlyIdx.Create(ctx, txn, value, h4, nil)
				require.ErrorIs(t, err, kv.ErrKeyExists)
				require.Equal(t, tc.want, dupHandle)

				dupHandle, err = mergingIdx.Create(ctx, txn, value, h4, nil)
				require.NoError(t, err)
				require.Nil(t, dupHandle)
			}
		})
	}

	t.Run("rollback delete-only marker frees the old value for a running reader", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		defer func() { require.NoError(t, txn.Rollback()) }()
		_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		// A rollback writer writes only a temporary delete marker for the old value.
		// The normal key can still point to the updated row.
		require.NoError(t, deleteOnlyIdx.Delete(ctx, txn, value, h1))
		dupHandle, err := runningIdx.Create(ctx, txn, value, h2, nil)
		require.NoError(t, err)
		require.Nil(t, dupHandle)
	})

	t.Run("pre-reorg delete and reinsert before merge", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		defer func() { require.NoError(t, txn.Rollback()) }()
		require.NoError(t, deleteOnlyIdx.Delete(ctx, txn, value, h1))
		// A DeleteOnly reinsert leaves the marker intact; backfill indexes the row.
		_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		readyToMergeIdx := newIndex(model.BackfillStateReadyToMerge)
		dupHandle, err := readyToMergeIdx.Create(ctx, txn, value, h2, nil)
		require.ErrorIs(t, err, kv.ErrKeyExists)
		require.Equal(t, h1, dupHandle)
	})

	t.Run("merging delete leaves a stale normal key for another handle", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		defer func() { require.NoError(t, txn.Rollback()) }()
		_, err = inapplicableIdx.Create(ctx, txn, value, h2, nil)
		require.NoError(t, err)
		// Running deletes h2 and inserts h1 without updating the normal key.
		require.NoError(t, runningIdx.Delete(ctx, txn, value, h2))
		_, err = runningIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		// The merge-state delete preserves the normal key because it points to h2.
		require.NoError(t, mergingIdx.Delete(ctx, txn, value, h1))
		indexKey, _, err := mergingIdx.GenIndexKey(mockCtx.ErrCtx(), time.UTC, value, h1, nil)
		require.NoError(t, err)
		originValue, err := kv.GetValue(context.Background(), txn, indexKey)
		require.NoError(t, err)
		originHandle, err := tablecodec.DecodeHandleInIndexValue(originValue)
		require.NoError(t, err)
		require.Equal(t, h2, originHandle)
		// Neither row exists, so the stale normal key must not reject value reuse.
		dupHandle, err := mergingIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		require.Nil(t, dupHandle)
	})

	t.Run("delete-only marker followed by inapplicable reinsert", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		// Pre-reorg deletes write only the temp key. Merge skips this marker.
		require.NoError(t, deleteOnlyIdx.Delete(ctx, txn, value, h1))
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		_, err = inapplicableIdx.Create(ctx, txn, value, h1, nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		indexKey, distinct, err := mergingIdx.GenIndexKey(mockCtx.ErrCtx(), time.UTC, value, h1, nil)
		require.NoError(t, err)
		require.True(t, distinct)
		_, tempKey, _ := tables.GenTempIdxKeyByState(mergingIdx.Meta(), indexKey)
		dupHandle, err := tables.FetchDuplicatedHandle(context.Background(), tempKey, txn, tablecodec.TempIndexKeyTypeDelete)
		require.NoError(t, err)
		require.Nil(t, dupHandle)
		dupHandle, err = tables.FetchDuplicatedHandle(context.Background(), tempKey, txn, tablecodec.TempIndexKeyTypeMerge)
		require.NoError(t, err)
		require.NotNil(t, dupHandle)
		require.True(t, dupHandle.Equal(h1))

		dupHandle, err = mergingIdx.Create(ctx, txn, value, h2, nil)
		require.ErrorIs(t, err, kv.ErrKeyExists)
		require.True(t, dupHandle.Equal(h1))
		require.NoError(t, txn.Rollback())
	})

	t.Run("delete-only update frees the old value", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		txn, err := store.Begin()
		require.NoError(t, err)
		require.NoError(t, deleteOnlyIdx.Delete(ctx, txn, value, h1))
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		// Backfill sees the updated value, so there is no stale normal key for value.
		_, err = inapplicableIdx.Create(ctx, txn, otherValue, h1, nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))

		txn, err = store.Begin()
		require.NoError(t, err)
		dupHandle, err := mergingIdx.Create(ctx, txn, value, h2, nil)
		require.NoError(t, err)
		require.Nil(t, dupHandle)
		require.NoError(t, txn.Rollback())
	})

	for _, tc := range []struct {
		name       string
		writerVer  byte
		readerVer  byte
		origin     kv.Handle
		duplicated kv.Handle
	}{
		{"pre-reorg insert before backfill", tablecodec.TempIndexKeyTypeDelete, tablecodec.TempIndexKeyTypeDelete, nil, h1},
		{"pre-reorg insert during backfill", tablecodec.TempIndexKeyTypeDelete, tablecodec.TempIndexKeyTypeBackfill, nil, h1},
		{"running insert before merge", tablecodec.TempIndexKeyTypeBackfill, tablecodec.TempIndexKeyTypeMerge, nil, h1},
		{"pre-reorg insert after normal deletion", tablecodec.TempIndexKeyTypeDelete, tablecodec.TempIndexKeyTypeMerge, nil, nil},
		{"pre-reorg insert after owner change", tablecodec.TempIndexKeyTypeDelete, tablecodec.TempIndexKeyTypeMerge, h2, h2},
		{"merging insert after normal deletion", tablecodec.TempIndexKeyTypeMerge, tablecodec.TempIndexKeyTypeMerge, nil, nil},
		{"merging insert after owner change", tablecodec.TempIndexKeyTypeMerge, tablecodec.TempIndexKeyTypeMerge, h2, h2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			txn, err := store.Begin()
			require.NoError(t, err)
			defer func() { require.NoError(t, txn.Rollback()) }()
			indexKey, distinct, err := mergingIdx.GenIndexKey(mockCtx.ErrCtx(), time.UTC, value, h1, nil)
			require.NoError(t, err)
			require.True(t, distinct)
			_, tempKey, _ := tables.GenTempIdxKeyByState(mergingIdx.Meta(), indexKey)
			indexValue, err := mergingIdx.GenIndexValue(mockCtx.ErrCtx(), time.UTC, true, false, value, h1, nil, nil)
			require.NoError(t, err)
			elem := tablecodec.TempIndexValueElem{Value: indexValue, KeyVer: tc.writerVer, Distinct: true}
			tempValue := elem.Encode(nil)
			require.NoError(t, txn.GetMemBuffer().Set(tempKey, tempValue))
			if tc.origin != nil {
				_, err = inapplicableIdx.Create(ctx, txn, value, tc.origin, nil)
				require.NoError(t, err)
			}

			dupHandle, oldValue, err := tables.FetchDuplicatedHandleForTempIndexKey(context.Background(), tempKey, txn, tc.readerVer)
			require.NoError(t, err)
			require.Equal(t, tc.duplicated, dupHandle)
			require.Equal(t, tempValue, oldValue)
			if tc.duplicated == nil {
				// Reusing a freed key must retain the old history and append the new owner.
				dupHandle, err = mergingIdx.Create(ctx, txn, value, h2, nil)
				require.NoError(t, err)
				require.Nil(t, dupHandle)
				raw, err := kv.GetValue(context.Background(), txn, tempKey)
				require.NoError(t, err)
				require.Equal(t, tempValue, raw[:len(tempValue)])
				history, err := tablecodec.DecodeTempIndexValue(raw)
				require.NoError(t, err)
				require.Len(t, history, 2)
				require.False(t, history[1].Delete)
				require.Equal(t, tablecodec.TempIndexKeyTypeMerge, history[1].KeyVer)
				appendedHandle, err := tablecodec.DecodeHandleInIndexValue(history[1].Value)
				require.NoError(t, err)
				require.Equal(t, h2, appendedHandle)
				dupHandle, err = tables.FetchDuplicatedHandle(context.Background(), tempKey, txn, tc.readerVer)
				require.NoError(t, err)
				require.Equal(t, h2, dupHandle)
			}
		})
	}
}

func TestMeetPartialCondition(t *testing.T) {
	// The index name for the index must be `testidx`
	type testCase struct {
		tableDefinition string
		row             []any
		meet            bool
	}
	testCases := []testCase{
		// cluster index case
		{
			tableDefinition: "create table t (a int, b int, c int, primary key (a, b), key testidx(c) where c > 2)",
			row:             []any{1, 2, 3},
			meet:            true,
		},
		{
			tableDefinition: "create table t (a int, b int, c int, primary key (a, b), key testidx(c) where c > 3)",
			row:             []any{1, 2, 3},
			meet:            false,
		},
		// primary as handle case
		{
			tableDefinition: "create table t (a int, b int, c int, primary key (a), key testidx(c) where c > 2)",
			row:             []any{1, 2, 3},
			meet:            true,
		},
		{
			tableDefinition: "create table t (a int, b int, c int, primary key (a), key testidx(c) where c > 3)",
			row:             []any{1, 2, 3},
			meet:            false,
		},
		// tidb rowid case
		{
			tableDefinition: "create table t (a int, b int, c int, key testidx(c) where c > 2)",
			row:             []any{1, 2, 3, 100},
			meet:            true,
		},
		{
			tableDefinition: "create table t (a int, b int, c int, key testidx(c) where c > 3)",
			row:             []any{1, 2, 3, 500},
			meet:            false,
		},
	}

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	for _, tc := range testCases {
		tk.MustExec(tc.tableDefinition)

		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		require.NotNil(t, t)
		var idx table.Index
		for _, i := range tbl.Indices() {
			if i.Meta().Name.L == "testidx" {
				idx = i
				break
			}
		}

		rowData := types.MakeDatums(tc.row...)

		meet, err := idx.MeetPartialCondition(rowData)
		require.NoError(t, err)
		require.Equal(t, tc.meet, meet)

		tk.MustExec("drop table t")
	}
}

func TestPartialIndexDML(t *testing.T) {
	// The index name for `indexDefinition` must be `testidx`
	type testCase struct {
		tableDefinition   string
		dml               []string
		shouldCreateIndex bool
	}
	testCases := []testCase{
		// cluster index case
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a, b), key testidx(c) where c > 2)",
			dml:               []string{"insert into t values (1, 2, 3)"},
			shouldCreateIndex: true,
		},
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a, b), key testidx(c) where c > 3)",
			dml:               []string{"insert into t values (1, 2, 3)"},
			shouldCreateIndex: false,
		},
		// primary as handle case
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a), key testidx(c) where c > 2)",
			dml:               []string{"insert into t values (1, 2, 3)"},
			shouldCreateIndex: true,
		},
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a), key testidx(c) where c > 3)",
			dml:               []string{"insert into t values (1, 2, 3)"},
			shouldCreateIndex: false,
		},
		// tidb rowid case
		{
			tableDefinition:   "create table t (a int, b int, c int, key testidx(c) where c > 2)",
			dml:               []string{"insert into t values (1, 2, 3)"},
			shouldCreateIndex: true,
		},
		{
			tableDefinition:   "create table t (a int, b int, c int, key testidx(c) where c > 3)",
			dml:               []string{"insert into t values (1, 2, 3)"},
			shouldCreateIndex: false,
		},
		// update case
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a), key testidx(c) where c > 2)",
			dml:               []string{"insert into t values (1, 2, 3)", "update t set c = 4 where a = 1"},
			shouldCreateIndex: true,
		},
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a), key testidx(c) where c > 2)",
			dml:               []string{"insert into t values (1, 2, 3)", "update t set c = 1 where a = 1"},
			shouldCreateIndex: false,
		},
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a), key testidx(c) where c > 2)",
			dml:               []string{"insert into t values (1, 2, 1)", "update t set c = 3 where a = 1"},
			shouldCreateIndex: true,
		},
		// only modify condition column.
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a), key testidx(c) where b > 2)",
			dml:               []string{"insert into t values (1, 3, 1)", "update t set b = 2 where a = 1"},
			shouldCreateIndex: false,
		},
		{
			tableDefinition:   "create table t (a int, b int, c int, primary key (a), key testidx(c) where b > 2)",
			dml:               []string{"insert into t values (1, 2, 1)", "update t set b = 3 where a = 1"},
			shouldCreateIndex: true,
		},
	}

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	for _, tc := range testCases {
		tk.MustExec(tc.tableDefinition)

		for _, dml := range tc.dml {
			tk.MustExec(dml)
		}
		if tc.shouldCreateIndex {
			testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 1)
		} else {
			testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 0)
		}

		if tc.shouldCreateIndex {
			// test delete
			tk.MustExec("delete from t")
			testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 0)
		}

		tk.MustExec("drop table t")
	}
}

func TestExtractColumnsFromCondition(t *testing.T) {
	// Mock the necessary context and inputs
	ctx := exprstatic.NewExprContext()
	tblInfo := &model.TableInfo{
		Name: ast.NewCIStr("test_table"),
		Columns: []*model.ColumnInfo{
			{Name: ast.NewCIStr("c1"), Offset: 0, State: model.StatePublic},
			{Name: ast.NewCIStr("c2"), Offset: 1, State: model.StatePublic},
			{Name: ast.NewCIStr("c3"), Offset: 2, State: model.StatePublic, GeneratedExprString: "c1 + c2", GeneratedStored: false},
			{Name: ast.NewCIStr("c4"), Offset: 3, State: model.StatePublic, GeneratedExprString: "c1 + c2", GeneratedStored: true},
		},
	}
	idxInfo := &model.IndexInfo{
		Columns: []*model.IndexColumn{
			{Name: ast.NewCIStr("c1"), Offset: 0},
		},
	}

	tests := []struct {
		cond                                       string
		expected                                   []*model.IndexColumn
		expectedColumnInWithVirtualGeneratedColumn []*model.IndexColumn
	}{
		{
			cond:     "c1 AND c2",
			expected: []*model.IndexColumn{{Name: ast.NewCIStr("c1"), Offset: 0}, {Name: ast.NewCIStr("c2"), Offset: 1}},
			expectedColumnInWithVirtualGeneratedColumn: []*model.IndexColumn{{Name: ast.NewCIStr("c1"), Offset: 0}, {Name: ast.NewCIStr("c2"), Offset: 1}},
		},
		{
			cond:     "c1 > 100",
			expected: []*model.IndexColumn{{Name: ast.NewCIStr("c1"), Offset: 0}},
			expectedColumnInWithVirtualGeneratedColumn: []*model.IndexColumn{{Name: ast.NewCIStr("c1"), Offset: 0}},
		},
		{
			cond:     "c3 > 50",
			expected: []*model.IndexColumn{{Name: ast.NewCIStr("c3"), Offset: 2}},
			expectedColumnInWithVirtualGeneratedColumn: []*model.IndexColumn{{Name: ast.NewCIStr("c1"), Offset: 0}, {Name: ast.NewCIStr("c2"), Offset: 1}, {Name: ast.NewCIStr("c3"), Offset: 2}},
		},
		{
			cond:     "c4 > 50",
			expected: []*model.IndexColumn{{Name: ast.NewCIStr("c4"), Offset: 3}},
			expectedColumnInWithVirtualGeneratedColumn: []*model.IndexColumn{{Name: ast.NewCIStr("c4"), Offset: 3}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.cond, func(t *testing.T) {
			idxInfo.ConditionExprString = tt.cond

			got, err := tables.ExtractColumnsFromCondition(ctx, idxInfo, tblInfo, false)
			require.NoError(t, err)
			require.ElementsMatch(t, tt.expected, got)

			got, err = tables.ExtractColumnsFromCondition(ctx, idxInfo, tblInfo, true)
			require.NoError(t, err)
			require.ElementsMatch(t, tt.expectedColumnInWithVirtualGeneratedColumn, got)
		})
	}
}

func TestDedupIndexColumns4Test(t *testing.T) {
	colCount := 100
	allCols := make([]*model.IndexColumn, 0, colCount)
	for i := range colCount {
		allCols = append(allCols, &model.IndexColumn{
			Name:   ast.NewCIStr(fmt.Sprintf("c%d", i)),
			Offset: i,
		})
	}

	// add many existing columns and some duplicated columns
	cols := make([]*model.IndexColumn, 0, colCount*2)
	for i := range colCount {
		cols = append(cols, allCols[i])
	}
	for range colCount {
		cols = append(cols, allCols[rand.IntN(colCount)])
	}

	result := tables.DedupIndexColumns(cols)
	require.Equal(t, allCols, result)
}

func TestPartialIndexDMLDuringDDL(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	type testCase struct {
		ddl string
	}
	testCases := []testCase{
		{
			ddl: "alter table t modify column b int first",
		},
		{
			ddl: "alter table t modify column b int unsigned first",
		},
		{
			ddl: "alter table t modify column b int unsigned",
		},
		{
			ddl: "alter table t change column b e int unsigned",
		},
		{
			ddl: "alter table t change column b e int unsigned, change column d f int unsigned",
		},
	}
	for _, tc := range testCases {
		tk.MustExec("use test")
		tk.MustExec("create table t(a int, b int, c int, d int, key testidx(a) where c > 4)")

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("insert into t(a, c) values (1, 2), (2, 3), (3, 4), (4, 5)")
			testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 1)
			// the hint here is a workaround before we have a valid planner for partial index
			tk.MustExec("update /*+ ignore_index(t, testidx) */ t set c = 5 where a = 1")
			testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 2)
			tk.MustExec("delete from t where a = 1")
			testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 1)
			tk.MustExec("delete from t")
			testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 0)
		})
		tk.MustExec(tc.ddl)
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")

		tk.MustExec("drop table t")
	}
}

func TestPartialIndexDMLUniqueness(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, c int, unique key testidx(a) where c >= 2)")
	tk.MustExec("insert into t values (1, 1, 1), (2, 2, 2), (3, 3, 3)")
	testutil.CheckIndexKVCount(t, tk, dom, "t", "testidx", 2)
	tk.MustGetErrCode("insert into t values (2, 4, 4)", errno.ErrDupEntry)
	tk.MustExec("insert into t values (2, 4, 1)")
}

// See issue: https://github.com/pingcap/tidb/issues/73217
func TestGlobalUniqueIndexDeleteGuardPartitionID(t *testing.T) {
	for _, globalVer := range []uint8{model.GlobalIndexVersionLegacy, model.GlobalIndexVersionV1} {
		t.Run(fmt.Sprintf("v%d", globalVer), func(t *testing.T) {
			tblInfo := buildTableInfo(t, `create table t (
				a int,
				c varchar(20) not null,
				primary key (a) nonclustered,
				unique key uk(c) global
			) partition by range (a) (
				partition p0 values less than (10),
				partition p1 values less than maxvalue
			)`)
			tblInfo.ID = 100
			tblInfo.Partition.Definitions[0].ID = 101
			tblInfo.Partition.Definitions[1].ID = 102
			p0ID := tblInfo.Partition.Definitions[0].ID
			p1ID := tblInfo.Partition.Definitions[1].ID

			var idxInfo *model.IndexInfo
			for _, info := range tblInfo.Indices {
				if info.Name.L == "uk" {
					idxInfo = info
					break
				}
			}
			require.NotNil(t, idxInfo)
			idxInfo.ID = 1
			idxInfo.GlobalIndexVersion = globalVer
			idxInfo.State = model.StateWriteReorganization
			idxInfo.BackfillState = model.BackfillStateRunning

			mockCtx := mock.NewContext()
			store := testkit.CreateMockStore(t)
			h := kv.IntHandle(1)
			vals := []types.Datum{types.NewStringDatum("x")}

			idxP0, err := tables.NewIndex(p0ID, tblInfo, idxInfo)
			require.NoError(t, err)
			idxP1, err := tables.NewIndex(p1ID, tblInfo, idxInfo)
			require.NoError(t, err)

			originKey, distinct, err := idxP1.GenIndexKey(mockCtx.ErrCtx(), time.UTC, vals, h, nil)
			require.NoError(t, err)
			require.True(t, distinct)
			originVal, err := idxP1.GenIndexValue(mockCtx.ErrCtx(), time.UTC, true, false, vals, h, nil, nil)
			require.NoError(t, err)

			// A temporary delete in p0 must not hide p1's pending insert with the same inner handle.
			pendingTxn, err := store.Begin()
			require.NoError(t, err)
			_, err = idxP1.Create(mockCtx.GetTableCtx(), pendingTxn, vals, h, nil)
			require.NoError(t, err)
			require.NoError(t, idxP0.Delete(mockCtx.GetTableCtx(), pendingTxn, vals, h))
			dupHandle, err := idxP0.Create(mockCtx.GetTableCtx(), pendingTxn, vals, h, nil)
			require.ErrorIs(t, err, kv.ErrKeyExists)
			require.Equal(t, kv.NewPartitionHandle(p1ID, h), dupHandle)
			require.NoError(t, pendingTxn.Rollback())

			// Seed p1's backfilled entry into the normal index.
			idxInfo.BackfillState = model.BackfillStateReadyToMerge
			seedTxn, err := store.Begin()
			require.NoError(t, err)
			require.NoError(t, seedTxn.Set(originKey, originVal))
			require.NoError(t, seedTxn.Commit(context.Background()))

			// 1. Deleting a row in p0 with the same inner handle (1) must NOT delete p1's normal-index entry.
			txn, err := store.Begin()
			require.NoError(t, err)
			require.NoError(t, idxP0.Delete(mockCtx.GetTableCtx(), txn, vals, h))
			require.NoError(t, txn.Commit(context.Background()))

			readTxn, err := store.Begin()
			require.NoError(t, err)
			gotVal, err := readTxn.Get(context.Background(), originKey)
			require.NoError(t, err)
			require.Equal(t, originVal, gotVal.Value)
			require.NoError(t, readTxn.Rollback())

			// 2. Passing an already-wrapped PartitionHandle for p0 also preserves p1's entry and does not double-wrap temp index handle.
			txnWrap, err := store.Begin()
			require.NoError(t, err)
			require.NoError(t, idxP0.Delete(mockCtx.GetTableCtx(), txnWrap, vals, kv.NewPartitionHandle(p0ID, h)))
			tempKey := append([]byte(nil), originKey...)
			tablecodec.IndexKey2TempIndexKey(tempKey)
			rawTemp, err := txnWrap.Get(context.Background(), tempKey)
			require.NoError(t, err)
			decodedTemp, err := tablecodec.DecodeTempIndexValue(rawTemp.Value)
			require.NoError(t, err)
			require.Equal(t, kv.NewPartitionHandle(p0ID, h), decodedTemp.Current().Handle)
			require.NoError(t, txnWrap.Rollback())

			// 3. Deleting p1's own row with the same handle (1) MUST delete p1's normal-index entry.
			txnSame, err := store.Begin()
			require.NoError(t, err)
			require.NoError(t, idxP1.Delete(mockCtx.GetTableCtx(), txnSame, vals, h))
			require.NoError(t, txnSame.Commit(context.Background()))

			verifyTxn, err := store.Begin()
			require.NoError(t, err)
			_, err = verifyTxn.Get(context.Background(), originKey)
			require.True(t, kv.IsErrNotFound(err))
			require.NoError(t, verifyTxn.Rollback())
		})
	}
}
