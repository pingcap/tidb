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

package tables

import (
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/stretchr/testify/require"
)

func fullTextTestTable(t *testing.T, parser model.FullTextParserType) (*TableCommon, *index) {
	return fullTextTestTableWithKeyColumns(t, parser, false)
}

// fullTextTestTableWithKeyColumns builds a table with a FULLTEXT index over
// body, preceded by the tenant key column when withTenant is set.
func fullTextTestTableWithKeyColumns(t *testing.T, parser model.FullTextParserType, withTenant bool) (*TableCommon, *index) {
	return fullTextTestTableWithCollation(t, parser, withTenant, "")
}

// fullTextTestTableWithCollation builds the table with body in collation, and
// the index analyzed under it; without one, body is utf8mb4_bin and the index
// metadata names no collation.
func fullTextTestTableWithCollation(t *testing.T, parser model.FullTextParserType, withTenant bool, collation string) (*TableCommon, *index) {
	bodyType := types.NewFieldType(mysql.TypeBlob)
	bodyType.SetCharset(charset.CharsetUTF8MB4)
	bodyType.SetCollate(charset.CollationUTF8MB4)
	if collation != "" {
		bodyType.SetCollate(collation)
	}
	indexColumns := []*model.IndexColumn{{Name: ast.NewCIStr("body"), Offset: 1, Length: types.UnspecifiedLength}}
	if withTenant {
		indexColumns = []*model.IndexColumn{
			{Name: ast.NewCIStr("tenant"), Offset: 2, Length: types.UnspecifiedLength},
			{Name: ast.NewCIStr("body"), Offset: 1, Length: types.UnspecifiedLength},
		}
	}
	tableInfo := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr("t"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, State: model.StatePublic, FieldType: *types.NewFieldType(mysql.TypeLong)},
			{ID: 2, Name: ast.NewCIStr("body"), Offset: 1, State: model.StatePublic, FieldType: *bodyType},
			{ID: 3, Name: ast.NewCIStr("tenant"), Offset: 2, State: model.StatePublic, FieldType: *types.NewFieldType(mysql.TypeLong)},
		},
		Indices: []*model.IndexInfo{{
			ID:      1,
			Name:    ast.NewCIStr("idx"),
			State:   model.StatePublic,
			Tp:      ast.IndexTypeFulltext,
			Columns: indexColumns,
			TiKVFullText: &model.TiKVFullTextIndexInfo{
				ParserType:     parser,
				MinTokenSize:   3,
				MaxTokenSize:   84,
				EnableStopword: true,
				NgramTokenSize: 2,
				Collation:      collation,
			},
		}},
		PKIsHandle: true,
	}
	tbl, err := TableFromMeta(autoid.NewAllocators(false), tableInfo)
	require.NoError(t, err)
	tc := tbl.(*TableCommon)
	idx := asIndex(tc.indices[0])
	require.NotNil(t, idx.fullText)
	return tc, idx
}

// TestFullTextIndexUnusable covers an index this binary cannot analyze
// documents for, one built by a later release or with invalid settings: the
// table still loads, so the rest of the schema is usable, and every write or
// check of the index fails rather than adding or removing the wrong entries.
func TestFullTextIndexUnusable(t *testing.T) {
	for _, c := range []struct {
		name   string
		modify func(*model.TiKVFullTextIndexInfo)
		err    string
	}{
		{"newer version", func(info *model.TiKVFullTextIndexInfo) { info.Version = model.CurrentTiKVFullTextVersion + 1 }, "newer than this TiDB supports"},
		{"invalid parser", func(info *model.TiKVFullTextIndexInfo) { info.ParserType = model.FullTextParserTypeInvalid }, "FULLTEXT index idx"},
	} {
		t.Run(c.name, func(t *testing.T) {
			tc, _ := fullTextTestTable(t, model.FullTextParserTypeStandardV1)
			tableInfo := tc.Meta().Clone()
			c.modify(tableInfo.Indices[0].TiKVFullText)
			tbl, err := TableFromMeta(autoid.NewAllocators(false), tableInfo)
			require.NoError(t, err)
			idx := asIndex(tbl.(*TableCommon).indices[0])
			for _, doc := range []types.Datum{types.NewStringDatum("hello world"), types.NewDatum(nil)} {
				iter := idx.GenIndexKVIter(errctx.StrictNoWarningContext, time.UTC, []types.Datum{doc}, kv.IntHandle(1), nil)
				require.True(t, iter.Valid())
				_, _, _, err = iter.Next(nil, nil)
				require.ErrorContains(t, err, c.err)
				_, err = idx.fullTextTerms(doc)
				require.ErrorContains(t, err, c.err)
			}
		})
	}
}

// TestFullTextIndexKVGeneration covers the fan-out of one row into its term
// entries: keys hold the term and the handle, values hold the positions.
func TestFullTextIndexKVGeneration(t *testing.T) {
	_, idx := fullTextTestTable(t, model.FullTextParserTypeStandardV1)
	ec := errctx.StrictNoWarningContext
	handle := kv.IntHandle(7)

	iter := idx.GenIndexKVIter(ec, time.UTC, []types.Datum{types.NewStringDatum("Hello world, hello SQL")}, handle, nil)
	got := make(map[string][]int)
	for iter.Valid() {
		key, value, distinct, err := iter.Next(nil, nil)
		require.NoError(t, err)
		require.False(t, distinct)
		_, term, err := DecodeTiKVFullTextIndexKey(idx.idxInfo, key)
		require.NoError(t, err)
		h, err := tablecodec.DecodeIndexHandle(key, value, 1)
		require.NoError(t, err)
		require.Equal(t, int64(7), h.IntValue())
		positions, err := tablecodec.DecodeTiKVFullTextIndexValue(value)
		require.NoError(t, err)
		got[string(term)] = positions
		// Every entry of the row carries the document's length in tokens.
		docLength, err := tablecodec.DecodeTiKVFullTextDocLength(value)
		require.NoError(t, err)
		require.Equal(t, 4, docLength)
	}
	require.Equal(t, map[string][]int{"hello": {0, 2}, "world": {1}, "sql": {3}}, got)

	// Terms come out in key order, so writes are sorted.
	vals, err := idx.fullTextIndexedValues([]types.Datum{types.NewStringDatum("zebra apple mango")})
	require.NoError(t, err)
	require.Len(t, vals, 3)
	require.Equal(t, "apple", string(vals[0][0].GetBytes()))
	require.Equal(t, "mango", string(vals[1][0].GetBytes()))
	require.Equal(t, "zebra", string(vals[2][0].GetBytes()))

	// NULL, empty, and stopword-only documents have no entries.
	for _, doc := range []types.Datum{types.NewDatum(nil), types.NewStringDatum(""), types.NewStringDatum("the of")} {
		vals, err := idx.fullTextIndexedValues([]types.Datum{doc})
		require.NoError(t, err)
		require.Empty(t, vals)
		iter := idx.GenIndexKVIter(ec, time.UTC, []types.Datum{doc}, handle, nil)
		require.False(t, iter.Valid())
	}

	// The NGRAM analyzer positions grams by character.
	_, ngram := fullTextTestTable(t, model.FullTextParserTypeNgramV1)
	// The default stopwords drop every gram holding one, such as "a", so the
	// document avoids them.
	vals, err = ngram.fullTextIndexedValues([]types.Datum{types.NewStringDatum("xyxy")})
	require.NoError(t, err)
	require.Len(t, vals, 2)
	require.Equal(t, "xy", string(vals[0][0].GetBytes()))
	value := tablecodec.EncodeTiKVFullTextIndexValue(nil, vals[0][1].GetBytes(), false)
	positions, err := tablecodec.DecodeTiKVFullTextIndexValue(value)
	require.NoError(t, err)
	require.Equal(t, []int{0, 2}, positions)
	docLength, err := tablecodec.DecodeTiKVFullTextDocLength(value)
	require.NoError(t, err)
	require.Equal(t, 3, docLength)
}

// TestFullTextIndexTermsAreSortKeys covers the terms under a collation: each is
// the token's sort key, so the tokens the collation calls equal share one
// entry with their positions merged, and a binary collation keeps case apart.
func TestFullTextIndexTermsAreSortKeys(t *testing.T) {
	defer collate.SetNewCollationEnabledForTest(collate.NewCollationEnabled())
	collate.SetNewCollationEnabledForTest(true)
	doc := []types.Datum{types.NewStringDatum("MySQL mysql Café cafe")}
	for _, c := range []struct {
		collation string
		want      map[string][]int
	}{
		{"utf8mb4_bin", map[string][]int{"MySQL": {0}, "mysql": {1}, "Café": {2}, "cafe": {3}}},
		{"utf8mb4_general_ci", map[string][]int{"mysql": {0, 1}, "cafe": {2, 3}}},
		{"utf8mb4_0900_ai_ci", map[string][]int{"mysql": {0, 1}, "cafe": {2, 3}}},
	} {
		t.Run(c.collation, func(t *testing.T) {
			_, idx := fullTextTestTableWithCollation(t, model.FullTextParserTypeStandardV1, false, c.collation)
			collator := collate.GetCollator(c.collation)
			want := make(map[string][]int, len(c.want))
			for token, positions := range c.want {
				want[string(collator.Key(token))] = positions
			}
			vals, err := idx.fullTextIndexedValues(doc)
			require.NoError(t, err)
			got := make(map[string][]int, len(vals))
			for _, val := range vals {
				value := tablecodec.EncodeTiKVFullTextIndexValue(nil, val[1].GetBytes(), false)
				positions, err := tablecodec.DecodeTiKVFullTextIndexValue(value)
				require.NoError(t, err)
				got[string(val[0].GetBytes())] = positions
			}
			require.Equal(t, want, got)
			// The membership check reads the same terms.
			terms, err := idx.fullTextTerms(doc[0])
			require.NoError(t, err)
			require.Len(t, terms, len(want))
			for term := range want {
				require.Contains(t, terms, term)
			}
		})
	}
}

// TestFullTextIndexMutationCheck covers the membership check the mutation
// checker applies to a FULLTEXT index entry: the term must be one the row's
// document analyzes to.
func TestFullTextIndexMutationCheck(t *testing.T) {
	tbl, idx := fullTextTestTable(t, model.FullTextParserTypeStandardV1)
	ec := errctx.StrictNoWarningContext
	row := []types.Datum{types.NewIntDatum(1), types.NewStringDatum("hello world")}
	keyFor := func(term string) []byte {
		key, _, err := idx.GenIndexKey(ec, time.UTC, []types.Datum{
			types.NewBytesDatum([]byte(term)),
			types.NewBytesDatum(tablecodec.EncodeTiKVFullTextPayload(nil, 1, []int{0})),
		}, kv.IntHandle(1), nil)
		require.NoError(t, err)
		return key
	}
	cache := make(map[fullTextTermsKey]map[string]struct{})
	require.NoError(t, checkFullTextIndexKey(tbl, time.UTC, idx.idxInfo, keyFor("hello"), row, nil, cache))
	require.NoError(t, checkFullTextIndexKey(tbl, time.UTC, idx.idxInfo, keyFor("world"), row, nil, cache))
	// The row was tokenized once for both entries.
	require.Len(t, cache, 1)
	err := checkFullTextIndexKey(tbl, time.UTC, idx.idxInfo, keyFor("absent"), row, nil, cache)
	require.ErrorContains(t, err, "inconsistent")
	// An entry for a row whose document is NULL cannot be right either.
	err = checkFullTextIndexKey(tbl, time.UTC, idx.idxInfo, keyFor("hello"), []types.Datum{types.NewIntDatum(1), types.NewDatum(nil)}, nil, cache)
	require.ErrorContains(t, err, "inconsistent")
}

// TestFullTextIndexKeyColumns covers an index with a key column ahead of the
// tokenized one: every entry of a row carries the row's key value before the
// term, and an entry under another key value does not belong to the row.
func TestFullTextIndexKeyColumns(t *testing.T) {
	tbl, idx := fullTextTestTableWithKeyColumns(t, model.FullTextParserTypeStandardV1, true)
	ec := errctx.StrictNoWarningContext
	handle := kv.IntHandle(7)
	tenant := types.NewIntDatum(42)
	expectedKeyValue, err := idx.encoder.EncodeKey(time.UTC, nil, tenant)
	require.NoError(t, err)

	iter := idx.GenIndexKVIter(ec, time.UTC, []types.Datum{tenant, types.NewStringDatum("Hello world, hello SQL")}, handle, nil)
	got := make(map[string][]int)
	for iter.Valid() {
		key, value, _, err := iter.Next(nil, nil)
		require.NoError(t, err)
		keyValues, term, err := DecodeTiKVFullTextIndexKey(idx.idxInfo, key)
		require.NoError(t, err)
		require.Equal(t, [][]byte{expectedKeyValue}, keyValues)
		h, err := tablecodec.DecodeIndexHandle(key, value, 2)
		require.NoError(t, err)
		require.Equal(t, int64(7), h.IntValue())
		positions, err := tablecodec.DecodeTiKVFullTextIndexValue(value)
		require.NoError(t, err)
		got[string(term)] = positions
	}
	require.Equal(t, map[string][]int{"hello": {0, 2}, "world": {1}, "sql": {3}}, got)

	// The key value is compared in its encoded form.
	mismatch, err := idx.fullTextKeyColumnMismatch(time.UTC, [][]byte{expectedKeyValue}, []types.Datum{types.NewIntDatum(42)})
	require.NoError(t, err)
	require.Equal(t, -1, mismatch)
	mismatch, err = idx.fullTextKeyColumnMismatch(time.UTC, [][]byte{expectedKeyValue}, []types.Datum{types.NewIntDatum(43)})
	require.NoError(t, err)
	require.Equal(t, 0, mismatch)

	// The mutation checker accepts the row's entries and rejects an entry
	// written under another tenant, naming the key column.
	row := []types.Datum{types.NewIntDatum(1), types.NewStringDatum("hello world"), types.NewIntDatum(42)}
	keyFor := func(tenant int64, term string) []byte {
		key, _, err := idx.GenIndexKey(ec, time.UTC, []types.Datum{
			types.NewIntDatum(tenant),
			types.NewBytesDatum([]byte(term)),
			types.NewBytesDatum(tablecodec.EncodeTiKVFullTextPayload(nil, 1, []int{0})),
		}, kv.IntHandle(1), nil)
		require.NoError(t, err)
		return key
	}
	cache := make(map[fullTextTermsKey]map[string]struct{})
	require.NoError(t, checkFullTextIndexKey(tbl, time.UTC, idx.idxInfo, keyFor(42, "hello"), row, nil, cache))
	err = checkFullTextIndexKey(tbl, time.UTC, idx.idxInfo, keyFor(43, "hello"), row, nil, cache)
	require.ErrorContains(t, err, "inconsistent")
	require.ErrorContains(t, err, "tenant")
	err = checkFullTextIndexKey(tbl, time.UTC, idx.idxInfo, keyFor(42, "absent"), row, nil, cache)
	require.ErrorContains(t, err, "inconsistent")
	require.ErrorContains(t, err, "body")
}
