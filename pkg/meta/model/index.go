// Copyright 2024 PingCAP, Inc.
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

package model

import (
	"fmt"
	"strings"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/types"
)

// DistanceMetric is the distance metric used by the vector index.
// Note that not all distance functions are indexable.
// See FnNameToDistanceMetric for a list of indexable distance functions.
type DistanceMetric string

// Note: tipb.VectorDistanceMetric's enum names must be aligned with these constant values.
const (
	DistanceMetricL2 DistanceMetric = "L2"
	// DistanceMetricCosine is cosine distance.
	DistanceMetricCosine DistanceMetric = "COSINE"
	// DistanceMetricInnerProduct is inner product.
	// Currently this distance metric is not supported. It is placed here only for
	// reminding what's the desired naming convension (UPPER_UNDER_SCORE) if this
	// is going to be implemented.
	DistanceMetricInnerProduct DistanceMetric = "INNER_PRODUCT"

	// changingIndexPrefix the prefix is used to initialize new index name created in modify column.
	// The new name will be like "_Idx$_<old_index_name>_n".
	changingIndexPrefix = "_Idx$_"

	// GlobalIndexVersion constants define the key format versions for global indexes.
	// GlobalIndexVersionLegacy is the legacy format (version 0) where partition ID is not in the key.
	// This format has a bug with duplicate handles after EXCHANGE PARTITION on non-clustered tables.
	// See https://github.com/pingcap/tidb/issues/65289
	GlobalIndexVersionLegacy uint8 = 0
	// GlobalIndexVersionV1 is the current format (version 1) where partition ID is encoded in the key
	// for global indexes on non-clustered tables to prevent key collisions
	// after EXCHANGE PARTITION.
	// Applies to non-unique indexes (handle always in key) and unique indexes with nullable
	// columns (handle in key when any indexed value is NULL, since NULL != NULL).
	// For unique global indexes where all columns are NOT NULL, version 0 is used since
	// uniqueness alone prevents collisions.
	// For clustered tables, common handles already include partition-specific data.
	// Notice that for V1 the partition id is still in the value part as well,
	// for decreasing the risk of issues changing the read code path for various index reads.
	GlobalIndexVersionV1 uint8 = 1
	// GlobalIndexVersionV2 is the next, not yet implemented format (version 2) where partition ID
	// is encoded in the key ONLY!
	GlobalIndexVersionV2 uint8 = 2
)

// GenUniqueChangingIndexName generates a unique index name for the changing index.
func GenUniqueChangingIndexName(tblInfo *TableInfo, idxInfo *IndexInfo) string {
	// Check whether the new index name is used.
	indexNameMap := make(map[string]bool, len(tblInfo.Indices))
	for _, idx := range tblInfo.Indices {
		indexNameMap[idx.Name.L] = true
	}
	suffix := 0
	newIndexName := fmt.Sprintf("%s%s_%d", changingIndexPrefix, idxInfo.Name.O, suffix)
	for indexNameMap[strings.ToLower(newIndexName)] {
		suffix++
		newIndexName = fmt.Sprintf("%s%s_%d", changingIndexPrefix, idxInfo.Name.O, suffix)
	}
	return newIndexName
}

// IndexableFnNameToDistanceMetric maps a distance function name to the distance metric.
// Only indexable distance functions should be listed here!
var IndexableFnNameToDistanceMetric = map[string]DistanceMetric{
	ast.VecCosineDistance: DistanceMetricCosine,
	ast.VecL2Distance:     DistanceMetricL2,
}

// IndexableDistanceMetricToFnName maps a distance metric to the distance function name.
var IndexableDistanceMetricToFnName = map[DistanceMetric]string{
	DistanceMetricCosine: ast.VecCosineDistance,
	DistanceMetricL2:     ast.VecL2Distance,
}

// VectorIndexInfo is the information of vector index of a column.
type VectorIndexInfo struct {
	// Dimension is the dimension of the vector.
	Dimension uint64 `json:"dimension"`
	// DistanceMetric is the distance metric used by the index.
	DistanceMetric DistanceMetric `json:"distance_metric"`
}

// FullTextParserType is the tokenizer kind.
// Note: Must use UPPER_UNDER_SCORE naming convention.
type FullTextParserType string

const (
	// FullTextParserTypeInvalid is the invalid tokenizer.
	FullTextParserTypeInvalid FullTextParserType = "INVALID"
	// FullTextParserTypeStandardV1 is the standard parser, for English texts.
	FullTextParserTypeStandardV1 FullTextParserType = "STANDARD_V1"
	// FullTextParserTypeMultilingualV1 is a parser for multilingual texts.
	FullTextParserTypeMultilingualV1 FullTextParserType = "MULTILINGUAL_V1"
	// FullTextParserTypeNgramV1 provides better recall,
	// but may have lower performance.
	// The value matches with the supported tokenizer in Libclara.
	FullTextParserTypeNgramV1 FullTextParserType = "NGRAM_V1"
)

// SQLName returns the SQL keyword name of the fulltext parser.
func (t FullTextParserType) SQLName() string {
	switch t {
	case FullTextParserTypeStandardV1:
		return "STANDARD"
	case FullTextParserTypeMultilingualV1:
		return "MULTILINGUAL"
	case FullTextParserTypeNgramV1:
		return "NGRAM"
	default:
		return "INVALID"
	}
}

// GetFullTextParserTypeBySQLName returns the FullTextParserType by a SQL name.
func GetFullTextParserTypeBySQLName(name string) FullTextParserType {
	switch strings.ToUpper(name) {
	case "STANDARD":
		return FullTextParserTypeStandardV1
	case "MULTILINGUAL":
		return FullTextParserTypeMultilingualV1
	case "NGRAM":
		return FullTextParserTypeNgramV1
	default:
		return FullTextParserTypeInvalid
	}
}

// FullTextIndexInfo is the metadata of a logical FULLTEXT index.
// The local evaluator uses this metadata without creating index KV entries.
type FullTextIndexInfo struct {
	ParserType FullTextParserType `json:"parser_type"`
}

// IndexInfo provides meta data describing a DB index.
// It corresponds to the statement `CREATE INDEX Name ON Table (Column);`
// See https://dev.mysql.com/doc/refman/5.7/en/create-index.html
type IndexInfo struct {
	ID                  int64              `json:"id"`
	Name                model.CIStr        `json:"idx_name"` // Index name.
	Table               model.CIStr        `json:"tbl_name"` // Table name.
	Columns             []*IndexColumn     `json:"idx_cols"` // Index columns.
	State               SchemaState        `json:"state"`
	BackfillState       BackfillState      `json:"backfill_state"`
	Comment             string             `json:"comment"`                       // Comment
	Tp                  model.IndexType    `json:"index_type"`                    // Index type: Btree, Hash, Rtree, HNSW, or Fulltext.
	Unique              bool               `json:"is_unique"`                     // Whether the index is unique.
	Primary             bool               `json:"is_primary"`                    // Whether the index is primary key.
	Invisible           bool               `json:"is_invisible"`                  // Whether the index is invisible.
	Global              bool               `json:"is_global"`                     // Whether the index is global.
	MVIndex             bool               `json:"mv_index"`                      // Whether the index is multivalued index.
	VectorInfo          *VectorIndexInfo   `json:"vector_index"`                  // VectorInfo is the vector index information.
	FullTextInfo        *FullTextIndexInfo `json:"full_text_index,omitempty"`     // FullTextInfo is the FULLTEXT index information.
	NgramGramSize       uint64             `json:"ngram_gram_size,omitempty"`     // Zero for NGRAM_BLOOM indexes created without an explicit GRAM_SIZE.
	ConditionExprString string             `json:"partial_condition_expr_string"` // ConditionExprString is the string representation of the partial index condition.
	AffectColumn        []*IndexColumn     `json:"affect_column,omitempty"`       // AffectColumn is the columns related to the index.
	// Version of global index key format for non-clustered tables.
	// Set to V1 when the handle can appear in the index key (non-unique indexes,
	// or unique indexes with any nullable column) to prevent collisions after EXCHANGE PARTITION.
	// 0=legacy, or unique with all NOT NULL columns, or clustered.
	// 1=v1 with partition ID in key and value.
	// 2=v2 with partition ID in key only (TODO).
	GlobalIndexVersion uint8 `json:"global_index_version,omitempty"`
}

// Clone clones IndexInfo.
func (index *IndexInfo) Clone() *IndexInfo {
	if index == nil {
		return nil
	}
	ni := *index
	ni.Columns = make([]*IndexColumn, len(index.Columns))
	for i := range index.Columns {
		ni.Columns[i] = index.Columns[i].Clone()
	}
	if index.AffectColumn != nil {
		ni.AffectColumn = make([]*IndexColumn, len(index.AffectColumn))
		for i := range index.AffectColumn {
			ni.AffectColumn[i] = index.AffectColumn[i].Clone()
		}
	}
	if index.FullTextInfo != nil {
		fullTextInfo := *index.FullTextInfo
		ni.FullTextInfo = &fullTextInfo
	}
	return &ni
}

// IsChanging checks if the index is a new index added in modify column.
func (index *IndexInfo) IsChanging() bool {
	return strings.HasPrefix(index.Name.O, changingIndexPrefix)
}

// IsRemoving checks if the index is a index to be removed in modify column.
func (index *IndexInfo) IsRemoving() bool {
	return strings.HasPrefix(index.Name.O, removingObjPrefix)
}

// GetRemovingOriginName gets the origin name of the removing index.
func (index *IndexInfo) GetRemovingOriginName() string {
	return strings.TrimPrefix(index.Name.O, removingObjPrefix)
}

// GetChangingOriginName gets the origin index name from the changing index.
func (index *IndexInfo) GetChangingOriginName() string {
	idxName := strings.TrimPrefix(index.Name.O, changingIndexPrefix)
	// Since the unique idxName may contain the suffix number (indexName_num), better trim the suffix.
	var pos int
	if pos = strings.LastIndex(idxName, "_"); pos == -1 {
		return idxName
	}
	return idxName[:pos]
}

// HasPrefixIndex returns whether any columns of this index uses prefix length.
func (index *IndexInfo) HasPrefixIndex() bool {
	for _, ic := range index.Columns {
		if ic.Length != types.UnspecifiedLength {
			return true
		}
	}
	return false
}

// HasColumnInIndexColumns checks whether the index contains the column with the specified ID.
func (index *IndexInfo) HasColumnInIndexColumns(tblInfo *TableInfo, colID int64) bool {
	for _, ic := range index.Columns {
		if tblInfo.Columns[ic.Offset].ID == colID {
			return true
		}
	}
	return false
}

// FindColumnByName finds the index column with the specified name.
func (index *IndexInfo) FindColumnByName(nameL string) *IndexColumn {
	_, ret := FindIndexColumnByName(index.Columns, nameL)
	return ret
}

// IsPublic checks if the index state is public
func (index *IndexInfo) IsPublic() bool {
	return index.State == StatePublic
}

// IsNgramBloomIndex reports whether TiFlash builds per-pack Bloom filters for this index.
func (index *IndexInfo) IsNgramBloomIndex() bool {
	return index.Tp == model.IndexTypeNgramBloom
}

// EffectiveNgramGramSize returns the size used by the TiFlash NGRAM_BLOOM index,
// including the default for index metadata that predates the GRAM_SIZE option.
func (index *IndexInfo) EffectiveNgramGramSize() uint64 {
	if index.NgramGramSize == 0 {
		return 3
	}
	return index.NgramGramSize
}

// IsTiFlashLocalIndex checks whether the index is a TiFlash local index.
// For a TiFlash local index, no actual index data need to be written to KV layer.
func (index *IndexInfo) IsTiFlashLocalIndex() bool {
	return index.VectorInfo != nil || index.IsNgramBloomIndex()
}

// IsNonKVIndex reports whether the index is metadata-only in TiDB's KV layer.
// Such indexes must not participate in TiKV index maintenance or access paths.
func (index *IndexInfo) IsNonKVIndex() bool {
	return index.IsTiFlashLocalIndex() || index.FullTextInfo != nil
}

// HasCondition checks whether the index has a partial index condition.
func (index *IndexInfo) HasCondition() bool {
	return len(index.ConditionExprString) > 0
}

// ConditionExpr parses and returns the condition expression of the partial index.
func (index *IndexInfo) ConditionExpr() (ast.ExprNode, error) {
	stmtStr := "select " + index.ConditionExprString
	stmts, _, err := parser.New().ParseSQL(stmtStr)
	if err != nil {
		return nil, err
	}
	return stmts[0].(*ast.SelectStmt).Fields.Fields[0].Expr, nil
}

// FindIndexByColumns find IndexInfo in indices which is cover the specified columns.
func FindIndexByColumns(tbInfo *TableInfo, indices []*IndexInfo, cols ...model.CIStr) *IndexInfo {
	for _, index := range indices {
		if IsIndexPrefixCovered(tbInfo, index, cols...) {
			return index
		}
	}
	return nil
}

// IsIndexPrefixCovered checks the index's columns beginning with the cols.
func IsIndexPrefixCovered(tbInfo *TableInfo, index *IndexInfo, cols ...model.CIStr) bool {
	if len(index.Columns) < len(cols) {
		return false
	}
	for i := range cols {
		if cols[i].L != index.Columns[i].Name.L ||
			index.Columns[i].Offset >= len(tbInfo.Columns) {
			return false
		}
		colInfo := tbInfo.Columns[index.Columns[i].Offset]
		if index.Columns[i].Length != types.UnspecifiedLength && index.Columns[i].Length < colInfo.GetFlen() {
			return false
		}
	}
	return true
}

// FindIndexByColumnsForForeignKey finds an index that can be safely used by a foreign key.
func FindIndexByColumnsForForeignKey(tbInfo *TableInfo, indices []*IndexInfo, cols ...model.CIStr) *IndexInfo {
	for _, index := range indices {
		if IsIndexPrefixCoveredForForeignKey(tbInfo, index, cols...) {
			return index
		}
	}
	return nil
}

// IsIndexPrefixCoveredForForeignKey checks whether the index covers the foreign key columns
// and whether the partial index predicate, if any, is safe for foreign key checks.
func IsIndexPrefixCoveredForForeignKey(tbInfo *TableInfo, index *IndexInfo, cols ...model.CIStr) bool {
	if index.IsNonKVIndex() {
		return false
	}
	if !IsIndexPrefixCovered(tbInfo, index, cols...) {
		return false
	}
	return isIndexConditionCoveredByForeignKeyCols(index, cols...)
}

// isIndexConditionCoveredByForeignKeyCols returns whether the partial index predicate
// is implied by the rows that need foreign key checks.
//
// Foreign keys currently use MATCH SIMPLE semantics: for a composite foreign key,
// a row participates in checks and cascades only when all foreign key columns are
// non-NULL. Therefore, a predicate of "<fk-col> IS NOT NULL" on any one foreign
// key column is safe, because every row that needs a foreign key lookup satisfies
// it. Predicates on non-foreign-key columns, or stricter predicates such as
// comparisons, may filter out rows that still need checks and are not safe here.
func isIndexConditionCoveredByForeignKeyCols(index *IndexInfo, cols ...model.CIStr) bool {
	if !index.HasCondition() {
		return true
	}
	expr, err := index.ConditionExpr()
	if err != nil {
		return false
	}
	isNullExpr, ok := expr.(*ast.IsNullExpr)
	if !ok || !isNullExpr.Not {
		return false
	}
	colExpr, ok := isNullExpr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return false
	}
	for _, col := range cols {
		if colExpr.Name.Name.L == col.L {
			return true
		}
	}
	return false
}

// FindIndexInfoByID finds IndexInfo in indices by id.
func FindIndexInfoByID(indices []*IndexInfo, id int64) *IndexInfo {
	for _, idx := range indices {
		if idx.ID == id {
			return idx
		}
	}
	return nil
}

// IndexColumn provides index column info.
type IndexColumn struct {
	Name   model.CIStr `json:"name"`   // Index name
	Offset int         `json:"offset"` // Index offset
	// Length of prefix when using column prefix
	// for indexing;
	// UnspecifedLength if not using prefix indexing
	Length int `json:"length"`
	// Whether this index column use changing type
	UseChangingType bool `json:"using_changing_type,omitempty"`
}

// Clone clones IndexColumn.
func (i *IndexColumn) Clone() *IndexColumn {
	ni := *i
	return &ni
}

// FindIndexColumnByName finds IndexColumn by name. When IndexColumn is not found, returns (-1, nil).
func FindIndexColumnByName(indexCols []*IndexColumn, nameL string) (int, *IndexColumn) {
	for i, ic := range indexCols {
		if ic.Name.L == nameL {
			return i, ic
		}
	}
	return -1, nil
}

// GetIdxChangingFieldType gets the field type of index column.
// Since both old/new type may coexist in one column during modify column,
// we need to get the correct type for index column.
func GetIdxChangingFieldType(idxCol *IndexColumn, col *ColumnInfo) *types.FieldType {
	if idxCol.UseChangingType && col.ChangingFieldType != nil {
		return col.ChangingFieldType
	}
	return &col.FieldType
}
