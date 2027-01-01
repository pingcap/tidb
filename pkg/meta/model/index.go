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
	"slices"
	"strings"
	"sync/atomic"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/planner/cascades/base"
)

// DistanceMetric is the distance metric used by the vector index.
// Note that not all distance functions are indexable.
// See FnNameToDistanceMetric for a list of indexable distance functions.
type DistanceMetric string

// Note: tipb.VectorDistanceMetric's enum names must be aligned with these constant values.
const (
	// DistanceMetricL2 is L2 distance.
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

// VectorIndexKind is the kind of vector index.
type VectorIndexKind string

const (
	// VectorIndexKindHNSW is HNSW index.
	VectorIndexKindHNSW VectorIndexKind = "HNSW"
)

// globalIndexV1Supported tracks whether all TiDB nodes in the cluster support
// GlobalIndexVersionV1 key encoding. This is set by the DDL version detection
// loop and checked when creating new global indexes to prevent V1 indexes from
// being created during rolling upgrades where old nodes cannot handle V1 format.
var globalIndexV1Supported atomic.Bool

// SetGlobalIndexV1Supported sets whether GlobalIndexVersionV1 is supported
// by all nodes in the cluster.
func SetGlobalIndexV1Supported(supported bool) {
	globalIndexV1Supported.Store(supported)
}

// GetGlobalIndexV1Supported returns whether GlobalIndexVersionV1 is supported
// by all nodes in the cluster.
func GetGlobalIndexV1Supported() bool {
	return globalIndexV1Supported.Load()
}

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
	// Kind is the kind of vector index. Currently only HNSW is supported.
	Kind VectorIndexKind `json:"kind"`
	// Dimension is the dimension of the vector.
	Dimension uint64 `json:"dimension"`
	// DistanceMetric is the distance metric used by the index.
	DistanceMetric DistanceMetric `json:"distance_metric"`
}

// InvertedIndexInfo is the information of inverted index.
// Currently, we do not support changing the type of the column that has an inverted index.
// But we expect to support modifying the column type which does not need to change data (e.g., INT -> BIGINT).
// In this case, during reading, we can use ColumnID to get both the old and new column types.
type InvertedIndexInfo struct {
	// ColumnID is used for reading.
	ColumnID int64 `json:"column_id"`

	// IsSigned and TypeSize are used for writing.
	IsSigned bool  `json:"is_signed"`
	TypeSize uint8 `json:"type_size"`
}

// FieldTypeToInvertedIndexInfo converts FieldType to InvertedIndexInfo.
func FieldTypeToInvertedIndexInfo(tp types.FieldType, columnID int64) *InvertedIndexInfo {
	var isSigned bool
	var typeSize uint8

	switch tp.GetType() {
	case mysql.TypeTiny:
		typeSize = 1
		isSigned = !mysql.HasUnsignedFlag(tp.GetFlag())
	case mysql.TypeShort:
		typeSize = 2
		isSigned = !mysql.HasUnsignedFlag(tp.GetFlag())
	case mysql.TypeInt24, mysql.TypeLong:
		typeSize = 4
		isSigned = !mysql.HasUnsignedFlag(tp.GetFlag())
	case mysql.TypeLonglong:
		typeSize = 8
		isSigned = !mysql.HasUnsignedFlag(tp.GetFlag())
	case mysql.TypeYear:
		typeSize = 2
		isSigned = false
	case mysql.TypeEnum:
		typeSize = 2
		isSigned = false
	case mysql.TypeSet:
		typeSize = 8
		isSigned = false
	case mysql.TypeDatetime, mysql.TypeDate, mysql.TypeTimestamp:
		typeSize = 8
		isSigned = false
	case mysql.TypeDuration:
		typeSize = 8
		isSigned = true
	default:
		return nil
	}

	return &InvertedIndexInfo{
		ColumnID: columnID,
		IsSigned: isSigned,
		TypeSize: typeSize,
	}
}

// FullTextParserType is the tokenizer kind stored in full-text index metadata.
type FullTextParserType = ast.FullTextParserType

// Legacy full-text parser kinds retained for metadata compatibility.
const (
	FullTextParserTypeInvalid        = ast.FullTextParserTypeInvalid
	FullTextParserTypeStandardV1     = ast.FullTextParserTypeStandardV1
	FullTextParserTypeMultilingualV1 = ast.FullTextParserTypeMultilingualV1
)

// GetFullTextParserTypeBySQLName resolves a SQL parser name.
func GetFullTextParserTypeBySQLName(name string) FullTextParserType {
	return ast.GetFullTextParserTypeBySQLName(name)
}

// FullTextIndexInfo stores full-text index analyzer metadata.
type FullTextIndexInfo = ast.FullTextIndexInfo

// ColumnarIndexType is the type of columnar index.
type ColumnarIndexType uint8

const (
	// ColumnarIndexTypeNA means this is not a columnar index.
	ColumnarIndexTypeNA ColumnarIndexType = iota
	// ColumnarIndexTypeInverted is the inverted index type.
	ColumnarIndexTypeInverted
	// ColumnarIndexTypeVector is the vector index type.
	ColumnarIndexTypeVector
	// ColumnarIndexTypeFulltext is the fulltext index type.
	ColumnarIndexTypeFulltext
)

// SQLName returns the SQL keyword name of the columnar index. Used in log messages or error messages.
func (c ColumnarIndexType) SQLName() string {
	switch c {
	case ColumnarIndexTypeVector:
		return "vector index"
	case ColumnarIndexTypeInverted:
		return "inverted index"
	case ColumnarIndexTypeFulltext:
		return "fulltext index"
	default:
		return "columnar index"
	}
}

// IndexInfo provides meta data describing a DB index.
// It corresponds to the statement `CREATE INDEX Name ON Table (Column);`
// See https://dev.mysql.com/doc/refman/5.7/en/create-index.html
type IndexInfo struct {
	ID                  int64              `json:"id"`
	Name                ast.CIStr          `json:"idx_name"` // Index name.
	Table               ast.CIStr          `json:"tbl_name"` // Table name.
	Columns             []*IndexColumn     `json:"idx_cols"` // Index columns.
	State               SchemaState        `json:"state"`
	BackfillState       BackfillState      `json:"backfill_state"`
	Comment             string             `json:"comment"`                 // Comment
	Tp                  ast.IndexType      `json:"index_type"`              // Index type: Btree, Hash, Rtree, Vector, Inverted, Fulltext
	Unique              bool               `json:"is_unique"`               // Whether the index is unique.
	Primary             bool               `json:"is_primary"`              // Whether the index is primary key.
	Invisible           bool               `json:"is_invisible"`            // Whether the index is invisible.
	Global              bool               `json:"is_global"`               // Whether the index is global.
	MVIndex             bool               `json:"mv_index"`                // Whether the index is multivalued index.
	VectorInfo          *VectorIndexInfo   `json:"vector_index"`            // VectorInfo is the vector index information.
	InvertedInfo        *InvertedIndexInfo `json:"inverted_index"`          // InvertedInfo is the inverted index information.
	FullTextInfo        *FullTextIndexInfo `json:"full_text_index"`         // FullTextInfo is the FULLTEXT index information.
	ConditionExprString string             `json:"condition_expr_string"`   // ConditionExprString is the string representation of the partial index condition.
	AffectColumn        []*IndexColumn     `json:"affect_column,omitempty"` // AffectColumn is the columns related to the index.
	// Version of global index key format for non-clustered tables.
	// Set to V1 when the handle can appear in the index key (non-unique indexes,
	// or unique indexes with any nullable column) to prevent collisions after EXCHANGE PARTITION.
	// 0=legacy, or unique with all NOT NULL columns, or clustered.
	// 1=v1 with partition ID in key and value.
	// 2=v2 with partition ID in key only (TODO).
	GlobalIndexVersion uint8              `json:"global_index_version,omitempty"`
	RegionSplitPolicy  *RegionSplitPolicy `json:"region_split_policy,omitempty"` // RegionSplitPolicy is the persistent split policy.

	// IncludeColumns are the non-key columns stored in the value of every index entry
	// (`INCLUDE (...)`). They only make index-only access possible: they never take part
	// in ranges, ordering or uniqueness, and they do not count for the key limits.
	// Columns with IndexColumn.Implicit set were added by TiDB, not by the user.
	IncludeColumns []*IndexColumn `json:"include_cols,omitempty"`
	// IncludeAll is true if the index was defined with `INCLUDE (*)`.
	IncludeAll bool `json:"include_all,omitempty"`
}

// HasIncludeColumns returns whether the index entries have the layout for non-key columns. It is
// always true for `INCLUDE (*)`, also if all the columns of the table are key columns: a column can
// be added later without rewriting the entries, and they must be readable then.
func (index *IndexInfo) HasIncludeColumns() bool {
	return index.IncludeAll || len(index.IncludeColumns) > 0
}

// EntryColumns returns every column stored in an index entry: the key columns followed by
// the included columns. Use Columns when only the index key matters.
func (index *IndexInfo) EntryColumns() []*IndexColumn {
	if len(index.IncludeColumns) == 0 {
		return index.Columns
	}
	cols := make([]*IndexColumn, 0, len(index.Columns)+len(index.IncludeColumns))
	cols = append(cols, index.Columns...)
	return append(cols, index.IncludeColumns...)
}

// IncludeClause returns the `INCLUDE (...)` clause of the index as the user wrote it, or an empty
// string. writeName returns the text to write for a column name.
func (index *IndexInfo) IncludeClause(writeName func(string) string) string {
	if index.IncludeAll {
		return "INCLUDE (*)"
	}
	names := make([]string, 0, len(index.IncludeColumns))
	for _, c := range index.IncludeColumns {
		if !c.Implicit {
			names = append(names, writeName(c.Name.O))
		}
	}
	if len(names) == 0 {
		return ""
	}
	return "INCLUDE (" + strings.Join(names, ",") + ")"
}

// EntryColumnCount returns len(EntryColumns()) without building the slice.
func (index *IndexInfo) EntryColumnCount() int {
	return len(index.Columns) + len(index.IncludeColumns)
}

// IsIncludeColumn returns whether col, which is from CheckColumns or EntryColumns, is an included column.
func (index *IndexInfo) IsIncludeColumn(col *IndexColumn) bool {
	return slices.Contains(index.IncludeColumns, col)
}

// CheckColumns returns the columns to compare when an index is checked against its table: the key
// columns followed by the included columns. A prefix key column that is also an included column is
// listed once, without the prefix length, because its complete value is stored. The included columns
// that are not public are skipped.
func (index *IndexInfo) CheckColumns(tblInfo *TableInfo) []*IndexColumn {
	if len(index.IncludeColumns) == 0 {
		return index.Columns
	}
	cols := make([]*IndexColumn, 0, index.EntryColumnCount())
	keyPos := make(map[int]int, len(index.Columns))
	for i, col := range index.Columns {
		keyPos[col.Offset] = i
		cols = append(cols, col)
	}
	for _, col := range index.IncludeColumns {
		if tblInfo.Columns[col.Offset].State != StatePublic {
			continue
		}
		if pos, ok := keyPos[col.Offset]; ok {
			cols[pos] = col
			continue
		}
		cols = append(cols, col)
	}
	return cols
}

// HypoIndexInfo keeps a session-local index together with its expression columns.
// Embedding IndexInfo preserves the session-state JSON format of ordinary hypothetical indexes.
type HypoIndexInfo struct {
	*IndexInfo
	HiddenColumns []*ColumnInfo `json:"hidden_columns,omitempty"`
}

// Hash64 implement HashEquals interface.
func (index *IndexInfo) Hash64(h base.Hasher) {
	h.HashInt64(index.ID)
}

// Equals implements HashEquals interface.
func (index *IndexInfo) Equals(other any) bool {
	// any(nil) can still be converted as (*IndexInfo)(nil)
	index2, ok := other.(*IndexInfo)
	if !ok {
		return false
	}
	if index == nil {
		return index2 == nil
	}
	if index2 == nil {
		return false
	}
	return index.ID == index2.ID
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
	if index.IncludeColumns != nil {
		ni.IncludeColumns = make([]*IndexColumn, len(index.IncludeColumns))
		for i := range index.IncludeColumns {
			ni.IncludeColumns[i] = index.IncludeColumns[i].Clone()
		}
	}
	if index.RegionSplitPolicy != nil {
		ni.RegionSplitPolicy = index.RegionSplitPolicy.Clone()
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

// HasColumnInEntry checks whether the index has the column with the specified ID as a key column or
// as an included column.
func (index *IndexInfo) HasColumnInEntry(tblInfo *TableInfo, colID int64) bool {
	return index.HasColumnInIndexColumns(tblInfo, colID) ||
		slices.ContainsFunc(index.IncludeColumns, func(c *IndexColumn) bool { return tblInfo.Columns[c.Offset].ID == colID })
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

// IsColumnarIndex checks whether the index is a columnar index.
// Columnar index only exists in TiFlash, no actual index data need to be written to KV layer.
func (index *IndexInfo) IsColumnarIndex() bool {
	return index.VectorInfo != nil || index.InvertedInfo != nil || index.FullTextInfo != nil
}

// GetColumnarIndexType returns the type of columnar index.
func (index *IndexInfo) GetColumnarIndexType() ColumnarIndexType {
	if index.VectorInfo != nil {
		return ColumnarIndexTypeVector
	}
	if index.InvertedInfo != nil {
		return ColumnarIndexTypeInverted
	}
	if index.FullTextInfo != nil {
		return ColumnarIndexTypeFulltext
	}
	return ColumnarIndexTypeNA
}

// RegionSplitPolicy defines the persistent region split policy for an index
type RegionSplitPolicy struct {
	// Lower bound values (stored as string representation)
	Lower []string `json:"lower"`

	// Upper bound values (stored as string representation)
	Upper []string `json:"upper"`

	// Number of regions to split into
	Regions int64 `json:"regions"`

	// TimeZone is the session time zone that defined this policy. Temporal
	// bounds are interpreted in this zone when the policy is applied later, so
	// a DDL worker in another zone reproduces the same split keys.
	// Empty means the policy was stored before the zone was persisted; the
	// applying session's zone is used.
	TimeZone string `json:"time_zone,omitempty"`
}

// Clone clones RegionSplitPolicy
func (r *RegionSplitPolicy) Clone() *RegionSplitPolicy {
	if r == nil {
		return nil
	}
	nr := *r
	if len(r.Lower) > 0 {
		nr.Lower = make([]string, len(r.Lower))
		copy(nr.Lower, r.Lower)
	}
	if len(r.Upper) > 0 {
		nr.Upper = make([]string, len(r.Upper))
		copy(nr.Upper, r.Upper)
	}
	return &nr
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
func FindIndexByColumns(tbInfo *TableInfo, indices []*IndexInfo, cols ...ast.CIStr) *IndexInfo {
	for _, index := range indices {
		if IsIndexPrefixCovered(tbInfo, index, cols...) {
			return index
		}
	}
	return nil
}

// IsIndexPrefixCovered checks the index's columns beginning with the cols.
func IsIndexPrefixCovered(tbInfo *TableInfo, index *IndexInfo, cols ...ast.CIStr) bool {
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
func FindIndexByColumnsForForeignKey(tbInfo *TableInfo, indices []*IndexInfo, cols ...ast.CIStr) *IndexInfo {
	for _, index := range indices {
		if IsIndexPrefixCoveredForForeignKey(tbInfo, index, cols...) {
			return index
		}
	}
	return nil
}

// IsIndexPrefixCoveredForForeignKey checks whether the index covers the foreign key columns
// and whether the partial index predicate, if any, is safe for foreign key checks.
func IsIndexPrefixCoveredForForeignKey(tbInfo *TableInfo, index *IndexInfo, cols ...ast.CIStr) bool {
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
func isIndexConditionCoveredByForeignKeyCols(index *IndexInfo, cols ...ast.CIStr) bool {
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
	Name   ast.CIStr `json:"name"`   // Index column name
	Offset int       `json:"offset"` // Index column offset in TableInfo.Columns
	// Length of prefix when using column prefix
	// for indexing;
	// UnspecifedLength if not using prefix indexing
	Length int `json:"length"`
	// Whether this index column use changing type
	UseChangingType bool `json:"using_changing_type,omitempty"`
	// Implicit is only used in IndexInfo.IncludeColumns. It marks a clustered primary key
	// column that TiDB stores on its own, because the handle in the index entry cannot be
	// decoded to the original string. It is not shown to the user.
	Implicit bool `json:"implicit,omitempty"`
	// AddedLater is only used in IndexInfo.IncludeColumns. It marks a column that ADD COLUMN
	// appended to an `INCLUDE (*)` index. The entries written before do not have the column. As in
	// a table row, a missing column means ColumnInfo.OriginDefaultValue.
	AddedLater bool `json:"added_later,omitempty"`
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

func init() {
	if kerneltype.IsNextGen() {
		// For now, we don't need to detect job version and global index v1 support for NextGen
		// as they are always V2 and support global index v1.
		// To keep align with the logic of `JobVersion`, we set it in the init function of model
		// package. The `JobVersion` is set in the init function of `job.go`.
		SetGlobalIndexV1Supported(true)
	}
}
