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
	"math"
	"strconv"
	"strings"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/types"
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
	// DistanceMetricInnerProduct is negative inner product distance.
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
	// for non-unique global indexes on non-clustered tables to prevent key collisions
	// after EXCHANGE PARTITION.
	// For unique global indexes, the partition ID is not needed in the key since uniqueness is
	// already enforced.
	// For clustered tables, common handles already include partition-specific data.
	// Notice that for V1 the partition id is still in the value part as well,
	// for decreasing the risk of issues changing the read code path for various index reads.
	GlobalIndexVersionV1 uint8 = 1
	// GlobalIndexVersionV2 is the next, not yet implemented format (version 2) where partition ID
	// is encoded in the key ONLY!
	GlobalIndexVersionV2 uint8 = 2

	// ShardIndexVersionLegacy is the legacy shard-index format with one-argument tidb_shard().
	ShardIndexVersionLegacy uint8 = 0
	// ShardIndexVersionStringV1 is the string-aware shard-index format persisted internally
	// as a versioned hidden expression and rendered back to one-argument tidb_shard() for users.
	ShardIndexVersionStringV1 uint8 = 1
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

// VectorIndexKind is the kind of vector index.
type VectorIndexKind string

const (
	// VectorIndexKindHNSW is HNSW index.
	VectorIndexKindHNSW VectorIndexKind = "HNSW"
	// VectorIndexKindSPFresh is SPFresh index.
	VectorIndexKindSPFresh VectorIndexKind = "SPFresh"
)

// IndexableFnNameToDistanceMetric maps an indexable distance function name to
// the persisted distance metric. Use VectorIndexDistanceMetricByFnName when
// the target vector index kind is known.
var IndexableFnNameToDistanceMetric = map[string]DistanceMetric{
	ast.VecCosineDistance:       DistanceMetricCosine,
	ast.VecL2Distance:           DistanceMetricL2,
	ast.VecNegativeInnerProduct: DistanceMetricInnerProduct,
}

// IndexableDistanceMetricToFnName maps a distance metric to the distance function name.
var IndexableDistanceMetricToFnName = map[DistanceMetric]string{
	DistanceMetricCosine:       ast.VecCosineDistance,
	DistanceMetricL2:           ast.VecL2Distance,
	DistanceMetricInnerProduct: ast.VecNegativeInnerProduct,
}

// VectorIndexDistanceMetricByFnName returns the vector distance metric for a
// distance function under the target vector index kind.
func VectorIndexDistanceMetricByFnName(kind VectorIndexKind, fnName string) (DistanceMetric, bool) {
	metric, ok := IndexableFnNameToDistanceMetric[fnName]
	if ok && kind == VectorIndexKindHNSW && metric == DistanceMetricInnerProduct {
		return metric, false
	}
	return metric, ok
}

// VectorIndexInfo is the information of vector index of a column.
type VectorIndexInfo struct {
	// Kind is the kind of vector index.
	Kind VectorIndexKind `json:"kind"`
	// Dimension is the dimension of the vector.
	Dimension uint64 `json:"dimension"`
	// DistanceMetric is the distance metric used by the index.
	DistanceMetric DistanceMetric `json:"distance_metric"`
	// SearchConfig is the search-time configuration for SPFresh vector indexes.
	SearchConfig *SPFreshVectorSearchConfig `json:"search_config,omitempty"`
}

// SPFreshVectorSearchConfig is the index-level SPFresh search-time config.
type SPFreshVectorSearchConfig struct {
	// SearchBeamSize is sent to TiKV as BaseBeamSize. Zero means unset.
	SearchBeamSize uint32 `json:"search_beam_size,omitempty"`
	// OversampleFactor is sent to TiKV as OversampleFactor. Zero means unset.
	OversampleFactor float64 `json:"oversample_factor,omitempty"`
	// ReadOnly is sent to TiKV as ReadOnly when non-nil. Nil means unset.
	ReadOnly *bool `json:"read_only,omitempty"`
}

const (
	spfreshVectorSearchParamSearchBeamSize   = "search_beam_size"
	spfreshVectorSearchParamOversampleFactor = "oversample_factor"
	spfreshVectorSearchParamReadOnly         = "read_only"
	maxSPFreshVectorSearchOversampleFactor   = 16
)

// ParseSPFreshVectorSearchConfig parses a VECTOR_INDEX_PARAM value into
// structured SPFresh search config. Empty or whitespace-only input clears the
// config and returns nil.
func ParseSPFreshVectorSearchConfig(param string) (*SPFreshVectorSearchConfig, error) {
	param = strings.TrimSpace(param)
	if param == "" {
		return nil, nil
	}

	cfg := &SPFreshVectorSearchConfig{}
	seen := make(map[string]struct{}, 3)
	for _, rawItem := range strings.Split(param, ",") {
		item := strings.TrimSpace(rawItem)
		if item == "" {
			return nil, fmt.Errorf("VECTOR_INDEX_PARAM contains an empty item")
		}
		rawKey, rawValue, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("VECTOR_INDEX_PARAM item %q must use key=value syntax", item)
		}
		key := strings.ToLower(strings.TrimSpace(rawKey))
		value := strings.TrimSpace(rawValue)
		if key == "" || value == "" {
			return nil, fmt.Errorf("VECTOR_INDEX_PARAM item %q must use non-empty key and value", item)
		}
		if _, ok := seen[key]; ok {
			return nil, fmt.Errorf("duplicate VECTOR_INDEX_PARAM key %q", key)
		}
		seen[key] = struct{}{}

		switch key {
		case spfreshVectorSearchParamSearchBeamSize:
			beamSize, err := strconv.ParseUint(value, 10, 32)
			if err != nil || beamSize == 0 {
				return nil, fmt.Errorf("search_beam_size must be an unsigned integer in [1, %d]", uint64(math.MaxUint32))
			}
			cfg.SearchBeamSize = uint32(beamSize)
		case spfreshVectorSearchParamOversampleFactor:
			oversampleFactor, err := strconv.ParseFloat(value, 64)
			if err != nil ||
				math.IsNaN(oversampleFactor) ||
				math.IsInf(oversampleFactor, 0) ||
				oversampleFactor < 1 ||
				oversampleFactor > maxSPFreshVectorSearchOversampleFactor {
				return nil, fmt.Errorf("oversample_factor must be finite and in [1, %d]", maxSPFreshVectorSearchOversampleFactor)
			}
			cfg.OversampleFactor = oversampleFactor
		case spfreshVectorSearchParamReadOnly:
			switch value {
			case "true":
				readOnly := true
				cfg.ReadOnly = &readOnly
			case "false":
				readOnly := false
				cfg.ReadOnly = &readOnly
			default:
				return nil, fmt.Errorf("read_only must be true or false")
			}
		default:
			return nil, fmt.Errorf("unknown VECTOR_INDEX_PARAM key %q", key)
		}
	}

	if cfg.IsEmpty() {
		return nil, nil
	}
	return cfg, nil
}

// Clone returns a deep copy of cfg.
func (cfg *SPFreshVectorSearchConfig) Clone() *SPFreshVectorSearchConfig {
	if cfg == nil {
		return nil
	}
	cloned := *cfg
	if cfg.ReadOnly != nil {
		readOnly := *cfg.ReadOnly
		cloned.ReadOnly = &readOnly
	}
	return &cloned
}

// IsEmpty returns true when no SPFresh search config fields are set.
func (cfg *SPFreshVectorSearchConfig) IsEmpty() bool {
	return cfg == nil ||
		(cfg.SearchBeamSize == 0 &&
			cfg.OversampleFactor == 0 &&
			cfg.ReadOnly == nil)
}

// String returns the canonical VECTOR_INDEX_PARAM string for cfg.
func (cfg *SPFreshVectorSearchConfig) String() string {
	if cfg.IsEmpty() {
		return ""
	}
	parts := make([]string, 0, 3)
	if cfg.SearchBeamSize != 0 {
		parts = append(parts, fmt.Sprintf("%s=%d", spfreshVectorSearchParamSearchBeamSize, cfg.SearchBeamSize))
	}
	if cfg.OversampleFactor != 0 {
		parts = append(parts, fmt.Sprintf("%s=%s",
			spfreshVectorSearchParamOversampleFactor,
			strconv.FormatFloat(cfg.OversampleFactor, 'f', -1, 64)))
	}
	if cfg.ReadOnly != nil {
		parts = append(parts, fmt.Sprintf("%s=%t", spfreshVectorSearchParamReadOnly, *cfg.ReadOnly))
	}
	return strings.Join(parts, ",")
}

// IndexInfo provides meta data describing a DB index.
// It corresponds to the statement `CREATE INDEX Name ON Table (Column);`
// See https://dev.mysql.com/doc/refman/5.7/en/create-index.html
type IndexInfo struct {
	ID            int64                    `json:"id"`
	Name          model.CIStr              `json:"idx_name"` // Index name.
	Table         model.CIStr              `json:"tbl_name"` // Table name.
	Columns       []*IndexColumn           `json:"idx_cols"` // Index columns.
	State         SchemaState              `json:"state"`
	BackfillState BackfillState            `json:"backfill_state"`
	Comment       string                   `json:"comment"`         // Comment
	Tp            model.IndexType          `json:"index_type"`      // Index type: Btree, Hash, Rtree, HNSW or SPFresh
	Unique        bool                     `json:"is_unique"`       // Whether the index is unique.
	Primary       bool                     `json:"is_primary"`      // Whether the index is primary key.
	Invisible     bool                     `json:"is_invisible"`    // Whether the index is invisible.
	Global        bool                     `json:"is_global"`       // Whether the index is global.
	MVIndex       bool                     `json:"mv_index"`        // Whether the index is multivalued index.
	VectorInfo    *VectorIndexInfo         `json:"vector_index"`    // VectorInfo is the vector index information.
	FullTextInfo  *model.FullTextIndexInfo `json:"full_text_index"` // FullTextInfo is the FULLTEXT index information.
	// Version of global index key format, only used for non-clustered, non-unique global indexes.
	// 0=legacy/unique/clustered,
	// 1=v1 non-unique non-clustered with partition ID in key and value.
	// 2=v2 non-unique non-clustered with partition ID in key only (TODO).
	GlobalIndexVersion uint8 `json:"global_index_version,omitempty"`
	// Version of tidb_shard expression semantics for shard indexes.
	// 0=legacy one-argument semantics.
	// 1=string-aware semantics persisted internally as tidb_shard(col, 1).
	ShardIndexVersion uint8 `json:"shard_index_version,omitempty"`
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
	if index.VectorInfo != nil {
		ni.VectorInfo = &VectorIndexInfo{
			Kind:           index.VectorInfo.Kind,
			Dimension:      index.VectorInfo.Dimension,
			DistanceMetric: index.VectorInfo.DistanceMetric,
			SearchConfig:   index.VectorInfo.SearchConfig.Clone(),
		}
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

// IsSPFreshIndex reports whether the index is a remote SPFresh vector index.
func (index *IndexInfo) IsSPFreshIndex() bool {
	return index.Tp == model.IndexTypeSPFresh &&
		index.VectorInfo != nil &&
		index.VectorInfo.Kind == VectorIndexKindSPFresh
}

// IsColumnarIndex checks whether the index is a columnar index.
// Columnar index only exists in TiFlash, no actual index data need to be written to KV layer.
func (index *IndexInfo) IsColumnarIndex() bool {
	// SPFresh vector index is not a columnar index; it is stored in KV layer.
	if index.FullTextInfo != nil || (index.VectorInfo != nil && !index.IsSPFreshIndex()) {
		return true
	}
	return false
}

// IsTiFlashLocalIndex checks whether the index is stored locally in TiFlash instead of TiKV.
func (index *IndexInfo) IsTiFlashLocalIndex() bool {
	return index.IsColumnarIndex()
}

// GetColumnarIndexType returns the type of columnar index.
func (index *IndexInfo) GetColumnarIndexType() model.ColumnarIndexType {
	if index.VectorInfo != nil {
		return model.ColumnarIndexTypeVector
	}
	if index.FullTextInfo != nil {
		return model.ColumnarIndexTypeFulltext
	}
	return model.ColumnarIndexTypeNA
}

func parseGeneratedExpr(expr string) (ast.ExprNode, error) {
	stmts, _, err := parser.New().ParseSQL("select " + expr)
	if err != nil {
		return nil, err
	}
	return stmts[0].(*ast.SelectStmt).Fields.Fields[0].Expr, nil
}

func restoreGeneratedExpr(expr ast.ExprNode) (string, error) {
	var sb strings.Builder
	restoreFlags := format.RestoreStringSingleQuotes | format.RestoreKeyWordLowercase | format.RestoreNameBackQuotes |
		format.RestoreSpacesAroundBinaryOperation | format.RestoreWithoutSchemaName | format.RestoreWithoutTableName
	restoreCtx := format.NewRestoreCtx(restoreFlags, &sb)
	if err := expr.Restore(restoreCtx); err != nil {
		return "", err
	}
	return sb.String(), nil
}

// IsVersionedTiDBShardExprNode checks whether the expression node is the internal
// versioned tidb_shard(col, version) form and returns the base column if so.
func IsVersionedTiDBShardExprNode(exprNode ast.ExprNode) (model.CIStr, bool) {
	fn, ok := exprNode.(*ast.FuncCallExpr)
	if !ok || fn.FnName.L != ast.TiDBShard || len(fn.Args) != 2 {
		return model.CIStr{}, false
	}
	colExpr, ok := fn.Args[0].(*ast.ColumnNameExpr)
	if !ok {
		return model.CIStr{}, false
	}
	return colExpr.Name.Name, true
}

// IsVersionedTiDBShardExpr checks whether the generated expression is the internal
// versioned tidb_shard(col, version) form and returns the base column if so.
func IsVersionedTiDBShardExpr(expr string) (model.CIStr, bool) {
	exprNode, err := parseGeneratedExpr(expr)
	if err != nil {
		return model.CIStr{}, false
	}
	return IsVersionedTiDBShardExprNode(exprNode)
}

func publicGeneratedExprString(expr string, shardIndexVersion uint8) string {
	if shardIndexVersion != ShardIndexVersionStringV1 {
		return expr
	}
	exprNode, err := parseGeneratedExpr(expr)
	if err != nil {
		return expr
	}
	fn, ok := exprNode.(*ast.FuncCallExpr)
	if !ok || fn.FnName.L != ast.TiDBShard || len(fn.Args) != 2 {
		return expr
	}
	publicExpr := &ast.FuncCallExpr{
		FnName: model.NewCIStr(ast.TiDBShard),
		Args:   []ast.ExprNode{fn.Args[0]},
	}
	publicExprString, err := restoreGeneratedExpr(publicExpr)
	if err != nil {
		return expr
	}
	return publicExprString
}

// GetIndexColumnDisplayString returns the user-visible string for an index column,
// converting hidden internal shard expressions back to their public one-argument form.
func (index *IndexInfo) GetIndexColumnDisplayString(tblInfo *TableInfo, idxCol *IndexColumn) string {
	if idxCol == nil {
		return ""
	}
	if idxCol.Offset >= len(tblInfo.Columns) {
		return idxCol.Name.O
	}
	tblCol := tblInfo.Columns[idxCol.Offset]
	if !tblCol.Hidden {
		return idxCol.Name.O
	}
	return publicGeneratedExprString(tblCol.GeneratedExprString, index.ShardIndexVersion)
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
