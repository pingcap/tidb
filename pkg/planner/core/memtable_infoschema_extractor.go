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

package core

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/set"
	"go.uber.org/zap"
)

// extractableCols records the column names used by tables in information_schema.
type extractableCols struct {
	schema      string
	table       string
	tableID     string
	partitionID string

	partitionName string
	indexName     string
	columnName    string
	constrName    string
	constrSchema  string
}

//revive:disable:exported
const (
	TableSchema      = "table_schema"
	TableName        = "table_name"
	TidbTableID      = "tidb_table_id"
	MViewSchema      = "mview_schema"
	MViewName        = "mview_name"
	MViewID          = "mview_id"
	MLogName         = "mlog_name"
	MLogID           = "mlog_id"
	BaseTableSchema  = "base_table_schema"
	BaseTableName    = "base_table_name"
	BaseTableID      = "base_table_id"
	PartitionName    = "partition_name"
	TidbPartitionID  = "tidb_partition_id"
	IndexName        = "index_name"
	SchemaName       = "schema_name"
	DBName           = "db_name"
	ConstraintSchema = "constraint_schema"
	ConstraintName   = "constraint_name"
	TableID          = "table_id"
	SequenceSchema   = "sequence_schema"
	SequenceName     = "sequence_name"
	ColumnName       = "column_name"
	DDLStateName     = "state"
)

//revive:enable:exported

var patternMatchable = map[string]struct{}{
	TableSchema:      {},
	TableName:        {},
	MViewSchema:      {},
	MViewName:        {},
	MViewID:          {},
	MLogName:         {},
	BaseTableSchema:  {},
	BaseTableName:    {},
	BaseTableID:      {},
	IndexName:        {},
	SchemaName:       {},
	ConstraintSchema: {},
	SequenceSchema:   {},
	SequenceName:     {},
	ColumnName:       {},
}

const (
	primaryKeyName = "primary"
)

// InfoSchemaBaseExtractor is used to extract infoSchema tables related predicates.
type InfoSchemaBaseExtractor struct {
	extractHelper
	// SkipRequest means the where clause always false, we don't need to request any component
	SkipRequest bool
	// ColPredicates records the columns that can be extracted from the predicates.
	// For example, `select * from information_schema.SCHEMATA where schema_name='mysql' or schema_name='INFORMATION_SCHEMA'`
	// {"schema_name": ["mysql", "INFORMATION_SCHEMA"]}
	ColPredicates map[string]set.StringSet
	// all built regexp in predicates
	colsRegexp map[string][]*regexp.Regexp
	// used for EXPLAIN only
	LikePatterns map[string][]string
	// columns occurs in predicate will be extracted.
	colNames           []string
	extractableColumns extractableCols
}

// GetBase is only used for test.
func (e *InfoSchemaBaseExtractor) GetBase() *InfoSchemaBaseExtractor {
	return e
}

// ListSchemas lists all schemas from predicate. If no schema is specified, it lists
// all schemas in the storage.
func (e *InfoSchemaBaseExtractor) ListSchemas(is infoschema.InfoSchema) []ast.CIStr {
	extractedSchemas, unspecified := e.listPredicateSchemas(is)
	if unspecified {
		ret := is.AllSchemaNames()
		slices.SortFunc(ret, func(a, b ast.CIStr) int {
			return strings.Compare(a.L, b.L)
		})
		return filterSchemaObjectByRegexp(e, e.extractableColumns.schema, ret, extractStrCIStr)
	}
	return extractedSchemas
}

// listPredicateSchemas lists all schemas specified in predicates.
// If no schema is specified in predicates, return `unspecified` as true.
func (e *InfoSchemaBaseExtractor) listPredicateSchemas(
	is infoschema.InfoSchema,
) (schemas []ast.CIStr, unspecified bool) {
	ec := e.extractableColumns
	schemas = e.getSchemaObjectNames(ec.schema)
	if len(schemas) == 0 {
		return nil, true
	}
	ret := schemas[:0]
	for _, s := range schemas {
		if n, ok := is.SchemaByName(s); ok {
			ret = append(ret, n.Name)
		}
	}
	return filterSchemaObjectByRegexp(e, ec.schema, ret, extractStrCIStr), false
}

// ListSchemasAndTables lists related tables and their corresponding schemas from predicate.
// If there is no error, returning schema slice and table slice are guaranteed to have the same length.
func (e *InfoSchemaBaseExtractor) ListSchemasAndTables(
	ctx context.Context,
	is infoschema.InfoSchema,
) ([]ast.CIStr, []*model.TableInfo, error) {
	ec := e.extractableColumns
	var tableNames []ast.CIStr
	if ec.table != "" {
		tableNames = e.getSchemaObjectNames(ec.table)
	}
	var tableIDs []ast.CIStr
	if ec.tableID != "" {
		tableIDs = e.getSchemaObjectNames(ec.tableID)
		if len(tableIDs) > 0 {
			tableMap := make(map[int64]*model.TableInfo, len(tableIDs))
			findTablesByID(is, tableIDs, tableNames, tableMap)
			tableSlice := slices.Collect(maps.Values(tableMap))
			tableSlice = filterSchemaObjectByRegexp(e, ec.table, tableSlice, extractStrTableInfo)
			return findSchemasForTables(e, is, tableSlice)
		}
	}
	if ec.partitionID != "" {
		partIDs := e.getSchemaObjectNames(ec.partitionID)
		if len(partIDs) > 0 {
			tableMap := make(map[int64]*model.TableInfo, len(partIDs))
			findTablesByPartID(is, partIDs, tableNames, tableMap)
			tableSlice := slices.Collect(maps.Values(tableMap))
			tableSlice = filterSchemaObjectByRegexp(e, ec.table, tableSlice, extractStrTableInfo)
			return findSchemasForTables(e, is, tableSlice)
		}
	}
	if len(tableNames) > 0 {
		tableNames = filterSchemaObjectByRegexp(e, ec.table, tableNames, extractStrCIStr)
		schemas := e.ListSchemas(is)
		return findTableAndSchemaByName(ctx, is, schemas, tableNames)
	}
	schemas := e.ListSchemas(is)
	return listTablesForEachSchema(ctx, e, is, schemas)
}

// Extract implements the MemTablePredicateExtractor Extract interface
func (e *InfoSchemaBaseExtractor) Extract(
	ctx base.PlanContext,
	schema *expression.Schema,
	names []*types.FieldName,
	predicates []expression.Expression,
) (remained []expression.Expression) {
	e.ColPredicates = make(map[string]set.StringSet)
	e.LikePatterns = make(map[string][]string, len(e.colNames))
	e.colsRegexp = make(map[string][]*regexp.Regexp, len(e.colNames))
	remained = make([]expression.Expression, 0, len(predicates))
	var namePredicates []expression.Expression
	for _, predicate := range predicates {
		if canPrefilterByName(predicate) {
			remained = append(remained, predicate)
		} else {
			namePredicates = append(namePredicates, predicate)
		}
	}
	for _, colName := range e.colNames {
		beforeExtraction := remained
		var resultSet set.StringSet
		remained, e.SkipRequest, resultSet = e.extractCol(ctx, schema, names, remained, colName, true)
		if e.SkipRequest {
			break
		}
		if colName != e.extractableColumns.tableID && colName != e.extractableColumns.partitionID {
			for _, predicate := range beforeExtraction {
				if !slices.Contains(remained, predicate) {
					namePredicates = append(namePredicates, predicate)
				}
			}
		}
		if len(resultSet) == 0 {
			continue
		}
		e.ColPredicates[colName] = resultSet
	}
	for _, colName := range e.colNames {
		if _, ok := patternMatchable[colName]; !ok {
			continue
		}
		newRemained, likePatterns := e.extractLikePatternCol(ctx, schema, names, remained, colName, true, true)
		if len(likePatterns) == 0 {
			continue
		}
		// Use the original pattern to display.
		_, oldLikePatterns := e.extractLikePatternCol(ctx, schema, names, remained, colName, true, false)
		regs := make([]*regexp.Regexp, len(likePatterns))
		meetError := false
		for i, pattern := range likePatterns {
			reg, err := regexp.Compile(fmt.Sprintf("(?i)%s", pattern))
			if err != nil {
				logutil.BgLogger().Warn("compile regexp failed in infoSchema extractor", zap.String("pattern", pattern), zap.Error(err))
				meetError = true
				break
			}
			regs[i] = reg
		}
		if !meetError {
			remained = newRemained
			e.LikePatterns[colName] = oldLikePatterns
			e.colsRegexp[colName] = regs
		}
	}
	if !e.SkipRequest {
		// Case-insensitive name lookup only selects candidates. Restore its predicates
		// after pattern extraction so they retain their original SQL collation semantics.
		// Predicates that cannot be used as a prefilter are restored here as well.
		// Numeric ID predicates are already enforced exactly by the extractor.
		for _, predicate := range predicates {
			if slices.Contains(namePredicates, predicate) {
				remained = append(remained, predicate)
			}
		}
	}
	return remained
}

// canPrefilterByName returns whether the extracted names or patterns of the predicate
// can select all the matching objects. They are only matched case-insensitively, so a
// predicate whose collation treats more strings as equal, for example 'cafe' and 'café'
// in utf8mb4_general_ci, can only be evaluated on the full rows.
func canPrefilterByName(predicate expression.Expression) bool {
	fn, ok := predicate.(*expression.ScalarFunction)
	if !ok || !collate.NewCollationEnabled() {
		return true
	}
	switch fn.FuncName.L {
	case ast.LogicOr:
		args := fn.GetArgs()
		return canPrefilterByName(args[0]) && canPrefilterByName(args[1])
	case ast.EQ, ast.In, ast.Like:
		_, collation := fn.CharsetAndCollation()
		return collate.IsBinCollation(collation)
	}
	return true
}

// ExplainInfo implements base.MemTablePredicateExtractor interface.
func (e *InfoSchemaBaseExtractor) ExplainInfo(_ base.PhysicalPlan) string {
	if e.SkipRequest {
		return "skip_request:true"
	}

	r := new(bytes.Buffer)
	colNames := slices.Collect(maps.Keys(e.ColPredicates))
	slices.Sort(colNames)
	for _, colName := range colNames {
		preds := e.ColPredicates[colName]
		if len(preds) > 0 {
			fmt.Fprintf(r, "%s:[%s], ", colName, extractStringFromStringSet(preds))
		}
	}

	colNames = slices.Collect(maps.Keys(e.LikePatterns))
	slices.Sort(colNames)
	for _, colName := range colNames {
		patterns := e.LikePatterns[colName]
		if len(patterns) > 0 {
			fmt.Fprintf(r, "%s_pattern:[%s], ", colName, extractStringFromStringSlice(patterns))
		}
	}

	// remove the last ", " in the message info
	s := r.String()
	if len(s) > 2 {
		return s[:len(s)-2]
	}
	return s
}

// Filter use the col predicates to filter records.
// Return true if the underlying row does not match predicate,
// then it should be filtered and not shown in the result.
func (e *InfoSchemaBaseExtractor) filter(colName string, val string) bool {
	if e.SkipRequest {
		return true
	}
	for _, re := range e.colsRegexp[colName] {
		if !re.MatchString(val) {
			return true
		}
	}

	toLower := false
	if e.extractLowerString != nil {
		toLower = e.extractLowerString[colName]
	}

	predVals, ok := e.ColPredicates[colName]
	if ok && len(predVals) > 0 {
		if toLower {
			return !predVals.Exist(strings.ToLower(val))
		}
		fn, ok := e.pushedDownFuncs[colName]
		if ok {
			return !predVals.Exist(fn(val))
		}
		return !predVals.Exist(val)
	}
	// No need to filter records since no predicate for the column exists.
	return false
}

// InfoSchemaIndexesExtractor is the predicate extractor for information_schema.tidb_indexes.
type InfoSchemaIndexesExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaIndexesExtractor creates a new InfoSchemaIndexesExtractor.
func NewInfoSchemaIndexesExtractor() *InfoSchemaIndexesExtractor {
	e := &InfoSchemaIndexesExtractor{}
	e.extractableColumns = extractableCols{
		schema: TableSchema,
		table:  TableName,
	}
	e.colNames = []string{TableSchema, TableName}
	return e
}

// InfoSchemaTablesExtractor is the predicate extractor for information_schema.tables.
type InfoSchemaTablesExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaTablesExtractor creates a new InfoSchemaTablesExtractor.
func NewInfoSchemaTablesExtractor() *InfoSchemaTablesExtractor {
	e := &InfoSchemaTablesExtractor{}
	e.extractableColumns = extractableCols{
		schema:  TableSchema,
		table:   TableName,
		tableID: TidbTableID,
	}
	e.colNames = []string{TableSchema, TableName, TidbTableID}
	return e
}

// HasTableName returns true if table name is specified in predicates.
func (e *InfoSchemaTablesExtractor) HasTableName(name string) bool {
	return !e.filter(TableName, name)
}

// HasTableSchema returns true if table schema is specified in predicates.
func (e *InfoSchemaTablesExtractor) HasTableSchema(name string) bool {
	return !e.filter(TableSchema, name)
}

// InfoSchemaDDLExtractor is the predicate extractor for information_schema.ddl_jobs.
type InfoSchemaDDLExtractor struct {
	InfoSchemaBaseExtractor
	// MinJobID bounds descending history iteration. Zero means no bound.
	MinJobID int64
}

// NewInfoSchemaDDLExtractor creates a new InfoSchemaDDLExtractor.
func NewInfoSchemaDDLExtractor() *InfoSchemaDDLExtractor {
	e := &InfoSchemaDDLExtractor{}
	e.extractableColumns = extractableCols{
		schema: DBName,
		table:  TableName,
	}
	e.colNames = []string{DBName, TableName, DDLStateName}
	return e
}

// Extract implements the MemTablePredicateExtractor Extract interface
//
// Different from other extractor, input predicates will not be pruned.
// For example, we will use state to determine whether to scan history ddl jobs,
// but we don't not use these predicates to do filtering.
// So the Selection Operator is still needed.
func (e *InfoSchemaDDLExtractor) Extract(
	ctx base.PlanContext,
	schema *expression.Schema,
	names []*types.FieldName,
	predicates []expression.Expression,
) (remained []expression.Expression) {
	e.InfoSchemaBaseExtractor.Extract(ctx, schema, names, predicates)
	e.MinJobID = 0
	jobIDCols := e.findColumn(schema, names, "job_id")
	for _, predicate := range predicates {
		fn, ok := predicate.(*expression.ScalarFunction)
		if !ok || fn.FuncName.L != ast.GE {
			continue
		}
		args := fn.GetArgs()
		col, ok := args[0].(*expression.Column)
		if !ok || jobIDCols[col.UniqueID] == nil {
			continue
		}
		bound, ok := args[1].(*expression.Constant)
		if !ok || bound.DeferredExpr != nil || bound.ParamMarker != nil {
			continue
		}
		// Avoid coercions that could round the bound up and exclude SQL matches.
		switch bound.Value.Kind() {
		case types.KindInt64:
			e.MinJobID = max(e.MinJobID, bound.Value.GetInt64())
		case types.KindUint64:
			if value := bound.Value.GetUint64(); value <= math.MaxInt64 {
				e.MinJobID = max(e.MinJobID, int64(value))
			}
		}
	}
	return predicates
}

// ExplainInfo implements base.MemTablePredicateExtractor.
func (e *InfoSchemaDDLExtractor) ExplainInfo(p base.PhysicalPlan) string {
	info := e.InfoSchemaBaseExtractor.ExplainInfo(p)
	if e.MinJobID > 0 {
		if info != "" {
			info += ", "
		}
		info += fmt.Sprintf("min_job_id:%d", e.MinJobID)
	}
	return info
}

// InfoSchemaViewsExtractor is the predicate extractor for information_schema.views.
type InfoSchemaViewsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaViewsExtractor creates a new InfoSchemaViewsExtractor.
func NewInfoSchemaViewsExtractor() *InfoSchemaViewsExtractor {
	e := &InfoSchemaViewsExtractor{}
	e.extractableColumns = extractableCols{
		schema: TableSchema,
		table:  TableName,
	}
	e.colNames = []string{TableSchema, TableName}
	return e
}

// InfoSchemaKeyColumnUsageExtractor is the predicate extractor for information_schema.key_column_usage.
type InfoSchemaKeyColumnUsageExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaKeyColumnUsageExtractor creates a new InfoSchemaKeyColumnUsageExtractor.
func NewInfoSchemaKeyColumnUsageExtractor() *InfoSchemaKeyColumnUsageExtractor {
	e := &InfoSchemaKeyColumnUsageExtractor{}
	e.extractableColumns = extractableCols{
		schema:       TableSchema,
		table:        TableName,
		constrName:   ConstraintName,
		constrSchema: ConstraintSchema,
	}
	e.colNames = []string{TableSchema, TableName, ConstraintName, ConstraintSchema}
	return e
}

// HasConstraint returns true if constraint name is specified in predicates.
func (e *InfoSchemaKeyColumnUsageExtractor) HasConstraint(name string) bool {
	return !e.filter(ConstraintName, name)
}

// HasPrimaryKey returns true if primary key is specified in predicates.
func (e *InfoSchemaKeyColumnUsageExtractor) HasPrimaryKey() bool {
	return !e.filter(ConstraintName, primaryKeyName)
}

// HasConstraintSchema returns true if constraint schema is specified in predicates.
func (e *InfoSchemaKeyColumnUsageExtractor) HasConstraintSchema(name string) bool {
	return !e.filter(ConstraintSchema, name)
}

// InfoSchemaTableConstraintsExtractor is the predicate extractor for information_schema.constraints.
type InfoSchemaTableConstraintsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaTableConstraintsExtractor creates a new InfoSchemaTableConstraintsExtractor.
func NewInfoSchemaTableConstraintsExtractor() *InfoSchemaTableConstraintsExtractor {
	e := &InfoSchemaTableConstraintsExtractor{}
	e.extractableColumns = extractableCols{
		schema:       TableSchema,
		table:        TableName,
		constrName:   ConstraintName,
		constrSchema: ConstraintSchema,
	}
	e.colNames = []string{TableSchema, TableName, ConstraintName, ConstraintSchema}
	return e
}

// HasConstraintSchema returns true if constraint schema is specified in predicates.
func (e *InfoSchemaTableConstraintsExtractor) HasConstraintSchema(name string) bool {
	return !e.filter(ConstraintSchema, name)
}

// HasConstraint returns true if constraint is specified in predicates.
func (e *InfoSchemaTableConstraintsExtractor) HasConstraint(name string) bool {
	return !e.filter(ConstraintName, name)
}

// HasPrimaryKey returns true if primary key is specified in predicates.
func (e *InfoSchemaTableConstraintsExtractor) HasPrimaryKey() bool {
	return !e.filter(ConstraintName, primaryKeyName)
}

// InfoSchemaPartitionsExtractor is the predicate extractor for information_schema.partitions.
type InfoSchemaPartitionsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaPartitionsExtractor creates a new InfoSchemaPartitionsExtractor.
func NewInfoSchemaPartitionsExtractor() *InfoSchemaPartitionsExtractor {
	e := &InfoSchemaPartitionsExtractor{}
	e.extractableColumns = extractableCols{
		schema:        TableSchema,
		table:         TableName,
		partitionID:   TidbPartitionID,
		partitionName: PartitionName,
	}
	e.colNames = []string{TableSchema, TableName, TidbPartitionID, PartitionName}
	return e
}

// HasPartition returns true if partition name matches the one in predicates.
func (e *InfoSchemaPartitionsExtractor) HasPartition(name string) bool {
	return !e.filter(PartitionName, name)
}

// HasPartitionPred returns true if partition name is specified in predicates.
func (e *InfoSchemaPartitionsExtractor) HasPartitionPred() bool {
	return len(e.ColPredicates[PartitionName]) > 0
}

// HasPartitionID returns true if partition ID matches the one in predicates.
func (e *InfoSchemaPartitionsExtractor) HasPartitionID(partID int64) bool {
	return !e.filter(TidbPartitionID, strconv.FormatInt(partID, 10))
}

// HasPartitionIDPred returns true if partition ID is specified in predicates.
func (e *InfoSchemaPartitionsExtractor) HasPartitionIDPred() bool {
	return len(e.ColPredicates[TidbPartitionID]) > 0
}

// InfoSchemaStatisticsExtractor is the predicate extractor for  information_schema.statistics.
type InfoSchemaStatisticsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaStatisticsExtractor creates a new InfoSchemaStatisticsExtractor.
func NewInfoSchemaStatisticsExtractor() *InfoSchemaStatisticsExtractor {
	e := &InfoSchemaStatisticsExtractor{}
	e.extractableColumns = extractableCols{
		schema:    TableSchema,
		table:     TableName,
		indexName: IndexName,
	}
	e.colNames = []string{TableSchema, TableName, IndexName}
	return e
}

// HasIndex returns true if index name is specified in predicates.
func (e *InfoSchemaStatisticsExtractor) HasIndex(val string) bool {
	return !e.filter(IndexName, val)
}

// HasPrimaryKey returns true if primary key is specified in predicates.
func (e *InfoSchemaStatisticsExtractor) HasPrimaryKey() bool {
	return !e.filter(IndexName, primaryKeyName)
}

// InfoSchemaSchemataExtractor is the predicate extractor for information_schema.schemata.
type InfoSchemaSchemataExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaSchemataExtractor creates a new InfoSchemaSchemataExtractor.
func NewInfoSchemaSchemataExtractor() *InfoSchemaSchemataExtractor {
	e := &InfoSchemaSchemataExtractor{}
	e.extractableColumns = extractableCols{
		schema: SchemaName,
	}
	e.colNames = []string{SchemaName}
	return e
}

// InfoSchemaCheckConstraintsExtractor is the predicate extractor for information_schema.check_constraints.
type InfoSchemaCheckConstraintsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaCheckConstraintsExtractor creates a new InfoSchemaCheckConstraintsExtractor.
func NewInfoSchemaCheckConstraintsExtractor() *InfoSchemaCheckConstraintsExtractor {
	e := &InfoSchemaCheckConstraintsExtractor{}
	e.extractableColumns = extractableCols{
		schema:     ConstraintSchema,
		constrName: ConstraintName,
	}
	e.colNames = []string{ConstraintSchema, ConstraintName}
	return e
}

// HasConstraint returns true if constraint name is specified in predicates.
func (e *InfoSchemaCheckConstraintsExtractor) HasConstraint(name string) bool {
	return !e.filter(ConstraintName, name)
}

// InfoSchemaTiDBCheckConstraintsExtractor is the predicate extractor for information_schema.tidb_check_constraints.
type InfoSchemaTiDBCheckConstraintsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaTiDBCheckConstraintsExtractor creates a new InfoSchemaTiDBCheckConstraintsExtractor.
func NewInfoSchemaTiDBCheckConstraintsExtractor() *InfoSchemaTiDBCheckConstraintsExtractor {
	e := &InfoSchemaTiDBCheckConstraintsExtractor{}
	e.extractableColumns = extractableCols{
		schema:     ConstraintSchema,
		table:      TableName,
		tableID:    TableID,
		constrName: ConstraintName,
	}
	e.colNames = []string{ConstraintSchema, TableName, TableID, ConstraintName}
	return e
}

// HasConstraint returns true if constraint name is specified in predicates.
func (e *InfoSchemaTiDBCheckConstraintsExtractor) HasConstraint(name string) bool {
	return !e.filter(ConstraintName, name)
}

// InfoSchemaReferConstExtractor is the predicate extractor for information_schema.referential_constraints.
type InfoSchemaReferConstExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaReferConstExtractor creates a new InfoSchemaReferConstExtractor.
func NewInfoSchemaReferConstExtractor() *InfoSchemaReferConstExtractor {
	e := &InfoSchemaReferConstExtractor{}
	e.extractableColumns = extractableCols{
		schema:     ConstraintSchema,
		table:      TableName,
		constrName: ConstraintName,
	}
	e.colNames = []string{ConstraintSchema, TableName, ConstraintName}
	return e
}

// HasConstraint returns true if constraint name is specified in predicates.
func (e *InfoSchemaReferConstExtractor) HasConstraint(name string) bool {
	return !e.filter(ConstraintName, name)
}

// InfoSchemaSequenceExtractor is the predicate extractor for information_schema.sequences.
type InfoSchemaSequenceExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaSequenceExtractor creates a new InfoSchemaSequenceExtractor.
func NewInfoSchemaSequenceExtractor() *InfoSchemaSequenceExtractor {
	e := &InfoSchemaSequenceExtractor{}
	e.extractableColumns = extractableCols{
		schema: SequenceSchema,
		table:  SequenceName,
	}
	e.colNames = []string{SequenceSchema, SequenceName}
	return e
}

// findTablesByID finds tables by table IDs and append them to table map.
func findTablesByID(
	is infoschema.InfoSchema,
	tableIDs []ast.CIStr,
	tableNames []ast.CIStr,
	tables map[int64]*model.TableInfo,
) {
	tblNameMap := make(map[string]struct{}, len(tableNames))
	for _, n := range tableNames {
		tblNameMap[n.L] = struct{}{}
	}
	for _, tid := range parseIDs(tableIDs) {
		tbl, ok := is.TableByID(context.Background(), tid)
		if !ok {
			continue
		}
		tblInfo := tbl.Meta()
		if tblInfo.TempTableType == model.TempTableLocal {
			continue
		}
		if len(tableNames) > 0 {
			if _, found := tblNameMap[tblInfo.Name.L]; !found {
				// table_id does not match table_name, skip it.
				continue
			}
		}
		tables[tblInfo.ID] = tblInfo
	}
}

// findTablesByPartID finds tables by partition IDs and append them to table map.
func findTablesByPartID(
	is infoschema.InfoSchema,
	partIDs []ast.CIStr,
	tableNames []ast.CIStr,
	tables map[int64]*model.TableInfo,
) {
	tblNameMap := make(map[string]struct{}, len(tableNames))
	for _, n := range tableNames {
		tblNameMap[n.L] = struct{}{}
	}
	for _, pid := range parseIDs(partIDs) {
		tbl, _, _ := is.FindTableByPartitionID(pid)
		if tbl == nil {
			continue
		}
		if len(tableNames) > 0 {
			if _, found := tblNameMap[tbl.Meta().Name.L]; !found {
				// partition_id does not match table_name, skip it.
				continue
			}
		}
		tblInfo := tbl.Meta()
		tables[tblInfo.ID] = tblInfo
	}
}

func findTableAndSchemaByName(
	ctx context.Context,
	is infoschema.InfoSchema,
	schemas []ast.CIStr,
	tableNames []ast.CIStr,
) ([]ast.CIStr, []*model.TableInfo, error) {
	type schemaAndTable struct {
		schema ast.CIStr
		table  *model.TableInfo
	}
	schemaAndTbls := make([]schemaAndTable, 0, len(tableNames))
	for _, s := range schemas {
		tables, err := infoschema.TableInfosByNames(ctx, is, s, tableNames)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		for _, tblInfo := range tables {
			if tblInfo.TempTableType == model.TempTableLocal {
				continue
			}
			schemaAndTbls = append(schemaAndTbls, schemaAndTable{s, tblInfo})
		}
	}

	slices.SortFunc(schemaAndTbls, func(a, b schemaAndTable) int {
		if a.schema.L == b.schema.L {
			return strings.Compare(a.table.Name.L, b.table.Name.L)
		}
		return strings.Compare(a.schema.L, b.schema.L)
	})
	schemaSlice := make([]ast.CIStr, 0, len(schemaAndTbls))
	tableSlice := make([]*model.TableInfo, 0, len(schemaAndTbls))
	for _, st := range schemaAndTbls {
		schemaSlice = append(schemaSlice, st.schema)
		tableSlice = append(tableSlice, st.table)
	}
	return schemaSlice, tableSlice, nil
}

func listTablesForEachSchema(
	ctx context.Context,
	e *InfoSchemaBaseExtractor,
	is infoschema.InfoSchema,
	schemas []ast.CIStr,
) ([]ast.CIStr, []*model.TableInfo, error) {
	ec := e.extractableColumns
	schemaSlice := make([]ast.CIStr, 0, 8)
	tableSlice := make([]*model.TableInfo, 0, 8)
	for _, s := range schemas {
		tables, err := is.SchemaTableInfos(ctx, s)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		if ctx.Err() != nil {
			return nil, nil, errors.Trace(err)
		}
		tables = filterSchemaObjectByRegexp(e, ec.table, tables, extractStrTableInfo)
		for _, t := range tables {
			schemaSlice = append(schemaSlice, s)
			tableSlice = append(tableSlice, t)
		}
	}
	return schemaSlice, tableSlice, nil
}

// findSchemasForTables finds a schema for each tableInfo, and it
// returns a schema slice and a table slice that has the same length.
// Note that input arg "tableSlice" will be changed in place.
func findSchemasForTables(
	e *InfoSchemaBaseExtractor,
	is infoschema.InfoSchema,
	tableSlice []*model.TableInfo,
) ([]ast.CIStr, []*model.TableInfo, error) {
	schemas, unspecified := e.listPredicateSchemas(is)
	schemaSlice := make([]ast.CIStr, 0, len(tableSlice))
	for i, tbl := range tableSlice {
		dbInfo, ok := is.SchemaByID(tbl.DBID)
		if !ok {
			logutil.BgLogger().Warn("schema not found for table info",
				zap.Int64("tableID", tbl.ID), zap.Int64("dbID", tbl.DBID))
			// Drop this table so schemaSlice and the compacted tableSlice stay
			// the same length; leaving it in would desync the parallel slices
			// and make every consumer index out of range.
			tableSlice[i] = nil
			continue
		}
		if unspecified { // all schemas should be included.
			schemaSlice = append(schemaSlice, dbInfo.Name)
			continue
		}

		found := false
		for _, s := range schemas {
			if s.L == dbInfo.Name.L {
				schemaSlice = append(schemaSlice, s)
				found = true
				break
			}
		}
		if !found {
			tableSlice[i] = nil
		}
	}
	// Remove nil elements in tableSlice.
	remains := slices.DeleteFunc(tableSlice, func(tbl *model.TableInfo) bool { return tbl == nil })
	// Sort schema/table pairs together, keeping the two slices aligned. The
	// comparator must stay side-effect free, so swap both slices via sort.Sort
	// rather than mutating inside a sort.Slice less func.
	sort.Sort(&schemaTableSorter{schemas: schemaSlice, tables: remains})
	return schemaSlice, remains, nil
}

// schemaTableSorter sorts a parallel pair of schema names and table infos
// together, ordering by schema name and then table name, so that
// schemas[i] stays paired with tables[i] after sorting.
type schemaTableSorter struct {
	schemas []ast.CIStr
	tables  []*model.TableInfo
}

func (s *schemaTableSorter) Len() int { return len(s.schemas) }

func (s *schemaTableSorter) Less(i, j int) bool {
	if s.schemas[i].L != s.schemas[j].L {
		return s.schemas[i].L < s.schemas[j].L
	}
	return s.tables[i].Name.L < s.tables[j].Name.L
}

func (s *schemaTableSorter) Swap(i, j int) {
	s.schemas[i], s.schemas[j] = s.schemas[j], s.schemas[i]
	s.tables[i], s.tables[j] = s.tables[j], s.tables[i]
}

func parseIDs(ids []ast.CIStr) []int64 {
	tableIDs := make([]int64, 0, len(ids))
	for _, s := range ids {
		v, err := strconv.ParseInt(s.L, 10, 64)
		if err != nil {
			continue
		}
		tableIDs = append(tableIDs, v)
	}
	slices.Sort(tableIDs)
	return tableIDs
}

// getSchemaObjectNames gets the schema object names specified in predicate of given column name.
func (e *InfoSchemaBaseExtractor) getSchemaObjectNames(colName string) []ast.CIStr {
	predVals, ok := e.ColPredicates[colName]
	if ok && len(predVals) > 0 {
		objNames := make([]ast.CIStr, 0, len(predVals))
		predVals.IterateWith(func(n string) {
			objNames = append(objNames, ast.NewCIStr(n))
		})
		slices.SortFunc(objNames, func(a, b ast.CIStr) int {
			return strings.Compare(a.L, b.L)
		})
		return objNames
	}
	return nil
}

func extractStrCIStr(str ast.CIStr) string {
	return str.O
}

func extractStrTableInfo(tblInfo *model.TableInfo) string {
	return tblInfo.Name.O
}

// filterSchemaObjectByRegexp filter the targets by regexp.
// Note that targets will be modified.
func filterSchemaObjectByRegexp[targetTp any](
	e *InfoSchemaBaseExtractor,
	colName string,
	targets []targetTp,
	strFn func(targetTp) string,
) []targetTp {
	regs := e.colsRegexp[colName]
	if len(regs) == 0 {
		return targets
	}
	filtered := targets[:0]
	for _, target := range targets {
		allMatch := true
		for _, re := range regs {
			if !re.MatchString(strFn(target)) {
				allMatch = false
				break
			}
		}
		if allMatch {
			filtered = append(filtered, target)
		}
	}
	return filtered
}

// InfoSchemaColumnsExtractor is the predicate extractor for information_schema.columns.
type InfoSchemaColumnsExtractor struct {
	InfoSchemaBaseExtractor
	predColNames       set.StringSet
	predColNamesInited bool
}

// NewInfoSchemaColumnsExtractor creates a new InfoSchemaColumnsExtractor.
func NewInfoSchemaColumnsExtractor() *InfoSchemaColumnsExtractor {
	e := &InfoSchemaColumnsExtractor{}
	e.extractableColumns = extractableCols{
		schema:     TableSchema,
		table:      TableName,
		columnName: ColumnName,
	}
	e.colNames = []string{TableSchema, TableName, ColumnName}
	return e
}

// ListTables lists related tables for given schema from predicate.
// If no table found in predicate, it return all tables.
// TODO(tangenta): remove this after streaming interface is supported.
func (e *InfoSchemaColumnsExtractor) ListTables(
	ctx context.Context,
	s ast.CIStr,
	is infoschema.InfoSchema,
) ([]*model.TableInfo, error) {
	ec := e.extractableColumns
	base := e.GetBase()
	schemas := []ast.CIStr{s}
	var tableNames []ast.CIStr
	if ec.table != "" {
		tableNames = e.getSchemaObjectNames(ec.table)
	}
	if len(tableNames) > 0 {
		tableNames = filterSchemaObjectByRegexp(base, ec.table, tableNames, extractStrCIStr)
		_, tblInfos, err := findTableAndSchemaByName(ctx, is, schemas, tableNames)
		return tblInfos, err
	}
	_, tblInfos, err := listTablesForEachSchema(ctx, base, is, schemas)
	return tblInfos, err
}

// ListColumns lists unhidden columns and corresponding ordinal positions for given table from predicates.
// If no column found in predicate, it return all visible columns.
func (e *InfoSchemaColumnsExtractor) ListColumns(
	tbl *model.TableInfo,
) ([]*model.ColumnInfo, []int) {
	ec := e.extractableColumns
	if !e.predColNamesInited {
		e.predColNames = set.NewStringSet()
		colNames := e.getSchemaObjectNames(ec.columnName)
		for _, name := range colNames {
			e.predColNames.Insert(name.L)
		}
		e.predColNamesInited = true
	}
	predCol := e.predColNames
	regexp := e.GetBase().colsRegexp[ec.columnName]

	columns := make([]*model.ColumnInfo, 0, len(predCol))
	ordinalPos := make([]int, 0, len(predCol))
	ord := 0
ForLoop:
	for _, column := range tbl.Columns {
		if column.Hidden {
			continue
		}
		ord++
		if len(predCol) > 0 && !predCol.Exist(column.Name.L) {
			continue
		}
		for _, re := range regexp {
			if !re.MatchString(column.Name.L) {
				continue ForLoop
			}
		}
		columns = append(columns, column)
		ordinalPos = append(ordinalPos, ord)
	}

	return columns, ordinalPos
}

// InfoSchemaTiDBIndexUsageExtractor is the predicate extractor for information_schema.tidb_index_usage.
type InfoSchemaTiDBIndexUsageExtractor struct {
	InfoSchemaBaseExtractor
	predIdxNames       set.StringSet
	predIdxNamesInited bool
}

// IndexUsageIndexInfo is the necessary index info for information_schema.tidb_index_usage. It only includes the index name
// and ID in lower case.
type IndexUsageIndexInfo struct {
	Name string
	ID   int64
}

// NewInfoSchemaTiDBIndexUsageExtractor creates a new InfoSchemaTiDBIndexUsageExtractor.
func NewInfoSchemaTiDBIndexUsageExtractor() *InfoSchemaTiDBIndexUsageExtractor {
	e := &InfoSchemaTiDBIndexUsageExtractor{}
	e.extractableColumns = extractableCols{
		schema:    TableSchema,
		table:     TableName,
		indexName: IndexName,
	}
	e.colNames = []string{TableSchema, TableName, IndexName}
	return e
}

// InfoSchemaTiDBMViewsExtractor is the predicate extractor for information_schema.tidb_mviews.
type InfoSchemaTiDBMViewsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaTiDBMViewsExtractor creates a new InfoSchemaTiDBMViewsExtractor.
func NewInfoSchemaTiDBMViewsExtractor() *InfoSchemaTiDBMViewsExtractor {
	e := &InfoSchemaTiDBMViewsExtractor{}
	e.extractableColumns = extractableCols{
		schema:  TableSchema,
		table:   MViewName,
		tableID: MViewID,
	}
	e.colNames = []string{TableSchema, MViewName, MViewID}
	return e
}

// InfoSchemaTiDBMLogsExtractor is the predicate extractor for information_schema.tidb_mlogs.
type InfoSchemaTiDBMLogsExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaTiDBMLogsExtractor creates a new InfoSchemaTiDBMLogsExtractor.
func NewInfoSchemaTiDBMLogsExtractor() *InfoSchemaTiDBMLogsExtractor {
	e := &InfoSchemaTiDBMLogsExtractor{}
	e.extractableColumns = extractableCols{
		schema:  TableSchema,
		table:   MLogName,
		tableID: MLogID,
	}
	e.colNames = []string{TableSchema, MLogName, MLogID, BaseTableSchema, BaseTableName, BaseTableID}
	return e
}

// HasMLogPredicates returns true if predicates are extracted for the mlog column set.
func (e *InfoSchemaTiDBMLogsExtractor) HasMLogPredicates() bool {
	return e.hasPredicates(TableSchema, MLogName, MLogID)
}

// HasBaseTablePredicates returns true if predicates are extracted for the base-table column set.
func (e *InfoSchemaTiDBMLogsExtractor) HasBaseTablePredicates() bool {
	return e.hasPredicates(BaseTableSchema, BaseTableName, BaseTableID)
}

func (e *InfoSchemaTiDBMLogsExtractor) hasPredicates(colNames ...string) bool {
	for _, colName := range colNames {
		if len(e.ColPredicates[colName]) > 0 || len(e.colsRegexp[colName]) > 0 {
			return true
		}
	}
	return false
}

// ListSchemasAndTablesByBase lists candidate mlog tables by base-table predicates.
// The returned base schema/table slices are aligned with the returned mlog schema/table slices.
func (e *InfoSchemaTiDBMLogsExtractor) ListSchemasAndTablesByBase(
	ctx context.Context,
	is infoschema.InfoSchema,
) ([]ast.CIStr, []*model.TableInfo, []ast.CIStr, []*model.TableInfo, error) {
	baseExtractor := &InfoSchemaBaseExtractor{
		extractHelper: e.extractHelper,
		SkipRequest:   e.SkipRequest,
		ColPredicates: e.ColPredicates,
		colsRegexp:    e.colsRegexp,
		LikePatterns:  e.LikePatterns,
		colNames:      []string{BaseTableSchema, BaseTableName, BaseTableID},
		extractableColumns: extractableCols{
			schema:  BaseTableSchema,
			table:   BaseTableName,
			tableID: BaseTableID,
		},
	}
	candidateBaseSchemas, candidateBaseTables, err := baseExtractor.ListSchemasAndTables(ctx, is)
	if err != nil {
		return nil, nil, nil, nil, errors.Trace(err)
	}
	if len(candidateBaseTables) == 0 {
		return nil, nil, nil, nil, nil
	}

	type schemaAndTable struct {
		schema     ast.CIStr
		table      *model.TableInfo
		baseSchema ast.CIStr
		baseTable  *model.TableInfo
	}

	schemaAndTbls := make([]schemaAndTable, 0, len(candidateBaseTables))
	seenMLogIDs := make(map[int64]struct{}, len(candidateBaseTables))
	for i, baseTable := range candidateBaseTables {
		baseInfo := baseTable.MaterializedViewBase
		if baseInfo == nil || baseInfo.MLogID == 0 {
			continue
		}
		if _, ok := seenMLogIDs[baseInfo.MLogID]; ok {
			continue
		}
		mlogTable, ok := is.TableByID(ctx, baseInfo.MLogID)
		if !ok {
			continue
		}
		mlogMeta := mlogTable.Meta()
		if mlogMeta.MaterializedViewLog == nil {
			continue
		}
		mlogSchema, ok := infoschema.SchemaByTable(is, mlogMeta)
		if !ok {
			continue
		}
		seenMLogIDs[baseInfo.MLogID] = struct{}{}
		schemaAndTbls = append(schemaAndTbls, schemaAndTable{
			schema:     mlogSchema.Name,
			table:      mlogMeta,
			baseSchema: candidateBaseSchemas[i],
			baseTable:  baseTable,
		})
	}

	slices.SortFunc(schemaAndTbls, func(a, b schemaAndTable) int {
		if a.schema.L == b.schema.L {
			return strings.Compare(a.table.Name.L, b.table.Name.L)
		}
		return strings.Compare(a.schema.L, b.schema.L)
	})

	schemas := make([]ast.CIStr, 0, len(schemaAndTbls))
	tables := make([]*model.TableInfo, 0, len(schemaAndTbls))
	baseSchemas := make([]ast.CIStr, 0, len(schemaAndTbls))
	baseTables := make([]*model.TableInfo, 0, len(schemaAndTbls))
	for _, st := range schemaAndTbls {
		schemas = append(schemas, st.schema)
		tables = append(tables, st.table)
		baseSchemas = append(baseSchemas, st.baseSchema)
		baseTables = append(baseTables, st.baseTable)
	}
	return schemas, tables, baseSchemas, baseTables, nil
}

// Filter reports whether the given row value should be filtered out by the extractor predicates.
func (e *InfoSchemaTiDBMLogsExtractor) Filter(colName, val string) bool {
	return e.filter(colName, val)
}

// InfoSchemaTiDBTableMViewDependenciesExtractor is the predicate extractor for
// information_schema.tidb_table_mview_dependencies.
type InfoSchemaTiDBTableMViewDependenciesExtractor struct {
	InfoSchemaBaseExtractor
}

// NewInfoSchemaTiDBTableMViewDependenciesExtractor creates a new InfoSchemaTiDBTableMViewDependenciesExtractor.
func NewInfoSchemaTiDBTableMViewDependenciesExtractor() *InfoSchemaTiDBTableMViewDependenciesExtractor {
	e := &InfoSchemaTiDBTableMViewDependenciesExtractor{}
	e.extractableColumns = extractableCols{
		schema:  TableSchema,
		table:   TableName,
		tableID: TableID,
	}
	e.colNames = []string{TableSchema, TableName, TableID, MLogName, MLogID, MViewSchema, MViewName, MViewID}
	return e
}

// HasTablePredicates returns true if predicates are extracted for the base-table column set.
func (e *InfoSchemaTiDBTableMViewDependenciesExtractor) HasTablePredicates() bool {
	return e.hasPredicates(TableSchema, TableName, TableID)
}

// HasMLogPredicates returns true if predicates are extracted for the mlog column set.
func (e *InfoSchemaTiDBTableMViewDependenciesExtractor) HasMLogPredicates() bool {
	return e.hasPredicates(MLogName, MLogID)
}

// HasMViewPredicates returns true if predicates are extracted for the mview column set.
func (e *InfoSchemaTiDBTableMViewDependenciesExtractor) HasMViewPredicates() bool {
	return e.hasPredicates(MViewSchema, MViewName, MViewID)
}

func (e *InfoSchemaTiDBTableMViewDependenciesExtractor) hasPredicates(colNames ...string) bool {
	for _, colName := range colNames {
		if len(e.ColPredicates[colName]) > 0 || len(e.colsRegexp[colName]) > 0 {
			return true
		}
	}
	return false
}

// ListSchemasAndTablesByMLog lists candidate base tables by mlog predicates.
func (e *InfoSchemaTiDBTableMViewDependenciesExtractor) ListSchemasAndTablesByMLog(
	ctx context.Context,
	is infoschema.InfoSchema,
) ([]ast.CIStr, []*model.TableInfo, error) {
	mlogExtractor := &InfoSchemaBaseExtractor{
		extractHelper: e.extractHelper,
		SkipRequest:   e.SkipRequest,
		ColPredicates: e.ColPredicates,
		colsRegexp:    e.colsRegexp,
		LikePatterns:  e.LikePatterns,
		colNames:      []string{MLogName, MLogID},
		extractableColumns: extractableCols{
			table:   MLogName,
			tableID: MLogID,
		},
	}
	_, mlogTables, err := mlogExtractor.ListSchemasAndTables(ctx, is)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	if len(mlogTables) == 0 {
		return nil, nil, nil
	}

	type schemaAndTable struct {
		schema ast.CIStr
		table  *model.TableInfo
	}

	schemaAndTbls := make([]schemaAndTable, 0, len(mlogTables))
	seenBaseTableIDs := make(map[int64]struct{}, len(mlogTables))
	for _, mlogTable := range mlogTables {
		mlogInfo := mlogTable.MaterializedViewLog
		if mlogInfo == nil || mlogInfo.BaseTableID == 0 {
			continue
		}
		if _, ok := seenBaseTableIDs[mlogInfo.BaseTableID]; ok {
			continue
		}
		baseTbl, ok := is.TableByID(ctx, mlogInfo.BaseTableID)
		if !ok {
			continue
		}
		baseMeta := baseTbl.Meta()
		baseInfo := baseMeta.MaterializedViewBase
		if baseInfo == nil || len(baseInfo.MViewIDs) == 0 {
			continue
		}
		baseSchema, ok := infoschema.SchemaByTable(is, baseMeta)
		if !ok {
			continue
		}
		seenBaseTableIDs[mlogInfo.BaseTableID] = struct{}{}
		schemaAndTbls = append(schemaAndTbls, schemaAndTable{schema: baseSchema.Name, table: baseMeta})
	}

	slices.SortFunc(schemaAndTbls, func(a, b schemaAndTable) int {
		if a.schema.L == b.schema.L {
			return strings.Compare(a.table.Name.L, b.table.Name.L)
		}
		return strings.Compare(a.schema.L, b.schema.L)
	})

	schemas := make([]ast.CIStr, 0, len(schemaAndTbls))
	tables := make([]*model.TableInfo, 0, len(schemaAndTbls))
	for _, st := range schemaAndTbls {
		schemas = append(schemas, st.schema)
		tables = append(tables, st.table)
	}
	return schemas, tables, nil
}

// ListSchemasAndTablesByMView lists candidate base tables by mview predicates.
func (e *InfoSchemaTiDBTableMViewDependenciesExtractor) ListSchemasAndTablesByMView(
	ctx context.Context,
	is infoschema.InfoSchema,
) ([]ast.CIStr, []*model.TableInfo, error) {
	mviewExtractor := &InfoSchemaBaseExtractor{
		extractHelper: e.extractHelper,
		SkipRequest:   e.SkipRequest,
		ColPredicates: e.ColPredicates,
		colsRegexp:    e.colsRegexp,
		LikePatterns:  e.LikePatterns,
		colNames:      []string{MViewSchema, MViewName, MViewID},
		extractableColumns: extractableCols{
			schema:  MViewSchema,
			table:   MViewName,
			tableID: MViewID,
		},
	}
	_, mviewTables, err := mviewExtractor.ListSchemasAndTables(ctx, is)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	if len(mviewTables) == 0 {
		return nil, nil, nil
	}

	type schemaAndTable struct {
		schema ast.CIStr
		table  *model.TableInfo
	}

	schemaAndTbls := make([]schemaAndTable, 0, len(mviewTables))
	seenBaseTableIDs := make(map[int64]struct{}, len(mviewTables))
	for _, mviewTable := range mviewTables {
		mviewInfo := mviewTable.MaterializedView
		if mviewInfo == nil {
			continue
		}
		for _, baseTableID := range mviewInfo.BaseTableIDs {
			baseTbl, ok := is.TableByID(ctx, baseTableID)
			if !ok {
				continue
			}
			baseMeta := baseTbl.Meta()
			baseInfo := baseMeta.MaterializedViewBase
			if baseInfo == nil || len(baseInfo.MViewIDs) == 0 {
				continue
			}
			if _, ok := seenBaseTableIDs[baseMeta.ID]; ok {
				continue
			}
			baseSchema, ok := infoschema.SchemaByTable(is, baseMeta)
			if !ok {
				continue
			}
			seenBaseTableIDs[baseMeta.ID] = struct{}{}
			schemaAndTbls = append(schemaAndTbls, schemaAndTable{schema: baseSchema.Name, table: baseMeta})
		}
	}

	slices.SortFunc(schemaAndTbls, func(a, b schemaAndTable) int {
		if a.schema.L == b.schema.L {
			return strings.Compare(a.table.Name.L, b.table.Name.L)
		}
		return strings.Compare(a.schema.L, b.schema.L)
	})

	schemas := make([]ast.CIStr, 0, len(schemaAndTbls))
	tables := make([]*model.TableInfo, 0, len(schemaAndTbls))
	for _, st := range schemaAndTbls {
		schemas = append(schemas, st.schema)
		tables = append(tables, st.table)
	}
	return schemas, tables, nil
}

// Filter reports whether the given row value should be filtered out by the extractor predicates.
func (e *InfoSchemaTiDBTableMViewDependenciesExtractor) Filter(colName, val string) bool {
	return e.filter(colName, val)
}

// ListIndexes lists related indexes for given table from predicate.
// If no index found in predicate, it return all indexes.
func (e *InfoSchemaTiDBIndexUsageExtractor) ListIndexes(
	tbl *model.TableInfo,
) []IndexUsageIndexInfo {
	ec := e.extractableColumns
	if !e.predIdxNamesInited {
		e.predIdxNames = set.NewStringSet()
		colNames := e.getSchemaObjectNames(ec.indexName)
		for _, name := range colNames {
			e.predIdxNames.Insert(name.L)
		}
		e.predIdxNamesInited = true
	}
	predCol := e.predIdxNames
	regexp := e.GetBase().colsRegexp[ec.indexName]

	indexes := make([]IndexUsageIndexInfo, 0, len(tbl.Indices))
	// Append the int primary key. The clustered index is already included in the `tbl.Indices`, but the int primary key is not.
	if tbl.PKIsHandle {
		indexes = append(indexes, IndexUsageIndexInfo{Name: primaryKeyName, ID: 0})
	}
	for _, index := range tbl.Indices {
		indexes = append(indexes, IndexUsageIndexInfo{Name: index.Name.L, ID: index.ID})
	}
	if len(predCol) == 0 && len(regexp) == 0 {
		return indexes
	}

	retIndexes := make([]IndexUsageIndexInfo, 0, len(indexes))
ForLoop:
	for _, index := range indexes {
		if len(predCol) > 0 && !predCol.Exist(index.Name) {
			continue
		}
		for _, re := range regexp {
			if !re.MatchString(index.Name) {
				continue ForLoop
			}
		}
		retIndexes = append(retIndexes, IndexUsageIndexInfo{Name: index.Name, ID: index.ID})
	}

	return retIndexes
}
