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

package extractor_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/testkit"
)

type colPredicates struct {
	// eg. table_schema
	colName string
	// eg. [db1, db2]
	values []string
	// for table_id, tidb_table_id etc.
	isInteger bool
}

// input: ["a", "b", "c"]
// output: [[], ["a"], ["b"], ["c"], ["a", "b"], ["a", "c"], ["b", "c"], ["a", "b", "c"]]
func (cp colPredicates) generateCombinations(val []string) (res [][]string) {
	switch l := len(val); l {
	case 0:
	case 1:
		res = append(res, []string{})
		if cp.isInteger {
			res = append(res, []string{val[0]})
		} else {
			res = append(res, []string{fmt.Sprintf("'%s'", val[0])})
		}
	default:
		tmp := cp.generateCombinations(val[:l-1])
		for _, t := range tmp {
			res = append(res, t)
			if cp.isInteger {
				t = append(t, val[l-1])
			} else {
				t = append(t, fmt.Sprintf("'%s'", val[l-1]))
			}
			res = append(res, t)
		}
	}
	return
}

func (cp colPredicates) enumerateAll() (res []string) {
	if len(cp.values) == 0 {
		return
	}

	// EQ
	if cp.isInteger {
		for _, value := range cp.values {
			res = append(res, fmt.Sprintf("%s = %s", cp.colName, value))
		}
	} else {
		for _, value := range cp.values {
			res = append(res, fmt.Sprintf("%s = '%s'", cp.colName, value))
			res = append(res, fmt.Sprintf("lower(%s) = '%s'", cp.colName, value))
		}
	}

	combs := cp.generateCombinations(cp.values)
	for _, comb := range combs {
		if len(comb) == 0 {
			continue
		}

		// In
		res = append(res, fmt.Sprintf("%s in (%s)", cp.colName, strings.Join(comb, ",")))
		if !cp.isInteger {
			res = append(res, fmt.Sprintf("lower(%s) in (%s)", cp.colName, strings.Join(comb, ",")))
		}

		// LogicOr
		for i := range comb {
			comb[i] = fmt.Sprintf("%s = %s", cp.colName, comb[i])
		}
		res = append(res, fmt.Sprintf("(%s)", strings.Join(comb, " or ")))
	}
	return
}

type testCase struct {
	memTableName string
	prepareData  func(tk *testkit.TestKit) (names []colPredicates)
	cleanData    func(tk *testkit.TestKit)
	buildConds   func(names []colPredicates) []string
}

func buildCartesianConditions(names []colPredicates) []string {
	conditions := []string{}
	for i := len(names) - 1; i >= 0; i-- {
		all := names[i].enumerateAll()
		if len(conditions) == 0 {
			conditions = all
			continue
		}
		newConditions := make([]string, 0, len(all)*len(conditions))
		for _, a := range all {
			for _, b := range conditions {
				newConditions = append(newConditions, fmt.Sprintf("%s and %s", a, b))
			}
		}
		conditions = newConditions
	}
	return conditions
}

func buildRepresentativeConditions(names []colPredicates) []string {
	predicates := make([][]string, 0, len(names))
	for _, name := range names {
		all := name.enumerateAll()
		if len(all) == 0 {
			continue
		}
		predicates = append(predicates, all)
	}

	conditions := make([]string, 0)
	seen := make(map[string]struct{})
	addCondition := func(parts ...string) {
		cond := strings.Join(parts, " and ")
		if _, ok := seen[cond]; ok {
			return
		}
		seen[cond] = struct{}{}
		conditions = append(conditions, cond)
	}

	for _, all := range predicates {
		for _, cond := range all {
			addCondition(cond)
		}
	}

	for i := 0; i < len(predicates); i++ {
		for j := i + 1; j < len(predicates); j++ {
			for _, left := range predicates[i] {
				for _, right := range predicates[j] {
					addCondition(left, right)
				}
			}
		}
	}

	if len(predicates) <= 1 {
		return conditions
	}

	canonical := make([]string, len(predicates))
	for i, all := range predicates {
		canonical[i] = all[0]
	}
	addCondition(canonical...)

	// Keep each predicate variant covered in a multi-column query, without using
	// the full Cartesian product that makes the test timing-sensitive.
	for i, all := range predicates {
		for _, cond := range all {
			parts := make([]string, len(canonical))
			copy(parts, canonical)
			parts[i] = cond
			addCondition(parts...)
		}
	}

	return conditions
}

func prepareDataTables(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_tables1", "schema_tables2"}
	tableNames := []string{"t1", "t2"}
	names = append(names, colPredicates{colName: core.TableSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.TableName, values: tableNames})
	ids := []string{}
	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		for _, tableName := range tableNames {
			tk.MustExec(fmt.Sprintf("create table %s.%s (a int)", schemaName, tableName))
			tableID := tk.MustQuery(fmt.Sprintf("select tidb_table_id from information_schema.tables where table_schema = '%s' and table_name = '%s'", schemaName, tableName)).String()
			ids = append(ids, tableID)
		}
	}
	names = append(names, colPredicates{colName: core.TidbTableID, values: ids, isInteger: true})
	return
}

func cleanDataTables(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_tables1")
	tk.MustExec("drop database schema_tables2")
}

func prepareDataTiDBIndexes(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_tidb_indexes1", "schema_tidb_indexes2", "schema_tidb_indexes3"}
	tableNames := []string{"t1", "t2", "t3"}
	names = append(names, colPredicates{colName: core.TableSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.TableName, values: tableNames})

	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		for _, tableName := range tableNames {
			tk.MustExec(fmt.Sprintf("create table %s.%s (a int, index i(a))", schemaName, tableName))
		}
	}
	return
}

func cleanDataTiDBIndexes(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_tidb_indexes1")
	tk.MustExec("drop database schema_tidb_indexes2")
	tk.MustExec("drop database schema_tidb_indexes3")
}

func prepareDataViews(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_views1", "schema_views2", "schema_views3"}
	viewNames := []string{"v1", "v2", "v3"}
	names = append(names, colPredicates{colName: core.TableSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.TableName, values: viewNames})

	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		tk.MustExec(fmt.Sprintf("create table %s.t (c int)", schemaName))
		for _, viewName := range viewNames {
			tk.MustExec(fmt.Sprintf("create view %s.%s as select * from %s.t", schemaName, viewName, schemaName))
		}
	}
	return
}

func cleanDataViews(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_views1")
	tk.MustExec("drop database schema_views2")
	tk.MustExec("drop database schema_views3")
}

func prepareDataKeyColumnUsage(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_key_column_usage1", "schema_key_column_usage2"}
	tableNames := []string{"t1", "t2"}
	constraintNames := []string{"c1", "c2"}
	names = append(names, colPredicates{colName: core.TableSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.TableName, values: tableNames})
	names = append(names, colPredicates{colName: core.ConstraintSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.ConstraintName, values: constraintNames})
	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		for _, tableName := range tableNames {
			tk.MustExec(fmt.Sprintf("create table %s.%s (a int)", schemaName, tableName))
			for _, constraintName := range constraintNames {
				tk.MustExec(fmt.Sprintf("alter table %s.%s add constraint %s unique(a)", schemaName, tableName, constraintName))
			}
		}
	}
	return
}

func cleanDataKeyColumnUsage(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_key_column_usage1")
	tk.MustExec("drop database schema_key_column_usage2")
}

func prepareDataPartitions(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_partition1", "schema_partition2"}
	tableNames := []string{"t1", "t2"}
	partitionNames := []string{"p1", "p2"}

	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		for _, tableName := range tableNames {
			tk.MustExec(fmt.Sprintf("create table %s.%s (a int) partition by list (a) (partition p1 values in (1, 2, 3), partition p2 default)", schemaName, tableName))
		}
	}

	names = append(names, colPredicates{colName: core.TableSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.TableName, values: tableNames})
	names = append(names, colPredicates{colName: core.PartitionName, values: partitionNames})
	return
}

func cleanDataPartitions(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_partition1")
	tk.MustExec("drop database schema_partition2")
}

func prepareDataStatistics(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_statistics1", "schema_statistics2"}
	tableNames := []string{"t1", "t2"}
	indexNames := []string{"i1", "i2"}
	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		for _, tableName := range tableNames {
			tk.MustExec(fmt.Sprintf("create table %s.%s (i1 int, i2 int, unique key(i1), unique key(i2))", schemaName, tableName))
		}
	}
	names = append(names, colPredicates{colName: core.TableSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.TableName, values: tableNames})
	names = append(names, colPredicates{colName: core.IndexName, values: indexNames})
	return
}

func cleanDataStatistics(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_statistics1")
	tk.MustExec("drop database schema_statistics2")
}

func prepareDataSchemata(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_schemata1", "schema_schemata2", "schema_schemata3"}
	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
	}
	names = append(names, colPredicates{colName: core.SchemaName, values: schemaNames})
	return
}

func cleanDataSchemata(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_schemata1")
	tk.MustExec("drop database schema_schemata2")
	tk.MustExec("drop database schema_schemata3")
}

func prepareDataCheckConstraints(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_check_constraints1", "schema_check_constraints2", "schema_check_constraints3"}
	constrainNames := []string{"c1", "c2", "c3"}
	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		tk.MustExec(fmt.Sprintf("create table %s.t (a int, constraint c1 check (a > 0), constraint c2 check (a = 0), constraint c3 check (a < 0))", schemaName))
	}
	names = append(names, colPredicates{colName: core.ConstraintSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.ConstraintName, values: constrainNames})
	return
}

func cleanDataCheckConstraints(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_check_constraints1")
	tk.MustExec("drop database schema_check_constraints2")
	tk.MustExec("drop database schema_check_constraints3")
}

func prepareDataTidbCheckConstraints(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_tidb_check_constraints1", "schema_tidb_check_constraints2"}
	tableNames := []string{"t1", "t2"}
	constrainNames := []string{"t1_c", "t2_c"}
	tableIDs := []string{}
	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		for _, tableName := range tableNames {
			tk.MustExec(fmt.Sprintf("create table %s.%s (a int, constraint %s_c check (a != 0))", schemaName, tableName, tableName))
			sql := fmt.Sprintf("select distinct table_id from information_schema.tidb_check_constraints where CONSTRAINT_SCHEMA = '%s' and TABLE_NAME = '%s'", schemaName, tableName)
			id := tk.MustQuery(sql).String()
			tableIDs = append(tableIDs, id)
		}
	}
	names = append(names, colPredicates{colName: core.ConstraintSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.TableName, values: tableNames})
	names = append(names, colPredicates{colName: core.ConstraintName, values: constrainNames})
	names = append(names, colPredicates{colName: core.TableID, values: tableIDs, isInteger: true})
	return
}

func cleanDataTidbCheckConstraints(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_tidb_check_constraints1")
	tk.MustExec("drop database schema_tidb_check_constraints2")
}

func prepareDataSequences(tk *testkit.TestKit) (names []colPredicates) {
	schemaNames := []string{"schema_sequences1", "schema_sequences2"}
	sequenceNames := []string{"s1", "s2"}
	for _, schemaName := range schemaNames {
		tk.MustExec(fmt.Sprintf("create database %s", schemaName))
		for _, sequenceName := range sequenceNames {
			tk.MustExec(fmt.Sprintf("create sequence %s.%s", schemaName, sequenceName))
		}
	}
	names = append(names, colPredicates{colName: core.SequenceSchema, values: schemaNames})
	names = append(names, colPredicates{colName: core.SequenceName, values: sequenceNames})
	return
}

func cleanDataSequences(tk *testkit.TestKit) {
	tk.MustExec("drop database schema_sequences1")
	tk.MustExec("drop database schema_sequences2")
}

func testMemtableInfoschemaExtractor(t *testing.T, tcs []testCase) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("set global tidb_enable_check_constraint = true")
	countSQL := 0
	for _, tc := range tcs {
		names := tc.prepareData(tk)
		buildConds := tc.buildConds
		if buildConds == nil {
			buildConds = buildCartesianConditions
		}
		conditions := buildConds(names)

		countSQL += len(conditions)
		for _, c := range conditions {
			sql := fmt.Sprintf("select * from information_schema.%s where %s", tc.memTableName, c)
			tk.MustQuery(sql)
		}

		tc.cleanData(tk)
	}
	fmt.Printf("Total SQLs: %d\n", countSQL)
}

func TestMemtableInfoschemaExtractorPart1(t *testing.T) {
	t.Run("ID predicate is not rechecked", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("create table test.exact_id_filter (a int)")
		id := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='exact_id_filter'").Rows()[0][0]
		for _, namePredicate := range []string{"", " and table_name='exact_id_filter'"} {
			sql := fmt.Sprintf("select table_name from information_schema.tables where tidb_table_id=%v%s", id, namePredicate)
			tk.MustQuery(sql).Check(testkit.Rows("exact_id_filter"))
			hasSelection := false
			for _, row := range tk.MustQuery("explain format='brief' " + sql).Rows() {
				if strings.Contains(fmt.Sprint(row[0]), "Selection") {
					hasSelection = true
					if strings.Contains(fmt.Sprint(row[4]), "tidb_table_id") {
						t.Fatalf("ID predicate is redundantly evaluated by Selection: %v", row)
					}
				}
			}
			if hasSelection != (namePredicate != "") {
				t.Fatalf("unexpected residual selection for %s: %v", sql, hasSelection)
			}
		}
	})
	t.Run("name equality collation", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		for _, predicate := range []string{
			"table_name='tables'",
			"table_name='TABLES_PRIV'",
			"table_name='tables' and table_name<>'tables'",
			"table_name in ('tables','TABLES_PRIV')",
			"table_name='tables' collate utf8mb4_bin",
		} {
			tk.MustQuery("select count(*) from information_schema.tables where " + predicate).Check(testkit.Rows("0"))
		}
		tk.MustQuery("select count(*) from information_schema.tables where table_name='TABLES'").Check(testkit.Rows("1"))
		tk.MustQuery("select count(*) from information_schema.tables where table_name between 'TABLES' and 'TABLES'").Check(testkit.Rows("1"))
		tk.MustQuery("select count(*) from information_schema.tables where lower(table_name)='tables'").Check(testkit.Rows("1"))
		tk.MustQuery("select count(*) from information_schema.tables where table_name='tables' collate utf8mb4_general_ci").Check(testkit.Rows("1"))
	})
	tcs := []testCase{
		{
			memTableName: infoschema.TableTiDBIndexes,
			prepareData:  prepareDataTiDBIndexes,
			cleanData:    cleanDataTiDBIndexes,
		},
		{
			memTableName: infoschema.TableTables,
			prepareData:  prepareDataTables,
			cleanData:    cleanDataTables,
		},
		{
			memTableName: infoschema.TableViews,
			prepareData:  prepareDataViews,
			cleanData:    cleanDataViews,
		},
	}
	testMemtableInfoschemaExtractor(t, tcs)
}

func TestMemtableInfoschemaExtractorPart2(t *testing.T) {
	tcs := []testCase{
		{
			memTableName: infoschema.TableKeyColumn,
			prepareData:  prepareDataKeyColumnUsage,
			cleanData:    cleanDataKeyColumnUsage,
			buildConds:   buildRepresentativeConditions,
		},
		{
			memTableName: infoschema.TableConstraints,
			prepareData:  prepareDataKeyColumnUsage,
			cleanData:    cleanDataKeyColumnUsage,
			buildConds:   buildRepresentativeConditions,
		},
		{
			memTableName: infoschema.TablePartitions,
			prepareData:  prepareDataPartitions,
			cleanData:    cleanDataPartitions,
			buildConds:   buildRepresentativeConditions,
		},
	}
	testMemtableInfoschemaExtractor(t, tcs)
}

func TestMemtableInfoschemaExtractorPart3(t *testing.T) {
	tcs := []testCase{
		{
			memTableName: infoschema.TableStatistics,
			prepareData:  prepareDataStatistics,
			cleanData:    cleanDataStatistics,
		},
		{
			memTableName: infoschema.TableSchemata,
			prepareData:  prepareDataSchemata,
			cleanData:    cleanDataSchemata,
		},
		{
			memTableName: infoschema.TableCheckConstraints,
			prepareData:  prepareDataCheckConstraints,
			cleanData:    cleanDataCheckConstraints,
		},
	}
	testMemtableInfoschemaExtractor(t, tcs)
}

func TestMemtableInfoschemaExtractorPart4(t *testing.T) {
	tcs := []testCase{
		{
			memTableName: infoschema.TableTiDBCheckConstraints,
			prepareData:  prepareDataTidbCheckConstraints,
			cleanData:    cleanDataTidbCheckConstraints,
			buildConds:   buildRepresentativeConditions,
		},
		{
			memTableName: infoschema.TableSequences,
			prepareData:  prepareDataSequences,
			cleanData:    cleanDataSequences,
		},
		{
			memTableName: infoschema.TableTiDBIndexUsage,
			prepareData:  prepareDataStatistics,
			cleanData:    cleanDataStatistics,
		},
	}
	testMemtableInfoschemaExtractor(t, tcs)
}

func TestInfoSchemaTableNameLikeEscape(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database like_escape")
	tk.MustExec("use like_escape")
	tk.MustExec("create table `abc_def` (a int)")
	tk.MustExec("create table `abc#x` (a int)")

	// With ESCAPE '#', "#_" is a literal underscore, so only `abc_def` matches
	// (not `abc#x`). The extractor pushes the pattern down compiled with the '#'
	// escape, so the memtable scan matches exactly the LIKE ... ESCAPE predicate
	// instead of diverging under the default '\' escape. See issue #69653.
	tk.MustQuery("select table_name, table_name like '%#_%' escape '#' as self_true " +
		"from information_schema.tables " +
		"where table_schema = 'like_escape' and table_name like '%#_%' escape '#'").
		Check(testkit.Rows("abc_def 1"))

	// A default-escape LIKE is unaffected and still matches both tables.
	tk.MustQuery("select table_name from information_schema.tables " +
		"where table_schema = 'like_escape' and table_name like 'abc%'").
		Sort().Check(testkit.Rows("abc#x", "abc_def"))
}

func TestInfoSchemaLocalTemporaryTableShadowing(t *testing.T) {
	for _, cacheSize := range []string{"0", "536870912"} {
		t.Run(cacheSize, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set global tidb_schema_cache_size = " + cacheSize)
			t.Cleanup(func() { tk.MustExec("set global tidb_schema_cache_size = default") })
			tk.MustExec("create database temp_shadow")
			tk.MustExec("use temp_shadow")
			tk.MustExec("create table t (a int primary key, b int, index idx(b)) partition by hash(a) partitions 2")
			if v2, _ := infoschema.IsV2(dom.InfoSchema()); v2 != (cacheSize != "0") {
				t.Fatalf("unexpected InfoSchema version for cache size %s", cacheSize)
			}
			id := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='temp_shadow' and table_name='t'").Rows()[0][0]
			cases := []struct {
				table, columns string
				rows           [][]any
			}{
				{"tables", "table_name, engine", testkit.Rows("t InnoDB")},
				{"columns", "table_name, column_name", testkit.Rows("t a", "t b")},
				{"partitions", "table_name, partition_name", testkit.Rows("t p0", "t p1")},
				{"statistics", "table_name, index_name, column_name", testkit.Rows("t PRIMARY a", "t idx b")},
				{"key_column_usage", "table_name, column_name", testkit.Rows("t a")},
				{"table_constraints", "table_name, constraint_name", testkit.Rows("t PRIMARY")},
				{"tidb_indexes", "table_name, key_name, column_name", testkit.Rows("t PRIMARY a", "t idx b")},
			}
			for _, tc := range cases {
				tk.MustQuery("select " + tc.columns + " from information_schema." + tc.table +
					" where table_schema='temp_shadow' and table_name='t'").Sort().Check(tc.rows)
			}
			tk.MustExec("create temporary table t (shadow int)")
			tk.MustExec("insert into t values (42)")
			tk.MustExec("create temporary table temp_only (a int)")
			for _, tc := range cases {
				t.Run(tc.table, func(t *testing.T) {
					tk := testkit.NewTestKitWithSession(t, store, tk.Session())
					for _, predicate := range []string{"table_name='t'", "table_name in ('t','temp_only')", "concat(table_name,'')='t'"} {
						tk.MustQuery("select " + tc.columns + " from information_schema." + tc.table +
							" where table_schema='temp_shadow' and " + predicate).Sort().Check(tc.rows)
					}
					tk.MustQuery("select count(*) from information_schema." + tc.table +
						" where table_schema='temp_shadow' and table_name='temp_only'").Check(testkit.Rows("0"))
				})
			}
			tk.MustQuery("select table_name, engine from information_schema.tables where tidb_table_id=" + fmt.Sprint(id)).Check(testkit.Rows("t InnoDB"))
			tk.MustQuery("select count(*) from information_schema.tables where table_schema='temp_shadow' and table_name='t'").Check(testkit.Rows("1"))
			tk.MustExec("prepare stmt from 'select column_name from information_schema.columns where table_schema=? and table_name=? order by column_name'")
			tk.MustExec("set @db='temp_shadow', @tbl='t'")
			for range 2 {
				tk.MustQuery("execute stmt using @db, @tbl").Check(testkit.Rows("a", "b"))
			}
			tk.MustExec("deallocate prepare stmt")
			tk.MustExec("begin")
			tk.MustExec("set @snapshot_ts = tidb_parse_tso(@@tidb_current_ts)")
			tk.MustExec("commit")
			for _, predicate := range []string{"concat(table_name,'')='t'", "table_name='t'"} {
				tk.MustQuery("select column_name from information_schema.columns as of timestamp @snapshot_ts " +
					"where table_schema='temp_shadow' and " + predicate + " order by ordinal_position").Check(testkit.Rows("a", "b"))
			}
			tk.MustGetErrMsg("select * from t as of timestamp @snapshot_ts", "can not stale read temporary table")
			// Ordinary SQL must still resolve the session-local temporary table.
			tk.MustQuery("select shadow from t").Check(testkit.Rows("42"))
			tk.MustExec("drop temporary table t")
			tk.MustQuery("select a, b from t").Check(testkit.Rows())
		})
	}
}
