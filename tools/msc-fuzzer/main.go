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

// Command msc-fuzzer runs differential tests comparing MySQL and TiDB on
// randomly generated multi-schema ALTER TABLE statements.
// Use disposable instances only. Setup drops msc_fuzz on both servers
// and enables foreign keys globally on TiDB.
package main

import (
	"cmp"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	fuzzSchema = "msc_fuzz"
	fuzzTable  = "t"
	parentDDL  = "CREATE TABLE p (id INT PRIMARY KEY, k INT, KEY idx_k(k)) CHARSET utf8mb4 COLLATE utf8mb4_bin"
)

type charsetPair struct {
	charset string
	collate string
}

var charsetOptions = []charsetPair{
	{charset: "utf8mb4", collate: "utf8mb4_bin"},
	{charset: "utf8mb4", collate: "utf8mb4_general_ci"},
	{charset: "latin1", collate: "latin1_bin"},
}

type config struct {
	mysqlDSN string
	tidbDSN  string
	rounds   int
	seed     int64
	outDir   string
	strict   bool
}

type colSpec struct {
	name         string
	dataType     string // "int" or "varchar(16)"
	notNull      bool
	defaultValue string
	charset      string
	collate      string
	genExpr      string // non-empty for virtual generated columns
}

type idxSpec struct {
	name      string
	unique    bool
	primary   bool
	invisible bool
	expr      string
	cols      []string
}

type fkSpec struct {
	name string
	col  string
}

type tableModel struct {
	charset     string
	collate     string
	partitioned bool
	cols        []colSpec
	indexes     []idxSpec
	fks         []fkSpec
}

type colMeta struct {
	Name     string `json:"name"`
	Pos      int    `json:"pos"`
	DataType string `json:"data_type"`
	MaxLen   int64  `json:"max_len,omitempty"`
	Nullable string `json:"nullable"`
	Default  string `json:"default"`
	Charset  string `json:"charset"`
	Collate  string `json:"collate"`
}

type idxMeta struct {
	Name       string `json:"name"`
	NonUnique  int    `json:"non_unique"`
	Seq        int    `json:"seq"`
	ColName    string `json:"col_name"`
	Expression string `json:"expression"`
	Visible    string `json:"visible"`
}

type fkMeta struct {
	Name      string `json:"name"`
	ColName   string `json:"col_name"`
	RefTable  string `json:"ref_table"`
	RefColumn string `json:"ref_column"`
}

type tableSnapshot struct {
	Collation string    `json:"collation"`
	Comment   string    `json:"comment"`
	Cols      []colMeta `json:"cols"`
	Indexes   []idxMeta `json:"indexes"`
	FKs       []fkMeta  `json:"fks"`
	Rows      []string  `json:"rows"`
}

type finding struct {
	Round      int           `json:"round"`
	Category   string        `json:"category"`
	CreateSQL  string        `json:"create_sql"`
	InsertSQLs []string      `json:"insert_sqls"`
	AlterSQL   string        `json:"alter_sql"`
	MySQLErr   string        `json:"mysql_err,omitempty"`
	TiDBErr    string        `json:"tidb_err,omitempty"`
	AdminErr   string        `json:"admin_err,omitempty"`
	Detail     string        `json:"detail,omitempty"`
	MySQLAfter tableSnapshot `json:"mysql_after"`
	TiDBAfter  tableSnapshot `json:"tidb_after"`
}

func main() {
	var cfg config
	flag.StringVar(&cfg.mysqlDSN, "mysql-dsn", "root@tcp(127.0.0.1:33069)/", "MySQL 8.0 DSN")
	flag.StringVar(&cfg.tidbDSN, "tidb-dsn", "root@tcp(127.0.0.1:40069)/", "TiDB DSN")
	flag.IntVar(&cfg.rounds, "rounds", 300, "Number of fuzz rounds")
	flag.Int64Var(&cfg.seed, "seed", time.Now().UnixNano(), "Random seed")
	flag.StringVar(&cfg.outDir, "out", ".", "Output directory for findings JSON")
	flag.BoolVar(&cfg.strict, "strict", false, "Exit non-zero if any findings are recorded")
	flag.Parse()

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "msc-fuzzer: %v\n", err)
		os.Exit(1)
	}
}

func run(cfg config) error {
	rng := rand.New(rand.NewSource(cfg.seed))
	fmt.Printf("Starting MSC differential fuzzer: seed=%d rounds=%d\n", cfg.seed, cfg.rounds)

	mdb, err := openSingleConnDB(cfg.mysqlDSN)
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	defer mdb.Close()

	tdb, err := openSingleConnDB(cfg.tidbDSN)
	if err != nil {
		return fmt.Errorf("open tidb: %w", err)
	}
	defer tdb.Close()

	if err := setupDatabases(mdb, tdb); err != nil {
		return err
	}

	stats := make(map[string]int)
	var findings []finding
	for round := 1; round <= cfg.rounds; round++ {
		cat, f, err := runRound(round, rng, mdb, tdb)
		if err != nil {
			roundErr := fmt.Errorf("round %d: %w", round, err)
			if len(findings) > 0 {
				return errors.Join(roundErr, printAndSaveSummary(cfg, stats, findings))
			}
			return roundErr
		}
		stats[cat]++
		if f != nil {
			findings = append(findings, *f)
		}
		if round%50 == 0 {
			fmt.Printf("Progress: %d/%d stats=%v\n", round, cfg.rounds, stats)
		}
	}

	if err := printAndSaveSummary(cfg, stats, findings); err != nil {
		return err
	}
	if cfg.strict && len(findings) > 0 {
		return fmt.Errorf("recorded %d findings", len(findings))
	}
	return nil
}

func openSingleConnDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	// Pin to one session so USE database and session variables stay in effect.
	db.SetMaxOpenConns(1)
	return db, nil
}

func setupDatabases(mdb, tdb *sql.DB) error {
	for _, db := range []*sql.DB{mdb, tdb} {
		for _, stmt := range []string{
			"DROP DATABASE IF EXISTS " + fuzzSchema,
			"CREATE DATABASE " + fuzzSchema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
			"USE " + fuzzSchema,
			parentDDL,
			"INSERT INTO p VALUES (1, 10), (2, 20), (3, 30)",
		} {
			if _, err := db.Exec(stmt); err != nil {
				return fmt.Errorf("setup %q: %w", stmt, err)
			}
		}
	}
	for _, stmt := range []string{
		"SET @@tidb_enable_clustered_index = 'OFF'",
		"SET GLOBAL tidb_enable_foreign_key = ON",
	} {
		if _, err := tdb.Exec(stmt); err != nil {
			return fmt.Errorf("tidb setup %q: %w", stmt, err)
		}
	}
	return nil
}

func runRound(round int, rng *rand.Rand, mdb, tdb *sql.DB) (string, *finding, error) {
	for _, db := range []*sql.DB{mdb, tdb} {
		if _, err := db.Exec("DROP TABLE IF EXISTS " + fuzzTable); err != nil {
			return "", nil, fmt.Errorf("drop table: %w", err)
		}
	}

	tm := genTable(rng)
	createSQL := tm.createSQL()
	insertSQLs := tm.insertSQLs(rng)

	if _, err := mdb.Exec(createSQL); err != nil {
		return "gen_create_skip", nil, nil
	}
	if _, err := tdb.Exec(createSQL); err != nil {
		return "CREATE_DIFF", &finding{
			Round:     round,
			Category:  "CREATE_DIFF",
			CreateSQL: createSQL,
			TiDBErr:   err.Error(),
		}, nil
	}
	for _, ins := range insertSQLs {
		_, merr := mdb.Exec(ins)
		_, terr := tdb.Exec(ins)
		if (merr != nil) != (terr != nil) {
			return "gen_insert_skip", nil, nil
		}
	}

	tidbBefore, err := captureSnapshot(tdb, fuzzSchema, fuzzTable)
	if err != nil {
		return "", nil, fmt.Errorf("snapshot before alter: %w", err)
	}

	alterSQL := genAlter(rng, tm)
	_, merr := mdb.Exec(alterSQL)
	_, terr := tdb.Exec(alterSQL)

	if _, adminErr := tdb.Exec("ADMIN CHECK TABLE " + fuzzTable); adminErr != nil {
		return "ADMIN_CHECK_FAIL", &finding{
			Round:      round,
			Category:   "ADMIN_CHECK_FAIL",
			CreateSQL:  createSQL,
			InsertSQLs: insertSQLs,
			AlterSQL:   alterSQL,
			MySQLErr:   errStr(merr),
			TiDBErr:    errStr(terr),
			AdminErr:   adminErr.Error(),
		}, nil
	}

	mysqlAfter, err1 := captureSnapshot(mdb, fuzzSchema, fuzzTable)
	tidbAfter, err2 := captureSnapshot(tdb, fuzzSchema, fuzzTable)
	if err1 != nil || err2 != nil {
		return "SNAPSHOT_FAIL", &finding{
			Round:      round,
			Category:   "SNAPSHOT_FAIL",
			CreateSQL:  createSQL,
			InsertSQLs: insertSQLs,
			AlterSQL:   alterSQL,
			MySQLErr:   errStr(merr),
			TiDBErr:    errStr(terr),
			Detail:     fmt.Sprintf("mysql_snap=%v tidb_snap=%v", err1, err2),
		}, nil
	}

	category, f := classifyOutcome(round, createSQL, insertSQLs, alterSQL, merr, terr, tidbBefore, mysqlAfter, tidbAfter)
	return category, f, nil
}

func classifyOutcome(
	round int,
	createSQL string,
	insertSQLs []string,
	alterSQL string,
	merr, terr error,
	tidbBefore, mysqlAfter, tidbAfter tableSnapshot,
) (string, *finding) {
	newFinding := func(category, detail string) (string, *finding) {
		return category, &finding{
			Round:      round,
			Category:   category,
			CreateSQL:  createSQL,
			InsertSQLs: insertSQLs,
			AlterSQL:   alterSQL,
			MySQLErr:   errStr(merr),
			TiDBErr:    errStr(terr),
			Detail:     detail,
			MySQLAfter: mysqlAfter,
			TiDBAfter:  tidbAfter,
		}
	}

	switch {
	case merr == nil && terr == nil:
		if diff := diffSnapshots(mysqlAfter, tidbAfter); diff != "" {
			return newFinding("SCHEMA_OR_DATA_DIFF", diff)
		}
		return "BOTH_OK_MATCH", nil
	case merr != nil && terr != nil:
		if diff := diffSnapshots(tidbBefore, tidbAfter); diff != "" {
			return newFinding("DIRTY_ROLLBACK", diff)
		}
		return "BOTH_ERR_CLEAN", nil
	case merr != nil && terr == nil:
		if isKnownMySQLLimit(merr) {
			return "EXPECTED_TIDB_ACCEPT", nil
		}
		return newFinding("TIDB_OK_MYSQL_ERR", "")
	default: // merr == nil && terr != nil
		if diff := diffSnapshots(tidbBefore, tidbAfter); diff != "" {
			return newFinding("DIRTY_ROLLBACK", diff)
		}
		if isExpectedTiDBUnsupported(alterSQL, terr) {
			return "EXPECTED_TIDB_UNSUPPORTED", nil
		}
		return newFinding("UNEXPECTED_TIDB_ERR", "")
	}
}

func isExpectedTiDBUnsupported(alterSQL string, err error) bool {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 8200:
		// Unknown 8200 reasons must produce findings so strict mode catches regressions.
		msg := strings.ToLower(me.Message)
		if strings.Contains(msg, "add primary key") {
			// The fuzzer generates non-clustered primary keys, which can be replaced.
			stmt := strings.ToUpper(alterSQL)
			replacesPrimaryKey := strings.Contains(stmt, "ADD PRIMARY KEY") &&
				(strings.Contains(stmt, "DROP PRIMARY KEY") || strings.Contains(stmt, "DROP INDEX `PRIMARY`"))
			return !replacesPrimaryKey
		}
		for _, reason := range []string{
			"unsupported modify", "operate same column",
			"dependent primary key", "dependent generated column", "dependent column option",
			"dependent constraint", "dependent index option", "column dependency",
			"rename generated column", "same-name expression index replacement",
			"cannot drop", "drop column", "composite index", "generated column", "partition",
			"convert to", "charset", "collation",
		} {
			if strings.Contains(msg, reason) {
				return true
			}
		}
	case 3106, // Unsupported operation on a generated column
		3837, // Column referenced by a functional index
		1060: // Duplicate column in a DROP + ADD combination
		return true
	}
	return false
}

func isKnownMySQLLimit(err error) bool {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 1221, // Incorrect usage of DEFAULT and generated column (TiDB allows ALTER COLUMN g SET DEFAULT)
		1302, // Conflicting DEFAULT CHARACTER SET declarations (TiDB applies last option)
		1832, // Cannot change column used in FK constraint (MySQL blocks ADD PK making nullable FK col NOT NULL)
		1846: // ALGORITHM=COPY not supported when renaming FK column
		return true
	}
	return false
}

func printAndSaveSummary(cfg config, stats map[string]int, findings []finding) error {
	fmt.Printf("\n=== FINAL SUMMARY (seed=%d rounds=%d) ===\n", cfg.seed, cfg.rounds)
	keys := make([]string, 0, len(stats))
	for k := range stats {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		fmt.Printf("  %-28s %d\n", k, stats[k])
	}
	fmt.Printf("Total findings: %d\n", len(findings))

	if len(findings) == 0 {
		return nil
	}
	outPath := filepath.Join(cfg.outDir, fmt.Sprintf("findings-%d.json", cfg.seed))
	data, err := json.MarshalIndent(findings, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(outPath, data, 0o600); err != nil {
		return err
	}
	fmt.Printf("Findings written to %s\n", outPath)
	for i, f := range findings {
		if i >= 15 {
			fmt.Printf("... (%d more in %s)\n", len(findings)-15, outPath)
			break
		}
		fmt.Printf("\n[%d] %s (round %d)\n  CREATE: %s\n  ALTER:  %s\n  MySQL:  %s\n  TiDB:   %s\n  Detail: %s\n",
			i+1, f.Category, f.Round, f.CreateSQL, f.AlterSQL, f.MySQLErr, f.TiDBErr, f.Detail)
	}
	return nil
}

func genTable(rng *rand.Rand) *tableModel {
	cs := charsetOptions[rng.Intn(len(charsetOptions))]
	tm := &tableModel{
		charset: cs.charset,
		collate: cs.collate,
	}

	colNames := []string{"a", "b", "c", "d"}
	nCols := 3 + rng.Intn(2)
	tm.cols = make([]colSpec, 0, nCols+1)
	for i := range nCols {
		tm.cols = append(tm.cols, genColumn(rng, colNames[i], i == 0))
	}

	if rng.Intn(3) != 0 {
		tm.cols[0].notNull = true
		tm.indexes = append(tm.indexes, idxSpec{
			name:    "PRIMARY",
			primary: true,
			unique:  true,
			cols:    []string{"a"},
		})
	}
	if rng.Intn(3) != 0 {
		tm.indexes = append(tm.indexes, idxSpec{
			name:      "ib",
			unique:    rng.Intn(3) == 0,
			invisible: rng.Intn(4) == 0,
			cols:      []string{"b"},
		})
	}
	if rng.Intn(3) == 0 {
		tm.indexes = append(tm.indexes, idxSpec{
			name: "ic",
			cols: []string{"c"},
		})
	}
	if rng.Intn(4) == 0 {
		tm.indexes = append(tm.indexes, idxSpec{
			name: "iexpr",
			expr: "(a + 1)",
		})
	}
	if rng.Intn(4) == 0 {
		tm.cols = append(tm.cols, colSpec{
			name:     "g",
			dataType: "int",
			genExpr:  "a + 1",
		})
	}
	if rng.Intn(4) == 0 && tm.cols[1].dataType == "int" {
		if !slices.ContainsFunc(tm.indexes, func(ix idxSpec) bool { return len(ix.cols) > 0 && ix.cols[0] == "b" }) {
			tm.indexes = append(tm.indexes, idxSpec{name: "ib", cols: []string{"b"}})
		}
		tm.fks = append(tm.fks, fkSpec{name: "fk_b", col: "b"})
	}
	// MySQL forbids foreign keys and non-partition-key unique indexes on partitioned tables.
	if len(tm.fks) == 0 && rng.Intn(4) == 0 {
		hasOtherUnique := slices.ContainsFunc(tm.indexes, func(ix idxSpec) bool {
			return ix.unique && !ix.primary
		})
		if !hasOtherUnique {
			tm.partitioned = true
		}
	}
	return tm
}

func genColumn(rng *rand.Rand, name string, forceInt bool) colSpec {
	c := colSpec{name: name}
	if forceInt || rng.Intn(2) == 0 {
		c.dataType = "int"
		if forceInt || rng.Intn(2) == 0 {
			c.notNull = true
			if rng.Intn(2) == 0 {
				c.defaultValue = "0"
			}
		} else if rng.Intn(2) == 0 {
			c.defaultValue = "1"
		}
		return c
	}

	c.dataType = "varchar(16)"
	if rng.Intn(3) == 0 {
		cc := charsetOptions[rng.Intn(len(charsetOptions))]
		c.charset = cc.charset
		c.collate = cc.collate
	}
	if rng.Intn(2) == 0 {
		c.notNull = true
		c.defaultValue = "'x'"
	}
	return c
}

func (tm *tableModel) createSQL() string {
	parts := make([]string, 0, len(tm.cols)+len(tm.indexes)+len(tm.fks))
	for _, c := range tm.cols {
		if c.genExpr != "" {
			parts = append(parts, fmt.Sprintf("`%s` %s GENERATED ALWAYS AS (%s) VIRTUAL", c.name, c.dataType, c.genExpr))
			continue
		}
		s := fmt.Sprintf("`%s` %s", c.name, c.dataType)
		if c.charset != "" {
			s += fmt.Sprintf(" CHARACTER SET %s COLLATE %s", c.charset, c.collate)
		}
		if c.notNull {
			s += " NOT NULL"
		}
		if c.defaultValue != "" {
			s += " DEFAULT " + c.defaultValue
		}
		parts = append(parts, s)
	}
	for _, ix := range tm.indexes {
		keyParts := make([]string, 0, len(ix.cols)+1)
		if ix.expr != "" {
			keyParts = append(keyParts, "("+ix.expr+")")
		}
		for _, col := range ix.cols {
			keyParts = append(keyParts, "`"+col+"`")
		}
		if ix.primary {
			parts = append(parts, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(keyParts, ", ")))
			continue
		}
		unique, invisible := "", ""
		if ix.unique {
			unique = "UNIQUE "
		}
		if ix.invisible {
			invisible = " INVISIBLE"
		}
		parts = append(parts, fmt.Sprintf("%sKEY `%s` (%s)%s", unique, ix.name, strings.Join(keyParts, ", "), invisible))
	}
	for _, fk := range tm.fks {
		parts = append(parts, fmt.Sprintf("CONSTRAINT `%s` FOREIGN KEY (`%s`) REFERENCES `p` (`id`)", fk.name, fk.col))
	}

	stmt := fmt.Sprintf("CREATE TABLE %s (%s) CHARACTER SET %s COLLATE %s",
		fuzzTable, strings.Join(parts, ", "), tm.charset, tm.collate)
	if tm.partitioned {
		stmt += " PARTITION BY HASH(`a`) PARTITIONS 2"
	}
	return stmt
}

func (tm *tableModel) insertSQLs(rng *rand.Rand) []string {
	colList := make([]string, 0, len(tm.cols))
	for _, c := range tm.cols {
		if c.genExpr == "" {
			colList = append(colList, "`"+c.name+"`")
		}
	}
	cols := strings.Join(colList, ", ")

	out := make([]string, 0, 3)
	for row := 1; row <= 3; row++ {
		vals := make([]string, 0, len(colList))
		for _, c := range tm.cols {
			if c.genExpr != "" {
				continue
			}
			if !c.notNull && row == 3 && rng.Intn(2) == 0 {
				vals = append(vals, "NULL")
			} else if c.dataType == "int" {
				vals = append(vals, fmt.Sprintf("%d", row))
			} else {
				vals = append(vals, fmt.Sprintf("'v%d'", row))
			}
		}
		out = append(out, fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", fuzzTable, cols, strings.Join(vals, ", ")))
	}
	return out
}

type alterBuilder struct {
	rng         *rand.Rand
	tm          *tableModel
	hasPK       bool
	newCols     []string
	renamedTo   map[string]string
	droppedCols map[string]bool
	droppedIdxs map[string]bool
}

func genAlter(rng *rand.Rand, tm *tableModel) string {
	b := &alterBuilder{
		rng:         rng,
		tm:          tm,
		hasPK:       slices.ContainsFunc(tm.indexes, func(ix idxSpec) bool { return ix.primary }),
		renamedTo:   make(map[string]string),
		droppedCols: make(map[string]bool),
		droppedIdxs: make(map[string]bool),
	}

	nClauses := 2 + rng.Intn(3)
	clauses := make([]string, 0, nClauses)
	for i := range nClauses {
		clauses = append(clauses, b.nextClause(i))
	}
	// Shuffle clauses to stress clause-order independence.
	rng.Shuffle(len(clauses), func(i, j int) { clauses[i], clauses[j] = clauses[j], clauses[i] })
	return "ALTER TABLE " + fuzzTable + " " + strings.Join(clauses, ", ")
}

func (b *alterBuilder) nextClause(i int) string {
	var clause string
	switch b.rng.Intn(15) {
	case 0:
		clause = b.addColumn(i)
	case 1:
		clause = b.dropColumn()
	case 2:
		clause = b.renameColumn(i)
	case 3:
		clause = b.alterDefault()
	case 4:
		clause = b.modifyColumn()
	case 5:
		clause = b.addIndex(i)
	case 6:
		clause = b.addExprIndex(i)
	case 7:
		clause = b.dropIndex()
	case 8:
		clause = b.togglePrimaryKey()
	case 9:
		clause = b.alterVisibility()
	case 10:
		clause = b.renameIndex(i)
	case 11:
		clause = b.charsetOption()
	case 12:
		clause = b.foreignKey(i)
	case 13:
		clause = b.changeColumn(i)
	}
	if clause == "" {
		return fmt.Sprintf("COMMENT 'c%d'", i)
	}
	return clause
}

func (b *alterBuilder) pickCol() string {
	cols := make([]string, 0, len(b.tm.cols)+len(b.newCols))
	for _, c := range b.tm.cols {
		if b.droppedCols[c.name] {
			continue
		}
		if rn, ok := b.renamedTo[c.name]; ok {
			cols = append(cols, rn)
		} else {
			cols = append(cols, c.name)
		}
	}
	cols = append(cols, b.newCols...)
	return cols[b.rng.Intn(len(cols))]
}

func (b *alterBuilder) pickActiveOrigCol() (colSpec, bool) {
	c := b.tm.cols[b.rng.Intn(len(b.tm.cols))]
	if b.droppedCols[c.name] || b.renamedTo[c.name] != "" {
		return colSpec{}, false
	}
	return c, true
}

func (b *alterBuilder) pickSecondaryIndex() (idxSpec, bool) {
	sec := make([]idxSpec, 0, len(b.tm.indexes))
	for _, ix := range b.tm.indexes {
		if !ix.primary && !b.droppedIdxs[ix.name] {
			sec = append(sec, ix)
		}
	}
	if len(sec) == 0 {
		return idxSpec{}, false
	}
	return sec[b.rng.Intn(len(sec))], true
}

func (b *alterBuilder) addColumn(i int) string {
	nc := fmt.Sprintf("n%d", i)
	b.newCols = append(b.newCols, nc)
	pos := ""
	if b.rng.Intn(3) == 0 {
		pos = " FIRST"
	} else if b.rng.Intn(2) == 0 {
		pos = " AFTER `" + b.pickCol() + "`"
	}
	if b.rng.Intn(2) == 0 {
		return fmt.Sprintf("ADD COLUMN `%s` INT NOT NULL DEFAULT %d%s", nc, i+1, pos)
	}
	cc := charsetOptions[b.rng.Intn(len(charsetOptions))]
	return fmt.Sprintf("ADD COLUMN `%s` VARCHAR(16) CHARACTER SET %s COLLATE %s DEFAULT 'z'%s",
		nc, cc.charset, cc.collate, pos)
}

func (b *alterBuilder) dropColumn() string {
	c := b.tm.cols[1+b.rng.Intn(len(b.tm.cols)-1)]
	if !b.droppedCols[c.name] && b.renamedTo[c.name] == "" {
		b.droppedCols[c.name] = true
		return fmt.Sprintf("DROP COLUMN `%s`", c.name)
	}
	return ""
}

func (b *alterBuilder) renameColumn(i int) string {
	c, ok := b.pickActiveOrigCol()
	if !ok {
		return ""
	}
	nn := fmt.Sprintf("r%d", i)
	b.renamedTo[c.name] = nn
	return fmt.Sprintf("RENAME COLUMN `%s` TO `%s`", c.name, nn)
}

func (b *alterBuilder) alterDefault() string {
	c, ok := b.pickActiveOrigCol()
	if !ok {
		return ""
	}
	switch b.rng.Intn(3) {
	case 0:
		val := "7"
		if strings.HasPrefix(c.dataType, "varchar") {
			val = "'d'"
		}
		return fmt.Sprintf("ALTER COLUMN `%s` SET DEFAULT %s", c.name, val)
	case 1:
		return fmt.Sprintf("ALTER COLUMN `%s` SET DEFAULT NULL", c.name)
	default:
		return fmt.Sprintf("ALTER COLUMN `%s` DROP DEFAULT", c.name)
	}
}

func (b *alterBuilder) modifyColumn() string {
	c, ok := b.pickActiveOrigCol()
	if !ok {
		return ""
	}
	if c.dataType == "int" {
		return fmt.Sprintf("MODIFY COLUMN `%s` BIGINT DEFAULT 2", c.name)
	}
	return fmt.Sprintf("MODIFY COLUMN `%s` VARCHAR(32) DEFAULT 'm'", c.name)
}

func (b *alterBuilder) changeColumn(i int) string {
	c, ok := b.pickActiveOrigCol()
	if !ok {
		return ""
	}
	nn := fmt.Sprintf("ch%d", i)
	b.renamedTo[c.name] = nn
	if c.dataType == "int" {
		return fmt.Sprintf("CHANGE COLUMN `%s` `%s` BIGINT DEFAULT 2", c.name, nn)
	}
	return fmt.Sprintf("CHANGE COLUMN `%s` `%s` VARCHAR(32) DEFAULT 'm'", c.name, nn)
}

func (b *alterBuilder) addIndex(i int) string {
	idxName := fmt.Sprintf("idx_%d", i)
	dropped := make([]string, 0, len(b.droppedIdxs))
	for dn := range b.droppedIdxs {
		if dn != "PRIMARY" {
			dropped = append(dropped, dn)
		}
	}
	slices.Sort(dropped)
	for _, dn := range dropped {
		if b.rng.Intn(2) == 0 {
			idxName = dn
			break
		}
	}
	unique, invisible := "", ""
	if b.rng.Intn(3) == 0 {
		unique = "UNIQUE "
	}
	if b.rng.Intn(4) == 0 {
		invisible = " INVISIBLE"
	}
	return fmt.Sprintf("ADD %sINDEX `%s` (`%s`)%s", unique, idxName, b.pickCol(), invisible)
}

func (b *alterBuilder) addExprIndex(i int) string {
	if b.renamedTo["a"] == "" {
		return fmt.Sprintf("ADD INDEX `imix_%d` ((`a` + 1), `%s`)", i, b.pickCol())
	}
	return fmt.Sprintf("ADD INDEX `idx_%d` (`%s`)", i, b.pickCol())
}

func (b *alterBuilder) dropIndex() string {
	ix, ok := b.pickSecondaryIndex()
	if !ok {
		return ""
	}
	b.droppedIdxs[ix.name] = true
	return fmt.Sprintf("DROP INDEX `%s`", ix.name)
}

func (b *alterBuilder) togglePrimaryKey() string {
	if b.hasPK && !b.droppedIdxs["PRIMARY"] {
		b.droppedIdxs["PRIMARY"] = true
		if b.rng.Intn(2) == 0 {
			return "DROP PRIMARY KEY"
		}
		return "DROP INDEX `PRIMARY`"
	}
	return fmt.Sprintf("ADD PRIMARY KEY (`%s`)", b.pickCol())
}

func (b *alterBuilder) alterVisibility() string {
	ix, ok := b.pickSecondaryIndex()
	if !ok {
		return ""
	}
	vis := "INVISIBLE"
	if ix.invisible {
		vis = "VISIBLE"
	}
	return fmt.Sprintf("ALTER INDEX `%s` %s", ix.name, vis)
}

func (b *alterBuilder) renameIndex(i int) string {
	ix, ok := b.pickSecondaryIndex()
	if !ok {
		return ""
	}
	return fmt.Sprintf("RENAME INDEX `%s` TO `ri_%d`", ix.name, i)
}

func (b *alterBuilder) charsetOption() string {
	cc := charsetOptions[b.rng.Intn(len(charsetOptions))]
	if b.rng.Intn(2) == 0 {
		return fmt.Sprintf("CONVERT TO CHARACTER SET %s COLLATE %s", cc.charset, cc.collate)
	}
	return fmt.Sprintf("DEFAULT CHARACTER SET %s COLLATE %s", cc.charset, cc.collate)
}

func (b *alterBuilder) foreignKey(i int) string {
	if len(b.tm.fks) > 0 && b.rng.Intn(2) == 0 {
		return fmt.Sprintf("DROP FOREIGN KEY `%s`", b.tm.fks[0].name)
	}
	return fmt.Sprintf("ADD CONSTRAINT `fk_%d` FOREIGN KEY (`%s`) REFERENCES `p` (`id`)", i, b.pickCol())
}

func captureSnapshot(db *sql.DB, schema, table string) (tableSnapshot, error) {
	var snap tableSnapshot
	var comment sql.NullString
	err := db.QueryRow(
		"SELECT TABLE_COLLATION, TABLE_COMMENT FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?",
		schema, table,
	).Scan(&snap.Collation, &comment)
	if err != nil {
		return snap, err
	}
	snap.Comment = comment.String

	if snap.Cols, err = queryColumns(db, schema, table); err != nil {
		return snap, err
	}
	if snap.Indexes, err = queryIndexes(db, schema, table); err != nil {
		return snap, err
	}
	if snap.FKs, err = queryForeignKeys(db, schema, table); err != nil {
		return snap, err
	}
	if snap.Rows, err = queryRows(db, table, snap.Cols); err != nil {
		return snap, err
	}
	return snap, nil
}

func queryColumns(db *sql.DB, schema, table string) ([]colMeta, error) {
	rows, err := db.Query(
		"SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE, COLUMN_DEFAULT, CHARACTER_SET_NAME, COLLATION_NAME "+
			"FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION",
		schema, table,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cols []colMeta
	for rows.Next() {
		var c colMeta
		var maxLen sql.NullInt64
		var def, cs, col sql.NullString
		if err := rows.Scan(&c.Name, &c.DataType, &maxLen, &c.Nullable, &def, &cs, &col); err != nil {
			return nil, err
		}
		// Normalize visible column ordinal; MySQL counts hidden expression-index columns in ORDINAL_POSITION.
		c.Pos = len(cols) + 1
		if maxLen.Valid {
			c.MaxLen = maxLen.Int64
		}
		if def.Valid {
			c.Default = def.String
		} else {
			c.Default = "<NULL>"
		}
		c.Charset = cs.String
		c.Collate = col.String
		cols = append(cols, c)
	}
	return cols, rows.Err()
}

func queryIndexes(db *sql.DB, schema, table string) ([]idxMeta, error) {
	rows, err := db.Query(
		"SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME, EXPRESSION, IS_VISIBLE "+
			"FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY INDEX_NAME, SEQ_IN_INDEX",
		schema, table,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var idxs []idxMeta
	for rows.Next() {
		var ix idxMeta
		var colName, expr sql.NullString
		if err := rows.Scan(&ix.Name, &ix.NonUnique, &ix.Seq, &colName, &expr, &ix.Visible); err != nil {
			return nil, err
		}
		ix.ColName = colName.String
		ix.Expression = normalizeExpr(expr.String)
		// TiDB reports literal "NULL" in COLUMN_NAME for expression index parts.
		if ix.Expression != "" && ix.ColName == "NULL" {
			ix.ColName = ""
		}
		idxs = append(idxs, ix)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(idxs, func(a, b idxMeta) int {
		if n := cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)); n != 0 {
			return n
		}
		return cmp.Compare(a.Seq, b.Seq)
	})
	return idxs, nil
}

func queryForeignKeys(db *sql.DB, schema, table string) ([]fkMeta, error) {
	rows, err := db.Query(
		"SELECT CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME "+
			"FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND REFERENCED_TABLE_NAME IS NOT NULL "+
			"ORDER BY CONSTRAINT_NAME, ORDINAL_POSITION",
		schema, table,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var fks []fkMeta
	for rows.Next() {
		var fk fkMeta
		if err := rows.Scan(&fk.Name, &fk.ColName, &fk.RefTable, &fk.RefColumn); err != nil {
			return nil, err
		}
		fks = append(fks, fk)
	}
	return fks, rows.Err()
}

func queryRows(db *sql.DB, table string, cols []colMeta) ([]string, error) {
	colNames := make([]string, len(cols))
	for i, c := range cols {
		colNames[i] = "`" + c.Name + "`"
	}
	rows, err := db.Query(fmt.Sprintf("SELECT %s FROM `%s`", strings.Join(colNames, ", "), table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(colNames))
		ptrs := make([]any, len(colNames))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		cells := make([]string, len(vals))
		for i, v := range vals {
			if v.Valid {
				cells[i] = v.String
			} else {
				cells[i] = "<NULL>"
			}
		}
		out = append(out, strings.Join(cells, "|"))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.Sort(out)
	return out, nil
}

func normalizeExpr(s string) string {
	s = strings.ReplaceAll(s, "`", "")
	s = strings.ReplaceAll(s, " ", "")
	s = strings.TrimPrefix(s, "(")
	s = strings.TrimSuffix(s, ")")
	return strings.ToLower(s)
}

func diffSnapshots(a, b tableSnapshot) string {
	diffs := make([]string, 0, 6)
	if a.Collation != b.Collation {
		diffs = append(diffs, fmt.Sprintf("table_collation: mysql=%q tidb=%q", a.Collation, b.Collation))
	}
	if a.Comment != b.Comment {
		diffs = append(diffs, fmt.Sprintf("comment: mysql=%q tidb=%q", a.Comment, b.Comment))
	}
	if !slices.Equal(a.Cols, b.Cols) {
		diffs = append(diffs, fmt.Sprintf("cols differ:\n  mysql=%+v\n  tidb=%+v", a.Cols, b.Cols))
	}
	if !slices.Equal(a.Indexes, b.Indexes) {
		diffs = append(diffs, fmt.Sprintf("indexes differ:\n  mysql=%+v\n  tidb=%+v", a.Indexes, b.Indexes))
	}
	if !slices.Equal(a.FKs, b.FKs) {
		diffs = append(diffs, fmt.Sprintf("fks differ:\n  mysql=%+v\n  tidb=%+v", a.FKs, b.FKs))
	}
	if !slices.Equal(a.Rows, b.Rows) {
		diffs = append(diffs, fmt.Sprintf("rows differ:\n  mysql=%v\n  tidb=%v", a.Rows, b.Rows))
	}
	return strings.Join(diffs, "; ")
}

func errStr(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
