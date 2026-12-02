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

package ddl

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/generatedexpr"
)

// storageClassInterval is a parsed `INTERVAL <n> <unit>` value of 'less_than'.
type storageClassInterval struct {
	count int64
	unit  ast.TimeUnitType
}

var storageClassIntervalUnits = map[string]ast.TimeUnitType{
	"YEAR":    ast.TimeUnitYear,
	"QUARTER": ast.TimeUnitQuarter,
	"MONTH":   ast.TimeUnitMonth,
	"WEEK":    ast.TimeUnitWeek,
	"DAY":     ast.TimeUnitDay,
}

// parseStorageClassInterval parses a 'less_than' value. isInterval is false
// when the value is a boundary literal rather than an interval.
func parseStorageClassInterval(value string) (_ storageClassInterval, isInterval bool, _ error) {
	fields := strings.Fields(value)
	if len(fields) == 0 || !strings.EqualFold(fields[0], "INTERVAL") {
		return storageClassInterval{}, false, nil
	}
	invalid := dbterror.ErrStorageClassInvalidSpec.GenWithStackByArgs(fmt.Sprintf(
		"invalid 'less_than' interval: '%-.64s', expected 'INTERVAL <n> YEAR|QUARTER|MONTH|WEEK|DAY' with a positive integer <n>", value))
	if len(fields) != 3 {
		return storageClassInterval{}, true, invalid
	}
	for _, c := range fields[1] {
		if c < '0' || c > '9' {
			return storageClassInterval{}, true, invalid
		}
	}
	count, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || count <= 0 {
		return storageClassInterval{}, true, invalid
	}
	unit, ok := storageClassIntervalUnits[strings.ToUpper(fields[2])]
	if !ok {
		return storageClassInterval{}, true, invalid
	}
	return storageClassInterval{count: count, unit: unit}, true, nil
}

// lessThanTime returns the time the interval stands for at now: now minus the
// interval in UTC, truncated to the second, with the MySQL month-end semantics
// of DATE_SUB.
func (i storageClassInterval) lessThanTime(now time.Time) (time.Time, error) {
	outOfRange := func() error {
		return dbterror.ErrStorageClassInvalidSpec.GenWithStackByArgs("'less_than' interval is out of range")
	}
	var years, months, days int64
	switch i.unit {
	case ast.TimeUnitYear:
		years = i.count
	case ast.TimeUnitQuarter:
		if i.count > math.MaxInt64/3 {
			return time.Time{}, outOfRange()
		}
		months = i.count * 3
	case ast.TimeUnitMonth:
		months = i.count
	case ast.TimeUnitWeek:
		if i.count > math.MaxInt64/7 {
			return time.Time{}, outOfRange()
		}
		days = i.count * 7
	default:
		days = i.count
	}
	now = now.UTC().Truncate(time.Second)
	lessThanTime, err := types.AddDate(-years, -months, -days, now)
	// Keep intervals within what a time.Duration measures, about 292 years.
	if err != nil || lessThanTime.Year() < 1 || now.Sub(lessThanTime) == math.MaxInt64 {
		return time.Time{}, outOfRange()
	}
	return lessThanTime, nil
}

// storageClassIntervalNow returns the time interval selectors are evaluated at.
func storageClassIntervalNow() time.Time {
	now := time.Now()
	failpoint.InjectCall("mockStorageClassIntervalNow", &now)
	return now.UTC()
}

type storageClassIntervalKeyKind int

const (
	storageClassIntervalKeyColumnTime storageClassIntervalKeyKind = iota
	storageClassIntervalKeyToDays
	storageClassIntervalKeyToSeconds
	storageClassIntervalKeyYear
	storageClassIntervalKeyUnixTimestamp
)

func errStorageClassIntervalUnsupportedPartition() error {
	return dbterror.ErrStorageClassInvalidSpec.GenWithStackByArgs(
		"'less_than' interval only supports RANGE COLUMNS(DATE/DATETIME), RANGE(TO_DAYS(col)), RANGE(TO_SECONDS(col)), RANGE(YEAR(col)) or RANGE(UNIX_TIMESTAMP(col)) partitions")
}

// unwrapParentheses returns expr without the parentheses around it, so that
// RANGE ((TO_DAYS(d))) is read as RANGE (TO_DAYS(d)).
func unwrapParentheses(expr ast.ExprNode) ast.ExprNode {
	for {
		p, ok := expr.(*ast.ParenthesesExpr)
		if !ok {
			return expr
		}
		expr = p.Expr
	}
}

// getStorageClassIntervalKeyKind returns how a less_than time maps onto the
// partition key of tbInfo, or an error if interval selectors are unsupported.
func getStorageClassIntervalKeyKind(tbInfo *model.TableInfo) (storageClassIntervalKeyKind, error) {
	pi := tbInfo.Partition
	if pi == nil || pi.Type != ast.PartitionTypeRange {
		return 0, errStorageClassIntervalUnsupportedPartition()
	}
	if len(pi.Columns) > 0 {
		if len(pi.Columns) != 1 {
			return 0, errStorageClassIntervalUnsupportedPartition()
		}
		col := findColumnByName(pi.Columns[0].L, tbInfo)
		if col == nil {
			return 0, errStorageClassIntervalUnsupportedPartition()
		}
		switch col.GetType() {
		case mysql.TypeDate, mysql.TypeDatetime:
			return storageClassIntervalKeyColumnTime, nil
		}
		return 0, errStorageClassIntervalUnsupportedPartition()
	}
	expr, err := generatedexpr.ParseExpression(pi.Expr)
	if err != nil {
		return 0, errStorageClassIntervalUnsupportedPartition()
	}
	fn, ok := unwrapParentheses(expr).(*ast.FuncCallExpr)
	if !ok || len(fn.Args) != 1 {
		return 0, errStorageClassIntervalUnsupportedPartition()
	}
	if _, ok := fn.Args[0].(*ast.ColumnNameExpr); !ok {
		return 0, errStorageClassIntervalUnsupportedPartition()
	}
	switch fn.FnName.L {
	case ast.ToDays:
		return storageClassIntervalKeyToDays, nil
	case ast.ToSeconds:
		return storageClassIntervalKeyToSeconds, nil
	case ast.Year:
		return storageClassIntervalKeyYear, nil
	case ast.UnixTimestamp:
		return storageClassIntervalKeyUnixTimestamp, nil
	}
	return 0, errStorageClassIntervalUnsupportedPartition()
}

// checkStorageClassRulesForNewPartitionKey checks the storage class rules of a
// table as new rules, including the interval capability gate, when ALTER TABLE
// ... PARTITION BY gives it a new partition key, which can give the rules a new
// meaning. It skips a key that does not
// change and a move between string keys, where a value starting with INTERVAL
// stays the boundary literal an older version stored.
func checkStorageClassRulesForNewPartitionKey(ctx context.Context, oldTbInfo, newTbInfo *model.TableInfo) error {
	if !storageClassPartitionKeyChanged(oldTbInfo.Partition, newTbInfo.Partition) ||
		(isStorageClassStringRangeKey(oldTbInfo) && isStorageClassStringRangeKey(newTbInfo)) {
		return nil
	}
	if err := checkStorageClassLessThanPartitionKey(newTbInfo.EngineAttribute, newTbInfo); err != nil {
		return err
	}
	// The new key can turn a stored value into an active interval, so it is
	// gated like a new interval rule.
	return checkStorageClassIntervalCompatibility(ctx, newTbInfo.EngineAttribute)
}

func storageClassPartitionKeyChanged(oldPI, newPI *model.PartitionInfo) bool {
	if oldPI == nil || newPI == nil || oldPI.Type == ast.PartitionTypeNone {
		return true
	}
	if oldPI.Type != newPI.Type || !strings.EqualFold(oldPI.Expr, newPI.Expr) || len(oldPI.Columns) != len(newPI.Columns) {
		return true
	}
	for i := range oldPI.Columns {
		if oldPI.Columns[i].L != newPI.Columns[i].L {
			return true
		}
	}
	return false
}

// isStorageClassStringRangeKey reports whether tbInfo is partitioned by RANGE
// COLUMNS on a single string column.
func isStorageClassStringRangeKey(tbInfo *model.TableInfo) bool {
	pi := tbInfo.Partition
	if pi == nil || pi.Type != ast.PartitionTypeRange || len(pi.Columns) != 1 {
		return false
	}
	col := findColumnByName(pi.Columns[0].L, tbInfo)
	return col != nil && types.IsString(col.GetType())
}

// convertStorageClassIntervalToLessThan converts an interval to the 'less_than'
// literal it stands for at now, in the partition key domain, so partitions are
// matched exactly as for a literal selector.
func convertStorageClassIntervalToLessThan(tbInfo *model.TableInfo, interval storageClassInterval, now time.Time) (string, error) {
	kind, err := getStorageClassIntervalKeyKind(tbInfo)
	if err != nil {
		return "", err
	}
	lessThanTime, err := interval.lessThanTime(now)
	if err != nil {
		return "", err
	}
	lessThanDatetime := types.NewTime(types.FromGoTime(lessThanTime), mysql.TypeDatetime, types.MaxFsp)
	switch kind {
	// Each key function rounds the less_than time down, the same way it maps a
	// row, so a partition matches only if all its values are before that time.
	case storageClassIntervalKeyToDays:
		return strconv.FormatInt(types.TimestampDiff("DAY", types.ZeroDate, lessThanDatetime), 10), nil
	case storageClassIntervalKeyToSeconds:
		return strconv.FormatInt(types.TimestampDiff("SECOND", types.ZeroDate, lessThanDatetime), 10), nil
	case storageClassIntervalKeyYear:
		return strconv.Itoa(lessThanTime.Year()), nil
	case storageClassIntervalKeyUnixTimestamp:
		return strconv.FormatInt(lessThanTime.Unix(), 10), nil
	}
	return lessThanDatetime.String(), nil
}

// checkStorageClassIntervalDef validates the rule-level restrictions of an
// interval selector.
func checkStorageClassIntervalDef(def *model.StorageClassDef) error {
	if def.LessThan == nil {
		return nil
	}
	_, isInterval, err := parseStorageClassInterval(*def.LessThan)
	if err != nil || !isInterval {
		return err
	}
	if def.Tier != model.StorageClassTierIA {
		return dbterror.ErrStorageClassInvalidSpec.GenWithStackByArgs("'less_than' interval only supports tier 'IA'")
	}
	if len(def.Transitions) > 0 {
		return dbterror.ErrStorageClassInvalidSpec.GenWithStackByArgs("can not specify 'less_than' interval and 'transitions' together")
	}
	return nil
}

// storageClassDateLiteralPattern matches a 'less_than' literal written as a
// date or datetime, optionally single-quoted.
var storageClassDateLiteralPattern = regexp.MustCompile(`^'?\d{4}[-/.]\d{1,2}[-/.]\d{1,2}([ T]\d{1,2}:\d{1,2}(:\d{1,2}(\.\d*)?)?)?'?$`)

// checkStorageClassLessThanPartitionKey rejects a 'less_than' selector that
// cannot be compared with the partition key of tbInfo: an interval on a key it
// cannot map a less_than time onto, or a date literal on an integer RANGE key,
// which would be evaluated as arithmetic (2023-02-01 = 2020) and silently match
// no partition. Only new CREATE/ALTER requests are checked; existing rules keep
// their behavior when partitions are rebuilt or intervals are recalculated. A
// nonpartitioned table ignores partition selectors, as it does elsewhere, so
// SHOW CREATE TABLE after REMOVE PARTITIONING can be replayed.
func checkStorageClassLessThanPartitionKey(engineAttribute string, tbInfo *model.TableInfo) error {
	if engineAttribute == "" || tbInfo == nil || tbInfo.Partition == nil {
		return nil
	}
	attr, err := model.ParseEngineAttributeFromString(engineAttribute)
	if err != nil {
		return dbterror.ErrEngineAttributeInvalidFormat.GenWithStackByArgs(fmt.Sprintf("'%v'", err))
	}
	if attr.StorageClass == nil {
		return nil
	}
	settings, err := BuildStorageClassSettingsFromJSON(attr.StorageClass)
	if err != nil {
		return err
	}
	rangeKey := tbInfo.Partition.Type == ast.PartitionTypeRange
	integerRangeKey := rangeKey && len(tbInfo.Partition.Columns) == 0
	for _, def := range settings.Defs {
		if def.LessThan == nil {
			continue
		}
		interval, isInterval, err := parseStorageClassInterval(*def.LessThan)
		if err != nil {
			return err
		}
		if !isInterval {
			if integerRangeKey && storageClassDateLiteralPattern.MatchString(strings.TrimSpace(*def.LessThan)) {
				return dbterror.ErrStorageClassInvalidSpec.GenWithStackByArgs(fmt.Sprintf(
					"'less_than' value '%-.64s' is a date, but the RANGE partition key is an integer; use 'INTERVAL <n> <unit>' or an integer value", *def.LessThan))
			}
			// Parse every literal, even one that no partition reaches, such as
			// when names_in names every partition.
			if rangeKey {
				if err := checkStorageClassLessThanValue(tbInfo, *def.LessThan); err != nil {
					return err
				}
			}
			continue
		}
		if err := checkStorageClassIntervalDef(def); err != nil {
			return err
		}
		if _, err := getStorageClassIntervalKeyKind(tbInfo); err != nil {
			return err
		}
		// An out-of-range interval does not depend on the time, so reject it
		// now rather than when a partition first reaches the rule.
		if _, err := interval.lessThanTime(storageClassIntervalNow()); err != nil {
			return err
		}
	}
	return nil
}

// checkStorageClassIntervalCompatibility rejects a new rule with an interval
// selector until every TiDB node evaluates intervals. During a rolling upgrade a
// CREATE TABLE on an upgraded node stores the rule through an older owner, and
// older nodes would then fail partition DDL on the table.
func checkStorageClassIntervalCompatibility(ctx context.Context, engineAttribute string) error {
	if engineAttribute == "" {
		return nil
	}
	// A malformed rule is reported by the other admission checks or the job.
	attr, err := model.ParseEngineAttributeFromString(engineAttribute)
	if err != nil || attr.StorageClass == nil {
		return nil
	}
	settings, err := BuildStorageClassSettingsFromJSON(attr.StorageClass)
	if err != nil {
		return nil
	}
	hasInterval := false
	for _, def := range settings.Defs {
		if def.LessThan != nil {
			if _, isInterval, _ := parseStorageClassInterval(*def.LessThan); isInterval {
				hasInterval = true
				break
			}
		}
	}
	if !hasInterval {
		return nil
	}
	servers, err := infosync.GetAllServerInfo(ctx)
	if err != nil {
		return errors.Trace(err)
	}
	if len(servers) == 0 {
		return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("cannot determine whether all TiDB nodes support storage class interval selectors")
	}
	for _, server := range servers {
		if server == nil || !server.StorageClassInterval {
			return dbterror.ErrGeneralUnsupportedDDL.GenWithStack("some TiDB nodes do not support storage class interval selectors; finish upgrading all nodes before using them")
		}
	}
	return nil
}
