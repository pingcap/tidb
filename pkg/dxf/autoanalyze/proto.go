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

// Package autoanalyze runs the auto-analyze statements as DXF tasks, each on the least used
// node. The stats owner keeps the priority queue and the concurrency control.
//
// The node is a normal TiDB node on the classic kernel. On the next-gen kernel it is a DXF service
// node of the SYSTEM keyspace, where a runtime serves the task keyspace, see service_exec.go.
package autoanalyze

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
)

// TaskMeta is the meta of both the task and its single subtask.
type TaskMeta struct {
	// SQL is the analyze statement template, such as "analyze table %n.%n".
	SQL string `json:"sql"`
	// Params are the identifiers to fill into SQL.
	Params []string `json:"params"`
	// DBID and TableID identify the table that the statement analyzes. On a DXF service node, the
	// statement session gets an info schema with only this table.
	DBID    int64 `json:"db_id"`
	TableID int64 `json:"table_id"`
	// ProcessID is the ID of the process on the stats owner that submits the task and waits for it.
	// The jobs on a DXF service node show it, because a KILL in the task keyspace cannot reach that node.
	ProcessID uint64 `json:"process_id"`
}

func (m *TaskMeta) args() []any {
	args := make([]any, 0, len(m.Params))
	for _, p := range m.Params {
		args = append(args, p)
	}
	return args
}

// partitionList matches the partition names of a statement of the priority queue, which uses %n
// for each name, such as "partition %n, %n".
var partitionList = regexp.MustCompile(`partition %n(, %n)*`)

// coveredBy reports whether meta, the meta of another task, holds the statement of m, or the same
// statement on more partitions. A meta that does not decode is taken as another statement.
func (m *TaskMeta) coveredBy(meta []byte) bool {
	other := &TaskMeta{}
	if json.Unmarshal(meta, other) != nil {
		return false
	}
	if m.SQL == other.SQL && slices.Equal(m.Params, other.Params) {
		return true
	}
	mine, ok := m.splitPartitions()
	if !ok {
		return false
	}
	theirs, ok := other.splitPartitions()
	return ok && mine.sql == theirs.sql && slices.Equal(mine.otherParams, theirs.otherParams) &&
		!slices.ContainsFunc(mine.partitions, func(p string) bool { return !slices.Contains(theirs.partitions, p) })
}

// partitionedStatement is a statement with its partition names taken out.
type partitionedStatement struct {
	// sql has one placeholder in place of the partition names.
	sql         string
	otherParams []string
	partitions  []string
}

// splitPartitions takes the partition names out of the statement of m.
func (m *TaskMeta) splitPartitions() (partitionedStatement, bool) {
	loc := partitionList.FindStringIndex(m.SQL)
	if loc == nil {
		return partitionedStatement{}, false
	}
	first := strings.Count(m.SQL[:loc[0]], "%n")
	n := strings.Count(m.SQL[loc[0]:loc[1]], "%n")
	if first+n > len(m.Params) {
		return partitionedStatement{}, false
	}
	return partitionedStatement{
		sql:         m.SQL[:loc[0]] + "partition %n" + m.SQL[loc[1]:],
		otherParams: slices.Concat(m.Params[:first], m.Params[first+n:]),
		partitions:  m.Params[first : first+n],
	}, true
}
