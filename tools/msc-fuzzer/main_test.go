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

package main

import (
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestClassifyOutcomeError8200(t *testing.T) {
	const (
		replacePK    = "DROP PRIMARY KEY, ADD PRIMARY KEY (a)"
		replaceIndex = "DROP INDEX `PRIMARY`, ADD PRIMARY KEY (a)"
		cyclic       = "Unsupported multi schema change for cyclic dependency"
		expected     = "EXPECTED_TIDB_UNSUPPORTED"
		unexpected   = "UNEXPECTED_TIDB_ERR"
	)
	for _, tc := range []struct {
		clauses, message, want string
	}{
		{replacePK, cyclic, unexpected},
		{replaceIndex, cyclic, unexpected},
		{replacePK, "operate same index", unexpected},
		{replacePK, "Unsupported add primary key", unexpected},
		{replaceIndex, "Unsupported add primary key", unexpected},
		{"ADD PRIMARY KEY (a)", "Unsupported add primary key", expected},
		{"MODIFY COLUMN a INT", cyclic, unexpected},
		{"MODIFY COLUMN a INT", "Unsupported modify column: type change", expected},
		{"DROP COLUMN a, ADD COLUMN a INT", "operate same column", expected},
		{"ADD COLUMN a INT, ADD PRIMARY KEY (a)", "Unsupported multi schema change - dependent primary key", expected},
	} {
		t.Run(tc.clauses+"/"+tc.message, func(t *testing.T) {
			err := &mysql.MySQLError{Number: 8200, Message: tc.message}
			var empty tableSnapshot
			got, finding := classifyOutcome(1, "", nil, "ALTER TABLE t "+tc.clauses, nil, err, empty, empty, empty)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.want == unexpected, finding != nil)
		})
	}
}

func TestDiffSnapshotsMaxLen(t *testing.T) {
	a := tableSnapshot{Cols: []colMeta{{Name: "a", DataType: "varchar", MaxLen: 16}}}
	b := tableSnapshot{Cols: []colMeta{{Name: "a", DataType: "varchar", MaxLen: 32}}}
	require.Contains(t, diffSnapshots(a, b), "cols differ")
}
