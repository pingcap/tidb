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

package hint

import (
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

type testHintWarningRecorder struct {
	warnings []string
}

func (r *testHintWarningRecorder) SetHintWarning(warning string) {
	r.warnings = append(r.warnings, warning)
}

func (*testHintWarningRecorder) SetHintWarningFromError(error) {}

func TestParseSkipScanHints(t *testing.T) {
	hints, errs := parser.ParseHint("/*+ USE_INDEX(employee_salary, idx_use, idx_dept_salary) IGNORE_INDEX(employee_salary, idx_ignore) SKIP_SCAN(employee_salary, idx_dept_salary) */", mysql.ModeNone, parser.Pos{Line: 1})
	require.Empty(t, errs)

	planHints, _, err := ParsePlanHints(hints, 0, "test", NewQBHintHandler(nil), false, false, false, false, &testHintWarningRecorder{})
	require.NoError(t, err)
	require.Len(t, planHints.SkipScan, 1)
	require.Equal(t, "employee_salary", planHints.SkipScan[0].TblName.L)
	require.Equal(t, "idx_dept_salary", planHints.SkipScan[0].IndexHint.IndexNames[0].L)
	require.False(t, planHints.DisableSkipScan)
	require.Equal(t, []string{
		"use_index(test.employee_salary, idx_use, idx_dept_salary) is inapplicable, check whether the table(test.employee_salary) exists",
		"ignore_index(test.employee_salary, idx_ignore) is inapplicable, check whether the table(test.employee_salary) exists",
		"skip_scan(test.employee_salary, idx_dept_salary) is inapplicable, check whether the table(test.employee_salary) exists",
	}, CollectUnmatchedHintWarnings(planHints))

	hints, errs = parser.ParseHint("/*+ NO_SKIP_SCAN() NO_SKIP_SCAN(employee_salary) */", mysql.ModeNone, parser.Pos{Line: 1})
	require.Empty(t, errs)
	require.Len(t, hints, 2)
	require.Equal(t, "no_skip_scan()", RestoreTableOptimizerHint(hints[0]))
	planHints, _, err = ParsePlanHints(hints, 0, "test", NewQBHintHandler(nil), false, false, false, false, &testHintWarningRecorder{})
	require.NoError(t, err)
	require.Empty(t, hints[0].Tables)
	require.True(t, planHints.DisableSkipScan)
	require.Len(t, planHints.NoSkipScan, 1)
	require.Empty(t, planHints.NoSkipScan[0].IndexHint.IndexNames)
	require.Equal(t, []string{
		"no_skip_scan(test.employee_salary) is inapplicable, check whether the table(test.employee_salary) exists",
	}, CollectUnmatchedHintWarnings(planHints))
	planHints.NoSkipScan[0].Matched = true
	require.Empty(t, CollectUnmatchedHintWarnings(planHints))

	for _, tc := range []struct {
		hint, warning string
	}{
		{"NO_SKIP_SCAN()", "skip_scan(test.employee_salary, idx_dept_salary) conflicts with no_skip_scan()"},
		{"NO_SKIP_SCAN(employee_salary)", "skip_scan(test.employee_salary, idx_dept_salary) conflicts with no_skip_scan(test.employee_salary)"},
		{"NO_SKIP_SCAN(employee_salary, idx_dept_salary)", "skip_scan(test.employee_salary, idx_dept_salary) conflicts with no_skip_scan(test.employee_salary, idx_dept_salary)"},
		{"SKIP_SCAN(employee_salary, idx_use)", "conflicting SKIP_SCAN hints for test.employee_salary"},
	} {
		t.Run(tc.hint, func(t *testing.T) {
			hints, errs := parser.ParseHint("/*+ SKIP_SCAN(employee_salary, idx_dept_salary) "+tc.hint+" USE_INDEX(employee_salary, idx_use) */", mysql.ModeNone, parser.Pos{Line: 1})
			require.Empty(t, errs)
			recorder := &testHintWarningRecorder{}
			planHints, _, err := ParsePlanHints(hints, 0, "test", NewQBHintHandler(nil), false, false, false, false, recorder)
			require.NoError(t, err)
			require.Equal(t, []string{tc.warning}, recorder.warnings)
			require.Empty(t, planHints.SkipScan)
			require.Empty(t, planHints.NoSkipScan)
			require.Equal(t, tc.hint == "NO_SKIP_SCAN()", planHints.DisableSkipScan)
			require.Len(t, planHints.IndexHintList, 1)
		})
	}

	for _, tc := range []struct {
		hints    string
		conflict bool
	}{
		{"USE_INDEX(t, id)", true},
		{"FORCE_INDEX(t, other_idx)", true},
		{"IGNORE_INDEX(t, idx)", true},
		{"USE_INDEX(t, idx, other_idx)", false},
		{"USE_INDEX(t, other_idx) FORCE_INDEX(t, idx)", false},
		{"IGNORE_INDEX(t, id)", false},
		{"USE_INDEX(other_table, other_idx)", false},
	} {
		hints, errs = parser.ParseHint("/*+ SKIP_SCAN(t, idx) "+tc.hints+" */", mysql.ModeNone, parser.Pos{Line: 1})
		require.Empty(t, errs)
		recorder := &testHintWarningRecorder{}
		planHints, _, err = ParsePlanHints(hints, 0, "test", NewQBHintHandler(nil), false, false, false, false, recorder)
		require.NoError(t, err)
		if tc.conflict {
			require.Empty(t, planHints.SkipScan)
			require.Empty(t, planHints.IndexHintList)
			require.Len(t, recorder.warnings, 1)
			require.Contains(t, recorder.warnings[0], "skip_scan(test.t, idx) conflicts with")
		} else {
			require.Len(t, planHints.SkipScan, 1)
			require.Len(t, planHints.IndexHintList, len(hints)-1)
			require.Empty(t, recorder.warnings)
		}
	}
}
