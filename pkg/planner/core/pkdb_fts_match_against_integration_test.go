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
// See the License for the specific language governing permissions and
// limitations under the License.

package core_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/stretchr/testify/require"
)

func TestMatchAgainstValidation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int, title text, body text)")

	testCases := []struct {
		name   string
		expr   string
		reason string
	}{
		{
			name:   "boolean_mode",
			expr:   "match(title) against('alpha' in boolean mode)",
			reason: "MATCH ... AGAINST only supports natural language mode",
		},
		{
			name:   "query_expansion",
			expr:   "match(title) against('alpha' in natural language mode with query expansion)",
			reason: "MATCH ... AGAINST only supports natural language mode",
		},
		{
			name:   "multiple_columns",
			expr:   "match(title, body) against('alpha')",
			reason: "MATCH ... AGAINST requires exactly one column",
		},
		{
			name:   "function_query",
			expr:   "match(title) against(concat('a', 'b'))",
			reason: "MATCH ... AGAINST query must be a string literal",
		},
		{
			name:   "numeric_query",
			expr:   "match(title) against(1)",
			reason: "MATCH ... AGAINST query must be a string literal",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := tk.ExecToErr("explain select * from t where " + testCase.expr)
			require.Error(t, err)
			require.True(t, plannererrors.ErrNotSupportedYet.Equal(err))
			require.ErrorContains(t, err, testCase.reason)
		})
	}

	t.Run("parameter_marker_during_prepare", func(t *testing.T) {
		_, _, _, err := tk.Session().PrepareStmt("select * from t where match(title) against(?)")
		require.Error(t, err)
		require.True(t, plannererrors.ErrNotSupportedYet.Equal(err))
		require.ErrorContains(t, err, "MATCH ... AGAINST query must be a string literal")
	})

	t.Run("unsupported_or_wrapper", func(t *testing.T) {
		err := tk.ExecToErr("explain select * from t where match(title) against('alpha') or id = 1")
		require.Error(t, err)
		require.True(t, plannererrors.ErrWrongUsage.Equal(err))
		require.ErrorContains(t, err, "must be used alone")
	})
}
