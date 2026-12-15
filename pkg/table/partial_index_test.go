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

package table

import (
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	_ "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/stretchr/testify/require"
)

func TestUTCTimestampPartialConditionColOffset(t *testing.T) {
	tblInfo := &model.TableInfo{
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *types.NewFieldType(mysql.TypeLong)},
			{ID: 2, Name: ast.NewCIStr("ts"), Offset: 1, FieldType: *types.NewFieldType(mysql.TypeTimestamp)},
			{ID: 3, Name: ast.NewCIStr("dt"), Offset: 2, FieldType: *types.NewFieldType(mysql.TypeDatetime)},
			{ID: 4, Name: ast.NewCIStr("d"), Offset: 3, FieldType: *types.NewFieldType(mysql.TypeDate)},
			{ID: 5, Name: ast.NewCIStr("tm"), Offset: 4, FieldType: *types.NewFieldType(mysql.TypeDuration)},
		},
	}

	t.Run("utc normalized timestamp predicates", func(t *testing.T) {
		for _, exprStr := range []string{
			"`ts` >= '2024-12-31 16:00:00+00:00'",
			"`ts` > '2024-12-31 16:00:00.123+00:00'",
			"'2025-11-02 06:30:00+00:00' <= `ts`",
			"`ts` = '2025-01-01 00:00:00Z'",
		} {
			colOffset, ok := UTCTimestampPartialConditionColOffset(tblInfo, exprStr)
			require.True(t, ok, exprStr)
			require.Equal(t, 1, colOffset, exprStr)
		}
	})

	t.Run("legacy offsetless null and non-timestamp predicates", func(t *testing.T) {
		for _, exprStr := range []string{
			"",
			"`ts` >= '2025-01-01 00:00:00'",
			"`ts` is not null",
			"`ts` is null",
			"`dt` >= '2025-01-01 00:00:00+00:00'",
			"`d` >= '2025-01-01'",
			"`tm` >= '00:00:00'",
			"`id` > 10",
		} {
			colOffset, ok := UTCTimestampPartialConditionColOffset(tblInfo, exprStr)
			require.False(t, ok, exprStr)
			require.Equal(t, -1, colOffset, exprStr)
		}
	})
}
