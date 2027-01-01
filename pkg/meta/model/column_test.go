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
	"encoding/json"
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/stretchr/testify/require"
)

func TestDefaultValue(t *testing.T) {
	srcCol := &ColumnInfo{
		ID: 1,
	}
	randPlainStr := "random_plain_string"

	oldPlainCol := srcCol.Clone()
	oldPlainCol.Name = ast.NewCIStr("oldPlainCol")
	oldPlainCol.FieldType = *types.NewFieldType(mysql.TypeLong)
	oldPlainCol.DefaultValue = randPlainStr
	oldPlainCol.OriginDefaultValue = randPlainStr

	newPlainCol := srcCol.Clone()
	newPlainCol.Name = ast.NewCIStr("newPlainCol")
	newPlainCol.FieldType = *types.NewFieldType(mysql.TypeLong)
	err := newPlainCol.SetDefaultValue(1)
	require.NoError(t, err)
	require.Equal(t, 1, newPlainCol.GetDefaultValue())
	err = newPlainCol.SetDefaultValue(randPlainStr)
	require.NoError(t, err)
	require.Equal(t, randPlainStr, newPlainCol.GetDefaultValue())

	randBitStr := string([]byte{25, 185})

	oldBitCol := srcCol.Clone()
	oldBitCol.Name = ast.NewCIStr("oldBitCol")
	oldBitCol.FieldType = *types.NewFieldType(mysql.TypeBit)
	oldBitCol.DefaultValue = randBitStr
	oldBitCol.OriginDefaultValue = randBitStr

	newBitCol := srcCol.Clone()
	newBitCol.Name = ast.NewCIStr("newBitCol")
	newBitCol.FieldType = *types.NewFieldType(mysql.TypeBit)
	err = newBitCol.SetDefaultValue(1)
	// Only string type is allowed in BIT column.
	require.Error(t, err)
	require.Contains(t, err.Error(), "Invalid default value")
	require.Equal(t, 1, newBitCol.GetDefaultValue())
	err = newBitCol.SetDefaultValue(randBitStr)
	require.NoError(t, err)
	require.Equal(t, randBitStr, newBitCol.GetDefaultValue())

	nullBitCol := srcCol.Clone()
	nullBitCol.Name = ast.NewCIStr("nullBitCol")
	nullBitCol.FieldType = *types.NewFieldType(mysql.TypeBit)
	err = nullBitCol.SetOriginDefaultValue(nil)
	require.NoError(t, err)
	require.Nil(t, nullBitCol.GetOriginDefaultValue())

	testCases := []struct {
		col          *ColumnInfo
		isConsistent bool
	}{
		{oldPlainCol, true},
		{oldBitCol, false},
		{newPlainCol, true},
		{newBitCol, true},
		{nullBitCol, true},
	}
	for _, tc := range testCases {
		col, isConsistent := tc.col, tc.isConsistent
		comment := fmt.Sprintf("%s assertion failed", col.Name.O)
		bytes, err := json.Marshal(col)
		require.NoError(t, err, comment)
		var newCol ColumnInfo
		err = json.Unmarshal(bytes, &newCol)
		require.NoError(t, err, comment)
		if isConsistent {
			require.Equal(t, col.GetDefaultValue(), newCol.GetDefaultValue(), comment)
			require.Equal(t, col.GetOriginDefaultValue(), newCol.GetOriginDefaultValue(), comment)
		} else {
			require.NotEqual(t, col.GetDefaultValue(), newCol.GetDefaultValue(), comment)
			require.NotEqual(t, col.GetOriginDefaultValue(), newCol.GetOriginDefaultValue(), comment)
		}
	}
	extraPhysTblIDCol := NewExtraPhysTblIDColInfo()
	require.Equal(t, mysql.NotNullFlag, extraPhysTblIDCol.GetFlag())
	require.Equal(t, mysql.TypeLonglong, extraPhysTblIDCol.GetType())
}

func TestColumnInfoSRID(t *testing.T) {
	for _, tc := range []struct {
		hasSRID bool
		srid    uint32
		json    string
	}{
		{false, 0, ""},
		{true, 0, `"has_srid":true`},
		{true, 4326, `"has_srid":true,"srid":4326`},
	} {
		col := &ColumnInfo{ID: 1, FieldType: *types.NewFieldType(mysql.TypeGeometry), HasSRID: tc.hasSRID, SRID: tc.srid}
		clone := col.Clone()
		require.Equal(t, tc.hasSRID, clone.HasSRID)
		require.Equal(t, tc.srid, clone.SRID)

		bytes, err := json.Marshal(col)
		require.NoError(t, err)
		if tc.json == "" {
			require.NotContains(t, string(bytes), "srid")
		} else {
			require.Contains(t, string(bytes), tc.json)
		}
		var newCol ColumnInfo
		require.NoError(t, json.Unmarshal(bytes, &newCol))
		require.Equal(t, tc.hasSRID, newCol.HasSRID)
		require.Equal(t, tc.srid, newCol.SRID)
	}
}

func TestChangeStateInfoLocationCompat(t *testing.T) {
	// Metadata written before Location existed decodes with a nil Location.
	var old ChangeStateInfo
	require.NoError(t, json.Unmarshal([]byte(`{"relative_col_offset":2}`), &old))
	require.Equal(t, 2, old.DependencyColumnOffset)
	require.Nil(t, old.Location)

	b, err := json.Marshal(&ChangeStateInfo{DependencyColumnOffset: 2})
	require.NoError(t, err)
	require.NotContains(t, string(b), "location")

	var got ChangeStateInfo
	b, err = json.Marshal(&ChangeStateInfo{Location: &TimeZoneLocation{Name: "UTC"}})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, &got))
	require.Equal(t, "UTC", got.Location.Name)
}
