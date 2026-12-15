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

package core

import (
	"testing"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/stretchr/testify/require"
)

// BenchmarkPlanCacheSnapshotVersions measures the snapshot part of plan cache
// preprocessing with a warm InfoSchema V2 table cache. An MDL override must
// still recover the older revision from the transaction's original schema.
func BenchmarkPlanCacheSnapshotVersions(b *testing.B) {
	ctx := b.Context()
	db := &model.DBInfo{ID: 1, Name: ast.NewCIStr("test"), State: model.StatePublic}
	meta := &model.TableInfo{
		ID: 42, DBID: db.ID, Name: ast.NewCIStr("sbtest1"),
		State: model.StatePublic, Revision: 7,
	}
	db.Deprecated.Tables = []*model.TableInfo{meta}
	data := infoschema.NewData()
	builder := infoschema.NewBuilder(nil, nil, data, true)
	data.SetCacheCapacity(64 << 20)
	require.NoError(b, builder.InitWithDBInfos([]*model.DBInfo{db}, nil, nil, 10))
	snapshot := builder.Build(1)
	tbl, err := snapshot.TableByName(ctx, db.Name, meta.Name)
	require.NoError(b, err)

	for _, tc := range []struct {
		name string
		mdl  bool
	}{
		{"NoOverride", false},
		{"MDLOverride", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			is := &infoschema.SessionExtendedInfoSchema{InfoSchema: snapshot}
			current := tbl
			if tc.mdl {
				newer := meta.Clone()
				newer.Revision++
				current = table.MockTableFromMeta(newer)
				require.NoError(b, is.UpdateTableInfo(db, current))
			}
			stmt := &PlanCacheStmt{
				dbName:        []ast.CIStr{db.Name},
				tblName:       []ast.CIStr{meta.Name},
				tbls:          []table.Table{current},
				RelateVersion: map[int64]uint64{meta.ID: current.Meta().Revision},
			}
			want := map[int64]uint64{meta.ID: meta.Revision}
			require.Equal(b, want, planCacheSnapshotVersions(ctx, is, stmt))
			b.ReportAllocs()
			for b.Loop() {
				stmt.snapshotVersion = planCacheSnapshotVersions(ctx, is, stmt)
			}
			require.Equal(b, want, stmt.snapshotVersion)
		})
	}
}
