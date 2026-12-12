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
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

type mdlSchemaChangeContext struct {
	*mock.Context
	latestSchema func() infoschema.InfoSchema
}

func (c *mdlSchemaChangeContext) GetLatestISWithoutSessExt() infoschemacontext.MetaOnlyInfoSchema {
	return c.latestSchema()
}

func TestMDLPublishesRenamedTableBeforeReadingSchema(t *testing.T) {
	for _, tc := range []struct {
		name    string
		finalID int64
		reads   int
	}{
		{name: "schema change", finalID: 2, reads: 2},
		{name: "name returns to original ID", finalID: 1, reads: 3},
		{name: "another rename", finalID: 3, reads: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbName, tableName := ast.NewCIStr("test"), ast.NewCIStr("t")
			old := &model.TableInfo{ID: 1, Name: tableName, State: model.StatePublic, Revision: 1}
			renamed := old.Clone()
			renamed.ID, renamed.Revision = 2, 2
			changed := renamed.Clone()
			changed.ID, changed.Revision, changed.Comment = tc.finalID, 3, "DDL after rename"
			snapshot := infoschema.MockInfoSchemaWithSchemaVer([]*model.TableInfo{old}, 1)
			afterRename := infoschema.MockInfoSchemaWithSchemaVer([]*model.TableInfo{renamed}, 2)
			afterDDL := infoschema.MockInfoSchemaWithSchemaVer([]*model.TableInfo{changed}, 3)
			is := &infoschema.SessionExtendedInfoSchema{InfoSchema: snapshot}
			sctx := &mdlSchemaChangeContext{Context: mock.NewContext()}
			sctx.GetSessionVars().TxnCtx.EnableMDL = true
			locks := sctx.GetSessionVars().GetRelatedTableForMDL()
			reads := 0
			sctx.latestSchema = func() infoschema.InfoSchema {
				reads++
				if reads == 1 {
					// A DDL on the renamed physical table can finish before its ID is
					// published. The previously captured InfoSchema is already stale.
					_, published := locks.Load(renamed.ID)
					require.False(t, published)
					return afterRename
				}
				version, published := locks.Load(renamed.ID)
				require.True(t, published)
				require.Equal(t, int64(0), version)
				if reads > 2 {
					version, published = locks.Load(changed.ID)
					require.True(t, published)
					require.Equal(t, int64(0), version)
				}
				return afterDDL
			}
			tbl, err := snapshot.TableByName(context.Background(), dbName, tableName)
			require.NoError(t, err)
			tbl, err = tryLockMDLAndUpdateSchemaIfNecessary(context.Background(), sctx, dbName, tbl, is)
			require.NoError(t, err)
			require.Equal(t, changed.Revision, tbl.Meta().Revision)
			require.Equal(t, changed.Comment, tbl.Meta().Comment)
			require.Equal(t, tc.reads, reads)
			for _, id := range []int64{old.ID, renamed.ID} {
				if id != changed.ID {
					_, published := locks.Load(id)
					require.False(t, published)
				}
			}
			version, published := locks.Load(changed.ID)
			require.True(t, published)
			require.Equal(t, int64(3), version)

			// A later preprocessing error can remove the physical lock after
			// attaching the table. Its name binding alone must not skip locking.
			locks.Delete(changed.ID)
			reads = 0
			sctx.latestSchema = func() infoschema.InfoSchema {
				reads++
				return afterDDL
			}
			_, err = tryLockMDLAndUpdateSchemaIfNecessary(context.Background(), sctx, dbName, tbl, is)
			require.NoError(t, err)
			require.Equal(t, 1, reads)
			version, published = locks.Load(changed.ID)
			require.True(t, published)
			require.Equal(t, int64(3), version)
		})
	}
}
