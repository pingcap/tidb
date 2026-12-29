// Copyright 2023 PingCAP, Inc.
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

package gluetidb

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestInfoSchemaFilterLoadsAffinityTableGroups(t *testing.T) {
	filter := NewInfoSchemaFilter(func(ast.CIStr) bool { return false })
	for _, tp := range []model.ActionType{model.ActionCreateAffinityTableGroup, model.ActionDropAffinityTableGroup} {
		require.False(t, filter.SkipLoadDiff(&model.SchemaDiff{Type: tp, SchemaID: 100}, nil))
	}
	require.True(t, filter.SkipLoadDiff(&model.SchemaDiff{Type: model.ActionCreateTable, SchemaID: 100}, nil))
}

func TestTheSessionIsoation(t *testing.T) {
	req := require.New(t)
	store, dom := session.CreateStoreAndBootstrap(t)
	ctx := context.Background()

	// we want to test glue start domain explicitly, so close it first.
	dom.Close()
	g := New()
	glueSe, err := g.CreateSession(store)
	req.NoError(err)
	brDom, err := session.GetDomain(store)
	req.NoError(err)
	req.True(brDom.InfoSyncer().ServerInfoSyncer().GetLocalServerInfo().IsDisableRPC())
	t.Cleanup(func() {
		existDom, _ := session.GetDomain(nil)
		if existDom != nil {
			existDom.Close()
		}
	})

	require.NoError(t, glueSe.CreateDatabaseOnExistError(ctx, &model.DBInfo{
		Name: ast.NewCIStr("test_db"),
	}))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test_db")
	tk.MustExec("create table t(id int)")

	req.NoError(glueSe.ExecuteInternal(ctx, "use test;"))
	infos := []*model.TableInfo{}
	infos = append(infos, &model.TableInfo{
		Name: ast.NewCIStr("tables_1"),
		Columns: []*model.ColumnInfo{
			{Name: ast.NewCIStr("foo"), FieldType: *types.NewFieldType(types.KindBinaryLiteral), State: model.StatePublic},
		},
	})
	infos = append(infos, &model.TableInfo{
		Name: ast.NewCIStr("tables_2"),
		PlacementPolicyRef: &model.PolicyRefInfo{
			Name: ast.NewCIStr("threereplication"),
		},
		Columns: []*model.ColumnInfo{
			{Name: ast.NewCIStr("foo"), FieldType: *types.NewFieldType(types.KindBinaryLiteral), State: model.StatePublic},
		},
	})
	infos = append(infos, &model.TableInfo{
		Name: ast.NewCIStr("tables_3"),
		PlacementPolicyRef: &model.PolicyRefInfo{
			Name: ast.NewCIStr("fivereplication"),
		},
		Columns: []*model.ColumnInfo{
			{Name: ast.NewCIStr("foo"), FieldType: *types.NewFieldType(types.KindBinaryLiteral), State: model.StatePublic},
		},
	})
	polices := []*model.PolicyInfo{
		{
			PlacementSettings: &model.PlacementSettings{
				Followers: 4,
			},
			Name: ast.NewCIStr("fivereplication"),
		},
		{
			PlacementSettings: &model.PlacementSettings{
				Followers: 2,
			},
			Name: ast.NewCIStr("threereplication"),
		},
	}
	for _, pinfo := range polices {
		before := glueSe.(*tidbSession).se.GetInfoSchema().SchemaMetaVersion()
		req.NoError(glueSe.CreatePlacementPolicy(ctx, pinfo))
		after := glueSe.(*tidbSession).se.GetInfoSchema().SchemaMetaVersion()
		req.Greater(after, before)
	}
	req.NoError(glueSe.(glue.BatchCreateTableSession).CreateTables(ctx, map[string][]*model.TableInfo{
		"test": infos,
	}))
}

func TestMDLInitializedBeforeBRDomainStarts(t *testing.T) {
	for _, entrypoint := range []string{"GetDomain", "CreateSession", "UseOneShotSession"} {
		t.Run(entrypoint, func(t *testing.T) {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			dom.Close()
			original := vardef.IsMDLEnabled()
			vardef.SetEnableMDL(false)
			t.Cleanup(func() { vardef.SetEnableMDL(original) })
			observed := make(chan bool, 1)
			dispatched := make(chan bool, 1)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeDDLStart", func(mode ddl.StartMode) {
				require.Equal(t, ddl.BR, mode)
				observed <- vardef.IsMDLEnabled()
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() {
				select {
				case dispatched <- vardef.IsMDLEnabled():
				default:
				}
			})
			g := New()
			defer func() {
				if dom, _ := session.GetDomain(nil); dom != nil {
					dom.Close()
				}
			}()
			switch entrypoint {
			case "GetDomain":
				_, err := g.GetDomain(store)
				require.NoError(t, err)
			case "CreateSession":
				se, err := g.CreateSession(store)
				require.NoError(t, err)
				se.Close()
			case "UseOneShotSession":
				require.NoError(t, g.UseOneShotSession(store, false, func(glue.Session) error { return nil }))
			}
			for _, observations := range []chan bool{observed, dispatched} {
				select {
				case enabled := <-observations:
					require.True(t, enabled, "BR must load persisted MDL before starting its DDL scheduler")
				case <-time.After(10 * time.Second):
					require.FailNow(t, "BR DDL did not start or dispatch")
				}
			}
		})
	}
}
