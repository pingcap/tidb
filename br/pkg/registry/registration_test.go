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

package registry

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/restore/nameroute"
	"github.com/pingcap/tidb/br/pkg/utils"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
<<<<<<< HEAD
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
=======
	"github.com/pingcap/tidb/pkg/parser/ast"
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	"github.com/pingcap/tidb/pkg/parser/types"
	filter "github.com/pingcap/tidb/pkg/util/table-filter"
	"github.com/stretchr/testify/require"
)

// closeCountingGlue fails the second CreateSession call and records how many
// times each created session was closed.
type closeCountingGlue struct {
	glue.Glue
	sessions []*closeCountingSession
}

func (g *closeCountingGlue) CreateSession(_ kv.Storage) (glue.Session, error) {
	if len(g.sessions) == 1 {
		return nil, errors.New("heartbeat session creation failed")
	}
	se := &closeCountingSession{}
	g.sessions = append(g.sessions, se)
	return se, nil
}

type closeCountingSession struct {
	glue.Session
	closed int
}

func (s *closeCountingSession) Close() { s.closed++ }

func TestNormalizeRegistrationRoutes(t *testing.T) {
	first := RegistrationInfo{RouteStrings: []string{"b.t:z.t", "a:b"}}
	second := RegistrationInfo{RouteStrings: []string{"a:b", "b.t:z.t"}}
	require.NoError(t, normalizeRegistrationRoutes(&first))
	require.NoError(t, normalizeRegistrationRoutes(&second))
	require.Equal(t, first.RouteStrings, second.RouteStrings)
	require.Equal(t, first.RouteHash, second.RouteHash)
	require.Len(t, first.RouteHash, 64)

	invalid := RegistrationInfo{RouteHash: "unexpected"}
	require.Error(t, normalizeRegistrationRoutes(&invalid))

	large := RegistrationInfo{RouteStrings: make([]string, 2500)}
	for i := range large.RouteStrings {
		large.RouteStrings[i] = fmt.Sprintf("source.t%04d:target.t%04d", i, i)
	}
	require.NoError(t, normalizeRegistrationRoutes(&large))
	encoded, err := marshalRouteStrings(large.RouteStrings)
	require.NoError(t, err)
	require.Greater(t, len(encoded), 64*1024)
}

<<<<<<< HEAD
func TestRegistrationIdentityWithSnapshotScopeAndRoutes(t *testing.T) {
	first := RegistrationInfo{
		FilterStrings:   []string{"source.*"},
		FilterHashInput: "repo\x00source.*\x001",
		RouteStrings:    []string{"source:target"},
	}
	otherSnapshot := first
	otherSnapshot.FilterHashInput = "repo\x00source.*\x002"
	otherRoute := first
	otherRoute.RouteStrings = []string{"source:other_target"}
	legacy := RegistrationInfo{FilterStrings: first.FilterStrings}

	for _, info := range []*RegistrationInfo{&first, &otherSnapshot, &otherRoute, &legacy} {
		require.NoError(t, normalizeRegistrationRoutes(info))
	}

	require.Equal(t, first.FilterHashInput, registrationFilterHashInput(first))
	require.NotEqual(t, registrationFilterHashInput(first), registrationFilterHashInput(otherSnapshot))
	require.Equal(t, first.RouteHash, otherSnapshot.RouteHash)
	require.Equal(t, registrationFilterHashInput(first), registrationFilterHashInput(otherRoute))
	require.NotEqual(t, first.RouteHash, otherRoute.RouteHash)
	require.Equal(t, "source.*", registrationFilterHashInput(legacy))
}

=======
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
func TestRegistrationClaimsRoutedTarget(t *testing.T) {
	testCases := []struct {
		name        string
		filters     []string
		routes      []string
		targetDB    string
		targetTable string
		claimed     bool
	}{
		{
			name:        "identity route",
			filters:     []string{"target.t"},
			targetDB:    "target",
			targetTable: "t",
			claimed:     true,
		},
		{
			name:        "different source exact routes collide",
			filters:     []string{"source.t"},
			routes:      []string{"source.t:target.t"},
			targetDB:    "target",
			targetTable: "t",
			claimed:     true,
		},
		{
			name:        "schema route claims corresponding table",
			filters:     []string{"source.*"},
			routes:      []string{"source:target"},
			targetDB:    "target",
			targetTable: "t",
			claimed:     true,
		},
		{
			name:        "schema route does not expand one selected table to entire target schema",
			filters:     []string{"source.t1"},
			routes:      []string{"source:target"},
			targetDB:    "target",
			targetTable: "t2",
			claimed:     false,
		},
		{
			name:        "exact table override wins over schema route",
			filters:     []string{"source.t1"},
			routes:      []string{"source:target", "source.t1:other.copy"},
			targetDB:    "target",
			targetTable: "t1",
			claimed:     false,
		},
		{
			name:        "exact table override claims its own target",
			filters:     []string{"source.t1"},
			routes:      []string{"source:target", "source.t1:other.copy"},
			targetDB:    "other",
			targetTable: "copy",
			claimed:     true,
		},
		{
			name:     "exact table route claims its target schema",
			filters:  []string{"source.t1"},
			routes:   []string{"source.t1:target.copy"},
			targetDB: "target",
			claimed:  true,
		},
		{
			name:        "source routed away no longer claims original name",
			filters:     []string{"source.t"},
			routes:      []string{"source.t:other.t"},
			targetDB:    "source",
			targetTable: "t",
			claimed:     false,
		},
		{
			name:        "unselected route source does not claim target",
			filters:     []string{"unrelated.t"},
			routes:      []string{"source.t:target.t"},
			targetDB:    "target",
			targetTable: "t",
			claimed:     false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			f, err := filter.Parse(testCase.filters)
			require.NoError(t, err)
			routerInfo := RegistrationInfo{RouteStrings: testCase.routes}
			require.NoError(t, normalizeRegistrationRoutes(&routerInfo))
			router, err := parseRegistrationRouter(routerInfo)
			require.NoError(t, err)
			require.Equal(t, testCase.claimed,
				registrationClaimsTarget(router, filter.CaseInsensitive(f),
					testCase.targetDB, testCase.targetTable, false))
		})
	}
}

func TestRestoreRegistryRouteSchemaReadiness(t *testing.T) {
	columnNames := []string{"filter_strings", "filter_hash", "source_filter_strings", "route_strings", "route_hash",
		"start_ts", "restored_ts", "upstream_cluster_id", "with_sys_table", "cmd"}
	tableInfo := &model.TableInfo{}
	for offset, name := range columnNames {
		tableInfo.Columns = append(tableInfo.Columns, &model.ColumnInfo{
<<<<<<< HEAD
			Name:   pmodel.NewCIStr(name),
=======
			Name:   ast.NewCIStr(name),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			Offset: offset,
			State:  model.StatePublic,
		})
	}
	index := &model.IndexInfo{
<<<<<<< HEAD
		Name:   pmodel.NewCIStr(restoreRegistryRouteIndexName),
=======
		Name:   ast.NewCIStr(restoreRegistryRouteIndexName),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
		State:  model.StatePublic,
		Unique: true,
	}
	for _, expected := range restoreRegistryRouteIndexColumns {
		index.Columns = append(index.Columns, &model.IndexColumn{
<<<<<<< HEAD
			Name:   pmodel.NewCIStr(expected.name),
=======
			Name:   ast.NewCIStr(expected.name),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			Length: expected.length,
		})
	}
	tableInfo.Indices = []*model.IndexInfo{index}
	require.True(t, hasRestoreRegistryRouteSchema(tableInfo))
	tableInfo.Indices = append(tableInfo.Indices, &model.IndexInfo{
<<<<<<< HEAD
		Name: pmodel.NewCIStr(restoreRegistryLegacyIndexName), State: model.StatePublic, Unique: true,
=======
		Name: ast.NewCIStr(restoreRegistryLegacyIndexName), State: model.StatePublic, Unique: true,
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	})
	require.False(t, hasRestoreRegistryRouteSchema(tableInfo))
	tableInfo.Indices = tableInfo.Indices[:1]

<<<<<<< HEAD
	index.Columns[1].Name = pmodel.NewCIStr("start_ts")
	require.False(t, hasRestoreRegistryRouteSchema(tableInfo))
	index.Columns[1].Name = pmodel.NewCIStr("route_hash")
=======
	index.Columns[1].Name = ast.NewCIStr("start_ts")
	require.False(t, hasRestoreRegistryRouteSchema(tableInfo))
	index.Columns[1].Name = ast.NewCIStr("route_hash")
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	index.Columns[len(index.Columns)-1].Length = types.UnspecifiedLength
	require.False(t, hasRestoreRegistryRouteSchema(tableInfo))
	index.Columns[len(index.Columns)-1].Length = 256
	index.Unique = false
	require.False(t, hasRestoreRegistryRouteSchema(tableInfo))
	index.Unique = true
	tableInfo.Columns[4].State = model.StateWriteOnly
	require.False(t, hasRestoreRegistryRouteSchema(tableInfo))

	t.Run("closes the first session when the heartbeat session fails", func(t *testing.T) {
		g := &closeCountingGlue{}
		_, err := NewRestoreRegistry(context.Background(), g, domain.NewMockDomain())
		require.ErrorContains(t, err, "heartbeat session creation failed")
		require.Len(t, g.sessions, 1)
		require.Equal(t, 1, g.sessions[0].closed)
	})
}

func TestPiTRRegistrationsConflictAtRoutedTargetSchema(t *testing.T) {
	tracker := utils.NewPiTRIdTracker()
	tracker.TrackTableName("current", "orders")
	currentRouter, err := nameroute.Parse([]string{"current.orders:target.orders"})
	require.NoError(t, err)
	registeredRouter, err := nameroute.Parse([]string{"registered.customers:target.customers"})
	require.NoError(t, err)
	registeredFilter, err := filter.Parse([]string{"registered.customers"})
	require.NoError(t, err)

	registry := &Registry{}
	err = registry.checkForTableConflicts(
		tracker,
		nil,
		nil,
		RegistrationInfoWithID{RegistrationInfo: RegistrationInfo{Cmd: "Point Restore"}, restoreID: 1},
		filter.CaseInsensitive(registeredFilter),
		currentRouter,
		registeredRouter,
		2,
	)
	require.Error(t, err)

	disjointRouter, err := nameroute.Parse([]string{"registered.customers:other.customers"})
	require.NoError(t, err)
	require.NoError(t, registry.checkForTableConflicts(
		tracker,
		nil,
		nil,
		RegistrationInfoWithID{RegistrationInfo: RegistrationInfo{Cmd: "Point Restore"}, restoreID: 1},
		filter.CaseInsensitive(registeredFilter),
		currentRouter,
		disjointRouter,
		2,
	))

	overriddenTracker := utils.NewPiTRIdTracker()
	overriddenTracker.TrackTableName("b", "t")
	unrelatedTracker := utils.NewPiTRIdTracker()
	unrelatedTracker.TrackTableName("c", "t")
	ownerFilter, err := filter.Parse([]string{"q.u"})
	require.NoError(t, err)
	ownerRouter, err := nameroute.Parse([]string{"q.u:x.u"})
	require.NoError(t, err)
	otherOwnerRouter, err := nameroute.Parse([]string{"q.u:z.u"})
	require.NoError(t, err)
	for _, testCase := range []struct {
		name    string
		tracker *utils.PiTRIdTracker
		dbs     []*metautil.Database
		tables  []*metautil.Table
		rules   []string
		cmd     string
	}{
		{name: "schema target survives all table overrides", tracker: overriddenTracker,
			rules: []string{"b:x", "b.t:y.copy"}, cmd: "Point Restore"},
		{name: "empty schema target survives other tracked tables", tracker: unrelatedTracker,
<<<<<<< HEAD
			dbs:   []*metautil.Database{{Info: &model.DBInfo{Name: pmodel.NewCIStr("b")}}},
			rules: []string{"b:x"}, cmd: "Point Restore"},
		{name: "snapshot schema target is independent of its tables",
			dbs:    []*metautil.Database{{Info: &model.DBInfo{Name: pmodel.NewCIStr("b")}}},
			tables: []*metautil.Table{{DB: &model.DBInfo{Name: pmodel.NewCIStr("b")}, Info: &model.TableInfo{Name: pmodel.NewCIStr("t")}}},
=======
			dbs:   []*metautil.Database{{Info: &model.DBInfo{Name: ast.NewCIStr("b")}}},
			rules: []string{"b:x"}, cmd: "Point Restore"},
		{name: "snapshot schema target is independent of its tables",
			dbs:    []*metautil.Database{{Info: &model.DBInfo{Name: ast.NewCIStr("b")}}},
			tables: []*metautil.Table{{DB: &model.DBInfo{Name: ast.NewCIStr("b")}, Info: &model.TableInfo{Name: ast.NewCIStr("t")}}},
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
			rules:  []string{"b:x", "b.t:y.copy"}, cmd: "Full Restore"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router, err := nameroute.Parse(testCase.rules)
			require.NoError(t, err)
			registration := RegistrationInfoWithID{RegistrationInfo: RegistrationInfo{Cmd: testCase.cmd}, restoreID: 1}
			err = registry.checkForTableConflicts(testCase.tracker, testCase.dbs, testCase.tables,
				registration, filter.CaseInsensitive(ownerFilter), router, ownerRouter, 2)
			require.ErrorContains(t, err, "database x cannot be restored concurrently")
			require.NoError(t, registry.checkForTableConflicts(testCase.tracker, testCase.dbs, testCase.tables,
				registration, filter.CaseInsensitive(ownerFilter), router, otherOwnerRouter, 2))
			tableOnlyRouter, err := nameroute.Parse([]string{"b.t:y.copy"})
			require.NoError(t, err)
			require.NoError(t, registry.checkForTableConflicts(testCase.tracker, testCase.dbs, testCase.tables,
				registration, filter.CaseInsensitive(ownerFilter), tableOnlyRouter, ownerRouter, 2))
		})
	}

	emptySchemaTracker := utils.NewPiTRIdTracker()
	emptySchemaTracker.DBNameToTableNames["target"] = map[string]struct{}{}
	identityRouter, err := nameroute.Parse(nil)
	require.NoError(t, err)
	err = registry.checkForTableConflicts(
		emptySchemaTracker,
		nil,
		nil,
		RegistrationInfoWithID{RegistrationInfo: RegistrationInfo{Cmd: "Point Restore"}, restoreID: 1},
		filter.CaseInsensitive(registeredFilter),
		identityRouter,
		registeredRouter,
		2,
	)
	require.Error(t, err)
}

func parseRegistrationRouter(info RegistrationInfo) (*nameroute.Router, error) {
	return nameroute.Parse(info.RouteStrings)
}
