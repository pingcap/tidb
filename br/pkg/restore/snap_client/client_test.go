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

package snapclient_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/checkpoint"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/br/pkg/gluetidb"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/mock"
	importclient "github.com/pingcap/tidb/br/pkg/restore/internal/import_client"
	snapclient "github.com/pingcap/tidb/br/pkg/restore/snap_client"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	restoreutils "github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

var mc *mock.Cluster

func TestCreateTables(t *testing.T) {
	m := mc
	g := gluetidb.New()
	client := snapclient.NewRestoreClient(m.PDClient, m.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, m.Storage)
	require.NoError(t, err)

	info, err := m.Domain.GetSnapshotInfoSchema(math.MaxUint64)
	require.NoError(t, err)
	dbSchema, isExist := info.SchemaByName(pmodel.NewCIStr("test"))
	require.True(t, isExist)

	client.SetBatchDdlSize(1)
	tables := make([]*metautil.Table, 4)
	intField := types.NewFieldType(mysql.TypeLong)
	intField.SetCharset("binary")
	for i := len(tables) - 1; i >= 0; i-- {
		tables[i] = &metautil.Table{
			DB: dbSchema,
			Info: &model.TableInfo{
				ID:   int64(i),
				Name: pmodel.NewCIStr("test" + strconv.Itoa(i)),
				Columns: []*model.ColumnInfo{{
					ID:        1,
					Name:      pmodel.NewCIStr("id"),
					FieldType: *intField,
					State:     model.StatePublic,
				}},
				Charset: "utf8mb4",
				Collate: "utf8mb4_bin",
			},
		}
	}
	rules, newTables, err := client.CreateTablesTest(m.Domain, tables, 0)
	require.NoError(t, err)
	// make sure tables and newTables have same order
	for i, tbl := range tables {
		require.Equal(t, tbl.Info.Name, newTables[i].Name)
	}
	for _, nt := range newTables {
		require.Regexp(t, "test[0-3]", nt.Name.String())
	}
	oldTableIDExist := make(map[int64]bool)
	newTableIDExist := make(map[int64]bool)
	for _, tr := range rules.Data {
		oldTableID := tablecodec.DecodeTableID(tr.GetOldKeyPrefix())
		require.False(t, oldTableIDExist[oldTableID], "table rule duplicate old table id")
		oldTableIDExist[oldTableID] = true

		newTableID := tablecodec.DecodeTableID(tr.GetNewKeyPrefix())
		require.False(t, newTableIDExist[newTableID], "table rule duplicate new table id")
		newTableIDExist[newTableID] = true
	}

	for i := 0; i < len(tables); i++ {
		require.True(t, oldTableIDExist[int64(i)], "table rule does not exist")
	}
}

func TestCreateTablesWithPlanPreservesSourceMetadata(t *testing.T) {
	m := mc
	client := snapclient.NewRestoreClient(m.PDClient, m.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	require.NoError(t, client.InitConnections(gluetidb.New(), m.Storage))
	ctx := context.Background()

	sourceDB := &metautil.Database{Info: &model.DBInfo{
<<<<<<< HEAD
		ID:       100,
		Name:     pmodel.NewCIStr("route_source"),
		ReadOnly: true,
	}}
	targetDB := sourceDB.Info.Clone()
	targetDB.Name = pmodel.NewCIStr("route_target")
=======
		ID:   100,
		Name: ast.NewCIStr("route_source"),
	}}
	targetDB := sourceDB.Info.Clone()
	targetDB.Name = ast.NewCIStr("route_target")
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	require.NoError(t, client.CreateDatabasesWithPlan(ctx, []*restoreutils.DatabaseRestorePlan{{
		Source: sourceDB,
		Target: targetDB,
	}}))

<<<<<<< HEAD
	createdDB, ok := m.Domain.InfoSchema().SchemaByName(targetDB.Name)
	require.True(t, ok)
	require.True(t, createdDB.ReadOnly, "restore must preserve the source database read-only state")

=======
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	timestampField := types.NewFieldType(mysql.TypeTimestamp)
	source := &metautil.Table{
		DB: sourceDB.Info,
		Info: &model.TableInfo{
			ID:   101,
<<<<<<< HEAD
			Name: pmodel.NewCIStr("source_table"),
			Columns: []*model.ColumnInfo{{
				ID:        1,
				Name:      pmodel.NewCIStr("id"),
=======
			Name: ast.NewCIStr("source_table"),
			Columns: []*model.ColumnInfo{{
				ID:        1,
				Name:      ast.NewCIStr("id"),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				FieldType: *timestampField,
				State:     model.StatePublic,
			}},
			Charset: "utf8mb4",
			Collate: "utf8mb4_bin",
			TTLInfo: &model.TTLInfo{
<<<<<<< HEAD
				ColumnName:       pmodel.NewCIStr("id"),
=======
				ColumnName:       ast.NewCIStr("id"),
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
				IntervalExprStr:  "1",
				IntervalTimeUnit: int(ast.TimeUnitDay),
				Enable:           true,
			},
		},
	}
	targetInfo := source.Info.Clone()
<<<<<<< HEAD
	targetInfo.Name = pmodel.NewCIStr("target_table")
=======
	targetInfo.Name = ast.NewCIStr("target_table")
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))

	_, err := client.AllocTableIDs(ctx, []*metautil.Table{source}, false, false, nil)
	require.NoError(t, err)
	created, err := client.CreateTablesWithPlan(ctx, []*restoreutils.TableRestorePlan{{
		Source:     source,
		TargetDB:   targetDB,
		TargetInfo: targetInfo,
	}}, 0)
	require.NoError(t, err)
	require.Len(t, created, 1)
	require.Same(t, source, created[0].OldTable)
	require.Equal(t, "route_target", created[0].TargetDBName().O)
	require.Equal(t, "target_table", created[0].Table.Name.O)

<<<<<<< HEAD
	_, err = m.Domain.InfoSchema().TableByName(ctx, pmodel.NewCIStr("route_target"), pmodel.NewCIStr("target_table"))
=======
	_, err = m.Domain.InfoSchema().TableByName(ctx, ast.NewCIStr("route_target"), ast.NewCIStr("target_table"))
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	require.NoError(t, err)
	require.Equal(t, "route_source", source.DB.Name.O)
	require.Equal(t, "source_table", source.Info.Name.O)
	require.True(t, source.Info.TTLInfo.Enable)
	require.True(t, targetInfo.TTLInfo.Enable)
<<<<<<< HEAD
	sourceSequence := &metautil.Table{DB: sourceDB.Info, Info: &model.TableInfo{
		ID: 102, Name: pmodel.NewCIStr("source_sequence"), State: model.StatePublic,
		Sequence: &model.SequenceInfo{Start: 1, MinValue: 1, MaxValue: 1000, Increment: 1}, AutoIncID: 41,
	}}
	targetSequence := sourceSequence.Info.Clone()
	targetSequence.Name = pmodel.NewCIStr("target_sequence")
	_, err = client.AllocTableIDs(ctx, []*metautil.Table{sourceSequence}, false, false, nil)
	require.NoError(t, err)
	_, err = client.CreateTablesWithPlan(ctx, []*restoreutils.TableRestorePlan{{Source: sourceSequence, TargetDB: targetDB, TargetInfo: targetSequence}}, 0)
	require.NoError(t, err)
	reader := testkit.NewTestKit(t, m.Storage)
	reader.MustGetErrCode("insert into route_target.target_table values (now())", 3989)
	require.ErrorContains(t, reader.QueryToErr("select nextval(route_target.target_sequence)"), "read only mode")
	restoreSession, err := gluetidb.New().CreateSession(m.Storage)
	require.NoError(t, err)
	defer restoreSession.Close()
	// Internal sessions do not inherit a restore operation's scoped authorization.
	internalCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnBR)
	rs, err := restoreSession.GetSessionCtx().GetSQLExecutor().ExecuteInternal(internalCtx, "do setval(route_target.target_sequence, 99)")
	if err == nil && rs != nil {
		err = rs.Next(internalCtx, rs.NewChunk(nil))
		require.NoError(t, rs.Close())
	}
	require.ErrorContains(t, err, "read only mode")
	reader.MustExec("alter database route_target read only = 0")
	reader.MustQuery("select nextval(route_target.target_sequence)").Check(testkit.Rows("42"))
=======
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
}

func getStartedMockedCluster(t *testing.T) *mock.Cluster {
	t.Helper()
	cluster, err := mock.NewCluster()
	require.NoError(t, err)
	err = cluster.Start()
	require.NoError(t, err)
	return cluster
}

func TestNeedCheckTargetClusterFresh(t *testing.T) {
	// cannot use shared `mc`, other parallel case may change it.
	cluster := getStartedMockedCluster(t)
	defer cluster.Stop()

	g := gluetidb.New()
	client := snapclient.NewRestoreClient(cluster.PDClient, cluster.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, cluster.Storage)
	require.NoError(t, err)

	// not set filter and first run with checkpoint
	require.True(t, client.NeedCheckFreshCluster(false, false))

	// skip check when has checkpoint
	require.False(t, client.NeedCheckFreshCluster(false, true))

	// skip check when set --filter
	require.False(t, client.NeedCheckFreshCluster(true, true))

	// skip check when has set --filter and has checkpoint
	require.False(t, client.NeedCheckFreshCluster(true, false))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/snap_client/mock-incr-backup-data", "return(false)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/snap_client/mock-incr-backup-data"))
	}()
	// skip check when increment backup
	require.False(t, client.NeedCheckFreshCluster(false, false))
}

func TestCheckTargetClusterFresh(t *testing.T) {
	// cannot use shared `mc`, other parallel case may change it.
	cluster := getStartedMockedCluster(t)
	defer cluster.Stop()

	g := gluetidb.New()
	client := snapclient.NewRestoreClient(cluster.PDClient, cluster.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, cluster.Storage)
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, client.EnsureNoUserTables())

	require.NoError(t, client.CreateDatabases(ctx, []*metautil.Database{{Info: &model.DBInfo{Name: pmodel.NewCIStr("user_db")}}}))
	require.True(t, berrors.ErrRestoreNotFreshCluster.Equal(client.EnsureNoUserTables()))
}

type oneSessionGlue struct {
	glue.Glue

	counter int
}

func (g *oneSessionGlue) CreateSession(store kv.Storage) (glue.Session, error) {
	if g.counter == 0 {
		g.counter = 1
		return g.Glue.CreateSession(store)
	}
	return nil, errors.New("session already created")
}

func TestCreateDuplicateDatabaseForOneSession(t *testing.T) {
	cluster := getStartedMockedCluster(t)
	defer cluster.Stop()

	g := &oneSessionGlue{Glue: gluetidb.New(), counter: 0}
	client := snapclient.NewRestoreClient(cluster.PDClient, cluster.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, cluster.Storage)
	require.Error(t, err)
	require.Equal(t, "session already created", err.Error())

	ctx := context.Background()
<<<<<<< HEAD
	db := &metautil.Database{Info: &model.DBInfo{Name: pmodel.NewCIStr("user_db")}}
=======
	db := &metautil.Database{Info: &model.DBInfo{Name: ast.NewCIStr("user_db")}}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	plan := &restoreutils.DatabaseRestorePlan{Source: db, Target: db.Info.Clone()}
	require.False(t, plan.Reused)
	err = client.CreateDatabasesWithPlan(ctx, []*restoreutils.DatabaseRestorePlan{plan})
	require.NoError(t, err)
	require.False(t, plan.Reused)
	// continue to create the same database
	err = client.CreateDatabasesWithPlan(ctx, []*restoreutils.DatabaseRestorePlan{plan})
	require.NoError(t, err)
	require.True(t, plan.Reused)
}

func TestCreateDuplicateDatabaseForSessionPool(t *testing.T) {
	cluster := getStartedMockedCluster(t)
	defer cluster.Stop()

	g := gluetidb.New()
	client := snapclient.NewRestoreClient(cluster.PDClient, cluster.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, cluster.Storage)
	require.NoError(t, err)

	ctx := context.Background()
<<<<<<< HEAD
	db1 := &metautil.Database{Info: &model.DBInfo{Name: pmodel.NewCIStr("user_db_1")}}
	db2 := &metautil.Database{Info: &model.DBInfo{Name: pmodel.NewCIStr("user_db_2")}}
	db3 := &metautil.Database{Info: &model.DBInfo{Name: pmodel.NewCIStr("user_db_3")}}
=======
	db1 := &metautil.Database{Info: &model.DBInfo{Name: ast.NewCIStr("user_db_1")}}
	db2 := &metautil.Database{Info: &model.DBInfo{Name: ast.NewCIStr("user_db_2")}}
	db3 := &metautil.Database{Info: &model.DBInfo{Name: ast.NewCIStr("user_db_3")}}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	plan1 := &restoreutils.DatabaseRestorePlan{Source: db1, Target: db1.Info.Clone()}
	plan2 := &restoreutils.DatabaseRestorePlan{Source: db2, Target: db2.Info.Clone()}
	plan3 := &restoreutils.DatabaseRestorePlan{Source: db3, Target: db3.Info.Clone()}
	require.False(t, plan1.Reused)
	require.False(t, plan2.Reused)
	require.False(t, plan3.Reused)
	err = client.CreateDatabasesWithPlan(ctx, []*restoreutils.DatabaseRestorePlan{plan1, plan2, plan3})
	require.NoError(t, err)
	require.False(t, plan1.Reused)
	require.False(t, plan2.Reused)
	require.False(t, plan3.Reused)
	// continue to create the same databases
<<<<<<< HEAD
	db4 := &metautil.Database{Info: &model.DBInfo{Name: pmodel.NewCIStr("user_db_4")}}
=======
	db4 := &metautil.Database{Info: &model.DBInfo{Name: ast.NewCIStr("user_db_4")}}
>>>>>>> 523e0f0d2eb (BR&PiTR: support restore to a different schema or table. (#70590))
	plan4 := &restoreutils.DatabaseRestorePlan{Source: db4, Target: db4.Info.Clone()}
	require.False(t, plan4.Reused)
	err = client.CreateDatabasesWithPlan(ctx, []*restoreutils.DatabaseRestorePlan{plan1, plan2, plan3, plan4})
	require.NoError(t, err)
	require.True(t, plan1.Reused)
	require.True(t, plan2.Reused)
	require.True(t, plan3.Reused)
	require.False(t, plan4.Reused)
}

func TestCheckTargetClusterFreshWithTable(t *testing.T) {
	// cannot use shared `mc`, other parallel case may change it.
	cluster := getStartedMockedCluster(t)
	defer cluster.Stop()

	g := gluetidb.New()
	client := snapclient.NewRestoreClient(cluster.PDClient, cluster.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, cluster.Storage)
	require.NoError(t, err)

	info, err := cluster.Domain.GetSnapshotInfoSchema(math.MaxUint64)
	require.NoError(t, err)
	dbSchema, isExist := info.SchemaByName(pmodel.NewCIStr("test"))
	require.True(t, isExist)
	intField := types.NewFieldType(mysql.TypeLong)
	intField.SetCharset("binary")
	table := &metautil.Table{
		DB: dbSchema,
		Info: &model.TableInfo{
			ID:   int64(1),
			Name: pmodel.NewCIStr("t"),
			Columns: []*model.ColumnInfo{{
				ID:        1,
				Name:      pmodel.NewCIStr("id"),
				FieldType: *intField,
				State:     model.StatePublic,
			}},
			Charset: "utf8mb4",
			Collate: "utf8mb4_bin",
		},
	}
	_, _, err = client.CreateTablesTest(cluster.Domain, []*metautil.Table{table}, 0)
	require.NoError(t, err)

	require.True(t, berrors.ErrRestoreNotFreshCluster.Equal(client.EnsureNoUserTables()))
}

func TestInitFullClusterRestore(t *testing.T) {
	cluster := mc
	g := gluetidb.New()
	client := snapclient.NewRestoreClient(cluster.PDClient, cluster.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, cluster.Storage)
	require.NoError(t, err)

	// explicit filter
	client.InitFullClusterRestore(true, true, true)
	require.False(t, client.IsFullClusterRestore())

	client.InitFullClusterRestore(false, true, true)
	require.True(t, client.IsFullClusterRestore())
	// set it to false again
	client.InitFullClusterRestore(false, true, false)
	require.False(t, client.IsFullClusterRestore())

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/snap_client/mock-incr-backup-data", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/snap_client/mock-incr-backup-data"))
	}()
	client.InitFullClusterRestore(false, true, true)
	require.False(t, client.IsFullClusterRestore())
}

// Mock ImporterClient interface
type FakeImporterClient struct {
	importclient.ImporterClient
}

// Record the stores that have communicated
type RecordStores struct {
	mu     sync.Mutex
	stores []uint64
}

func NewRecordStores() RecordStores {
	return RecordStores{stores: make([]uint64, 0)}
}

func (r *RecordStores) put(id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stores = append(r.stores, id)
}

func (r *RecordStores) sort() {
	r.mu.Lock()
	defer r.mu.Unlock()
	slices.Sort(r.stores)
}

func (r *RecordStores) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.stores)
}

func (r *RecordStores) get(i int) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stores[i]
}

func (r *RecordStores) toString() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprintf("%v", r.stores)
}

var recordStores RecordStores

const (
	SET_SPEED_LIMIT_ERROR = 999999
	WORKING_TIME          = 100
)

func (fakeImportCli FakeImporterClient) SetDownloadSpeedLimit(
	ctx context.Context,
	storeID uint64,
	req *import_sstpb.SetDownloadSpeedLimitRequest,
) (*import_sstpb.SetDownloadSpeedLimitResponse, error) {
	if storeID == SET_SPEED_LIMIT_ERROR {
		return nil, fmt.Errorf("storeID:%v ERROR", storeID)
	}

	time.Sleep(WORKING_TIME * time.Millisecond) // simulate doing 100 ms work
	recordStores.put(storeID)
	return nil, nil
}

func (fakeImportCli FakeImporterClient) CheckMultiIngestSupport(ctx context.Context, stores []uint64) error {
	return nil
}

func TestSetSpeedLimit(t *testing.T) {
	mockStores := []*metapb.Store{
		{Id: 1},
		{Id: 2},
		{Id: 3},
		{Id: 4},
		{Id: 5},
		{Id: 6},
		{Id: 7},
		{Id: 8},
		{Id: 9},
		{Id: 10},
	}

	// 1. The cost of concurrent communication is expected to be less than the cost of serial communication.
	client := snapclient.NewRestoreClient(
		split.NewFakePDClient(mockStores, false, nil), nil, nil, split.DefaultTestKeepaliveCfg)
	ctx := context.Background()

	recordStores = NewRecordStores()
	start := time.Now()
	err := snapclient.MockCallSetSpeedLimit(ctx, FakeImporterClient{}, client, 10)
	cost := time.Since(start)
	require.NoError(t, err)

	recordStores.sort()
	t.Logf("Total Cost: %v\n", cost)
	t.Logf("Has Communicated: %v\n", recordStores.toString())

	serialCost := len(mockStores) * WORKING_TIME
	require.Less(t, cost, time.Duration(serialCost)*time.Millisecond)
	require.Equal(t, len(mockStores), recordStores.len())
	for i := 0; i < recordStores.len(); i++ {
		require.Equal(t, mockStores[i].Id, recordStores.get(i))
	}

	// 2. Expect the number of communicated stores to be less than the length of the mockStore
	// Because subsequent unstarted communications are aborted when an error is encountered.
	recordStores = NewRecordStores()
	mockStores[5].Id = SET_SPEED_LIMIT_ERROR // setting a fault store
	client = snapclient.NewRestoreClient(
		split.NewFakePDClient(mockStores, false, nil), nil, nil, split.DefaultTestKeepaliveCfg)

	// Concurrency needs to be less than the number of stores
	err = snapclient.MockCallSetSpeedLimit(ctx, FakeImporterClient{}, client, 2)
	require.Error(t, err)
	t.Log(err)

	recordStores.sort()
	sort.Slice(mockStores, func(i, j int) bool { return mockStores[i].Id < mockStores[j].Id })
	t.Logf("Has Communicated: %v\n", recordStores.toString())
	require.Less(t, recordStores.len(), len(mockStores))
	for i := 0; i < recordStores.len(); i++ {
		require.Equal(t, mockStores[i].Id, recordStores.get(i))
	}
}

func TestSetSpeedLimitCloseCallbackIdempotent(t *testing.T) {
	mockStores := []*metapb.Store{
		{Id: 1},
		{Id: 2},
		{Id: 3},
		{Id: 4},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pdClient := split.NewFakePDClient(mockStores, false, nil)
	workerPool := tidbutil.NewWorkerPool(4, "set-speed-limit-close")
	createCallBack, closeCallBack := snapclient.SetSpeedLimitCallbacks(ctx, pdClient, workerPool, 42)

	opt := snapclient.NewSnapFileImporterOptions(
		nil, nil, FakeImporterClient{}, nil, snapclient.RewriteModeLegacy, mockStores, 1, 0, nil, nil)
	importer, err := snapclient.NewSnapFileImporter(ctx, 0, snapclient.TiDBFull, opt)
	require.NoError(t, err)
	require.NoError(t, createCallBack(importer))

	cancel()

	closeOnceDone := make(chan error, 1)
	go func() {
		closeOnceDone <- closeCallBack(importer)
	}()
	select {
	case err := <-closeOnceDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("first close callback blocks unexpectedly")
	}

	closeTwiceDone := make(chan error, 1)
	go func() {
		closeTwiceDone <- closeCallBack(importer)
	}()
	select {
	case err := <-closeTwiceDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("second close callback blocks unexpectedly")
	}
}

func TestSortTablesBySchemaID(t *testing.T) {
	// Create test tables with different schema IDs in mixed order
	tables := []*metautil.Table{
		createTestTable(2, 3),
		createTestTable(1, 2),
		createTestTable(3, 5),
		createTestTable(1, 1),
		createTestTable(2, 4),
		createTestTable(3, 6),
		createTestTable(6, 7),
	}

	sorted := snapclient.SortTablesBySchemaID(tables)

	require.Len(t, sorted, 7, "Should have 7 tables after sorting")

	expectedSchemaIDs := []int64{1, 1, 2, 2, 3, 3, 6}
	expectedTableIDs := []int64{1, 2, 3, 4, 5, 6, 7}
	actualSchemaIDs := make([]int64, 7)
	actualTableIDs := make([]int64, 7)
	for i, table := range sorted {
		actualSchemaIDs[i] = table.DB.ID
		actualTableIDs[i] = table.Info.ID
	}

	require.Equal(t, expectedSchemaIDs, actualSchemaIDs, "Tables should be sorted by schema ID")
	require.Equal(t, expectedTableIDs, actualTableIDs, "Tables should be sorted by table ID")
}

// Helper function to create a test table with given IDs
func createTestTable(schemaID, tableID int64) *metautil.Table {
	dbInfo := &model.DBInfo{
		ID: schemaID,
	}

	tableInfo := &model.TableInfo{
		ID: tableID,
	}

	return &metautil.Table{
		DB:   dbInfo,
		Info: tableInfo,
	}
}

func generateMetautilTable(dbName string, tableID int64, partitionIDs ...int64) *metautil.Table {
	return generateMetautilTableWithName(dbName, "", tableID, partitionIDs...)
}

func generateMetautilTableWithName(dbName string, tableName string, tableID int64, partitionIDs ...int64) *metautil.Table {
	var partition *model.PartitionInfo
	if len(partitionIDs) > 0 {
		partition = &model.PartitionInfo{
			Definitions: make([]model.PartitionDefinition, 0, len(partitionIDs)),
		}
		for _, partitionID := range partitionIDs {
			partition.Definitions = append(partition.Definitions, model.PartitionDefinition{
				ID: partitionID,
			})
		}
	}
	return &metautil.Table{
		DB: &model.DBInfo{
			Name: pmodel.NewCIStr(dbName),
		},
		Info: &model.TableInfo{
			ID:        tableID,
			Name:      pmodel.NewCIStr(tableName),
			Partition: partition,
		},
	}
}

func TestAllocTableIDs(t *testing.T) {
	// cannot use shared `mc`, other parallel case may change it.
	cluster := getStartedMockedCluster(t)
	defer cluster.Stop()

	g := gluetidb.New()
	client := snapclient.NewRestoreClient(cluster.PDClient, cluster.PDHTTPCli, nil, split.DefaultTestKeepaliveCfg)
	err := client.InitConnections(g, cluster.Storage)
	require.NoError(t, err)

	ctx := context.Background()
	globalID := int64(0)
	err = kv.RunInNewTxn(ctx, cluster.Storage, true, func(_ context.Context, txn kv.Transaction) error {
		id, err := meta.NewMutator(txn).AdvanceGlobalIDs(1000)
		globalID = id + 1000
		return err
	})
	require.NoError(t, err)
	userTableIDNotReusedWhenNeedCheck, err := client.AllocTableIDs(ctx, []*metautil.Table{
		generateMetautilTable("mysql", globalID-1),
		generateMetautilTable("__TiDB_BR_Temporary_mysql", globalID-2),
		generateMetautilTable("mysql", globalID-3),
		generateMetautilTable("__TiDB_BR_Temporary_mysql", globalID-4),
	}, true, false, nil)
	require.NoError(t, err)
	require.False(t, userTableIDNotReusedWhenNeedCheck)
	err = kv.RunInNewTxn(ctx, cluster.Storage, true, func(_ context.Context, txn kv.Transaction) error {
		id, err := meta.NewMutator(txn).AdvanceGlobalIDs(1000)
		globalID = id + 1000
		return err
	})
	require.NoError(t, err)
	userTableIDNotReusedWhenNeedCheck, err = client.AllocTableIDs(ctx, []*metautil.Table{
		generateMetautilTable("mysql", globalID-1, globalID+1),
		generateMetautilTable("test", globalID+2, globalID+3),
	}, true, false, nil)
	require.NoError(t, err)
	require.False(t, userTableIDNotReusedWhenNeedCheck)
	err = kv.RunInNewTxn(ctx, cluster.Storage, true, func(_ context.Context, txn kv.Transaction) error {
		id, err := meta.NewMutator(txn).AdvanceGlobalIDs(1000)
		globalID = id + 1000
		return err
	})
	require.NoError(t, err)
	userTableIDNotReusedWhenNeedCheck, err = client.AllocTableIDs(ctx, []*metautil.Table{
		generateMetautilTable("mysql", globalID-1, globalID+1),
		generateMetautilTable("test", globalID+2, globalID),
		generateMetautilTable("test2", globalID+3, globalID+4),
	}, true, false, nil)
	require.NoError(t, err)
	require.True(t, userTableIDNotReusedWhenNeedCheck)

	tableInfo, err := cluster.Domain.InfoSchema().TableInfoByName(pmodel.NewCIStr("mysql"), pmodel.NewCIStr("user"))
	require.NoError(t, err)
	userDownstreamTableID := tableInfo.ID
	tables := []*metautil.Table{
		generateMetautilTableWithName("__TiDB_BR_Temporary_mysql", "user", userDownstreamTableID),
		generateMetautilTableWithName("test", "user", 100),
		generateMetautilTableWithName("__TiDB_BR_Temporary_mysql", "test", 200),
		generateMetautilTableWithName("mysql", "test", 300),
	}
	userTableIDNotReusedWhenNeedCheck, err = client.AllocTableIDs(ctx, tables, false, true, &checkpoint.PreallocIDs{
		Start:          1,
		ReusableBorder: max(10000, userDownstreamTableID),
		End:            max(20000, userDownstreamTableID+1),
		Hash:           computeIDsHash([]int64{userDownstreamTableID, 100, 200, 300}),
	})
	require.NoError(t, err)
	require.False(t, userTableIDNotReusedWhenNeedCheck)
	newTables := client.CleanTablesIfTemporarySystemTablesRenamed(false, true, tables)
	require.True(t, mustNoTable(newTables, "mysql", "user"))
	require.Len(t, newTables, 3)

	tableInfo, err = cluster.Domain.InfoSchema().TableInfoByName(pmodel.NewCIStr("mysql"), pmodel.NewCIStr("stats_meta"))
	require.NoError(t, err)
	statsMetaDownstreamTableID := tableInfo.ID
	tables = []*metautil.Table{
		generateMetautilTableWithName("test", "stats_meta", 100),
		generateMetautilTableWithName("__TiDB_BR_Temporary_mysql", "stats_meta", statsMetaDownstreamTableID),
		generateMetautilTableWithName("__TiDB_BR_Temporary_mysql", "test", 200),
		generateMetautilTableWithName("mysql", "test", 300),
	}
	userTableIDNotReusedWhenNeedCheck, err = client.AllocTableIDs(ctx, tables, true, false, &checkpoint.PreallocIDs{
		Start:          1,
		ReusableBorder: 10000,
		End:            20000,
		Hash:           computeIDsHash([]int64{statsMetaDownstreamTableID, 100, 200, 300}),
	})
	require.NoError(t, err)
	require.False(t, userTableIDNotReusedWhenNeedCheck)
	newTables = client.CleanTablesIfTemporarySystemTablesRenamed(true, false, tables)
	require.True(t, mustNoTable(newTables, "mysql", "stats_meta"))
	require.Len(t, newTables, 3)

	tables = []*metautil.Table{
		generateMetautilTableWithName("test", "stats_meta", 100),
		generateMetautilTableWithName("__TiDB_BR_Temporary_mysql", "stats_meta", statsMetaDownstreamTableID),
		generateMetautilTableWithName("__TiDB_BR_Temporary_mysql", "test", 200),
		generateMetautilTableWithName("__TiDB_BR_Temporary_mysql", "user", userDownstreamTableID),
		generateMetautilTableWithName("mysql", "test", 300),
	}
	userTableIDNotReusedWhenNeedCheck, err = client.AllocTableIDs(ctx, tables, true, true, &checkpoint.PreallocIDs{
		Start:          1,
		ReusableBorder: 10000,
		End:            20000,
		Hash:           computeIDsHash([]int64{statsMetaDownstreamTableID, userDownstreamTableID, 100, 200, 300}),
	})
	require.NoError(t, err)
	require.False(t, userTableIDNotReusedWhenNeedCheck)
	newTables = client.CleanTablesIfTemporarySystemTablesRenamed(true, true, tables)
	require.True(t, mustNoTable(newTables, "mysql", "stats_meta"))
	require.True(t, mustNoTable(newTables, "mysql", "user"))
	require.Len(t, newTables, 3)
}

func mustNoTable(tables []*metautil.Table, dbName, tableName string) bool {
	for _, table := range tables {
		if table.DB.Name.O == dbName && table.Info.Name.O == tableName {
			return false
		}
	}
	return true
}

func computeIDsHash(ids []int64) [32]byte {
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	h := sha256.New()
	buffer := make([]byte, 8)

	for _, id := range ids {
		binary.BigEndian.PutUint64(buffer, uint64(id))
		_, err := h.Write(buffer)
		if err != nil {
			panic(errors.Wrapf(err, "failed to write table ID %d to hash", id))
		}
	}

	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func TestGetMinUserTableID(t *testing.T) {
	minUserTableID := snapclient.GetMinUserTableID([]*metautil.Table{
		generateMetautilTable("mysql", 1),
		generateMetautilTable("__TiDB_BR_Temporary_mysql", 2),
		generateMetautilTable("mysql", 4),
		generateMetautilTable("__TiDB_BR_Temporary_mysql", 3),
	})
	require.Equal(t, int64(math.MaxInt64), minUserTableID)
	minUserTableID = snapclient.GetMinUserTableID([]*metautil.Table{
		generateMetautilTable("mysql", 3, 1),
		generateMetautilTable("test", 4, 6),
	})
	require.Equal(t, int64(4), minUserTableID)
	minUserTableID = snapclient.GetMinUserTableID([]*metautil.Table{
		generateMetautilTable("mysql", 4, 1),
		generateMetautilTable("test", 3, 2),
		generateMetautilTable("test2", 5, 6),
	})
	require.Equal(t, int64(2), minUserTableID)
}
