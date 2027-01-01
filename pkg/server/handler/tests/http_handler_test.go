// Copyright 2018 PingCAP, Inc.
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

package tests

import (
	"bytes"
	"cmp"
	"context"
	crand "crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/executor/mppcoordmanager"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	server2 "github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/server/handler"
	"github.com/pingcap/tidb/pkg/server/handler/optimizor"
	"github.com/pingcap/tidb/pkg/server/handler/tikvhandler"
	"github.com/pingcap/tidb/pkg/server/internal/testserverclient"
	"github.com/pingcap/tidb/pkg/server/internal/testutil"
	"github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/helper"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/store/mockstore/teststore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"go.etcd.io/etcd/tests/v3/integration"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type basicHTTPHandlerTestSuite struct {
	*testserverclient.TestServerClient
	server  *server2.Server
	store   kv.Storage
	domain  *domain.Domain
	tidbdrv *server2.TiDBDriver
	sh      *optimizor.StatsHandler
}

func createBasicHTTPHandlerTestSuite() *basicHTTPHandlerTestSuite {
	ts := &basicHTTPHandlerTestSuite{}
	ts.TestServerClient = testserverclient.NewTestServerClient()
	return ts
}

func TestRegionIndexRange(t *testing.T) {
	sTableID := int64(3)
	sIndex := int64(11)
	eTableID := int64(9)
	recordID := int64(133)
	indexValues := []types.Datum{
		types.NewIntDatum(100),
		types.NewBytesDatum([]byte("foobar")),
		types.NewFloat64Datum(-100.25),
	}
	expectIndexValues := make([]string, 0, len(indexValues))
	for _, v := range indexValues {
		str, err := v.ToString()
		if err != nil {
			str = fmt.Sprintf("%d-%v", v.Kind(), v.GetValue())
		}
		expectIndexValues = append(expectIndexValues, str)
	}
	encodedValue, err := codec.EncodeKey(stmtctx.NewStmtCtxWithTimeZone(time.Local).TimeZone(), nil, indexValues...)
	require.NoError(t, err)

	startKey := tablecodec.EncodeIndexSeekKey(sTableID, sIndex, encodedValue)
	recordPrefix := tablecodec.GenTableRecordPrefix(eTableID)
	endKey := tablecodec.EncodeRecordKey(recordPrefix, kv.IntHandle(recordID))

	region := &tikv.KeyLocation{
		Region:   tikv.RegionVerID{},
		StartKey: startKey,
		EndKey:   endKey,
	}
	r, err := helper.NewRegionFrameRange(region)
	require.NoError(t, err)
	require.Equal(t, sIndex, r.First.IndexID)
	require.False(t, r.First.IsRecord)
	require.Equal(t, int64(0), r.First.RecordID)
	require.Equal(t, expectIndexValues, r.First.IndexValues)
	require.Equal(t, recordID, r.Last.RecordID)
	require.Nil(t, r.Last.IndexValues)

	testCases := []struct {
		tableID int64
		indexID int64
		isCover bool
	}{
		{2, 0, false},
		{3, 0, true},
		{9, 0, true},
		{10, 0, false},
		{2, 10, false},
		{3, 10, false},
		{3, 11, true},
		{3, 20, true},
		{9, 10, true},
		{10, 1, false},
	}
	for _, c := range testCases {
		var f *helper.FrameItem
		if c.indexID == 0 {
			f = r.GetRecordFrame(c.tableID, "", "", false)
		} else {
			f = r.GetIndexFrame(c.tableID, c.indexID, "", "", "")
		}
		if c.isCover {
			require.NotNil(t, f)
		} else {
			require.Nil(t, f)
		}
	}
}

func TestRegionCommonHandleRange(t *testing.T) {
	sTableID := int64(3)
	indexValues := []types.Datum{
		types.NewIntDatum(100),
		types.NewBytesDatum([]byte("foobar")),
		types.NewFloat64Datum(-100.25),
	}
	expectIndexValues := make([]string, 0, len(indexValues))
	for _, v := range indexValues {
		str, err := v.ToString()
		if err != nil {
			str = fmt.Sprintf("%d-%v", v.Kind(), v.GetValue())
		}
		expectIndexValues = append(expectIndexValues, str)
	}
	encodedValue, err := codec.EncodeKey(stmtctx.NewStmtCtxWithTimeZone(time.Local).TimeZone(), nil, indexValues...)
	require.NoError(t, err)

	startKey := tablecodec.EncodeRowKey(sTableID, encodedValue)

	region := &tikv.KeyLocation{
		Region:   tikv.RegionVerID{},
		StartKey: startKey,
		EndKey:   nil,
	}
	r, err := helper.NewRegionFrameRange(region)
	require.NoError(t, err)
	require.True(t, r.First.IsRecord)
	require.Equal(t, int64(0), r.First.RecordID)
	require.Equal(t, expectIndexValues, r.First.IndexValues)
	require.Equal(t, "PRIMARY", r.First.IndexName)
	require.Equal(t, int64(0), r.Last.RecordID)
	require.Nil(t, r.Last.IndexValues)
}

func TestRegionIndexRangeWithEndNoLimit(t *testing.T) {
	sTableID := int64(15)
	startKey := tablecodec.GenTableRecordPrefix(sTableID)
	endKey := []byte("z_aaaaafdfd")
	region := &tikv.KeyLocation{
		Region:   tikv.RegionVerID{},
		StartKey: startKey,
		EndKey:   endKey,
	}
	r, err := helper.NewRegionFrameRange(region)
	require.NoError(t, err)
	require.True(t, r.First.IsRecord)
	require.True(t, r.Last.IsRecord)
	require.NotNil(t, r.GetRecordFrame(300, "", "", false))
	require.NotNil(t, r.GetIndexFrame(200, 100, "", "", ""))
}

func TestRegionIndexRangeWithStartNoLimit(t *testing.T) {
	eTableID := int64(9)
	startKey := []byte("m_aaaaafdfd")
	endKey := tablecodec.GenTableRecordPrefix(eTableID)
	region := &tikv.KeyLocation{
		Region:   tikv.RegionVerID{},
		StartKey: startKey,
		EndKey:   endKey,
	}
	r, err := helper.NewRegionFrameRange(region)
	require.NoError(t, err)
	require.False(t, r.First.IsRecord)
	require.True(t, r.Last.IsRecord)
	require.NotNil(t, r.GetRecordFrame(3, "", "", false))
	require.NotNil(t, r.GetIndexFrame(8, 1, "", "", ""))
}

func TestRegionsAPI(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	ts.prepareData(t)
	resp, err := ts.FetchStatus("/tables/tidb/t/regions")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	decoder := json.NewDecoder(resp.Body)

	var data tikvhandler.TableRegions
	err = decoder.Decode(&data)
	require.NoError(t, err)
	require.True(t, len(data.RecordRegions) > 0)

	// list region
	for _, region := range data.RecordRegions {
		require.True(t, ts.regionContainsTable(t, region.ID, data.TableID))
	}
}

func TestRegionsAPIForClusterIndex(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	ts.prepareData(t)
	resp, err := ts.FetchStatus("/tables/tidb/t/regions")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	decoder := json.NewDecoder(resp.Body)
	var data tikvhandler.TableRegions
	err = decoder.Decode(&data)
	require.NoError(t, err)
	require.True(t, len(data.RecordRegions) > 0)
	// list region
	for _, region := range data.RecordRegions {
		resp, err := ts.FetchStatus(fmt.Sprintf("/regions/%d", region.ID))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		decoder := json.NewDecoder(resp.Body)
		var data tikvhandler.RegionDetail
		err = decoder.Decode(&data)
		require.NoError(t, err)
		frameCnt := 0
		for _, f := range data.Frames {
			if f.DBName == "tidb" && f.TableName == "t" {
				frameCnt++
			}
		}
		// frameCnt = clustered primary key + secondary index(idx) = 2.
		require.Equal(t, 2, frameCnt)
		require.NoError(t, resp.Body.Close())
	}
}

func TestRangesAPI(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	ts.prepareData(t)
	resp, err := ts.FetchStatus("/tables/tidb/t/ranges")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	decoder := json.NewDecoder(resp.Body)

	var data tikvhandler.TableRanges
	err = decoder.Decode(&data)
	require.NoError(t, err)
	require.Equal(t, "t", data.TableName)
	require.Equal(t, 2, len(data.Indices))
	_, ok := data.Indices["PRIMARY"]
	require.True(t, ok)
	_, ok = data.Indices["idx"]
	require.True(t, ok)
}

func (ts *basicHTTPHandlerTestSuite) regionContainsTable(t *testing.T, regionID uint64, tableID int64) bool {
	resp, err := ts.FetchStatus(fmt.Sprintf("/regions/%d", regionID))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	decoder := json.NewDecoder(resp.Body)
	var data tikvhandler.RegionDetail
	err = decoder.Decode(&data)
	require.NoError(t, err)
	for _, index := range data.Frames {
		if index.TableID == tableID {
			return true
		}
	}
	return false
}

func TestListTableRegions(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	ts.prepareData(t)
	// Test list table regions with error
	resp, err := ts.FetchStatus("/tables/fdsfds/aaa/regions")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/tables/tidb/pt/regions")
	require.NoError(t, err)

	var data []*tikvhandler.TableRegions
	dec := json.NewDecoder(resp.Body)
	err = dec.Decode(&data)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	region := data[1]
	resp, err = ts.FetchStatus(fmt.Sprintf("/regions/%d", region.TableID))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
}

func TestListTableRanges(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	ts.prepareData(t)
	// Test list table regions with error
	resp, err := ts.FetchStatus("/tables/fdsfds/aaa/ranges")
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	resp, err = ts.FetchStatus("/tables/tidb/pt/ranges")
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()

	var data []*tikvhandler.TableRanges
	dec := json.NewDecoder(resp.Body)
	err = dec.Decode(&data)
	require.NoError(t, err)
	require.Equal(t, 3, len(data))
	for i, partition := range data {
		require.Equal(t, fmt.Sprintf("p%d", i), partition.TableName)
	}
}

func TestGetRegionByIDWithError(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	resp, err := ts.FetchStatus("/regions/xxx")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	defer func() { require.NoError(t, resp.Body.Close()) }()
}

func (ts *basicHTTPHandlerTestSuite) startServer(t *testing.T, storeOpts ...mockstore.MockTiKVStoreOption) {
	var err error
	ts.store, err = teststore.NewMockStoreWithoutBootstrap(storeOpts...)
	require.NoError(t, err)
	ts.domain, err = session.BootstrapSession(ts.store)
	require.NoError(t, err)
	ts.tidbdrv = server2.NewTiDBDriver(ts.store)

	cfg := util.NewTestConfig()
	cfg.Store = config.StoreTypeTiKV
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	cfg.Status.ReportStatus = true
	server2.RunInGoTestChan = make(chan struct{})
	server, err := server2.NewServer(cfg, ts.tidbdrv)
	require.NoError(t, err)
	ts.server = server
	ts.server.SetDomain(ts.domain)
	go func() {
		err := server.Run(ts.domain)
		require.NoError(t, err)
	}()
	<-server2.RunInGoTestChan
	ts.Port = testutil.GetPortFromTCPAddr(server.ListenAddr())
	ts.StatusPort = testutil.GetPortFromTCPAddr(server.StatusListenerAddr())
	ts.WaitUntilServerCanConnect()

	do, err := session.GetDomain(ts.store)
	require.NoError(t, err)
	ts.sh = optimizor.NewStatsHandler(do)
}

func (ts *basicHTTPHandlerTestSuite) startServerWithConfig(t *testing.T, cfg *config.Config) {
	var err error
	ts.store, err = mockstore.NewMockStore()
	require.NoError(t, err)
	ts.domain, err = session.BootstrapSession(ts.store)
	require.NoError(t, err)
	ts.tidbdrv = server2.NewTiDBDriver(ts.store)

	server2.RunInGoTestChan = make(chan struct{})
	server, err := server2.NewServer(cfg, ts.tidbdrv)
	require.NoError(t, err)
	ts.server = server
	ts.server.SetDomain(ts.domain)
	go func() {
		err := server.Run(ts.domain)
		require.NoError(t, err)
	}()
	<-server2.RunInGoTestChan
	ts.Port = testutil.GetPortFromTCPAddr(server.ListenAddr())
	ts.StatusPort = testutil.GetPortFromTCPAddr(server.StatusListenerAddr())
	ts.WaitUntilServerCanConnect()

	do, err := session.GetDomain(ts.store)
	require.NoError(t, err)
	ts.sh = optimizor.NewStatsHandler(do)
}

func (ts *basicHTTPHandlerTestSuite) stopServer(t *testing.T) {
	if ts.server != nil {
		ts.server.Close()
	}
	if ts.domain != nil {
		ts.domain.Close()
	}
	if ts.store != nil {
		require.NoError(t, ts.store.Close())
	}
}

func (ts *basicHTTPHandlerTestSuite) prepareData(t *testing.T) {
	db, err := sql.Open("mysql", ts.GetDSN())
	require.NoError(t, err)
	defer func() {
		err := db.Close()
		require.NoError(t, err)
	}()
	dbt := testkit.NewDBTestKit(t, db)

	dbt.MustExec("create database tidb;")
	dbt.MustExec("use tidb;")
	dbt.MustExec("create table tidb.test (a int auto_increment primary key, b varchar(20));")
	dbt.MustExec("insert tidb.test values (1, 1);")
	txn1, err := dbt.GetDB().Begin()
	require.NoError(t, err)
	_, err = txn1.Exec("update tidb.test set b = b + 1 where a = 1;")
	require.NoError(t, err)
	_, err = txn1.Exec("insert tidb.test values (2, 2);")
	require.NoError(t, err)
	_, err = txn1.Exec("insert tidb.test (a) values (3);")
	require.NoError(t, err)
	_, err = txn1.Exec("insert tidb.test values (4, '');")
	require.NoError(t, err)
	err = txn1.Commit()
	require.NoError(t, err)
	dbt.MustExec("alter table tidb.test add index idx1 (a, b);")
	dbt.MustExec("alter table tidb.test drop index idx1;")
	dbt.MustExec("alter table tidb.test add index idx1 (a, b);")
	dbt.MustExec("alter table tidb.test add unique index idx2 (a, b);")

	dbt.MustExec(`create table tidb.pt (a int primary key, b varchar(20), key idx(a, b))
partition by range (a)
(partition p0 values less than (256),
 partition p1 values less than (512),
 partition p2 values less than (1024))`)

	txn2, err := dbt.GetDB().Begin()
	require.NoError(t, err)
	_, err = txn2.Exec("insert into tidb.pt values (42, '123')")
	require.NoError(t, err)
	_, err = txn2.Exec("insert into tidb.pt values (256, 'b')")
	require.NoError(t, err)
	_, err = txn2.Exec("insert into tidb.pt values (666, 'def')")
	require.NoError(t, err)
	err = txn2.Commit()
	require.NoError(t, err)
	dbt.MustExec("drop table if exists t")
	dbt.MustExec("create table t (a double, b varchar(20), c int, primary key(a,b) clustered, key idx(c))")
	dbt.MustExec("insert into t values(1.1,'111',1),(2.2,'222',2)")
}

func TestInternalUserAdminAPIMTLS(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask", "return(true)")
	artifacts := generateTLSArtifacts(t)
	startUserAdminMTLSServer := func(t *testing.T) (*basicHTTPHandlerTestSuite, *http.Client, *sql.DB) {
		ts := createBasicHTTPHandlerTestSuite()
		cfg := util.NewTestConfig()
		origCfg := config.GetGlobalConfig()
		config.StoreGlobalConfig(cfg)
		t.Cleanup(func() {
			config.StoreGlobalConfig(origCfg)
		})
		cfg.Store = config.StoreTypeMockTiKV
		cfg.Port = 0
		cfg.Status.StatusPort = 0
		cfg.Status.ReportStatus = true
		cfg.Performance.ForceInitStats = false
		cfg.Security.ClusterSSLCA = artifacts.caCert
		cfg.Security.ClusterSSLCert = artifacts.serverCert
		cfg.Security.ClusterSSLKey = artifacts.serverKey
		cfg.Security.ClusterVerifyCN = []string{"tidb-client"}

		ts.startServerWithConfig(t, cfg)
		t.Cleanup(func() {
			ts.stopServer(t)
		})
		ts.StatusScheme = "https"

		db, err := sql.Open("mysql", ts.GetDSN())
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, db.Close())
		})

		client := newTLSHTTPClient(t, artifacts.caCert, artifacts.clientCert, artifacts.clientKey)
		waitForStatus(t, client, ts.StatusURL("/status"))
		return ts, client, db
	}

	t.Run("forbidden without client cert", func(t *testing.T) {
		statusAPIAuditTestRecorder.Reset()
		cfg := util.NewTestConfig()
		cfg.Store = config.StoreTypeMockTiKV
		cfg.Security.ClusterSSLCA = artifacts.caCert
		cfg.Security.ClusterSSLCert = artifacts.serverCert
		cfg.Security.ClusterSSLKey = artifacts.serverKey

		req := httptest.NewRequest(http.MethodPost, "/internal/v1/users/testuser/reset-password",
			bytes.NewBufferString(`{"new_password":"KXMF*ivNaLWd*oNhKC+REY2+"}`))
		req = mux.SetURLVars(req, map[string]string{"username": "testuser"})
		resp := httptest.NewRecorder()
		handler.NewUserResetPasswordHandler(nil, cfg).ServeHTTP(resp, req)
		require.Equal(t, http.StatusForbidden, resp.Code)

		records := statusAPIAuditTestRecorder.Records()
		require.Len(t, records, 1)
		require.Equal(t, "status-api", records[0].sessionAlias)
		require.Equal(t, extension.StmtError, records[0].tp)
		require.Contains(t, records[0].sql, "ALTER USER")
		require.Contains(t, records[0].sql, "******")
	})

	t.Run("mtls success", func(t *testing.T) {
		statusAPIAuditTestRecorder.Reset()
		ts := createBasicHTTPHandlerTestSuite()
		cfg := util.NewTestConfig()
		origCfg := config.GetGlobalConfig()
		config.StoreGlobalConfig(cfg)
		defer config.StoreGlobalConfig(origCfg)
		cfg.Store = config.StoreTypeMockTiKV
		cfg.Port = 0
		cfg.Status.StatusPort = 0
		cfg.Status.ReportStatus = true
		cfg.Performance.ForceInitStats = false
		cfg.Security.ClusterSSLCA = artifacts.caCert
		cfg.Security.ClusterSSLCert = artifacts.serverCert
		cfg.Security.ClusterSSLKey = artifacts.serverKey
		cfg.Security.ClusterVerifyCN = []string{"tidb-client"}

		ts.startServerWithConfig(t, cfg)
		defer ts.stopServer(t)
		ts.StatusScheme = "https"

		db, err := sql.Open("mysql", ts.GetDSN())
		require.NoError(t, err)
		defer func() { require.NoError(t, db.Close()) }()
		_, err = db.Exec("CREATE ROLE diagnoser_role")
		require.NoError(t, err)

		client := newTLSHTTPClient(t, artifacts.caCert, artifacts.clientCert, artifacts.clientKey)
		waitForStatus(t, client, ts.StatusURL("/status"))

		resp, err := client.Post(ts.StatusURL("/internal/v1/users"),
			"application/json",
			bytes.NewBufferString(`{"username":"testuser","password":"Passw0rd!"}`))
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		resp, err = client.Post(ts.StatusURL("/internal/v1/users/testuser/reset-password"),
			"application/json",
			bytes.NewBufferString(`{"new_password":"KXMF*ivNaLWd*oNhKC+REY2+"}`))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var resetResp struct {
			Status  string `json:"status"`
			Message string `json:"message"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&resetResp))
		require.NoError(t, resp.Body.Close())
		require.Equal(t, "success", resetResp.Status)
		require.Equal(t, "Password reset done.", resetResp.Message)

		userDB, err := sql.Open("mysql", fmt.Sprintf("testuser:%s@tcp(127.0.0.1:%d)/", "KXMF*ivNaLWd*oNhKC+REY2+", ts.Port))
		require.NoError(t, err)
		defer func() { require.NoError(t, userDB.Close()) }()
		require.NoError(t, userDB.Ping())

		resp, err = client.Post(ts.StatusURL("/internal/v1/users/testuser/roles"),
			"application/json",
			bytes.NewBufferString(`{"roles":["diagnoser_role"]}`))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		req, err := http.NewRequest(http.MethodDelete, ts.StatusURL("/internal/v1/users/testuser"), nil)
		require.NoError(t, err)
		resp, err = client.Do(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		records := statusAPIAuditTestRecorder.Records()
		require.Len(t, records, 4)
		require.Equal(t, extension.StmtSuccess, records[0].tp)
		require.Equal(t, extension.StmtSuccess, records[1].tp)
		require.Equal(t, extension.StmtSuccess, records[2].tp)
		require.Equal(t, extension.StmtSuccess, records[3].tp)
		require.Contains(t, records[0].sql, "CREATE USER")
		require.Contains(t, records[0].sql, "******")
		require.NotContains(t, records[0].sql, "Passw0rd!")
		require.Contains(t, records[1].sql, "ALTER USER")
		require.Contains(t, records[1].sql, "******")
		require.NotContains(t, records[1].sql, "KXMF*ivNaLWd*oNhKC+REY2+")
		require.Contains(t, records[2].sql, "GRANT")
		require.Contains(t, records[3].sql, "DROP USER")
		for _, rec := range records {
			// The status listener is wrapped by cmux; the audit record must still carry
			// the verified client certificate identity.
			require.Equal(t, "tidb-client", rec.user)
			require.Equal(t, "SSL/TLS", rec.connType)
		}
	})

	t.Run("invalid create audit does not use synthetic user", func(t *testing.T) {
		statusAPIAuditTestRecorder.Reset()
		ts, client, _ := startUserAdminMTLSServer(t)

		resp, err := client.Post(ts.StatusURL("/internal/v1/users"),
			"application/json",
			bytes.NewBufferString(`{"password":"Passw0rd!"}`))
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		records := statusAPIAuditTestRecorder.Records()
		require.Len(t, records, 1)
		require.Equal(t, extension.StmtError, records[0].tp)
		require.Equal(t, "STATUS API CREATE USER", records[0].sql)
		require.NotContains(t, records[0].sql, "<unknown>")
	})

	t.Run("concurrent delete keeps one login capable user", func(t *testing.T) {
		ts, client, db := startUserAdminMTLSServer(t)
		_, err := db.Exec("CREATE USER 'delete_race_1'@'%' IDENTIFIED BY 'Passw0rd!'")
		require.NoError(t, err)
		_, err = db.Exec("CREATE USER 'delete_race_2'@'%' IDENTIFIED BY 'Passw0rd!'")
		require.NoError(t, err)
		_, err = db.Exec("UPDATE mysql.user SET Account_locked = 'Y' WHERE User NOT IN ('delete_race_1', 'delete_race_2')")
		require.NoError(t, err)

		var loginCapableUsers int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM mysql.user WHERE Account_locked = 'N'").Scan(&loginCapableUsers))
		require.Equal(t, 2, loginCapableUsers)

		start := make(chan struct{})
		type deleteResult struct {
			status int
			err    error
		}
		results := make(chan deleteResult, 2)
		deleteUser := func(username string) {
			<-start
			req, err := http.NewRequest(http.MethodDelete, ts.StatusURL("/internal/v1/users/"+username), nil)
			if err != nil {
				results <- deleteResult{err: err}
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				results <- deleteResult{err: err}
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			err = resp.Body.Close()
			results <- deleteResult{status: resp.StatusCode, err: err}
		}

		go deleteUser("delete_race_1")
		go deleteUser("delete_race_2")
		close(start)

		r1, r2 := <-results, <-results
		require.NoError(t, r1.err)
		require.NoError(t, r2.err)
		require.ElementsMatch(t, []int{http.StatusNoContent, http.StatusConflict}, []int{r1.status, r2.status})
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM mysql.user WHERE Account_locked = 'N'").Scan(&loginCapableUsers))
		require.Equal(t, 1, loginCapableUsers)
	})

	t.Run("delete does not conflict with user advisory lock", func(t *testing.T) {
		ts, client, db := startUserAdminMTLSServer(t)
		_, err := db.Exec("CREATE USER 'advisory_lock_target'@'%' IDENTIFIED BY 'Passw0rd!'")
		require.NoError(t, err)

		conn, err := db.Conn(context.Background())
		require.NoError(t, err)
		defer func() {
			_, _ = conn.ExecContext(context.Background(), "SELECT RELEASE_LOCK('tidb_status_api_user_admin_delete')")
			require.NoError(t, conn.Close())
		}()

		var locked int
		require.NoError(t, conn.QueryRowContext(context.Background(), "SELECT GET_LOCK('tidb_status_api_user_admin_delete', 0)").Scan(&locked))
		require.Equal(t, 1, locked)

		req, err := http.NewRequest(http.MethodDelete, ts.StatusURL("/internal/v1/users/advisory_lock_target"), nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusNoContent, resp.StatusCode)

		var remaining int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM mysql.user WHERE User = 'advisory_lock_target' AND Host = '%'").Scan(&remaining))
		require.Equal(t, 0, remaining)
		var lockRowCount int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM mysql.tidb WHERE VARIABLE_NAME = 'tidb_status_api_user_admin_delete'").Scan(&lockRowCount))
		require.Equal(t, 0, lockRowCount)

		// Repeat DELETE while the SQL advisory lock is still held to confirm the internal lock was released.
		req2, err := http.NewRequest(http.MethodDelete, ts.StatusURL("/internal/v1/users/advisory_lock_target"), nil)
		require.NoError(t, err)
		resp2, err := client.Do(req2)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp2.Body)
		require.NoError(t, resp2.Body.Close())
		require.Equal(t, http.StatusNoContent, resp2.StatusCode)
	})

	t.Run("delete lock contention returns conflict and canceled context returns internal error", func(t *testing.T) {
		ts, client, db := startUserAdminMTLSServer(t)
		_, err := db.Exec("CREATE USER 'lock_error_target'@'%' IDENTIFIED BY 'Passw0rd!'")
		require.NoError(t, err)

		// Hold the internal lock row in an uncommitted pessimistic transaction so DELETE times out with 409 Conflict.
		conn, err := db.Conn(context.Background())
		require.NoError(t, err)
		defer func() {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
			require.NoError(t, conn.Close())
		}()
		_, err = conn.ExecContext(context.Background(), "BEGIN PESSIMISTIC")
		require.NoError(t, err)
		_, err = conn.ExecContext(context.Background(), "INSERT INTO mysql.tidb (VARIABLE_NAME, VARIABLE_VALUE) VALUES ('tidb_status_api_user_admin_delete', '')")
		require.NoError(t, err)

		req, err := http.NewRequest(http.MethodDelete, ts.StatusURL("/internal/v1/users/lock_error_target"), nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusConflict, resp.StatusCode)

		_, err = conn.ExecContext(context.Background(), "ROLLBACK")
		require.NoError(t, err)

		// Non-contention errors (such as a canceled context) return 500 Internal Server Error.
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		h := handler.NewUserDeleteHandler(ts.store, config.GetGlobalConfig())
		canceledReq := httptest.NewRequest(http.MethodDelete, "/internal/v1/users/lock_error_target", nil).WithContext(canceledCtx)
		canceledReq = mux.SetURLVars(canceledReq, map[string]string{"username": "lock_error_target"})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, canceledReq)
		require.Equal(t, http.StatusInternalServerError, rec.Code)

		var remaining int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM mysql.user WHERE User = 'lock_error_target' AND Host = '%'").Scan(&remaining))
		require.Equal(t, 1, remaining)
	})

	t.Run("only default host is managed", func(t *testing.T) {
		ts, client, db := startUserAdminMTLSServer(t)
		_, err := db.Exec("CREATE USER 'hostscope'@'127.0.0.1' IDENTIFIED BY 'LocalPassw0rd!'")
		require.NoError(t, err)

		var localAuthStringBefore string
		require.NoError(t, db.QueryRow("SELECT authentication_string FROM mysql.user WHERE User = 'hostscope' AND Host = '127.0.0.1'").Scan(&localAuthStringBefore))

		resp, err := client.Post(ts.StatusURL("/internal/v1/users"),
			"application/json",
			bytes.NewBufferString(`{"username":"hostscope","password":"ApiPassw0rd!"}`))
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		resp, err = client.Post(ts.StatusURL("/internal/v1/users/hostscope/reset-password"),
			"application/json",
			bytes.NewBufferString(`{"new_password":"NewApiPassw0rd!"}`))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		var localAuthStringAfter string
		require.NoError(t, db.QueryRow("SELECT authentication_string FROM mysql.user WHERE User = 'hostscope' AND Host = '127.0.0.1'").Scan(&localAuthStringAfter))
		require.Equal(t, localAuthStringBefore, localAuthStringAfter)

		req, err := http.NewRequest(http.MethodDelete, ts.StatusURL("/internal/v1/users/hostscope"), nil)
		require.NoError(t, err)
		resp, err = client.Do(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		var defaultHostCount int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM mysql.user WHERE User = 'hostscope' AND Host = '%'").Scan(&defaultHostCount))
		require.Equal(t, 0, defaultHostCount)

		var localHostCount int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM mysql.user WHERE User = 'hostscope' AND Host = '127.0.0.1'").Scan(&localHostCount))
		require.Equal(t, 1, localHostCount)
	})
}

type tlsArtifacts struct {
	caCert     string
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
}

func generateTLSArtifacts(t *testing.T) tlsArtifacts {
	dir := t.TempDir()
	caKeyPath := filepath.Join(dir, "ca-key.pem")
	caCertPath := filepath.Join(dir, "ca-cert.pem")
	serverKeyPath := filepath.Join(dir, "server-key.pem")
	serverCertPath := filepath.Join(dir, "server-cert.pem")
	clientKeyPath := filepath.Join(dir, "client-key.pem")
	clientCertPath := filepath.Join(dir, "client-cert.pem")

	caCert, caKey := generateTestCert(t, 1, "tidb-ca", nil, nil, caKeyPath, caCertPath)
	generateTestCert(t, 2, "localhost", caCert, caKey, serverKeyPath, serverCertPath, func(c *x509.Certificate) {
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		c.DNSNames = []string{"localhost"}
	})
	generateTestCert(t, 3, "tidb-client", caCert, caKey, clientKeyPath, clientCertPath, func(c *x509.Certificate) {
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	})

	return tlsArtifacts{
		caCert:     caCertPath,
		serverCert: serverCertPath,
		serverKey:  serverKeyPath,
		clientCert: clientCertPath,
		clientKey:  clientKeyPath,
	}
}

func generateTestCert(
	t *testing.T,
	serial int64,
	commonName string,
	parentCert *x509.Certificate,
	parentKey *rsa.PrivateKey,
	keyPath string,
	certPath string,
	opts ...func(*x509.Certificate),
) (*x509.Certificate, *rsa.PrivateKey) {
	privateKey, err := rsa.GenerateKey(crand.Reader, 1024)
	require.NoError(t, err)

	now := time.Now().UTC()
	template := x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: commonName},
		DNSNames:              []string{commonName},
		NotBefore:             now.Add(-10 * time.Minute),
		NotAfter:              now.Add(2 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	for _, opt := range opts {
		opt(&template)
	}

	if parentCert == nil || parentKey == nil {
		template.IsCA = true
		template.KeyUsage |= x509.KeyUsageCertSign
		parentCert = &template
		parentKey = privateKey
	}

	derBytes, err := x509.CreateCertificate(crand.Reader, &template, parentCert, &privateKey.PublicKey, parentKey)
	require.NoError(t, err)

	cert, err := x509.ParseCertificate(derBytes)
	require.NoError(t, err)

	certOut, err := os.Create(certPath)
	require.NoError(t, err)
	err = pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
	require.NoError(t, err)
	require.NoError(t, certOut.Close())

	keyOut, err := os.OpenFile(keyPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	require.NoError(t, err)
	err = pem.Encode(keyOut, &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(privateKey)})
	require.NoError(t, err)
	require.NoError(t, keyOut.Close())

	return cert, privateKey
}

func newTLSHTTPClient(t *testing.T, caFile, certFile, keyFile string) *http.Client {
	caBytes, err := os.ReadFile(caFile)
	require.NoError(t, err)
	caPool := x509.NewCertPool()
	require.True(t, caPool.AppendCertsFromPEM(caBytes))

	tlsConfig := &tls.Config{
		RootCAs: caPool,
		// Allow test certificates with localhost CN/SAN.
		InsecureSkipVerify: true,
	}
	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		require.NoError(t, err)
		tlsConfig.Certificates = []tls.Certificate{cert}
		tlsConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &cert, nil
		}
	}
	tlsConfig.BuildNameToCertificate()
	return &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: tlsConfig},
	}
}

func waitForStatus(t *testing.T, client *http.Client, url string) {
	for i := 0; i < 100; i++ {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.ReadAll(resp.Body)
			require.NoError(t, resp.Body.Close())
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Fail(t, "status server not ready")
}

func decodeKeyMvcc(closer io.ReadCloser, t *testing.T, valid bool) {
	decoder := json.NewDecoder(closer)
	var data []helper.MvccKV
	err := decoder.Decode(&data)
	require.NoError(t, err)
	if valid {
		require.NotNil(t, data[0].Value.Info)
		require.Greater(t, len(data[0].Value.Info.Writes), 0)
	} else {
		require.Nil(t, data[0].Value.Info.Lock)
		require.Nil(t, data[0].Value.Info.Writes)
		require.Nil(t, data[0].Value.Info.Values)
	}
}

func TestGetTableMVCC(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)

	resp, err := ts.FetchStatus("/mvcc/key/tidb/test/1")
	require.NoError(t, err)
	decoder := json.NewDecoder(resp.Body)
	var data helper.MvccKV
	err = decoder.Decode(&data)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NotNil(t, data.Value)
	info := data.Value.Info
	require.NotNil(t, info)
	require.Greater(t, len(info.Writes), 0)

	// TODO: Unistore will not return Op_Lock.
	// Use this workaround to support two backend, we can remove this hack after deprecated mocktikv.
	var startTs uint64
	for _, w := range info.Writes {
		if w.Type == kvrpcpb.Op_Lock {
			continue
		}
		startTs = w.StartTs
		break
	}

	resp, err = ts.FetchStatus(fmt.Sprintf("/mvcc/txn/%d/tidb/test", startTs))
	require.NoError(t, err)
	var p2 helper.MvccKV
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&p2)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	for i, expect := range info.Values {
		v2 := p2.Value.Info.Values[i].Value
		require.Equal(t, expect.Value, v2)
	}

	hexKey := p2.Key
	if kerneltype.IsNextGen() {
		// EncodeKey(nil) returns the codec's key prefix. We use this to strip the prefix from the hex key.
		keyPrefix := strings.ToUpper(hex.EncodeToString(ts.store.GetCodec().EncodeKey(nil)))
		hexKey = strings.TrimPrefix(hexKey, keyPrefix)
	}
	resp, err = ts.FetchStatus("/mvcc/hex/" + hexKey)
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	var data2 helper.MvccKV
	err = decoder.Decode(&data2)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, data, data2)

	resp, err = ts.FetchStatus("/mvcc/key/tidb/test/1?decode=true")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	var data3 map[string]any
	err = decoder.Decode(&data3)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NotNil(t, data3["key"])
	require.NotNil(t, data3["info"])
	require.NotNil(t, data3["data"])
	require.Nil(t, data3["decode_error"])

	resp, err = ts.FetchStatus("/mvcc/key/tidb/pt(p0)/42?decode=true")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	var data4 map[string]any
	err = decoder.Decode(&data4)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NotNil(t, data4["key"])
	require.NotNil(t, data4["info"])
	require.NotNil(t, data4["data"])
	require.Nil(t, data4["decode_error"])
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/key/tidb/t/42")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, resp.Body.Close())
	resp, err = ts.FetchStatus("/mvcc/key/tidb/t?a=1.1")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, resp.Body.Close())
	resp, err = ts.FetchStatus("/mvcc/key/tidb/t?a=1.1&b=111&decode=1")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	var data5 map[string]any
	err = decoder.Decode(&data5)
	require.NoError(t, err)
	require.NotNil(t, data4["key"])
	require.NotNil(t, data4["info"])
	require.NotNil(t, data4["data"])
	require.Nil(t, data4["decode_error"])
	require.NoError(t, resp.Body.Close())
}

func TestGetMVCCNotFound(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)
	resp, err := ts.FetchStatus("/mvcc/key/tidb/test/1234")
	require.NoError(t, err)
	decoder := json.NewDecoder(resp.Body)
	var data helper.MvccKV
	err = decoder.Decode(&data)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Nil(t, data.Value.Info.Lock)
	require.Nil(t, data.Value.Info.Writes)
	require.Nil(t, data.Value.Info.Values)
}

func TestDecodeColumnValue(t *testing.T) {
	router := mux.NewRouter()
	router.Handle("/tables/{colID}/{colTp}/{colFlag}/{colLen}", tikvhandler.ValueHandler{})

	// column is a structure used for test
	type column struct {
		id int64
		tp *types.FieldType
	}
	// Backfill columns.
	c1 := &column{id: 1, tp: types.NewFieldType(mysql.TypeLonglong)}
	c2 := &column{id: 2, tp: types.NewFieldType(mysql.TypeVarchar)}
	c3 := &column{id: 3, tp: types.NewFieldType(mysql.TypeNewDecimal)}
	c4 := &column{id: 4, tp: types.NewFieldType(mysql.TypeTimestamp)}
	cols := []*column{c1, c2, c3, c4}
	row := make([]types.Datum, len(cols))
	row[0] = types.NewIntDatum(100)
	row[1] = types.NewBytesDatum([]byte("abc"))
	row[2] = types.NewDecimalDatum(types.NewDecFromInt(1))
	row[3] = types.NewTimeDatum(types.NewTime(types.FromGoTime(time.Now()), mysql.TypeTimestamp, 6))

	// Encode the row.
	colIDs := make([]int64, 0, 3)
	for _, col := range cols {
		colIDs = append(colIDs, col.id)
	}
	rd := rowcodec.Encoder{Enable: true}
	sc := stmtctx.NewStmtCtxWithTimeZone(time.UTC)
	bs, err := tablecodec.EncodeRow(sc.TimeZone(), row, colIDs, nil, nil, nil, &rd)
	require.NoError(t, err)
	require.NotNil(t, bs)
	bin := base64.StdEncoding.EncodeToString(bs)

	unitTest := func(col *column) {
		path := fmt.Sprintf("/tables/%d/%v/%d/%d?rowBin=%s", col.id, col.tp.GetType(), col.tp.GetFlag(), col.tp.GetFlen(), bin)
		req := httptest.NewRequest(http.MethodGet, path, nil)
		resp := httptest.NewRecorder()
		router.ServeHTTP(resp, req)
		require.Equalf(t, http.StatusOK, resp.Code, "url: %v", path)
		decoder := json.NewDecoder(resp.Body)
		var data any
		err = decoder.Decode(&data)
		require.NoErrorf(t, err, "url: %v\ndata: %v", path, data)
		colVal, err := types.DatumsToString([]types.Datum{row[col.id-1]}, false)
		require.NoError(t, err)
		require.Equalf(t, colVal, data, "url: %v", path)
	}

	for _, col := range cols {
		unitTest(col)
	}

	// Test bin has `+`.
	// 2018-03-08 16:01:00.315313
	bin = "CAIIyAEIBAIGYWJjCAYGAQCBCAgJsZ+TgISg1M8Z"
	row[3] = types.NewTimeDatum(types.NewTime(types.FromGoTime(time.Date(2018, 3, 8, 16, 1, 0, 315313000, time.UTC)), mysql.TypeTimestamp, 6))
	unitTest(cols[3])

	// Test bin has `/`.
	// 2018-03-08 02:44:46.409199
	bin = "CAIIyAEIBAIGYWJjCAYGAQCBCAgJ7/yY8LKF1M8Z"
	row[3] = types.NewTimeDatum(types.NewTime(types.FromGoTime(time.Date(2018, 3, 8, 2, 44, 46, 409199000, time.UTC)), mysql.TypeTimestamp, 6))
	unitTest(cols[3])
}

func TestGetIndexMVCC(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)

	// tests for normal index key
	resp, err := ts.FetchStatus("/mvcc/index/tidb/test/idx1/1?a=1&b=2")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx2/1?a=1&b=2")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())

	// tests for index key which includes null
	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx1/3?a=3&b")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx2/3?a=3&b")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())

	// tests for index key which includes empty string
	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx1/4?a=4&b=")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx2/3?a=4&b=")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/index/tidb/t/idx?a=1.1&b=111&c=1")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())

	// tests for wrong key
	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx1/5?a=5&b=1")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, false)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx2/5?a=5&b=1")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, false)
	require.NoError(t, resp.Body.Close())

	// tests for missing column value
	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx1/1?a=1")
	require.NoError(t, err)
	decoder := json.NewDecoder(resp.Body)
	var data1 helper.MvccKV
	err = decoder.Decode(&data1)
	require.Error(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/index/tidb/test/idx2/1?a=1")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	var data2 helper.MvccKV
	err = decoder.Decode(&data2)
	require.Error(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/mvcc/index/tidb/pt(p2)/idx/666?a=666&b=def")
	require.NoError(t, err)
	decodeKeyMvcc(resp.Body, t, true)
	require.NoError(t, resp.Body.Close())
}

func TestDeleteKeyHandler(t *testing.T) {
	// on CI env, the store_cache might mark the uni-store as unreachable, and
	// cause the test to fail, so we enable the failpoint to make it always reachable.
	testfailpoint.Enable(t, "tikvclient/injectLiveness", `return("reachable")`)
	ts := createBasicHTTPHandlerTestSuite()
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/server/enableTestAPI", "return")
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)

	ctx := context.Background()
	store := ts.store

	deleteKeyRouter := mux.NewRouter()
	deleteKeyHandler := tikvhandler.NewDeleteKeyHandler(ts.server.NewTikvHandlerTool())
	deleteKeyRouter.Handle("/test/delete/rowkey/{db}/{table}", deleteKeyHandler)
	deleteKeyRouter.Handle("/test/delete/indexkey/{db}/{table}/{index}", deleteKeyHandler)
	postDeleteKey := func(t *testing.T, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp := httptest.NewRecorder()
		deleteKeyRouter.ServeHTTP(resp, req)
		return resp
	}

	t.Run("index", func(t *testing.T) {
		tk := testkit.NewTestKit(t, ts.store)
		tk.MustExec("use tidb")
		tk.MustExec("drop table if exists delete_idx")
		tk.MustExec("create table delete_idx (a int primary key, b int, key idx_ab(a, b))")
		tk.MustExec("insert into delete_idx values (1, 2)")

		tbl, err := ts.domain.InfoSchema().TableByName(ctx, ast.NewCIStr("tidb"), ast.NewCIStr("delete_idx"))
		require.NoError(t, err)

		var idx table.Index
		for _, v := range tbl.Indices() {
			if strings.EqualFold(v.Meta().Name.String(), "idx_ab") {
				idx = v
				break
			}
		}
		require.NotNil(t, idx)

		sc := stmtctx.NewStmtCtxWithTimeZone(time.UTC)
		idxRow := []types.Datum{
			types.NewIntDatum(1),
			types.NewIntDatum(2),
		}
		handle := kv.IntHandle(1)
		encodedKey, _, err := idx.GenIndexKey(sc.ErrCtx(), sc.TimeZone(), idxRow, handle, nil)
		require.NoError(t, err)

		err = kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			txn.SetOption(kv.ResourceGroupTagger, ddlutil.GetInternalResourceGroupTaggerForTopSQL())
			_, err := txn.Get(ctx, encodedKey)
			return err
		})
		require.NoError(t, err)

		resp := postDeleteKey(t, "/test/delete/indexkey/tidb/delete_idx/idx_ab?handle=1&a=1&b=2")
		require.Equal(t, http.StatusOK, resp.Code)

		err = kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			txn.SetOption(kv.ResourceGroupTagger, ddlutil.GetInternalResourceGroupTaggerForTopSQL())
			_, err := txn.Get(ctx, encodedKey)
			return err
		})
		require.True(t, kv.ErrNotExist.Equal(err))

		err = tk.ExecToErr("admin check index tidb.delete_idx idx_ab")
		require.Error(t, err)
		require.ErrorContains(t, err, "data inconsistency")
	})

	t.Run("row", func(t *testing.T) {
		tk := testkit.NewTestKit(t, ts.store)
		tk.MustExec("use tidb")
		tk.MustExec("drop table if exists delete_row")
		tk.MustExec("create table delete_row (a int primary key, b int, key idx_b(b))")
		tk.MustExec("insert into delete_row values (1, 2)")

		tbl, err := ts.domain.InfoSchema().TableByName(ctx, ast.NewCIStr("tidb"), ast.NewCIStr("delete_row"))
		require.NoError(t, err)

		handle := kv.IntHandle(1)
		encodedKey := tablecodec.EncodeRecordKey(tbl.RecordPrefix(), handle)
		err = kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			txn.SetOption(kv.ResourceGroupTagger, ddlutil.GetInternalResourceGroupTaggerForTopSQL())
			_, err := txn.Get(ctx, encodedKey)
			return err
		})
		require.NoError(t, err)

		resp := postDeleteKey(t, "/test/delete/rowkey/tidb/delete_row?handle=1")
		require.Equal(t, http.StatusOK, resp.Code)

		err = kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			txn.SetOption(kv.ResourceGroupTagger, ddlutil.GetInternalResourceGroupTaggerForTopSQL())
			_, err := txn.Get(ctx, encodedKey)
			return err
		})
		require.True(t, kv.ErrNotExist.Equal(err))

		err = tk.ExecToErr("admin check table tidb.delete_row")
		require.Error(t, err)
		require.ErrorContains(t, err, "data inconsistency")
	})
}

func TestGetSettings(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)
	resp, err := ts.FetchStatus("/settings")
	require.NoError(t, err)
	decoder := json.NewDecoder(resp.Body)
	var settings *config.Config
	err = decoder.Decode(&settings)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	var configBytes []byte
	configBytes, err = json.Marshal(config.GetGlobalConfig())
	require.NoError(t, err)
	var settingBytes []byte
	settingBytes, err = json.Marshal(settings)
	require.NoError(t, err)
	require.Equal(t, configBytes, settingBytes)
}

func TestGetSchema(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)
	resp, err := ts.FetchStatus("/schema")
	require.NoError(t, err)
	decoder := json.NewDecoder(resp.Body)
	var dbs []*model.DBInfo
	err = decoder.Decode(&dbs)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	expects := []string{"information_schema", "metrics_schema", "mysql", "performance_schema", "sys", "test", "tidb"}
	names := make([]string, len(dbs))
	for i, v := range dbs {
		names[i] = v.Name.L
	}
	sort.Strings(names)
	require.Equal(t, expects, names)
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	userTbl := external.GetTableByName(t, tk, "mysql", "user")
	resp, err = ts.FetchStatus(fmt.Sprintf("/schema?table_id=%d", userTbl.Meta().ID))
	require.NoError(t, err)
	var ti *model.TableInfo
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&ti)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "user", ti.Name.L)

	resp, err = ts.FetchStatus("/schema?table_id=a")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/schema?table_id=1")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/schema?table_id=-1")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/schema/tidb")
	require.NoError(t, err)
	var lt []*model.TableInfo
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&lt)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Greater(t, len(lt), 2)

	resp, err = ts.FetchStatus("/schema/tidb?id_name_only=true")
	require.NoError(t, err)
	var lti []*model.TableNameInfo
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&lti)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Greater(t, len(lti), 2)

	resp, err = ts.FetchStatus("/schema/abc")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/schema/tidb/test")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&ti)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "test", ti.Name.L)

	resp, err = ts.FetchStatus("/schema/tidb/abc")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus(fmt.Sprintf("/db-table/%d", userTbl.Meta().ID))
	require.NoError(t, err)
	var dbtbl *tikvhandler.DBTableInfo
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&dbtbl)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "user", dbtbl.TableInfo.Name.L)
	require.Equal(t, "mysql", dbtbl.DBInfo.Name.L)
	se, err := session.CreateSession(ts.store)
	require.NoError(t, err)
	require.Equal(t, domain.GetDomain(se.(sessionctx.Context)).InfoSchema().SchemaMetaVersion(), dbtbl.SchemaVersion)

	db, err := sql.Open("mysql", ts.GetDSN())
	require.NoError(t, err)
	defer func() {
		err := db.Close()
		require.NoError(t, err)
	}()
	dbt := testkit.NewDBTestKit(t, db)

	dbt.MustExec("create database if not exists test;")
	dbt.MustExec("use test;")
	dbt.MustExec(` create table t1 (id int KEY)
		partition by range (id) (
		PARTITION p0 VALUES LESS THAN (3),
		PARTITION p1 VALUES LESS THAN (5),
		PARTITION p2 VALUES LESS THAN (7),
		PARTITION p3 VALUES LESS THAN (9))`)
	dbt.MustExec(`CREATE TABLE t2 (c INT)`)

	var simpleTableInfos []*model.TableNameInfo
	resp, err = ts.FetchStatus("/schema/test?id_name_only=true")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&simpleTableInfos)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	slices.SortFunc(simpleTableInfos, func(i, j *model.TableNameInfo) int {
		return strings.Compare(i.Name.L, j.Name.L)
	})
	require.Len(t, simpleTableInfos, 2)
	require.Equal(t, "t1", simpleTableInfos[0].Name.L)
	require.Equal(t, "t2", simpleTableInfos[1].Name.L)
	id1 := simpleTableInfos[0].ID
	id2 := simpleTableInfos[1].ID
	require.NotZero(t, id1)
	require.NotZero(t, id2)

	// check table_ids=... happy path
	ids := strings.Join([]string{strconv.FormatInt(id1, 10), strconv.FormatInt(id2, 10)}, ",")
	resp, err = ts.FetchStatus(fmt.Sprintf("/schema?table_ids=%s", ids))
	require.NoError(t, err)
	var tis map[int]*model.TableInfo
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&tis)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, 2, len(tis))
	require.Equal(t, "t1", tis[int(id1)].Name.L)
	require.Equal(t, "t2", tis[int(id2)].Name.L)

	// check table_ids=... partial missing
	ids = ids + ",99999"
	resp, err = ts.FetchStatus(fmt.Sprintf("/schema?table_ids=%s", ids))
	require.NoError(t, err)
	clear(tis)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&tis)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, 2, len(tis))
	require.Equal(t, "t1", tis[int(id1)].Name.L)
	require.Equal(t, "t2", tis[int(id2)].Name.L)

	// check wrong format in table_ids
	ids = ids + ",abc"
	resp, err = ts.FetchStatus(fmt.Sprintf("/schema?table_ids=%s", ids))
	require.NoError(t, err)
	clear(tis)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&tis)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, 2, len(tis))
	require.Equal(t, "t1", tis[int(id1)].Name.L)
	require.Equal(t, "t2", tis[int(id2)].Name.L)

	resp, err = ts.FetchStatus("/schema/test/t1")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&ti)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "t1", ti.Name.L)

	resp, err = ts.FetchStatus(fmt.Sprintf("/db-table/%v", ti.GetPartitionInfo().Definitions[0].ID))
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&dbtbl)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "t1", dbtbl.TableInfo.Name.L)
	require.Equal(t, "test", dbtbl.DBInfo.Name.L)
	require.Equal(t, ti, dbtbl.TableInfo)

	resp, err = ts.FetchStatus(fmt.Sprintf("/schema?table_id=%v", ti.GetPartitionInfo().Definitions[0].ID))
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&ti)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "t1", ti.Name.L)
	require.Equal(t, ti, ti)
}

func TestAllHistory(t *testing.T) {
	// TestGetSchema will set schema lease to -1, while this test needs a valid
	// schema lease.
	vardef.SetStatsLease(time.Second)
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)
	resp, err := ts.FetchStatus("/ddl/history/?limit=3")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	resp, err = ts.FetchStatus("/ddl/history/?limit=-1")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/ddl/history")
	require.NoError(t, err)
	decoder := json.NewDecoder(resp.Body)

	var jobs []*model.Job
	s, _ := session.CreateSession(ts.server.NewTikvHandlerTool().Store.(kv.Storage))
	defer s.Close()
	store := domain.GetDomain(s.(sessionctx.Context)).Store()
	txn, _ := store.Begin()
	txnMeta := meta.NewMutator(txn)
	data, err := ddl.GetAllHistoryDDLJobs(txnMeta)
	require.NoError(t, err)
	err = decoder.Decode(&jobs)
	require.True(t, len(jobs) < ddl.DefNumGetDDLHistoryJobs)
	// sort job.
	slices.SortFunc(jobs, func(i, j *model.Job) int {
		return cmp.Compare(i.ID, j.ID)
	})

	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, len(data), len(jobs))
	for i := range data {
		// For the jobs that have arguments(job.Args) for GC delete range,
		// the RawArgs should be the same after filtering the spaces.
		data[i].RawArgs = filterSpaces(data[i].RawArgs)
		jobs[i].RawArgs = filterSpaces(jobs[i].RawArgs)
		require.Equal(t, data[i], jobs[i], i)
	}

	// Cover the start_job_id parameter.
	resp, err = ts.FetchStatus("/ddl/history?start_job_id=41")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.FetchStatus("/ddl/history?start_job_id=41&limit=3")
	require.NoError(t, err)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&jobs)
	require.NoError(t, err)

	// The result is in descending order
	lastID := int64(42)
	for _, job := range jobs {
		require.Less(t, job.ID, lastID)
		lastID = job.ID
	}
	require.NoError(t, resp.Body.Close())
}

func TestDDLCheckHandler(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("DDL check handler is only available for next-gen kernel")
	}

	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	ts.prepareData(t)
	defer ts.stopServer(t)

	resp, err := ts.FetchStatus("/ddl/check/tidb/test/idx1")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Contains(t, string(body), "only support POST")

	resp, err = ts.PostStatus("/ddl/check/tidb/test/idx_not_exist", "application/json", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decoder := json.NewDecoder(resp.Body)
	var result map[string]any
	err = decoder.Decode(&result)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "failed", result["result"])
	require.NotEmpty(t, result["error"])

	resp, err = ts.PostStatus("/ddl/check/tidb/test/idx1", "application/json", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decoder = json.NewDecoder(resp.Body)
	err = decoder.Decode(&result)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "tidb", result["db"])
	require.Equal(t, "test", result["table"])
	require.Equal(t, "idx1", result["index"])
	require.Equal(t, "admin check index `tidb`.`test` `idx1`", result["check_sql"])
	require.Equal(t, "success", result["result"])
}

func filterSpaces(bs []byte) []byte {
	if len(bs) == 0 {
		return nil
	}
	tmp := bs[:0]
	for _, b := range bs {
		// 0xa is the line feed character.
		// 0xd is the carriage return character.
		// 0x20 is the space character.
		if b != 0xa && b != 0xd && b != 0x20 {
			tmp = append(tmp, b)
		}
	}
	return tmp
}

func TestPprof(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	retryTime := 100
	for range retryTime {
		resp, err := ts.FetchStatus("/debug/pprof/heap")
		if err == nil {
			_, err = io.ReadAll(resp.Body)
			require.NoError(t, err)
			err = resp.Body.Close()
			require.NoError(t, err)
			return
		}
		time.Sleep(time.Millisecond * 10)
	}
	log.Fatal("failed to get profile for %d retries in every 10 ms", zap.Int("retryTime", retryTime))
}

func TestHotRegionInfo(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	resp, err := ts.FetchStatus("/regions/hot")
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestDebugZip(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)
	core, recorded := observer.New(zap.InfoLevel)
	restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{
		Core:  core,
		Level: zap.NewAtomicLevelAt(zap.InfoLevel),
	})
	defer restore()

	resp, err := ts.FetchStatus("/debug/zip?seconds=1")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	b, err := httputil.DumpResponse(resp, true)
	require.NoError(t, err)
	require.Greater(t, len(b), 0)
	require.NoError(t, resp.Body.Close())

	profilingLogs := recorded.FilterMessage("profiling request received").
		FilterField(zap.String("path", "/debug/zip")).
		FilterField(zap.String("seconds", "1"))
	require.Len(t, profilingLogs.All(), 1)
	fields := profilingLogs.All()[0].ContextMap()
	require.Equal(t, http.MethodGet, fields["method"])
	require.NotEmpty(t, fields["remote-addr"])
}

func TestCheckCN(t *testing.T) {
	cfg := &config.Config{Security: config.Security{ClusterVerifyCN: []string{"a ", "b", "c"}}}
	s := server2.NewTestServer(cfg)
	tlsConfig := &tls.Config{}
	s.SetCNChecker(tlsConfig)
	require.NotNil(t, tlsConfig.VerifyPeerCertificate)
	err := tlsConfig.VerifyPeerCertificate(nil, [][]*x509.Certificate{{{Subject: pkix.Name{CommonName: "a"}}}})
	require.NoError(t, err)
	err = tlsConfig.VerifyPeerCertificate(nil, [][]*x509.Certificate{{{Subject: pkix.Name{CommonName: "b"}}}})
	require.NoError(t, err)
	err = tlsConfig.VerifyPeerCertificate(nil, [][]*x509.Certificate{{{Subject: pkix.Name{CommonName: "d"}}}})
	require.Error(t, err)
}

func TestDDLHookHandler(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/server/enableTestAPI", "return")
	ts.startServer(t)
	defer ts.stopServer(t)
	resp, err := ts.FetchStatus("/test/ddl/hook")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	resp, err = ts.PostStatus("/test/ddl/hook", "application/x-www-form-urlencoded", bytes.NewBuffer([]byte(`ddl_hook=ctc_hook`)))
	require.NoError(t, err)
	require.NotNil(t, resp)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "\"success!\"", string(body))
	require.Equal(t, http.StatusOK, resp.StatusCode)

	resp, err = ts.PostStatus("/test/ddl/hook", "application/x-www-form-urlencoded", bytes.NewBuffer([]byte(`ddl_hook=default_hook`)))
	require.NoError(t, err)
	require.NotNil(t, resp)
	body, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "\"success!\"", string(body))
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestWriteDBTablesData(t *testing.T) {
	// No table in a schema.
	info := infoschema.MockInfoSchema([]*model.TableInfo{})
	rc := httptest.NewRecorder()
	tbs, err := info.SchemaTableInfos(context.Background(), ast.NewCIStr("test"))
	require.NoError(t, err)
	require.Equal(t, 0, len(tbs))
	tikvhandler.WriteDBTablesData(rc, tbs)
	var ti []*model.TableInfo
	decoder := json.NewDecoder(rc.Body)
	err = decoder.Decode(&ti)
	require.NoError(t, err)
	require.Equal(t, 0, len(ti))

	// One table in a schema.
	info = infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable()})
	rc = httptest.NewRecorder()
	tbs, err = info.SchemaTableInfos(context.Background(), ast.NewCIStr("test"))
	require.NoError(t, err)
	require.Equal(t, 1, len(tbs))
	tikvhandler.WriteDBTablesData(rc, tbs)
	decoder = json.NewDecoder(rc.Body)
	err = decoder.Decode(&ti)
	require.NoError(t, err)
	require.Equal(t, 1, len(ti))
	require.Equal(t, ti[0].ID, tbs[0].ID)
	require.Equal(t, ti[0].Name.String(), tbs[0].Name.String())

	// Two tables in a schema.
	info = infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable(), coretestsdk.MockUnsignedTable()})
	rc = httptest.NewRecorder()
	tbs, err = info.SchemaTableInfos(context.Background(), ast.NewCIStr("test"))
	require.NoError(t, err)
	require.Equal(t, 2, len(tbs))
	tikvhandler.WriteDBTablesData(rc, tbs)
	decoder = json.NewDecoder(rc.Body)
	err = decoder.Decode(&ti)
	require.NoError(t, err)
	require.Equal(t, 2, len(ti))
	require.Equal(t, ti[0].ID, tbs[0].ID)
	require.Equal(t, ti[1].ID, tbs[1].ID)
	require.Equal(t, ti[0].Name.String(), tbs[0].Name.String())
	require.Equal(t, ti[1].Name.String(), tbs[1].Name.String())
}

func TestSetLabels(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()

	ts.startServer(t)
	defer ts.stopServer(t)

	testUpdateLabels := func(labels, expected map[string]string) {
		buffer := bytes.NewBuffer([]byte{})
		require.Nil(t, json.NewEncoder(buffer).Encode(labels))
		resp, err := ts.PostStatus("/labels", "application/json", buffer)
		require.NoError(t, err)
		require.NotNil(t, resp)
		defer func() {
			require.NoError(t, resp.Body.Close())
		}()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		newLabels := config.GetGlobalConfig().Labels
		require.Equal(t, newLabels, expected)
	}

	labels := map[string]string{
		"zone": "us-west-1",
		"test": "123",
	}
	testUpdateLabels(labels, labels)

	updated := map[string]string{
		"zone": "bj-1",
	}
	labels["zone"] = "bj-1"
	testUpdateLabels(updated, labels)

	// reset the global variable
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Labels = map[string]string{}
	})
}

func TestSetLabelsWithEtcd(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ts.startServer(t)
	defer ts.stopServer(t)

	time.Sleep(time.Second)
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	client := cluster.RandClient()
	infosync.SetEtcdClient(client)
	ts.domain.InfoSyncer().ServerInfoSyncer().Restart(ctx)

	testUpdateLabels := func(labels, expected map[string]string) {
		buffer := bytes.NewBuffer([]byte{})
		require.Nil(t, json.NewEncoder(buffer).Encode(labels))
		resp, err := ts.PostStatus("/labels", "application/json", buffer)
		require.NoError(t, err)
		require.NotNil(t, resp)
		defer func() {
			require.NoError(t, resp.Body.Close())
		}()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		newLabels := config.GetGlobalConfig().Labels
		require.Equal(t, newLabels, expected)
		servers, err := infosync.GetAllServerInfo(ctx)
		require.NoError(t, err)
		for _, server := range servers {
			for k, expectV := range expected {
				v, ok := server.Labels[k]
				require.True(t, ok)
				require.Equal(t, expectV, v)
			}
			return
		}
		require.Fail(t, "no server found")
	}

	labels := map[string]string{
		"zone": "us-west-1",
		"test": "123",
	}
	testUpdateLabels(labels, labels)

	updated := map[string]string{
		"zone": "bj-1",
	}
	labels["zone"] = "bj-1"
	testUpdateLabels(updated, labels)

	// reset the global variable
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Labels = map[string]string{}
	})
}

func TestSetLabelsConcurrentWithGetLabel(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()

	ts.startServer(t)
	defer ts.stopServer(t)

	testUpdateLabels := func() {
		labels := map[string]string{}
		labels["zone"] = fmt.Sprintf("z-%v", rand.Intn(100000))
		buffer := bytes.NewBuffer([]byte{})
		require.Nil(t, json.NewEncoder(buffer).Encode(labels))
		resp, err := ts.PostStatus("/labels", "application/json", buffer)
		require.NoError(t, err)
		require.NotNil(t, resp)
		defer func() {
			require.NoError(t, resp.Body.Close())
		}()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		newLabels := config.GetGlobalConfig().Labels
		require.Equal(t, newLabels, labels)
	}
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				config.GetGlobalConfig().GetTiKVConfig()
			}
		}
	}()
	for range 100 {
		testUpdateLabels()
	}
	close(done)

	// reset the global variable
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Labels = map[string]string{}
	})
}

func TestUpgrade(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t)
	defer ts.stopServer(t)

	resp, err := ts.FetchStatus("/upgrade/start")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	require.NoError(t, err)
	require.NotNil(t, resp)
	// test upgrade start
	resp, err = ts.PostStatus("/upgrade/start", "application/x-www-form-urlencoded", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	b, err := httputil.DumpResponse(resp, true)
	require.NoError(t, err)
	require.Greater(t, len(b), 0)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "\"success!\"", string(body))
	// check the result
	se, err := session.CreateSession(ts.store)
	require.NoError(t, err)
	isUpgrading, err := session.IsUpgradingClusterState(se)
	require.NoError(t, err)
	require.True(t, isUpgrading)

	// Do start upgrade again.
	resp, err = ts.PostStatus("/upgrade/start", "application/x-www-form-urlencoded", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	b, err = httputil.DumpResponse(resp, true)
	require.NoError(t, err)
	require.Greater(t, len(b), 0)
	body, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "\"It's a duplicated operation and the cluster is already in upgrading state.\"", string(body))
	// check the result
	se, err = session.CreateSession(ts.store)
	require.NoError(t, err)
	isUpgrading, err = session.IsUpgradingClusterState(se)
	require.NoError(t, err)
	require.True(t, isUpgrading)

	// test upgrade show
	testUpgradeShow(t, ts)
	// check the cluster state
	se, err = session.CreateSession(ts.store)
	require.NoError(t, err)
	isUpgrading, err = session.IsUpgradingClusterState(se)
	require.NoError(t, err)
	require.True(t, isUpgrading)

	// test upgrade finish
	resp, err = ts.PostStatus("/upgrade/finish", "application/x-www-form-urlencoded", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	b, err = httputil.DumpResponse(resp, true)
	require.NoError(t, err)
	require.Greater(t, len(b), 0)
	body, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "\"success!\"", string(body))
	// check the result
	se, err = session.CreateSession(ts.store)
	require.NoError(t, err)
	isUpgrading, err = session.IsUpgradingClusterState(se)
	require.NoError(t, err)
	require.False(t, isUpgrading)

	// test upgrade show failed
	resp, err = ts.PostStatus("/upgrade/show", "application/x-www-form-urlencoded", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	b, err = httputil.DumpResponse(resp, true)
	require.NoError(t, err)
	require.Greater(t, len(b), 0)
	body, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "\"The cluster state is normal.\"\"success!\"", string(body))

	// Do finish upgrade again.
	resp, err = ts.PostStatus("/upgrade/finish", "application/x-www-form-urlencoded", nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	b, err = httputil.DumpResponse(resp, true)
	require.NoError(t, err)
	require.Greater(t, len(b), 0)
	body, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, "\"It's a duplicated operation and the cluster is already in normal state.\"", string(body))
	// check the result
	se, err = session.CreateSession(ts.store)
	require.NoError(t, err)
	isUpgrading, err = session.IsUpgradingClusterState(se)
	require.NoError(t, err)
	require.False(t, isUpgrading)
}

func testUpgradeShow(t *testing.T, ts *basicHTTPHandlerTestSuite) {
	do, err := session.GetDomain(ts.store)
	require.NoError(t, err)
	ddlID := do.DDL().GetID()
	// check the result for upgrade show
	mockedAllServerInfos := map[string]*serverinfo.ServerInfo{
		"s0": {
			StaticInfo: serverinfo.StaticInfo{
				ID:           ddlID,
				IP:           "127.0.0.1",
				Port:         4000,
				JSONServerID: 0,
				VersionInfo: serverinfo.VersionInfo{
					Version: "ver",
					GitHash: "hash",
				},
			},
		},
		"s2": {
			StaticInfo: serverinfo.StaticInfo{
				ID:           "ID2",
				IP:           "127.0.0.1",
				Port:         4002,
				JSONServerID: 2,
				VersionInfo: serverinfo.VersionInfo{
					Version: "ver2",
					GitHash: "hash2",
				},
			},
		},
		"s1": {
			StaticInfo: serverinfo.StaticInfo{
				ID:           "ID1",
				IP:           "127.0.0.1",
				Port:         4001,
				JSONServerID: 1,
				VersionInfo: serverinfo.VersionInfo{
					Version: "ver",
					GitHash: "hash",
				},
			},
		},
	}
	makeFailpointRes := func(v any) string {
		bytes, err := json.Marshal(v)
		require.NoError(t, err)
		return fmt.Sprintf("return(`%s`)", string(bytes))
	}
	checkSimpleServerInfo := func(sInfo handler.SimpleServerInfo) {
		key := fmt.Sprintf("s%d", sInfo.JSONServerID)
		val, ok := mockedAllServerInfos[key]
		require.True(t, ok)
		require.Equal(t, val.Version, sInfo.Version)
		require.Equal(t, val.GitHash, sInfo.GitHash)
		require.Equal(t, val.IP, sInfo.IP)
		require.Equal(t, val.Port, sInfo.Port)
	}
	checkUpgradeShow := func(serverNum, upgradedPercent, diffInfos int) {
		resp, err := ts.PostStatus("/upgrade/show", "application/x-www-form-urlencoded", nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		b, err := httputil.DumpResponse(resp, true)
		require.NoError(t, err)
		require.Greater(t, len(b), 0)
		decoder := json.NewDecoder(resp.Body)
		clusterInfo := handler.ClusterUpgradeInfo{}
		err = decoder.Decode(&clusterInfo)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, ddlID, clusterInfo.OwnerID)
		require.Equal(t, serverNum, clusterInfo.ServersNum)
		require.Equal(t, upgradedPercent, clusterInfo.UpgradedPercent)
		require.Equal(t, diffInfos, len(clusterInfo.AllServersDiffInfos))
		if diffInfos > 0 {
			require.False(t, clusterInfo.IsAllUpgraded)
			for _, info := range clusterInfo.AllServersDiffInfos {
				checkSimpleServerInfo(info)
			}
		} else {
			require.True(t, clusterInfo.IsAllUpgraded)
		}
	}

	// test upgrade show for 1 server
	checkUpgradeShow(1, 100, 0)
	// test upgrade show for 3 servers
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", makeFailpointRes(mockedAllServerInfos)))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo")
	// test upgrade show again with 3 different version servers
	checkUpgradeShow(3, 33, 3)
	// test upgrade show again with 3 servers of the same version
	mockedAllServerInfos["s2"].Version = mockedAllServerInfos["s0"].Version
	mockedAllServerInfos["s2"].GitHash = mockedAllServerInfos["s0"].GitHash
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", makeFailpointRes(mockedAllServerInfos)))
	checkUpgradeShow(3, 100, 0)
}

func TestIssue52608(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()

	ts.startServer(t)
	defer ts.stopServer(t)
	on, addr := mppcoordmanager.InstanceMPPCoordinatorManager.GetServerAddr()
	require.Equal(t, on, true)
	require.Equal(t, addr[:10], "127.0.0.1:")
}

func TestSetLabelsConcurrentWithStoreTopology(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ts.startServer(t)
	defer ts.stopServer(t)

	time.Sleep(time.Second)
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	client := cluster.RandClient()
	infosync.SetEtcdClient(client)

	ts.domain.InfoSyncer().ServerInfoSyncer().Restart(ctx)
	ts.domain.InfoSyncer().ServerInfoSyncer().RestartTopology(ctx)

	testUpdateLabels := func() {
		labels := map[string]string{}
		labels["zone"] = fmt.Sprintf("z-%v", rand.Intn(100000))
		buffer := bytes.NewBuffer([]byte{})
		require.Nil(t, json.NewEncoder(buffer).Encode(labels))
		resp, err := ts.PostStatus("/labels", "application/json", buffer)
		require.NoError(t, err)
		require.NotNil(t, resp)
		defer func() {
			require.NoError(t, resp.Body.Close())
		}()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		newLabels := config.GetGlobalConfig().Labels
		require.Equal(t, newLabels, labels)
	}
	testStoreTopology := func() {
		require.NoError(t, ts.domain.InfoSyncer().ServerInfoSyncer().StoreTopologyInfo(context.Background()))
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				testStoreTopology()
			}
		}
	}()
	for range 100 {
		testUpdateLabels()
	}
	close(done)
	wg.Wait()

	// reset the global variable
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Labels = map[string]string{}
	})
}

func fetchTiFlashReplicaSummary(t *testing.T, ts *basicHTTPHandlerTestSuite) tikvhandler.FlashReplicaSummary {
	t.Helper()
	return fetchTiFlashReplicaSummaryPath(t, ts, "/tiflash/replica")
}

func fetchTiFlashReplicaSummaryPath(t *testing.T, ts *basicHTTPHandlerTestSuite, path string) tikvhandler.FlashReplicaSummary {
	t.Helper()
	resp, err := ts.FetchStatus(path)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, resp.Body.Close())
	}()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var raw map[string]any
	require.NoError(t, json.Unmarshal(body, &raw))
	_, hasTables := raw["tables"]
	require.False(t, hasTables)
	var summary tikvhandler.FlashReplicaSummary
	require.NoError(t, json.Unmarshal(body, &summary))
	return summary
}

func TestTiFlashReplicaSummary(t *testing.T) {
	ts := createBasicHTTPHandlerTestSuite()
	ts.startServer(t, mockstore.WithMockTiFlash(2))
	defer ts.stopServer(t)

	tk := testkit.NewTestKit(t, ts.store)
	tk.MustExec("use test")
	tk.MustExec("create table t_rep (a int)")
	tk.MustExec(`create table t_part (a int primary key)
partition by range (a)
(partition p0 values less than (256),
 partition p1 values less than (512))`)

	summary := fetchTiFlashReplicaSummary(t, ts)
	require.True(t, summary.CanDisable)
	require.Equal(t, 0, summary.TableCount)
	require.False(t, summary.Reloaded)
	require.Equal(t, "ON", summary.TiDBColumnarStorageEnabled)
	require.Equal(t, config.GetGlobalConfig().CSE.ColumnarStoreType, summary.ColumnarStoreType)
	require.Equal(t, ts.store.GetKeyspace(), summary.Keyspace)
	require.Equal(t, uint32(ts.store.GetCodec().GetKeyspaceID()), summary.KeyspaceID)

	originStoreType := config.GetGlobalConfig().CSE.ColumnarStoreType
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = "columnar"
	})
	defer config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = originStoreType
	})
	summary = fetchTiFlashReplicaSummary(t, ts)
	require.Equal(t, "columnar", summary.ColumnarStoreType)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.CSE.ColumnarStoreType = originStoreType
	})

	tk.MustExec("alter table t_rep set tiflash replica 1")
	summary = fetchTiFlashReplicaSummary(t, ts)
	require.False(t, summary.CanDisable)
	require.Equal(t, 1, summary.TableCount)
	require.False(t, summary.Reloaded)

	summary = fetchTiFlashReplicaSummaryPath(t, ts, "/tiflash/replica?reload=true")
	require.False(t, summary.CanDisable)
	require.Equal(t, 1, summary.TableCount)
	require.True(t, summary.Reloaded)

	tk.MustExec("alter table t_part set tiflash replica 1")
	summary = fetchTiFlashReplicaSummary(t, ts)
	require.False(t, summary.CanDisable)
	require.Equal(t, 2, summary.TableCount)

	tk.MustExec("alter table t_rep set tiflash replica 0")
	summary = fetchTiFlashReplicaSummary(t, ts)
	require.False(t, summary.CanDisable)
	require.Equal(t, 1, summary.TableCount)

	tk.MustExec("alter table t_part set tiflash replica 0")
	summary = fetchTiFlashReplicaSummary(t, ts)
	require.True(t, summary.CanDisable)
	require.Equal(t, 0, summary.TableCount)

	defer func(originGC bool) {
		if originGC {
			ddlutil.EmulatorGCEnable()
		} else {
			ddlutil.EmulatorGCDisable()
		}
	}(ddlutil.IsEmulatorGCEnable())
	ddlutil.EmulatorGCDisable()
	gcTimeFormat := "20060102-15:04:05 -0700 MST"
	timeBeforeDrop := time.Now().Add(0 - 48*60*60*time.Second).Format(gcTimeFormat)
	tk.MustExec(fmt.Sprintf(`INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('tikv_gc_safe_point', '%[1]s', ''),('tikv_gc_enable','true','')
			       ON DUPLICATE KEY UPDATE variable_value = '%[1]s'`, timeBeforeDrop))

	tk.MustExec("alter table t_part set tiflash replica 1")
	tk.MustExec("drop table t_part")
	summary = fetchTiFlashReplicaSummary(t, ts)
	require.True(t, summary.CanDisable)
	require.Equal(t, 0, summary.TableCount)

	resp, err := ts.FetchStatus("/tiflash/replica-deprecated")
	require.NoError(t, err)
	var leftover []tikvhandler.TableFlashReplicaInfo
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&leftover))
	require.NoError(t, resp.Body.Close())
	require.Greater(t, len(leftover), 0)

	tk.MustExec("set global tidb_columnar_storage_enabled = 'OFF'")
	summary = fetchTiFlashReplicaSummary(t, ts)
	require.Equal(t, "OFF", summary.TiDBColumnarStorageEnabled)
	tk.MustExec("set global tidb_columnar_storage_enabled = 'ON'")

	resp, err = ts.PostStatus("/tiflash/replica", "application/json", bytes.NewBuffer([]byte(`{"id":1,"region_count":1,"flash_region_count":1}`)))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)

	resp, err = ts.FetchStatus("/tiflash/replica?reload=maybe")
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed")

	summary = fetchTiFlashReplicaSummary(t, ts)
	require.False(t, summary.Reloaded)
	require.True(t, summary.CanDisable)

	summary = fetchTiFlashReplicaSummaryPath(t, ts, "/tiflash/replica?reload=false")
	require.False(t, summary.Reloaded)

	resp, err = ts.FetchStatus("/tiflash/replica?reload=true")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	var failed tikvhandler.FlashReplicaSummary
	require.Error(t, json.Unmarshal(body, &failed))
}
