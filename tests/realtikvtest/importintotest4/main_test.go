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

package importintotest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/testutil"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/suite"
	"github.com/tikv/client-go/v2/util"
)

type mockGCSSuite struct {
	suite.Suite

	server  *fakestorage.Server
	store   kv.Storage
	tk      *testkit.TestKit
	taskMgr *storage.TaskManager
	ctx     context.Context
}

var (
	gcsHost = "127.0.0.1"
	gcsPort = uint16(4443)
	// for fake gcs server, we must use this endpoint format
	// NOTE: must end with '/'
	gcsEndpointFormat = "http://%s:%d/storage/v1/"
	gcsEndpoint       = fmt.Sprintf(gcsEndpointFormat, gcsHost, gcsPort)
)

func TestImportInto(t *testing.T) {
	suite.Run(t, &mockGCSSuite{})
}

func (s *mockGCSSuite) SetupSuite() {
	testfailpoint.Enable(s.T(), "github.com/pingcap/tidb/pkg/util/cpu/mockNumCpu", `return(16)`)
	s.Require().True(*realtikvtest.WithRealTiKV)
	testutil.ReduceCheckInterval(s.T())
	// The expired-file cleanup interval is captured when the domain starts.
	originalExpiredFileCleanInterval := scheduler.DefaultExpiredFileCleanInterval
	scheduler.DefaultExpiredFileCleanInterval = 100 * time.Millisecond
	s.T().Cleanup(func() {
		scheduler.DefaultExpiredFileCleanInterval = originalExpiredFileCleanInterval
	})
	var err error
	opt := fakestorage.Options{
		Scheme:     "http",
		Host:       gcsHost,
		Port:       gcsPort,
		PublicHost: gcsHost,
	}
	s.server, err = fakestorage.NewServerWithOptions(opt)
	s.Require().NoError(err)
	s.store = realtikvtest.CreateMockStoreAndSetup(s.T())
	s.tk = testkit.NewTestKit(s.T(), s.store)
	s.tk.MustExec("set global tidb_cloud_storage_allowed_endpoints = '127.0.0.1,0.0.0.0'")

	taskManager, err := storage.GetTaskManager()
	s.NoError(err)
	s.taskMgr = taskManager

	ctx := context.Background()
	ctx = util.WithInternalSourceType(ctx, "taskManager")
	s.ctx = ctx
}

func (s *mockGCSSuite) TearDownSuite() {
	s.server.Stop()
}

func (s *mockGCSSuite) cleanupSysTables() {
	s.tk.MustExec("delete from mysql.tidb_import_jobs")
	s.tk.MustExec("delete from mysql.tidb_global_task")
	s.tk.MustExec("delete from mysql.tidb_background_subtask")
}

func (s *mockGCSSuite) prepareAndUseDB(db string) {
	s.tk.MustExec("drop database if exists " + db)
	s.tk.MustExec("create database " + db)
	s.tk.MustExec("use " + db)
}

func init() {
	realtikvtest.UpdateTiDBConfig()
}

func TestMain(m *testing.M) {
	realtikvtest.RunTestMain(m)
}
