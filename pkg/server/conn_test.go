// Copyright 2016 PingCAP, Inc.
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

package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	servererr "github.com/pingcap/tidb/pkg/server/err"
	"github.com/pingcap/tidb/pkg/server/internal/handshake"
	"github.com/pingcap/tidb/pkg/server/internal/packetio"
	"github.com/pingcap/tidb/pkg/server/internal/parse"
	"github.com/pingcap/tidb/pkg/server/internal/testutil"
	serverutil "github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/pingcap/tidb/pkg/util/breakpoint"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/metricsutil"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/pingcap/tidb/pkg/util/sem"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	tlsutil "github.com/pingcap/tidb/pkg/util/tls"
	"github.com/prometheus/client_golang/prometheus"
	promtestutils "github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	tikvutil "github.com/tikv/client-go/v2/util"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestMatchIdentityWithVariantsStarter(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}

	restoreConfig := config.RestoreFunc()
	originalMode := deploymode.Get()
	t.Cleanup(func() {
		restoreConfig()
		require.NoError(t, deploymode.Set(originalMode))
	})
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "SYSTEM"
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create user if not exists `SYSTEM.test_user`@`%`")

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	resp := handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthNativePassword,
		Auth:       []byte{},
	}
	newClientConn := func(user string, connectionID uint64) *clientConn {
		cc := &clientConn{
			connectionID: connectionID,
			alloc:        arena.NewAllocator(1024),
			chunkAlloc:   chunk.NewAllocator(),
			pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
			server:       srv,
			user:         user,
			peerHost:     "localhost",
		}

		se, err := session.CreateSession4Test(store)
		require.NoError(t, err)
		cc.SetCtx(&TiDBContext{
			Session: se,
			stmts:   make(map[int]*TiDBStatement),
		})
		return cc
	}

	cc := newClientConn("test_user", 1)
	_, err = cc.checkAuthPlugin(context.Background(), &resp)
	require.NoError(t, err)
	require.Equal(t, "SYSTEM.test_user", cc.user)

	tk.MustExec("create user if not exists `SYSTEM.keao.yang`@`%`")
	cc = newClientConn("keao.yang", 2)
	_, err = cc.checkAuthPlugin(context.Background(), &resp)
	require.NoError(t, err)
	require.Equal(t, "SYSTEM.keao.yang", cc.user)

	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "OTHER"
	})
	tk.MustExec("create user if not exists `OTHER.test_user`@`%`")
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "SYSTEM"
	})

	cc = newClientConn("OTHER.test_user", 3)
	_, err = cc.checkAuthPlugin(context.Background(), &resp)
	require.True(t, errors.ErrorEqual(err, servererr.ErrUserPrefixMismatch), "%v", err)
}

func TestReadHandshakeGatewayTLSAttrStarter(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}

	restoreConfig := config.RestoreFunc()
	originalMode := deploymode.Get()
	originalSecureTransport := tlsutil.RequireSecureTransport.Load()
	originalEnv := os.Getenv("GATEWAY_SECURECONN_ATTR_KEY")
	t.Cleanup(func() {
		restoreConfig()
		require.NoError(t, deploymode.Set(originalMode))
		tlsutil.RequireSecureTransport.Store(originalSecureTransport)
		if originalEnv == "" {
			require.NoError(t, os.Unsetenv("GATEWAY_SECURECONN_ATTR_KEY"))
		} else {
			require.NoError(t, os.Setenv("GATEWAY_SECURECONN_ATTR_KEY", originalEnv))
		}
	})

	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "ks"
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))
	tlsutil.RequireSecureTransport.Store(true)
	require.NoError(t, os.Setenv("GATEWAY_SECURECONN_ATTR_KEY", "secure_conn"))

	capability := mysql.ClientProtocol41 | mysql.ClientPluginAuth | mysql.ClientConnectAtts
	attrPayload := []byte{
		byte(len("secure_conn")),
	}
	attrPayload = append(attrPayload, "secure_conn"...)
	attrValue := `{"CipherSuite":4865,"Version":771}`
	attrPayload = append(attrPayload, byte(len(attrValue)))
	attrPayload = append(attrPayload, attrValue...)
	data := buildHandshakeResponsePacket(capability, attrPayload, nil)
	packet := append([]byte{byte(len(data)), byte(len(data) >> 8), byte(len(data) >> 16), 0}, data...)

	brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: *bytes.NewBuffer(packet)})
	pkt := packetio.New(brc)
	pkt.SetBufWriter(bufio.NewWriter(bytes.NewBuffer(nil)))

	store := testkit.CreateMockStore(t)
	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		server:       srv,
		pkt:          pkt,
		bufReadConn:  brc,
		collation:    mysql.DefaultCollationID,
		capability:   defaultCapability,
		peerHost:     "127.0.0.1",
		peerPort:     "4000",
		serverHost:   "127.0.0.1",
	}
	ctx, err := srv.driver.OpenCtx(cc.connectionID, cc.capability, cc.collation, "", nil, nil)
	require.NoError(t, err)
	cc.SetCtx(ctx)

	err = cc.readOptionalSSLRequestAndHandshakeResponse(context.Background())
	require.Error(t, err)
	require.False(t, errors.ErrorEqual(err, servererr.ErrSecureTransportRequired))
	require.NotNil(t, cc.tlsConnState)
	require.Equal(t, uint16(771), cc.tlsConnState.Version)
	require.Equal(t, uint16(4865), cc.tlsConnState.CipherSuite)

	connInfo := cc.connectInfo()
	require.Equal(t, variable.ConnTypeTLS, connInfo.ConnectionType)
	require.Equal(t, "TLSv1.2", connInfo.SSLVersion)

	ctx.SetProcessInfo("", time.Now(), mysql.ComSleep, 0)
	srv.rwlock.Lock()
	srv.clients[cc.connectionID] = cc
	srv.rwlock.Unlock()
	statusVars := srv.GetStatusVars()
	require.Equal(t, tlsutil.CipherSuiteName(cc.tlsConnState.CipherSuite), statusVars[cc.connectionID]["Ssl_cipher"])
	require.Equal(t, tlsutil.VersionName(cc.tlsConnState.Version), statusVars[cc.connectionID]["Ssl_version"])

	tlsVersion := tlsutil.VersionName(cc.tlsConnState.Version)
	tlsCipher := tlsutil.CipherSuiteName(cc.tlsConnState.CipherSuite)
	versionBefore := promtestutils.ToFloat64(metrics.TLSVersion.WithLabelValues(tlsVersion))
	cipherBefore := promtestutils.ToFloat64(metrics.TLSCipher.WithLabelValues(tlsCipher))
	cc.addConnMetrics()
	require.Equal(t, versionBefore+1, promtestutils.ToFloat64(metrics.TLSVersion.WithLabelValues(tlsVersion)))
	require.Equal(t, cipherBefore+1, promtestutils.ToFloat64(metrics.TLSCipher.WithLabelValues(tlsCipher)))
}

type Issue33699CheckType struct {
	name              string
	defVal            string
	setVal            string
	isSessionVariable bool
}

func (c *Issue33699CheckType) toSetSessionVar() string {
	if c.isSessionVariable {
		return fmt.Sprintf("set session %s=%s", c.name, c.setVal)
	}
	return fmt.Sprintf("set @%s=%s", c.name, c.setVal)
}

func (c *Issue33699CheckType) toGetSessionVar() string {
	if c.isSessionVariable {
		return fmt.Sprintf("select @@session.%s", c.name)
	}
	return fmt.Sprintf("select @%s", c.name)
}

func TestIssue33699(t *testing.T) {
	store := testkit.CreateMockStore(t)
	metrics.ConnGauge.Reset()

	var outBuffer bytes.Buffer
	tidbdrv := NewTiDBDriver(store)
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	defer server.Close()

	cc := &clientConn{
		connectionID: 1,
		salt:         []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14},
		server:       server,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuffer)),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		alloc:        arena.NewAllocator(512),
		chunkAlloc:   chunk.NewAllocator(),
		capability:   mysql.ClientProtocol41,
	}

	tk := testkit.NewTestKit(t, store)
	ctx := &TiDBContext{Session: tk.Session()}
	cc.SetCtx(ctx)

	// change user.
	doChangeUser := func() {
		userData := append([]byte("root"), 0x0, 0x0)
		userData = append(userData, []byte("test")...)
		userData = append(userData, 0x0)
		changeUserReq := dispatchInput{
			com: mysql.ComChangeUser,
			in:  userData,
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		}
		inBytes := append([]byte{changeUserReq.com}, changeUserReq.in...)
		err = cc.dispatch(context.Background(), packetio.Command{Type: inBytes[0], Data: inBytes[1:]})
		require.Equal(t, changeUserReq.err, err)
		if err == nil {
			err = cc.flush(context.TODO())
			require.NoError(t, err)
			require.Equal(t, changeUserReq.out, outBuffer.Bytes())
		} else {
			_ = cc.flush(context.TODO())
		}
		outBuffer.Reset()
	}
	// check variable.
	checks := []Issue33699CheckType{
		{ // self define.
			"a",
			"<nil>",
			"1",
			false,
		},
		{ // session variable
			"net_read_timeout",
			"30",
			"1234",
			true,
		},
		{
			"net_write_timeout",
			"60",
			"1234",
			true,
		},
	}

	// default;
	for _, ck := range checks {
		tk.MustQuery(ck.toGetSessionVar()).Check(testkit.Rows(ck.defVal))
	}
	// set;
	for _, ck := range checks {
		tk.MustExec(ck.toSetSessionVar())
	}
	// check after set.
	for _, ck := range checks {
		tk.MustQuery(ck.toGetSessionVar()).Check(testkit.Rows(ck.setVal))
	}
	// check for issue-33892: maybe trigger panic when ChangeUser before fix.
	var stop uint32
	go func(stop *uint32) {
		for {
			if atomic.LoadUint32(stop) == 1 {
				break
			}
			cc.getCtx().ShowProcess()
		}
	}(&stop)
	time.Sleep(time.Millisecond)
	doChangeUser()
	atomic.StoreUint32(&stop, 1)
	time.Sleep(time.Millisecond)
	require.NotEqual(t, ctx, cc.getCtx())
	require.NotEqual(t, ctx.Session, cc.ctx.Session)
	// new session,so values is defaults;
	tk.SetSession(cc.ctx.Session) // set new session.
	for _, ck := range checks {
		tk.MustQuery(ck.toGetSessionVar()).Check(testkit.Rows(ck.defVal))
	}
}

func TestChangeUserAndResetSessionResourceGroupCounter(t *testing.T) {
	store := testkit.CreateMockStore(t)
	metrics.ConnGauge.Reset()

	metrics.ConnGauge.WithLabelValues(resourcegroup.DefaultResourceGroupName).Inc()

	requireCounter := func(rgTest, defaultGroup float64) {
		require.Equal(t, rgTest, promtestutils.ToFloat64(metrics.ConnGauge.WithLabelValues("rg_test")))
		require.Equal(t, defaultGroup, promtestutils.ToFloat64(metrics.ConnGauge.WithLabelValues(resourcegroup.DefaultResourceGroupName)))
	}

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create resource group rg_test RU_PER_SEC = 1000;")
	tk.MustExec("set resource group rg_test")
	requireCounter(1, 0)

	tidbdrv := NewTiDBDriver(store)
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	defer server.Close()

	var outBuffer bytes.Buffer
	cc := &clientConn{
		connectionID: 1,
		salt:         []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14},
		server:       server,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuffer)),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		alloc:        arena.NewAllocator(512),
		chunkAlloc:   chunk.NewAllocator(),
		capability:   mysql.ClientProtocol41,
	}
	cc.SetCtx(&TiDBContext{Session: tk.Session()})

	changeUser := func(user, db string) error {
		data := append([]byte(user), 0x0, 0x0)
		data = append(data, []byte(db)...)
		data = append(data, 0x0)
		return cc.dispatch(context.Background(), packetio.Command{Type: mysql.ComChangeUser, Data: data})
	}

	require.NoError(t, changeUser("root", "test"))
	requireCounter(0, 1)

	_, err = cc.ctx.Session.Execute(context.Background(), "set resource group rg_test")
	require.NoError(t, err)
	requireCounter(1, 0)
	err = cc.dispatch(context.Background(), packetio.Command{Type: mysql.ComResetConnection, Data: []byte{}})
	require.NoError(t, err)
	requireCounter(0, 1)

	// Change to a user bound to a resource group, where authentication itself moves the counter.
	tk.MustExec("create user u_rg resource group rg_test")
	require.NoError(t, changeUser("u_rg", ""))
	requireCounter(1, 0)
	require.NoError(t, changeUser("u_rg", ""))
	requireCounter(1, 0)

	for range 2 {
		require.NoError(t, cc.dispatch(context.Background(), packetio.Command{Type: mysql.ComResetConnection}))
		require.Equal(t, "rg_test", cc.currentResourceGroupName())
		requireCounter(1, 0)
	}

	// Authentication succeeds and binds the group, then useDB fails and the old session is restored.
	require.Error(t, changeUser("u_rg", "no_such_db"))
	require.Equal(t, "u_rg", cc.user)
	requireCounter(1, 0)

	require.Error(t, changeUser("no_such_user", ""))
	require.Equal(t, "u_rg", cc.user)
	requireCounter(1, 0)

	// Restore the database while the privilege cache still references a dropped group.
	tk.MustExec("grant select on test.* to u_rg")
	require.NoError(t, changeUser("u_rg", "test"))
	tk.MustExec("update mysql.user set user_attributes = json_remove(user_attributes, '$.resource_group') where user = 'u_rg'")
	tk.MustExec("drop resource group rg_test")
	require.NoError(t, cc.dispatch(context.Background(), packetio.Command{Type: mysql.ComResetConnection}))
	require.Equal(t, resourcegroup.DefaultResourceGroupName, cc.currentResourceGroupName())
	requireCounter(0, 1)

	require.NoError(t, changeUser("root", ""))
	requireCounter(0, 1)
}

func newResetTestConn(t *testing.T, store kv.Storage, user string) MockConn {
	t.Helper()
	server := CreateMockServer(t, store)
	t.Cleanup(server.Close)
	conn := CreateMockConn(t, server)
	metrics.ConnGauge.WithLabelValues(resourcegroup.DefaultResourceGroupName).Inc()
	t.Cleanup(conn.Close)
	require.NoError(t, conn.Context().Auth(&auth.UserIdentity{Username: user, Hostname: "localhost"}, nil, nil, nil))
	return conn
}

func TestResetConnectionKeepsAuthenticatedAccount(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER 'reset_host'@'%'")
	conn := newResetTestConn(t, store, "reset_host")
	tk.MustExec("CREATE USER 'reset_host'@'localhost'")
	require.NoError(t, conn.Dispatch(context.Background(), []byte{mysql.ComResetConnection}))
	require.Equal(t, "%", conn.Context().GetSessionVars().User.AuthHostname)

	tk.MustExec("DROP USER 'reset_host'@'%'")
	require.Error(t, conn.Dispatch(context.Background(), []byte{mysql.ComResetConnection}))
}

func TestResetConnectionKeepsAuthPluginPrivileges(t *testing.T) {
	extension.Reset()
	t.Cleanup(extension.Reset)
	plugin := &extension.AuthPlugin{
		Name:               "reset_plugin",
		AuthenticateUser:   func(extension.AuthenticateRequest) error { return nil },
		GenerateAuthString: func(string) (string, bool) { return "", true },
		ValidateAuthString: func(string) bool { return true },
		VerifyPrivilege: func(req extension.VerifyStaticPrivRequest) bool {
			return req.StaticPriv != mysql.SelectPriv
		},
		VerifyDynamicPrivilege: func(req extension.VerifyDynamicPrivRequest) bool {
			return req.DynamicPriv != "RESTRICTED_TABLES_ADMIN"
		},
	}
	require.NoError(t, extension.Register("reset", extension.WithCustomAuthPlugins([]*extension.AuthPlugin{plugin})))
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE TABLE test.reset_plugin (id INT)")
	tk.MustExec("CREATE USER 'reset_plugin'@'localhost' IDENTIFIED WITH 'reset_plugin'")
	tk.MustExec("GRANT SELECT, RESTRICTED_TABLES_ADMIN ON *.* TO 'reset_plugin'@'localhost'")
	conn := newResetTestConn(t, store, "reset_plugin")
	conn2 := newResetTestConn(t, store, "reset_plugin")
	ctx := context.Background()
	require.NoError(t, conn.Dispatch(ctx, append([]byte{mysql.ComInitDB}, "metrics_schema"...)))
	require.NoError(t, conn2.Dispatch(ctx, append([]byte{mysql.ComInitDB}, "test"...)))
	// Changing the login plugin only affects future logins.
	tk.MustExec("ALTER USER 'reset_plugin'@'localhost' IDENTIFIED WITH 'mysql_native_password'")

	// Under SEM, restoring metrics_schema must consult the plugin's dynamic privilege check.
	sem.Enable()
	t.Cleanup(sem.Disable)
	err := conn.Dispatch(ctx, []byte{mysql.ComResetConnection})
	require.True(t, exeerrors.ErrDBaccessDenied.Equal(err), "unexpected reset result: %v", err)

	require.NoError(t, conn2.Dispatch(ctx, []byte{mysql.ComResetConnection}))
	client := testkit.NewTestKitWithSession(t, store, conn2.Context().Session)
	client.MustGetErrCode("SELECT * FROM reset_plugin", mysql.ErrTableaccessDenied)
	client.MustGetErrCode("USE metrics_schema", mysql.ErrDBaccessDenied)
}

func TestResetConnectionKeepsMemoryPool(t *testing.T) {
	memory.SetupGlobalMemArbitratorForTest(t.TempDir())
	t.Cleanup(memory.CleanupGlobalMemArbitratorForTest)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER 'reset_pool'@'localhost'")
	conn := newResetTestConn(t, store, "reset_pool")
	arb := memory.GlobalMemArbitrator()
	require.NotNil(t, arb)
	id := conn.ID()
	_, pool, err := arb.EmplaceRootPool(id)
	require.NoError(t, err)

	// Check the original entry directly, even if asynchronous cleanup has already removed it.
	require.NoError(t, conn.Dispatch(context.Background(), []byte{mysql.ComResetConnection}))
	require.True(t, arb.RestartEntryByContext(pool, nil))
	arb.ResetRootPoolByID(id, 0, false)

	conn.Close()
	require.False(t, arb.RestartEntryByContext(pool, nil))
}

func TestResetConnectionChecksAutoLock(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER 'reset_auto'@'%' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME UNBOUNDED")
	// Re-matching the authenticated host '%' as a client address would select '_'.
	tk.MustExec("CREATE USER 'reset_auto'@'_'")
	conn := newResetTestConn(t, store, "reset_auto")
	conn2 := newResetTestConn(t, store, "reset_auto")

	// Update storage without refreshing the privilege cache to simulate a delayed notification.
	tk.MustExec("UPDATE mysql.user SET user_attributes = JSON_SET(user_attributes, '$.Password_locking.failed_login_count', 1) WHERE user = 'reset_auto' AND host = '%'")
	require.NoError(t, conn.Dispatch(context.Background(), []byte{mysql.ComResetConnection}))
	tk.MustQuery("SELECT user_attributes->>'$.Password_locking.failed_login_count' FROM mysql.user WHERE user = 'reset_auto' AND host = '%'").Check(testkit.Rows("1"))
	tk.MustExec("UPDATE mysql.user SET user_attributes = JSON_SET(user_attributes, '$.Password_locking.auto_account_locked', 'Y') WHERE user = 'reset_auto' AND host = '%'")
	checkResetFailure := func(conn MockConn, cause string) {
		t.Helper()
		core, logs := observer.New(zap.WarnLevel)
		ctx := logutil.WithLogger(context.Background(), zap.New(core))
		require.EqualError(t, conn.Dispatch(ctx, []byte{mysql.ComResetConnection}), "Could not reset connection")
		entries := logs.FilterMessage("account verification failed during connection reset").All()
		require.Len(t, entries, 1)
		fields := entries[0].ContextMap()
		require.Equal(t, "reset_auto", fields["user"])
		require.Equal(t, "%", fields["host"])
		require.Contains(t, fields["error"], cause)
		require.NotContains(t, fmt.Sprint(fields), "secret-lock-value")
	}
	checkResetFailure(conn, "Account is blocked")

	// A timestamp parse error includes the raw value from mysql.user.
	tk.MustExec("UPDATE mysql.user SET user_attributes = JSON_SET(user_attributes, '$.Password_locking.auto_locked_last_changed', 'secret-lock-value') WHERE user = 'reset_auto' AND host = '%'")
	checkResetFailure(conn2, "invalid password lock timestamp")
}

func TestResetConnectionWithLockedUserRow(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("SET GLOBAL innodb_lock_wait_timeout = 1")
	tk.MustExec("CREATE USER 'reset_txn'@'localhost' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME 1")
	tk.MustExec("GRANT SELECT, UPDATE ON mysql.user TO 'reset_txn'@'localhost'")
	conn := newResetTestConn(t, store, "reset_txn")
	tk.SetSession(conn.Context().Session)
	tk.MustExec("BEGIN PESSIMISTIC")
	tk.MustQuery("SELECT user FROM mysql.user WHERE user = 'reset_txn' AND host = 'localhost' FOR UPDATE").Check(testkit.Rows("reset_txn"))

	require.NoError(t, conn.Dispatch(context.Background(), []byte{mysql.ComResetConnection}))
	require.False(t, conn.Context().GetSessionVars().InTxn())
	// A new login needs the row lock that the old transaction held.
	newResetTestConn(t, store, "reset_txn")
}

func TestResetConnectionRestoresPasswordSandbox(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER 'reset_pwd'@'localhost'")
	tk.MustExec("GRANT SELECT ON test.* TO 'reset_pwd'@'localhost'")
	originSandbox := vardef.IsSandBoxModeEnabled.Swap(true)
	t.Cleanup(func() { vardef.IsSandBoxModeEnabled.Store(originSandbox) })

	conn := newResetTestConn(t, store, "reset_pwd")
	ctx := context.Background()
	require.NoError(t, conn.Dispatch(ctx, append([]byte{mysql.ComInitDB}, "test"...)))
	tk.MustExec("ALTER USER 'reset_pwd'@'localhost' PASSWORD EXPIRE")
	require.NoError(t, conn.Dispatch(ctx, []byte{mysql.ComResetConnection}))
	require.True(t, conn.Context().InSandBoxMode())
	require.Equal(t, "test", conn.Context().GetSessionVars().CurrentDB)
	require.True(t, servererr.ErrMustChangePassword.Equal(conn.HandleQuery(ctx, "SELECT 1")))
	require.True(t, servererr.ErrMustChangePassword.Equal(conn.HandleQuery(ctx, "USE test")))
}

func TestResetConnectionRestoreDBFailure(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER 'reset_db'@'localhost'")
	tk.MustExec("GRANT SELECT ON test.* TO 'reset_db'@'localhost'")
	conn := newResetTestConn(t, store, "reset_db")
	ctx := context.Background()
	require.NoError(t, conn.Dispatch(ctx, append([]byte{mysql.ComInitDB}, "test"...)))
	tk.MustExec("REVOKE SELECT ON test.* FROM 'reset_db'@'localhost'")
	require.Error(t, conn.Dispatch(ctx, []byte{mysql.ComResetConnection}))
}

func newRunningResetTestConn(t *testing.T, store kv.Storage, user string) (*Server, *clientConn, net.Conn) {
	t.Helper()
	srv := CreateMockServer(t, store)
	srv.health.Store(true)
	t.Cleanup(srv.Close)

	clientPipe, serverPipe := net.Pipe()
	cc := srv.newConn(serverPipe)
	cc.capability = mysql.ClientProtocol41
	cc.user = user
	cc.peerHost = "localhost"

	extensions, err := extension.GetExtensions()
	require.NoError(t, err)
	tc, err := srv.driver.OpenCtx(cc.connectionID, cc.capability, cc.collation, "", nil, extensions.NewSessionExtensions())
	require.NoError(t, err)
	cc.SetCtx(tc)
	tc.Session.SetSessionManager(srv)
	tc.Session.GetSessionVars().ConnectionInfo = cc.connectInfo()
	require.NoError(t, tc.Auth(&auth.UserIdentity{Username: user, Hostname: "localhost"}, nil, nil, nil))
	require.True(t, srv.registerConn(cc))
	cc.pkt.StartReadLoop()

	t.Cleanup(func() {
		_ = clientPipe.Close()
		_ = cc.Close()
	})
	return srv, cc, clientPipe
}

func startResetTestRun(ctx context.Context, t *testing.T, cc *clientConn, clientPipe net.Conn) <-chan struct{} {
	t.Helper()
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		cc.Run(ctx)
	}()
	t.Cleanup(func() {
		_ = clientPipe.Close()
		_ = cc.Close()
		select {
		case <-runDone:
		case <-time.After(3 * time.Second):
			t.Error("timed out waiting for clientConn.Run to exit")
		}
	})
	return runDone
}

func writeMySQLCommandPacket(t *testing.T, conn net.Conn, payload []byte) {
	t.Helper()
	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(3*time.Second)))
	pkt := make([]byte, 4+len(payload))
	pkt[0] = byte(len(payload))
	pkt[1] = byte(len(payload) >> 8)
	pkt[2] = byte(len(payload) >> 16)
	pkt[3] = 0
	copy(pkt[4:], payload)
	_, err := conn.Write(pkt)
	require.NoError(t, err)
}

func readMySQLPacket(t *testing.T, conn net.Conn) []byte {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	var header [4]byte
	_, err := io.ReadFull(conn, header[:])
	require.NoError(t, err)
	length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	payload := make([]byte, length)
	_, err = io.ReadFull(conn, payload)
	require.NoError(t, err)
	return payload
}

func waitForRunDone(t *testing.T, runDone <-chan struct{}) {
	t.Helper()
	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for clientConn.Run to exit")
	}
}

func requireConnClosedAndRemoved(t *testing.T, srv *Server, connID uint64, clientPipe net.Conn, runDone <-chan struct{}) {
	t.Helper()
	if err := clientPipe.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil && errors.Cause(err) != io.ErrClosedPipe {
		require.NoError(t, err)
	}
	_, err := clientPipe.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	waitForRunDone(t, runDone)
	srv.rwlock.RLock()
	_, exists := srv.clients[connID]
	srv.rwlock.RUnlock()
	require.False(t, exists, "expected connection %d to be removed from server clients", connID)
}

func TestFailedResetConnectionClosesConnAndReleasesResources(t *testing.T) {
	t.Run("db restore failure", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		probe := testkit.NewTestKit(t, store)
		probe.MustExec("CREATE DATABASE repro")
		probe.MustExec("CREATE TABLE repro.t(id INT PRIMARY KEY, n INT)")
		probe.MustExec("INSERT INTO repro.t VALUES (1, 10)")
		probe.MustExec("CREATE ROLE 'rtest'")
		probe.MustExec("GRANT SELECT, UPDATE, CREATE TEMPORARY TABLES ON repro.* TO 'rtest'")
		probe.MustExec("CREATE USER 'holder'@'localhost'")
		probe.MustExec("GRANT 'rtest' TO 'holder'@'localhost'")

		basePreparedCount := atomic.LoadInt64(&variable.PreparedStmtCount)
		srv, cc, clientPipe := newRunningResetTestConn(t, store, "holder")
		holder := testkit.NewTestKitWithSession(t, store, cc.getCtx().Session)
		holder.MustExec("SET ROLE 'rtest'")
		holder.MustExec("USE repro")
		cc.dbname = "repro"
		holder.MustExec("PREPARE ps FROM 'SELECT 1'")
		_, _, _, err := cc.getCtx().Prepare("SELECT 1")
		require.NoError(t, err)
		holder.MustQuery("SELECT GET_LOCK('reset_db_fail_lock', 0)").Check(testkit.Rows("1"))
		holder.MustExec("BEGIN PESSIMISTIC")
		holder.MustQuery("SELECT * FROM t WHERE id=1 FOR UPDATE").Check(testkit.Rows("1 10"))

		probe.MustExec("BEGIN PESSIMISTIC")
		err = probe.ExecToErr("SELECT * FROM repro.t WHERE id=1 FOR UPDATE NOWAIT")
		require.True(t, storeerr.ErrLockAcquireFailAndNoWaitSet.Equal(err), "unexpected lock error: %v", err)
		probe.MustExec("ROLLBACK")
		probe.MustQuery("SELECT IS_FREE_LOCK('reset_db_fail_lock')").Check(testkit.Rows("0"))

		connID := cc.connectionID
		disconnectErrBefore := promtestutils.ToFloat64(metrics.DisconnectionCounter.WithLabelValues(metrics.LblError))
		core, logs := observer.New(zap.WarnLevel)
		ctx := logutil.WithLogger(context.Background(), zap.New(core))
		runDone := startResetTestRun(ctx, t, cc, clientPipe)
		writeMySQLCommandPacket(t, clientPipe, []byte{mysql.ComResetConnection})

		pkt := readMySQLPacket(t, clientPipe)
		require.GreaterOrEqual(t, len(pkt), 9)
		require.Equal(t, mysql.ErrHeader, pkt[0])
		require.Equal(t, uint16(mysql.ErrDBaccessDenied), binary.LittleEndian.Uint16(pkt[1:3]))

		requireConnClosedAndRemoved(t, srv, connID, clientPipe, runDone)
		require.Equal(t, disconnectErrBefore+1, promtestutils.ToFloat64(metrics.DisconnectionCounter.WithLabelValues(metrics.LblError)))
		entries := logs.FilterMessage("command dispatched failed").All()
		require.Len(t, entries, 1)
		fields := entries[0].ContextMap()
		require.Equal(t, mysql.Command2Str[mysql.ComResetConnection], fields["command"])
		require.Contains(t, fields["err"], "Access denied")

		probe.MustExec("BEGIN PESSIMISTIC")
		probe.MustQuery("SELECT * FROM repro.t WHERE id=1 FOR UPDATE NOWAIT").Check(testkit.Rows("1 10"))
		probe.MustExec("ROLLBACK")
		probe.MustQuery("SELECT IS_FREE_LOCK('reset_db_fail_lock')").Check(testkit.Rows("1"))
		require.Equal(t, basePreparedCount, atomic.LoadInt64(&variable.PreparedStmtCount))
	})

	t.Run("account verification failure", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		probe := testkit.NewTestKit(t, store)
		probe.MustExec("CREATE DATABASE repro2")
		probe.MustExec("CREATE TABLE repro2.t(id INT PRIMARY KEY, n INT)")
		probe.MustExec("INSERT INTO repro2.t VALUES (1, 10)")
		probe.MustExec("CREATE ROLE 'rtest2'")
		probe.MustExec("GRANT SELECT, UPDATE, CREATE TEMPORARY TABLES ON repro2.* TO 'rtest2'")
		probe.MustExec("CREATE USER 'holder_lock'@'localhost'")
		probe.MustExec("GRANT 'rtest2' TO 'holder_lock'@'localhost'")

		basePreparedCount := atomic.LoadInt64(&variable.PreparedStmtCount)
		srv, cc, clientPipe := newRunningResetTestConn(t, store, "holder_lock")
		holder := testkit.NewTestKitWithSession(t, store, cc.getCtx().Session)
		holder.MustExec("SET ROLE 'rtest2'")
		holder.MustExec("USE repro2")
		cc.dbname = "repro2"
		holder.MustExec("PREPARE ps2 FROM 'SELECT 1'")
		_, _, _, err := cc.getCtx().Prepare("SELECT 1")
		require.NoError(t, err)
		holder.MustQuery("SELECT GET_LOCK('reset_acct_fail_lock', 0)").Check(testkit.Rows("1"))
		holder.MustExec("BEGIN PESSIMISTIC")
		holder.MustQuery("SELECT * FROM t WHERE id=1 FOR UPDATE").Check(testkit.Rows("1 10"))

		probe.MustExec("BEGIN PESSIMISTIC")
		err = probe.ExecToErr("SELECT * FROM repro2.t WHERE id=1 FOR UPDATE NOWAIT")
		require.True(t, storeerr.ErrLockAcquireFailAndNoWaitSet.Equal(err), "unexpected lock error: %v", err)
		probe.MustExec("ROLLBACK")
		probe.MustQuery("SELECT IS_FREE_LOCK('reset_acct_fail_lock')").Check(testkit.Rows("0"))

		probe.MustExec("ALTER USER 'holder_lock'@'localhost' ACCOUNT LOCK")
		connID := cc.connectionID
		disconnectErrBefore := promtestutils.ToFloat64(metrics.DisconnectionCounter.WithLabelValues(metrics.LblError))
		core, logs := observer.New(zap.WarnLevel)
		ctx := logutil.WithLogger(context.Background(), zap.New(core))
		runDone := startResetTestRun(ctx, t, cc, clientPipe)
		writeMySQLCommandPacket(t, clientPipe, []byte{mysql.ComResetConnection})

		pkt := readMySQLPacket(t, clientPipe)
		require.GreaterOrEqual(t, len(pkt), 9)
		require.Equal(t, mysql.ErrHeader, pkt[0])
		require.Equal(t, uint16(mysql.ErrUnknown), binary.LittleEndian.Uint16(pkt[1:3]))
		require.Contains(t, string(pkt[9:]), "Could not reset connection")

		requireConnClosedAndRemoved(t, srv, connID, clientPipe, runDone)
		require.Equal(t, disconnectErrBefore+1, promtestutils.ToFloat64(metrics.DisconnectionCounter.WithLabelValues(metrics.LblError)))
		entries := logs.FilterMessage("command dispatched failed").All()
		require.Len(t, entries, 1)
		fields := entries[0].ContextMap()
		require.Equal(t, mysql.Command2Str[mysql.ComResetConnection], fields["command"])
		require.Contains(t, fields["err"], "Could not reset connection")

		probe.MustExec("BEGIN PESSIMISTIC")
		probe.MustQuery("SELECT * FROM repro2.t WHERE id=1 FOR UPDATE NOWAIT").Check(testkit.Rows("1 10"))
		probe.MustExec("ROLLBACK")
		probe.MustQuery("SELECT IS_FREE_LOCK('reset_acct_fail_lock')").Check(testkit.Rows("1"))
		require.Equal(t, basePreparedCount, atomic.LoadInt64(&variable.PreparedStmtCount))
	})

	t.Run("table lock released on failed reset", func(t *testing.T) {
		origTableLock := config.GetGlobalConfig().EnableTableLock
		config.UpdateGlobal(func(conf *config.Config) {
			conf.EnableTableLock = true
		})
		t.Cleanup(func() {
			config.UpdateGlobal(func(conf *config.Config) {
				conf.EnableTableLock = origTableLock
			})
		})

		store := testkit.CreateMockStore(t)
		probe := testkit.NewTestKit(t, store)
		probe.MustExec("CREATE DATABASE repro3")
		probe.MustExec("CREATE TABLE repro3.t(id INT PRIMARY KEY, n INT)")
		probe.MustExec("INSERT INTO repro3.t VALUES (1, 10)")
		probe.MustExec("CREATE USER 'holder_tlock'@'localhost'")
		probe.MustExec("GRANT SELECT, UPDATE, LOCK TABLES ON repro3.* TO 'holder_tlock'@'localhost'")

		srv, cc, clientPipe := newRunningResetTestConn(t, store, "holder_tlock")
		holder := testkit.NewTestKitWithSession(t, store, cc.getCtx().Session)
		holder.MustExec("LOCK TABLES repro3.t WRITE")
		require.True(t, cc.getCtx().Session.HasLockedTables())

		err := probe.ExecToErr("INSERT INTO repro3.t VALUES (2, 20)")
		require.Error(t, err)

		probe.MustExec("ALTER USER 'holder_tlock'@'localhost' ACCOUNT LOCK")
		connID := cc.connectionID
		runDone := startResetTestRun(context.Background(), t, cc, clientPipe)
		writeMySQLCommandPacket(t, clientPipe, []byte{mysql.ComResetConnection})

		pkt := readMySQLPacket(t, clientPipe)
		require.GreaterOrEqual(t, len(pkt), 9)
		require.Equal(t, mysql.ErrHeader, pkt[0])
		require.Equal(t, uint16(mysql.ErrUnknown), binary.LittleEndian.Uint16(pkt[1:3]))
		require.Contains(t, string(pkt[9:]), "Could not reset connection")

		requireConnClosedAndRemoved(t, srv, connID, clientPipe, runDone)

		probe.MustExec("INSERT INTO repro3.t VALUES (2, 20)")
	})

	t.Run("successful reset keeps connection open", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		probe := testkit.NewTestKit(t, store)
		probe.MustExec("CREATE USER 'holder_ok'@'localhost'")

		_, cc, clientPipe := newRunningResetTestConn(t, store, "holder_ok")
		runDone := startResetTestRun(context.Background(), t, cc, clientPipe)

		writeMySQLCommandPacket(t, clientPipe, []byte{mysql.ComResetConnection})
		pkt := readMySQLPacket(t, clientPipe)
		require.NotEmpty(t, pkt)
		require.Equal(t, mysql.OKHeader, pkt[0])

		writeMySQLCommandPacket(t, clientPipe, []byte{mysql.ComPing})
		pkt = readMySQLPacket(t, clientPipe)
		require.NotEmpty(t, pkt)
		require.Equal(t, mysql.OKHeader, pkt[0])

		require.NoError(t, clientPipe.Close())
		waitForRunDone(t, runDone)
	})
}

func TestMalformHandshakeHeader(t *testing.T) {
	data := []byte{0x00}
	var p handshake.Response41
	_, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
	require.Error(t, err)
}

func TestParseHandshakeResponse(t *testing.T) {
	// test data from http://dev.mysql.com/doc/internals/en/connection-phase-packets.html#packet-Protocol::HandshakeResponse41
	data := []byte{
		0x85, 0xa2, 0x1e, 0x00, 0x00, 0x00, 0x00, 0x40, 0x08, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x72, 0x6f, 0x6f, 0x74, 0x00, 0x14, 0x22, 0x50, 0x79, 0xa2, 0x12, 0xd4,
		0xe8, 0x82, 0xe5, 0xb3, 0xf4, 0x1a, 0x97, 0x75, 0x6b, 0xc8, 0xbe, 0xdb, 0x9f, 0x80, 0x6d, 0x79,
		0x73, 0x71, 0x6c, 0x5f, 0x6e, 0x61, 0x74, 0x69, 0x76, 0x65, 0x5f, 0x70, 0x61, 0x73, 0x73, 0x77,
		0x6f, 0x72, 0x64, 0x00, 0x61, 0x03, 0x5f, 0x6f, 0x73, 0x09, 0x64, 0x65, 0x62, 0x69, 0x61, 0x6e,
		0x36, 0x2e, 0x30, 0x0c, 0x5f, 0x63, 0x6c, 0x69, 0x65, 0x6e, 0x74, 0x5f, 0x6e, 0x61, 0x6d, 0x65,
		0x08, 0x6c, 0x69, 0x62, 0x6d, 0x79, 0x73, 0x71, 0x6c, 0x04, 0x5f, 0x70, 0x69, 0x64, 0x05, 0x32,
		0x32, 0x33, 0x34, 0x34, 0x0f, 0x5f, 0x63, 0x6c, 0x69, 0x65, 0x6e, 0x74, 0x5f, 0x76, 0x65, 0x72,
		0x73, 0x69, 0x6f, 0x6e, 0x08, 0x35, 0x2e, 0x36, 0x2e, 0x36, 0x2d, 0x6d, 0x39, 0x09, 0x5f, 0x70,
		0x6c, 0x61, 0x74, 0x66, 0x6f, 0x72, 0x6d, 0x06, 0x78, 0x38, 0x36, 0x5f, 0x36, 0x34, 0x03, 0x66,
		0x6f, 0x6f, 0x03, 0x62, 0x61, 0x72,
	}
	var p handshake.Response41
	offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
	require.NoError(t, err)
	require.Equal(t, mysql.ClientConnectAtts, p.Capability&mysql.ClientConnectAtts)
	err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
	require.NoError(t, err)
	eq := mapIdentical(p.Attrs, map[string]string{
		"_client_version": "5.6.6-m9",
		"_platform":       "x86_64",
		"foo":             "bar",
		"_os":             "debian6.0",
		"_client_name":    "libmysql",
		"_pid":            "22344"})
	require.True(t, eq)

	data = []byte{
		0x8d, 0xa6, 0x0f, 0x00, 0x00, 0x00, 0x00, 0x01, 0x08, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x70, 0x61, 0x6d, 0x00, 0x14, 0xab, 0x09, 0xee, 0xf6, 0xbc, 0xb1, 0x32,
		0x3e, 0x61, 0x14, 0x38, 0x65, 0xc0, 0x99, 0x1d, 0x95, 0x7d, 0x75, 0xd4, 0x47, 0x74, 0x65, 0x73,
		0x74, 0x00, 0x6d, 0x79, 0x73, 0x71, 0x6c, 0x5f, 0x6e, 0x61, 0x74, 0x69, 0x76, 0x65, 0x5f, 0x70,
		0x61, 0x73, 0x73, 0x77, 0x6f, 0x72, 0x64, 0x00,
	}
	p = handshake.Response41{}
	offset, err = parse.HandshakeResponseHeader(context.Background(), &p, data)
	require.NoError(t, err)
	capability := mysql.ClientProtocol41 |
		mysql.ClientPluginAuth |
		mysql.ClientSecureConnection |
		mysql.ClientConnectWithDB
	require.Equal(t, capability, p.Capability&capability)
	err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
	require.NoError(t, err)
	require.Equal(t, "pam", p.User)
	require.Equal(t, "test", p.DBName)
}

func encodeLengthEncodedIntForHandshake(v uint64) []byte {
	switch {
	case v < 251:
		return []byte{byte(v)}
	case v < 1<<16:
		return []byte{0xfc, byte(v), byte(v >> 8)}
	case v < 1<<24:
		return []byte{0xfd, byte(v), byte(v >> 8), byte(v >> 16)}
	default:
		return []byte{0xfe, byte(v), byte(v >> 8), byte(v >> 16), byte(v >> 24), byte(v >> 32), byte(v >> 40), byte(v >> 48), byte(v >> 56)}
	}
}

func buildHandshakeResponsePacket(capability uint32, attrsPayload []byte, attrsLenOverride *uint64) []byte {
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, capability)
	binary.Write(&buf, binary.LittleEndian, uint32(0)) // max packet size
	buf.WriteByte(0)                                   // collation
	buf.Write(make([]byte, 23))                        // reserved

	buf.WriteString("root")
	buf.WriteByte(0) // user null-terminated
	buf.WriteByte(0) // auth null-terminated (legacy path)

	if capability&mysql.ClientConnectAtts > 0 {
		attrsLen := uint64(len(attrsPayload))
		if attrsLenOverride != nil {
			attrsLen = *attrsLenOverride
		}
		buf.Write(encodeLengthEncodedIntForHandshake(attrsLen))
		buf.Write(attrsPayload)
	}

	return buf.Bytes()
}

func TestHandshakeResponseCompatibilityAndFailurePaths(t *testing.T) {
	t.Run("legacy client without connect attrs capability", func(t *testing.T) {
		data := buildHandshakeResponsePacket(mysql.ClientProtocol41, nil, nil)

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.NoError(t, err)
		require.Equal(t, "root", p.User)
		require.Empty(t, p.Attrs)
	})

	t.Run("malformed connect attrs length declaration", func(t *testing.T) {
		attrsPayload := []byte{2, 'a', 'b', 2, 'c', 'd'}
		declaredLen := uint64(len(attrsPayload) + 3)
		data := buildHandshakeResponsePacket(mysql.ClientProtocol41|mysql.ClientConnectAtts, attrsPayload, &declaredLen)

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.ErrorIs(t, err, mysql.ErrMalformPacket)
	})

	t.Run("truncated connect attrs length header", func(t *testing.T) {
		data := buildHandshakeResponsePacket(mysql.ClientProtocol41|mysql.ClientConnectAtts, nil, nil)
		data[len(data)-1] = 0xfe

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.ErrorIs(t, err, mysql.ErrMalformPacket)
	})

	t.Run("truncated auth length header", func(t *testing.T) {
		var buf bytes.Buffer
		binary.Write(&buf, binary.LittleEndian, mysql.ClientProtocol41|mysql.ClientPluginAuthLenencClientData)
		binary.Write(&buf, binary.LittleEndian, uint32(0)) // max packet size
		buf.WriteByte(0)                                   // collation
		buf.Write(make([]byte, 23))                        // reserved
		buf.WriteString("root")
		buf.WriteByte(0)    // user null-terminated
		buf.WriteByte(0xfe) // truncated auth length-encoded header
		data := buf.Bytes()

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.ErrorIs(t, err, mysql.ErrMalformPacket)
	})

	t.Run("oversize connect attrs declaration rejected", func(t *testing.T) {
		declaredLen := uint64(1<<20 + 1)
		data := buildHandshakeResponsePacket(mysql.ClientProtocol41|mysql.ClientConnectAtts, nil, &declaredLen)

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.Error(t, err)
		require.Contains(t, err.Error(), "connection refused: session connection attributes exceed the 1 MiB hard limit")
	})
}

func TestIssue1768(t *testing.T) {
	// this data is from captured handshake packet, using mysql client.
	// TiDB should handle authorization correctly, even mysql client set
	// the ClientPluginAuthLenencClientData capability.
	data := []byte{
		0x85, 0xa6, 0xff, 0x01, 0x00, 0x00, 0x00, 0x01, 0x21, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x74, 0x65, 0x73, 0x74, 0x00, 0x14, 0xe9, 0x7a, 0x2b, 0xec, 0x4a, 0xa8,
		0xea, 0x67, 0x8a, 0xc2, 0x46, 0x4d, 0x32, 0xa4, 0xda, 0x39, 0x77, 0xe5, 0x61, 0x1a, 0x65, 0x03,
		0x5f, 0x6f, 0x73, 0x05, 0x4c, 0x69, 0x6e, 0x75, 0x78, 0x0c, 0x5f, 0x63, 0x6c, 0x69, 0x65, 0x6e,
		0x74, 0x5f, 0x6e, 0x61, 0x6d, 0x65, 0x08, 0x6c, 0x69, 0x62, 0x6d, 0x79, 0x73, 0x71, 0x6c, 0x04,
		0x5f, 0x70, 0x69, 0x64, 0x04, 0x39, 0x30, 0x33, 0x30, 0x0f, 0x5f, 0x63, 0x6c, 0x69, 0x65, 0x6e,
		0x74, 0x5f, 0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x06, 0x35, 0x2e, 0x37, 0x2e, 0x31, 0x34,
		0x09, 0x5f, 0x70, 0x6c, 0x61, 0x74, 0x66, 0x6f, 0x72, 0x6d, 0x06, 0x78, 0x38, 0x36, 0x5f, 0x36,
		0x34, 0x0c, 0x70, 0x72, 0x6f, 0x67, 0x72, 0x61, 0x6d, 0x5f, 0x6e, 0x61, 0x6d, 0x65, 0x05, 0x6d,
		0x79, 0x73, 0x71, 0x6c,
	}
	p := handshake.Response41{}
	offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
	require.NoError(t, err)
	require.Equal(t, mysql.ClientPluginAuthLenencClientData, p.Capability&mysql.ClientPluginAuthLenencClientData)
	err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
	require.NoError(t, err)
	require.NotEmpty(t, p.Auth)
}

func TestInitialHandshake(t *testing.T) {
	store := testkit.CreateMockStore(t)

	var outBuffer bytes.Buffer
	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)
	cc := &clientConn{
		connectionID: 1,
		salt:         []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14},
		server:       srv,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuffer)),
	}

	err = cc.writeInitialHandshake(context.TODO())
	require.NoError(t, err)

	expected := new(bytes.Buffer)
	expected.WriteByte(0x0a)                                     // Protocol
	expected.WriteString(mysql.ServerVersion)                    // Version
	expected.WriteByte(0x00)                                     // NULL
	err = binary.Write(expected, binary.LittleEndian, uint32(1)) // Connection ID
	require.NoError(t, err)
	expected.Write([]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x00})        // Salt
	err = binary.Write(expected, binary.LittleEndian, uint16(defaultCapability&0xFFFF)) // Server Capability
	require.NoError(t, err)
	expected.WriteByte(uint8(mysql.DefaultCollationID))                             // Server Language
	err = binary.Write(expected, binary.LittleEndian, mysql.ServerStatusAutocommit) // Server Status
	require.NoError(t, err)
	err = binary.Write(expected, binary.LittleEndian, uint16((defaultCapability>>16)&0xFFFF)) // Extended Server Capability
	require.NoError(t, err)
	expected.WriteByte(0x15)                                                                             // Authentication Plugin Length
	expected.Write([]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})                   // Unused
	expected.Write([]byte{0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14, 0x00}) // Salt
	expected.WriteString("mysql_native_password")                                                        // Authentication Plugin
	expected.WriteByte(0x00)                                                                             // NULL
	require.Equal(t, expected.Bytes(), outBuffer.Bytes()[4:])
}

type dispatchInput struct {
	com byte
	in  []byte
	err error
	out []byte
}

func TestDispatch(t *testing.T) {
	userData := append([]byte("root"), 0x0, 0x0)
	userData = append(userData, []byte("test")...)
	userData = append(userData, 0x0)

	inputs := []dispatchInput{
		{
			com: mysql.ComSleep,
			in:  nil,
			err: mysql.NewErrf(mysql.ErrUnknown, "command %d not supported now", nil, mysql.ComSleep),
			out: nil,
		},
		{
			com: mysql.ComQuit,
			in:  nil,
			err: io.EOF,
			out: nil,
		},
		{
			com: mysql.ComQuery,
			in:  []byte("do 1"),
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0x0, 0x0, 0x00, 0x0},
		},
		{
			com: mysql.ComInitDB,
			in:  []byte("test"),
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComPing,
			in:  nil,
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComStmtPrepare,
			in:  []byte("select 1"),
			err: nil,
			out: []byte{
				0xc, 0x0, 0x0, 0x3, 0x0, 0x1, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x17,
				0x0, 0x0, 0x4, 0x3, 0x64, 0x65, 0x66, 0x0, 0x0, 0x0, 0x1, 0x31, 0x0, 0xc, 0x3f,
				0x0, 0x1, 0x0, 0x0, 0x0, 0x8, 0x81, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x5, 0xfe,
			},
		},
		{
			com: mysql.ComStmtExecute,
			in:  []byte{0x1, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x1, 0x0},
			err: nil,
			out: []byte{
				0x1, 0x0, 0x0, 0x6, 0x1, 0x17, 0x0, 0x0, 0x7, 0x3, 0x64, 0x65, 0x66, 0x0, 0x0, 0x0,
				0x1, 0x31, 0x0, 0xc, 0x3f, 0x0, 0x1, 0x0, 0x0, 0x0, 0x8, 0x81, 0x0, 0x0, 0x0,
				0x0, 0x1, 0x0, 0x0, 0x8, 0xfe,
			},
		},
		{
			com: mysql.ComStmtFetch,
			in:  []byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{0x1, 0x0, 0x0, 0x9, 0xfe},
		},
		{
			com: mysql.ComStmtReset,
			in:  []byte{0x1, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0xa, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComSetOption,
			in:  []byte{0x1, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{0x1, 0x0, 0x0, 0xb, 0xfe},
		},
		{
			com: mysql.ComStmtClose,
			in:  []byte{0x1, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{},
		},
		{
			com: mysql.ComFieldList,
			in:  []byte("t"),
			err: nil,
			out: []byte{
				0x1f, 0x0, 0x0, 0xc, 0x3, 0x64, 0x65, 0x66, 0x4, 0x74, 0x65, 0x73, 0x74, 0x1, 0x74,
				0x1, 0x74, 0x1, 0x61, 0x1, 0x61, 0xc, 0x3f, 0x0, 0xb, 0x0, 0x0, 0x0, 0x3, 0x0, 0x0,
				0x0, 0x0, 0x0, 0xfb, 0x1, 0x0, 0x0, 0xd, 0xfe,
			},
		},
		{
			com: mysql.ComChangeUser,
			in:  userData,
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0xe, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComRefresh, // flush privileges
			in:  []byte{0x01},
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0xf, 0x0, 0x0, 0x0, 0x3, 0x0, 0x0, 0x10, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComRefresh, // flush logs etc
			in:  []byte{0x02},
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0x11, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComResetConnection,
			in:  nil,
			err: nil,
			out: []byte{0x3, 0x0, 0x0, 0x12, 0x0, 0x0, 0x0},
		},
	}

	testDispatch(t, inputs, 0)
}

func TestDispatchClientProtocol41(t *testing.T) {
	userData := append([]byte("root"), 0x0, 0x0)
	userData = append(userData, []byte("test")...)
	userData = append(userData, 0x0)

	inputs := []dispatchInput{
		{
			com: mysql.ComSleep,
			in:  nil,
			err: mysql.NewErrf(mysql.ErrUnknown, "command %d not supported now", nil, mysql.ComSleep),
			out: nil,
		},
		{
			com: mysql.ComQuit,
			in:  nil,
			err: io.EOF,
			out: nil,
		},
		{
			com: mysql.ComQuery,
			in:  []byte("do 1"),
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComInitDB,
			in:  []byte("test"),
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComPing,
			in:  nil,
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComStmtPrepare,
			in:  []byte("select 1"),
			err: nil,
			out: []byte{
				0xc, 0x0, 0x0, 0x3, 0x0, 0x1, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x17,
				0x0, 0x0, 0x4, 0x3, 0x64, 0x65, 0x66, 0x0, 0x0, 0x0, 0x1, 0x31, 0x0, 0xc, 0x3f,
				0x0, 0x1, 0x0, 0x0, 0x0, 0x8, 0x81, 0x0, 0x0, 0x0, 0x0, 0x5, 0x0, 0x0, 0x5, 0xfe,
				0x0, 0x0, 0x2, 0x0,
			},
		},
		{
			com: mysql.ComStmtExecute,
			in:  []byte{0x1, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x1, 0x0},
			err: nil,
			out: []byte{
				0x1, 0x0, 0x0, 0x6, 0x1, 0x17, 0x0, 0x0, 0x7, 0x3, 0x64, 0x65, 0x66, 0x0, 0x0, 0x0,
				0x1, 0x31, 0x0, 0xc, 0x3f, 0x0, 0x1, 0x0, 0x0, 0x0, 0x8, 0x81, 0x0, 0x0, 0x0,
				0x0, 0x5, 0x0, 0x0, 0x8, 0xfe, 0x0, 0x0, 0x42, 0x0,
			},
		},
		{
			com: mysql.ComStmtFetch,
			in:  []byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{0x5, 0x0, 0x0, 0x9, 0xfe, 0x0, 0x0, 0x42, 0x0},
		},
		{
			com: mysql.ComStmtReset,
			in:  []byte{0x1, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0xa, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComSetOption,
			in:  []byte{0x1, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{0x5, 0x0, 0x0, 0xb, 0xfe, 0x0, 0x0, 0x2, 0x0},
		},
		{
			com: mysql.ComStmtClose,
			in:  []byte{0x1, 0x0, 0x0, 0x0},
			err: nil,
			out: []byte{},
		},
		{
			com: mysql.ComFieldList,
			in:  []byte("t"),
			err: nil,
			out: []byte{
				0x1f, 0x0, 0x0, 0xc, 0x3, 0x64, 0x65, 0x66, 0x4, 0x74, 0x65, 0x73, 0x74, 0x1, 0x74,
				0x1, 0x74, 0x1, 0x61, 0x1, 0x61, 0xc, 0x3f, 0x0, 0xb, 0x0, 0x0, 0x0, 0x3, 0x0, 0x0,
				0x0, 0x0, 0x0, 0xfb, 0x5, 0x0, 0x0, 0x0d, 0xfe, 0x0, 0x0, 0x2, 0x0,
			},
		},
		{
			com: mysql.ComChangeUser,
			in:  userData,
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0xe, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComRefresh, // flush privileges
			in:  []byte{0x01},
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0xf, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x7, 0x0, 0x0, 0x10, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComRefresh, // flush logs etc
			in:  []byte{0x02},
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0x11, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
		{
			com: mysql.ComResetConnection,
			in:  nil,
			err: nil,
			out: []byte{0x7, 0x0, 0x0, 0x12, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
		},
	}

	testDispatch(t, inputs, mysql.ClientProtocol41)
}

func TestQueryEndWithZero(t *testing.T) {
	inputs := []dispatchInput{
		{
			com: mysql.ComStmtPrepare,
			in:  append([]byte("select 1"), 0x0),
			err: nil,
			out: []byte{
				0xc, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x17,
				0x0, 0x0, 0x1, 0x3, 0x64, 0x65, 0x66, 0x0, 0x0, 0x0, 0x1, 0x31, 0x0, 0xc, 0x3f,
				0x0, 0x1, 0x0, 0x0, 0x0, 0x8, 0x81, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x2, 0xfe,
			},
		},
		{
			com: mysql.ComQuery,
			in:  append([]byte("select 1"), 0x0),
			err: nil,
			out: []byte{
				0x1, 0x0, 0x0, 0x3, 0x1, 0x17, 0x0, 0x0, 0x4, 0x3, 0x64, 0x65, 0x66, 0x0, 0x0, 0x0,
				0x1, 0x31, 0x0, 0xc, 0x3f, 0x0, 0x1, 0x0, 0x0, 0x0, 0x8, 0x81, 0x0, 0x0, 0x0,
				0x0, 0x1, 0x0, 0x0, 0x5, 0xfe, 0x2, 0x0, 0x0, 0x6, 0x1, 0x31, 0x1, 0x0, 0x0, 0x7, 0xfe,
			},
		},
	}

	testDispatch(t, inputs, 0)
}

func testDispatch(t *testing.T, inputs []dispatchInput, capability uint32) {
	store := testkit.CreateMockStore(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	_, err = se.Execute(context.Background(), "create table test.t(a int)")
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "insert into test.t values (1)")
	require.NoError(t, err)

	var outBuffer bytes.Buffer
	tidbdrv := NewTiDBDriver(store)
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)

	// Set healthy. This is used by graceful shutdown
	// and is used in the response for ComPing and the
	// /status HTTP endpoint
	server.health.Store(true)
	defer server.Close()
	conn, peerConn := net.Pipe()
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
		require.NoError(t, peerConn.Close())
	})

	cc := &clientConn{
		connectionID: 1,
		salt:         []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14},
		server:       server,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuffer)),
		bufReadConn:  serverutil.NewBufferedReadConn(conn),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		alloc:        arena.NewAllocator(512),
		chunkAlloc:   chunk.NewAllocator(),
		capability:   capability,
	}
	cc.SetCtx(tc)
	originalEnableConnectionEventLog := vardef.EnableConnectionEventLog.Swap(true)
	t.Cleanup(func() {
		vardef.EnableConnectionEventLog.Store(originalEnableConnectionEventLog)
	})
	for _, cs := range inputs {
		inBytes := append([]byte{cs.com}, cs.in...)
		err := cc.dispatch(context.Background(), packetio.Command{Type: inBytes[0], Data: inBytes[1:]})
		require.Equal(t, cs.err, err)
		if err == nil {
			err = cc.flush(context.TODO())
			require.NoError(t, err)
			require.Equal(t, cs.out, outBuffer.Bytes())
		} else {
			_ = cc.flush(context.TODO())
		}
		outBuffer.Reset()
	}
}

func TestConnectionEventLogFields(t *testing.T) {
	store := testkit.CreateMockStore(t)
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	// Enable the log after bootstrap, which loads the global variable's default value.
	originalEnableConnectionEventLog := vardef.EnableConnectionEventLog.Swap(true)
	t.Cleanup(func() {
		vardef.EnableConnectionEventLog.Store(originalEnableConnectionEventLog)
	})
	se.GetSessionVars().User = &auth.UserIdentity{Username: "root", Hostname: "localhost"}
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	conn, peerConn := net.Pipe()
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
		require.NoError(t, peerConn.Close())
	})

	for _, tt := range []struct {
		name         string
		isUnixSocket bool
		tlsState     *tls.ConnectionState
		connType     string
		tlsVersion   string
		cipherSuite  string
	}{
		{name: "tcp", connType: variable.ConnTypeSocket},
		{name: "unix socket", isUnixSocket: true, connType: variable.ConnTypeUnixSocket},
		{
			// In Starter mode the gateway forwards its TLS state over a Unix socket.
			name:         "unix socket with forwarded tls",
			isUnixSocket: true,
			tlsState:     &tls.ConnectionState{Version: tls.VersionTLS13, CipherSuite: tls.TLS_AES_256_GCM_SHA384},
			connType:     variable.ConnTypeUnixSocket,
			tlsVersion:   "TLSv1.3",
			cipherSuite:  "TLS_AES_256_GCM_SHA384",
		},
		{
			name:        "tls 1.3",
			tlsState:    &tls.ConnectionState{Version: tls.VersionTLS13, CipherSuite: tls.TLS_AES_128_GCM_SHA256},
			connType:    variable.ConnTypeTLS,
			tlsVersion:  "TLSv1.3",
			cipherSuite: "TLS_AES_128_GCM_SHA256",
		},
		{
			name:        "tls 1.2",
			tlsState:    &tls.ConnectionState{Version: tls.VersionTLS12, CipherSuite: tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384},
			connType:    variable.ConnTypeTLS,
			tlsVersion:  "TLSv1.2",
			cipherSuite: "ECDHE-RSA-AES256-GCM-SHA384",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cc := &clientConn{
				connectionID: 1,
				bufReadConn:  serverutil.NewBufferedReadConn(conn),
				isUnixSocket: tt.isUnixSocket,
				tlsConnState: tt.tlsState,
			}
			cc.SetCtx(tc)
			core, recorded := observer.New(zap.InfoLevel)
			cc.logConnectionEvent(logutil.WithLogger(context.Background(), zap.New(core)), "login_success")

			entries := recorded.FilterMessage("connection event").All()
			require.Len(t, entries, 1)
			fields := entries[0].ContextMap()
			require.Equal(t, "login_success", fields["event"])
			require.Equal(t, "root@localhost", fields["user"])
			require.Equal(t, tt.connType, fields["connectionType"])
			require.Equal(t, tt.tlsVersion, fields["tlsVersion"])
			require.Equal(t, tt.cipherSuite, fields["cipherSuite"])
		})
	}
}

func TestGetSessionVarsWaitTimeout(t *testing.T) {
	store := testkit.CreateMockStore(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	cc := &clientConn{
		connectionID: 1,
		server: &Server{
			capability: defaultCapability,
		},
	}
	cc.SetCtx(tc)
	require.Equal(t, uint64(vardef.DefWaitTimeout), cc.getSessionVarsWaitTimeout(context.Background()))
}

func mapIdentical(m1, m2 map[string]string) bool {
	return mapBelong(m1, m2) && mapBelong(m2, m1)
}

func mapBelong(m1, m2 map[string]string) bool {
	for k1, v1 := range m1 {
		v2, ok := m2[k1]
		if !ok && v1 != v2 {
			return false
		}
	}
	return true
}

func TestConnExecutionTimeout(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	// There is no underlying netCon, use failpoint to avoid panic
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeClientConn", "return(1)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeClientConn"))
	}()
	tk := testkit.NewTestKit(t, store)

	connID := uint64(1)
	tk.Session().SetConnectionID(connID)
	tc := &TiDBContext{
		Session: tk.Session(),
		stmts:   make(map[int]*TiDBStatement),
	}
	cc := &clientConn{
		connectionID: connID,
		server: &Server{
			capability: defaultCapability,
		},
		alloc:      arena.NewAllocator(32 * 1024),
		chunkAlloc: chunk.NewAllocator(),
	}
	cc.SetCtx(tc)
	srv := &Server{
		clients: map[uint64]*clientConn{
			connID: cc,
		},
		dom: dom,
	}
	handle := dom.ExpensiveQueryHandle().SetSessionManager(srv)
	go handle.Run()

	tk.MustExec("use test;")
	tk.MustExec("CREATE TABLE testTable2 (id bigint PRIMARY KEY,  age int)")
	for i := range 10 {
		str := fmt.Sprintf("insert into testTable2 values(%d, %d)", i, i%80)
		tk.MustExec(str)
	}

	tk.MustQuery("select SLEEP(1);").Check(testkit.Rows("0"))
	tk.MustExec("set @@max_execution_time = 500;")
	tk.MustQuery("select SLEEP(1);").Check(testkit.Rows("1"))
	tk.MustExec("set @@max_execution_time = 1500;")
	tk.MustExec("set @@tidb_expensive_query_time_threshold = 1;")
	tk.MustQuery("select SLEEP(1);").Check(testkit.Rows("0"))
	err := tk.QueryToErr("select * FROM testTable2 WHERE SLEEP(1);")
	require.Equal(t, "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded", err.Error())
	// Test executor stats when execution time exceeded.
	tk.MustExec("set @@tidb_slow_log_threshold=300")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCSlowByInjestSleep", `return(150)`))
	err = tk.QueryToErr("select /*+ max_execution_time(600), set_var(tikv_client_read_timeout=100) */ * from testTable2")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCSlowByInjestSleep"))
	require.Error(t, err)
	require.Equal(t, "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded", err.Error())
	planInfo, err := plancodec.DecodePlan(tk.Session().GetSessionVars().StmtCtx.GetEncodedPlan())
	require.NoError(t, err)
	require.Regexp(t, "TableReader.*cop_task: {num: .*num_rpc:.*, total_time:.*", planInfo)

	// Killed because of max execution time, reset Killed to 0.
	tk.Session().GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
	tk.MustExec("set @@max_execution_time = 0;")
	tk.MustQuery("select * FROM testTable2 WHERE SLEEP(1);").Check(testkit.Rows())
	err = tk.QueryToErr("select /*+ MAX_EXECUTION_TIME(100)*/  * FROM testTable2 WHERE  SLEEP(1);")
	require.Equal(t, "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded", err.Error())

	// Killed because of max execution time, reset Killed to 0.
	tk.Session().GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
	err = cc.handleQuery(context.Background(), "select * FROM testTable2 WHERE SLEEP(1);")
	require.NoError(t, err)

	err = cc.handleQuery(context.Background(), "select /*+ MAX_EXECUTION_TIME(100)*/  * FROM testTable2 WHERE  SLEEP(1);")
	require.Equal(t, "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded", err.Error())
	err = cc.handleQuery(context.Background(), "select /*+ set_var(max_execution_time=100) */ age, sleep(1) from testTable2 union all select age, 1 from testTable2")
	require.Equal(t, "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded", err.Error())
	// Killed because of max execution time, reset Killed to 0.
	tk.Session().GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
	tk.MustExec("set @@max_execution_time = 500;")

	err = cc.handleQuery(context.Background(), "alter table testTable2 add index idx(age);")
	require.NoError(t, err)
}

func TestKillConnectionReadCannotBeReset(t *testing.T) {
	store := testkit.CreateMockStore(t)
	srv := CreateMockServer(t, store)
	defer srv.Close()

	conn, ok := CreateMockConn(t, srv).(*mockConn)
	require.True(t, ok)
	client, server := net.Pipe()
	defer client.Close()
	bufReadConn := serverutil.NewBufferedReadConn(server)
	pkt := packetio.New(bufReadConn)
	pkt.StartReadLoop()
	conn.bufReadConn = bufReadConn
	conn.pkt = pkt
	defer conn.Close()

	// KILL can arrive after Run has entered the reading state but before
	// PacketIO sets its next per-packet deadline.
	srv.Kill(conn.ID(), false, false, false)
	conn.pkt.SetReadTimeout(time.Hour)
	readErr := make(chan error, 1)
	go func() {
		_, err := conn.pkt.ReadPacket()
		readErr <- err
	}()
	select {
	case err := <-readErr:
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	case <-time.After(3 * time.Second):
		t.Fatal("killed connection blocked after PacketIO reset the read deadline")
	}
}

func TestConnCopRPCExecutionTimeout(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create table test.cop_rpc_timeout (v int)")
	tk.MustExec("insert into test.cop_rpc_timeout values (1)")
	srv := CreateMockServer(t, store)
	defer srv.Close()

	// The inline Cop worker delivers the error returned by SendRequest.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/distsql/TryCopLiteWorker", "return(0)")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCClientSendHook", "return(true)")
	query := append([]byte{mysql.ComQuery}, "select /*+ MAX_EXECUTION_TIME(100000) */ v from test.cop_rpc_timeout"...)

	for _, timedOut := range []bool{false, true} {
		t.Run(fmt.Sprintf("sql timeout=%t", timedOut), func(t *testing.T) {
			conn := CreateMockConn(t, srv)
			defer conn.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var sent atomic.Bool
			hook := func(req *tikvrpc.Request) {
				if req.Type != tikvrpc.CmdCop || req.Cop().GetConnectionId() != conn.ID() || !sent.CompareAndSwap(false, true) {
					return
				}
				if timedOut {
					srv.Kill(conn.ID(), true, true, false)
				} else {
					cancel()
				}
			}
			previousHook := unistore.UnistoreRPCClientSendHook.Swap(&hook)
			t.Cleanup(func() { unistore.UnistoreRPCClientSendHook.Store(previousHook) })

			err := conn.Dispatch(ctx, query)
			require.True(t, sent.Load(), "Cop RPC did not reach SendRequest")
			if timedOut {
				require.ErrorIs(t, err, exeerrors.ErrMaxExecTimeExceeded)
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.NoError(t, conn.Dispatch(context.Background(), query))
		})
	}
}

func TestConnDMLExecutionTimeout(t *testing.T) {
	const dmlTimeout = 500

	store, dom := testkit.CreateMockStoreAndDomain(t)
	setup := testkit.NewTestKit(t, store)
	setup.MustExec("use test")
	setup.MustExec("create table dml_timeout (id int primary key)")

	srv := CreateMockServer(t, store)
	defer srv.Close()
	go dom.ExpensiveQueryHandle().SetSessionManager(srv).Run()

	runBlockedRPC := func(
		t *testing.T,
		conn MockConn,
		sql string,
		target tikvrpc.CmdType,
		rpcResultAfterTimeout func(*tikvrpc.Response, error) (*tikvrpc.Response, error),
	) error {
		t.Helper()
		require.NoError(t, failpoint.Enable("tikvclient/onRPCFinishedHook", "return"))
		defer func() {
			require.NoError(t, failpoint.Disable("tikvclient/onRPCFinishedHook"))
		}()

		entered := make(chan struct{})
		release := make(chan struct{})
		var enteredOnce, releaseOnce sync.Once
		releaseHook := func() {
			releaseOnce.Do(func() { close(release) })
		}
		defer releaseHook()

		hook := func(req *tikvrpc.Request, resp *tikvrpc.Response, rpcErr error) (*tikvrpc.Response, error) {
			if req.Type != target {
				return resp, rpcErr
			}
			// Block the primary commit response to exercise classic 2PC outcome handling.
			if target == tikvrpc.CmdCommit && req.Commit().GetCommitRole() != kvrpcpb.CommitRole_Primary {
				return resp, rpcErr
			}
			enteredOnce.Do(func() { close(entered) })
			<-release
			return rpcResultAfterTimeout(resp, rpcErr)
		}
		ctx, cancel := context.WithCancel(context.WithValue(context.Background(), "onRPCFinishedHook", hook))
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- conn.Dispatch(ctx, append([]byte{mysql.ComQuery}, sql...))
		}()

		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s RPC was not reached", target)
		}
		require.Eventually(t, func() bool {
			pi := conn.Context().ShowProcess()
			return pi != nil && pi.MaxExecutionTime == dmlTimeout &&
				conn.Context().GetSessionVars().SQLKiller.GetKillSignal() == sqlkiller.MaxExecTimeExceeded
		}, 5*time.Second, 10*time.Millisecond)

		// killQuery sets the SQLKiller signal before canceling the dispatch context.
		// Cancel the parent explicitly so the hook result is observed with a canceled
		// request context even if the test sees the signal in that narrow interval.
		cancel()
		releaseHook()
		select {
		case err := <-errCh:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("statement did not return after releasing the RPC hook")
		}
		return nil
	}
	returnCanceled := func(*tikvrpc.Response, error) (*tikvrpc.Response, error) {
		return nil, context.Canceled
	}
	returnOriginal := func(resp *tikvrpc.Response, rpcErr error) (*tikvrpc.Response, error) {
		return resp, rpcErr
	}

	configureConn := func(t *testing.T) (MockConn, *testkit.TestKit) {
		t.Helper()
		conn := CreateMockConn(t, srv)
		tk := testkit.NewTestKitWithSession(t, store, conn.Context().Session)
		tk.MustExec("use test")
		tk.MustExec("set tidb_enable_1pc = OFF")
		tk.MustExec("set tidb_enable_async_commit = OFF")
		tk.MustExec("set tidb_dml_max_execution_time = 500")
		return conn, tk
	}

	t.Run("explicit commit", func(t *testing.T) {
		conn, tk := configureConn(t)
		defer conn.Close()
		tk.MustExec("begin optimistic")
		tk.MustExec("insert into dml_timeout values (2)")
		err := runBlockedRPC(t, conn, "commit", tikvrpc.CmdPrewrite, returnCanceled)
		require.True(t, exeerrors.ErrMaxExecTimeExceeded.Equal(err), "%v", err)
		require.NoError(t, conn.Dispatch(context.Background(), append([]byte{mysql.ComQuery}, "select 1"...)))
	})

	t.Run("autocommit commit succeeds after timeout", func(t *testing.T) {
		conn, _ := configureConn(t)
		defer conn.Close()
		err := runBlockedRPC(t, conn, "insert into dml_timeout values (4)", tikvrpc.CmdCommit, returnOriginal)
		require.NoError(t, err)
		setup.MustQuery("select id from dml_timeout where id = 4").Check(testkit.Rows("4"))
		require.NoError(t, conn.Dispatch(context.Background(), append([]byte{mysql.ComQuery}, "select 1"...)))
	})

	t.Run("explicit commit result undetermined after timeout", func(t *testing.T) {
		conn, tk := configureConn(t)
		defer conn.Close()
		tk.MustExec("begin optimistic")
		tk.MustExec("insert into dml_timeout values (5)")
		err := runBlockedRPC(t, conn, "commit", tikvrpc.CmdCommit, returnCanceled)
		require.True(t, terror.ErrResultUndetermined.Equal(err), "%v", err)
		setup.MustQuery("select id from dml_timeout where id = 5").Check(testkit.Rows("5"))
	})
}

func TestShutDown(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	cc := &clientConn{}
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	tc := &TiDBContext{Session: se}
	cc.SetCtx(tc)
	// set killed flag
	cc.status = connStatusShutdown
	// assert ErrQueryInterrupted
	err = cc.handleQuery(context.Background(), "select 1")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)
	srv.SetDomain(dom)

	cc = &clientConn{server: srv}
	cc.SetCtx(tc)

	waitMap := [][]bool{
		// Reading, Not Reading
		{false, true}, // Not InTxn
		{true, true},  // InTxn
	}
	for idx, waitMap := range waitMap {
		inTxn := idx > 0
		for idx, shouldWait := range waitMap {
			reading := idx == 0
			if inTxn {
				cc.getCtx().GetSessionVars().SetInTxn(true)
			} else {
				cc.getCtx().GetSessionVars().SetInTxn(false)
			}
			if reading {
				cc.CompareAndSwapStatus(cc.getStatus(), connStatusReading)
			} else {
				cc.CompareAndSwapStatus(cc.getStatus(), connStatusDispatching)
			}

			srv.clients[dom.NextConnID()] = cc

			waitTime := 100 * time.Millisecond
			begin := time.Now()
			srv.DrainClients(waitTime, waitTime)

			if shouldWait {
				require.Greater(t, time.Since(begin), waitTime)
			} else {
				require.Less(t, time.Since(begin), waitTime)
			}
		}
	}
}

func TestCommitWaitGroup(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	tc := &TiDBContext{Session: se}

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)
	srv.SetDomain(dom)

	cc := &clientConn{server: srv}
	cc.SetCtx(tc)
	cc.CompareAndSwapStatus(cc.getStatus(), connStatusReading)
	cc.getCtx().GetSessionVars().SetInTxn(false)
	srv.clients[dom.NextConnID()] = cc

	wg := cc.getCtx().GetCommitWaitGroup()
	wg.Add(1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		wg.Done()
	}()
	begin := time.Now()
	srv.DrainClients(time.Second, time.Second)
	require.Greater(t, time.Since(begin), 100*time.Millisecond)
	require.Less(t, time.Since(begin), time.Second)
}

type snapshotCache interface {
	SnapCacheHitCount() int
}

func TestPrefetchPointKeys4Update(t *testing.T) {
	store := testkit.CreateMockStore(t)

	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}
	tk := testkit.NewTestKit(t, store)
	cc.SetCtx(&TiDBContext{Session: tk.Session()})
	ctx := context.Background()
	tk.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeIntOnly
	tk.MustExec("use test")
	tk.MustExec("create table prefetch (a int, b int, c int, primary key (a, b))")
	tk.MustExec("insert prefetch values (1, 1, 1), (2, 2, 2), (3, 3, 3)")
	tk.MustExec("begin optimistic")
	tk.MustExec("update prefetch set c = c + 1 where a = 2 and b = 2")

	// enable multi-statement
	capabilities := cc.ctx.GetSessionVars().ClientCapability
	capabilities ^= mysql.ClientMultiStatements
	cc.ctx.SetClientCapability(capabilities)
	query := "update prefetch set c = c + 1 where a = 1 and b = 1;" +
		"update prefetch set c = c + 1 where a = 2 and b = 2;" +
		"update prefetch set c = c + 1 where a = 3 and b = 3;"
	err := cc.handleQuery(ctx, query)
	require.NoError(t, err)
	txn, err := tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	snap := txn.GetSnapshot()
	//nolint:forcetypeassert
	require.Equal(t, 6, snap.(snapshotCache).SnapCacheHitCount())
	tk.MustExec("commit")
	tk.MustQuery("select * from prefetch").Check(testkit.Rows("1 1 2", "2 2 4", "3 3 4"))

	tk.MustExec("begin pessimistic")
	tk.MustExec("update prefetch set c = c + 1 where a = 2 and b = 2")
	require.Equal(t, 2, tk.Session().GetSessionVars().TxnCtx.PessimisticCacheHit)
	err = cc.handleQuery(ctx, query)
	require.NoError(t, err)
	txn, err = tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	require.Equal(t, 6, tk.Session().GetSessionVars().TxnCtx.PessimisticCacheHit)
	tk.MustExec("commit")
	tk.MustQuery("select * from prefetch").Check(testkit.Rows("1 1 3", "2 2 6", "3 3 5"))
	if !kerneltype.IsNextGen() {
		tk.MustExec("set tidb_enable_noop_functions=on")
		tk.MustExec("begin pessimistic")
		tk.MustQuery("select c from prefetch where a=1 and b=1").Check(testkit.Rows("3"))
		require.NoError(t, cc.handleQuery(ctx, "set tidb_enable_select_for_share=on; select c from prefetch where a=1 and b=1 for share"))
		plan, ok := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*physicalop.PointGetPlan)
		require.True(t, ok)
		require.True(t, plan.Lock)
		require.True(t, plan.InShareMode)
		tk.MustExec("rollback")
	}
}

func TestSharedLockUpgradeErrors(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("native shared reads are Classic-only")
	}
	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	admin.MustExec("create table test.t (id int primary key, v int)")
	admin.MustExec("insert into test.t values (1, 10)")
	const deadlock = "github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv/pessimisticLockReturnDeadlock"
	lockRow := func(t *testing.T) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_enable_select_for_share=on")
		tk.MustExec("begin pessimistic")
		t.Cleanup(func() { tk.MustExec("rollback") })
		tk.MustQuery("select v from t where id=1 for share").Check(testkit.Rows("10"))
		testfailpoint.Enable(t, deadlock, "return(true)")
		return tk
	}

	t.Run("binary prepare", func(t *testing.T) {
		tk := lockRow(t)
		_, _, _, err := tk.Session().PrepareStmt("set @v=(select v from t where id=1 for update)")
		require.True(t, exeerrors.ErrDeadlock.Equal(err), err)
		require.False(t, tk.Session().GetSessionVars().InTxn())
	})

	t.Run("failed first statement", func(t *testing.T) {
		tk := lockRow(t)
		cc := &clientConn{
			alloc:      arena.NewAllocator(1024),
			chunkAlloc: chunk.NewAllocator(),
			pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		}
		cc.SetCtx(&TiDBContext{Session: tk.Session()})
		vars := tk.Session().GetSessionVars()
		cc.ctx.SetClientCapability(vars.ClientCapability | mysql.ClientMultiStatements)
		err := cc.handleQuery(context.Background(), "select (select 1 union all select 2); update t set v=20 where id=1")
		require.True(t, exeerrors.ErrSubqueryMoreThan1Row.Equal(err), err)
		require.True(t, vars.InTxn())
		testfailpoint.Disable(t, deadlock)
		tk.MustExec("insert into t values (2, 30)")
		tk.MustExec("commit")
		tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 10", "2 30"))
	})
}

func TestPrefetchPointKeys4Delete(t *testing.T) {
	store := testkit.CreateMockStore(t)

	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}
	tk := testkit.NewTestKit(t, store)
	cc.SetCtx(&TiDBContext{Session: tk.Session()})
	ctx := context.Background()
	tk.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeIntOnly
	tk.MustExec("use test")
	tk.MustExec("create table prefetch (a int, b int, c int, primary key (a, b))")
	tk.MustExec("insert prefetch values (1, 1, 1), (2, 2, 2), (3, 3, 3)")
	tk.MustExec("insert prefetch values (4, 4, 4), (5, 5, 5), (6, 6, 6)")
	tk.MustExec("begin optimistic")
	tk.MustExec("delete from prefetch where a = 2 and b = 2")

	// enable multi-statement
	capabilities := cc.ctx.GetSessionVars().ClientCapability
	capabilities ^= mysql.ClientMultiStatements
	cc.ctx.SetClientCapability(capabilities)
	query := "delete from prefetch where a = 1 and b = 1;" +
		"delete from prefetch where a = 2 and b = 2;" +
		"delete from prefetch where a = 3 and b = 3;"
	err := cc.handleQuery(ctx, query)
	require.NoError(t, err)
	txn, err := tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	snap := txn.GetSnapshot()
	//nolint:forcetypeassert
	require.Equal(t, 6, snap.(snapshotCache).SnapCacheHitCount())
	tk.MustExec("commit")
	tk.MustQuery("select * from prefetch").Check(testkit.Rows("4 4 4", "5 5 5", "6 6 6"))

	tk.MustExec("begin pessimistic")
	tk.MustExec("delete from prefetch where a = 5 and b = 5")
	require.Equal(t, 2, tk.Session().GetSessionVars().TxnCtx.PessimisticCacheHit)
	query = "delete from prefetch where a = 4 and b = 4;" +
		"delete from prefetch where a = 5 and b = 5;" +
		"delete from prefetch where a = 6 and b = 6;"
	err = cc.handleQuery(ctx, query)
	require.NoError(t, err)
	txn, err = tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	require.Equal(t, 6, tk.Session().GetSessionVars().TxnCtx.PessimisticCacheHit)
	tk.MustExec("commit")
	tk.MustQuery("select * from prefetch").Check(testkit.Rows())

	t.Run("scalar followed by a prebuilt PointGet", func(t *testing.T) {
		tk.MustExec("insert into prefetch values (1, 1, 10), (2, 2, 20)")
		tk.MustExec("begin optimistic")
		defer tk.MustExec("rollback")
		tk.MustQuery("select c from prefetch where a = 1 and b = 1").Check(testkit.Rows("10"))
		var response bytes.Buffer
		cc.pkt = packetio.NewForTest(bufio.NewWriter(&response))
		var registrySizes, scalarTreeCounts []int
		tk.Session().SetValue(breakpoint.NotifyBreakPointFuncKey, func(_ string) {
			vars := tk.Session().GetSessionVars()
			plan, ok := vars.StmtCtx.GetPlan().(base.Plan)
			require.True(t, ok)
			prebuilt, ok := tk.Session().Value(plannercore.PointPlanKey).(plannercore.PointPlanVal)
			require.True(t, ok, "handleQuery must supply the prefetched plan entry")
			if len(registrySizes) == 0 {
				require.Nil(t, prebuilt.Plan)
			} else {
				require.IsType(t, &physicalop.PointGetPlan{}, plan)
				require.Same(t, prebuilt.Plan, plan, "the second statement must use the prebuilt plan")
			}
			registrySizes = append(registrySizes, len(vars.MapScalarSubQ))
			scalarTreeCounts = append(scalarTreeCounts, len(plannercore.FlattenPhysicalPlan(plan, true).ScalarSubQueries))
		})
		defer tk.Session().ClearValue(breakpoint.NotifyBreakPointFuncKey)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/util/breakpoint/"+sessiontxn.BreakPointBeforeExecutorFirstRun, "return")
		err := cc.handleQuery(ctx, "select (select sum(c) from prefetch);select c from prefetch where a = 2 and b = 2;")
		require.NoError(t, err)
		t.Logf("multi-statement registry sizes=%v flattened scalar trees=%v", registrySizes, scalarTreeCounts)

		// Each one-column result has a header, column definition, EOF, row and EOF.
		packets := packetio.New(serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: response}))
		for _, expected := range []string{"30", "20"} {
			for range 3 {
				_, err = packets.ReadPacket()
				require.NoError(t, err)
			}
			row, err := packets.ReadPacket()
			require.NoError(t, err)
			require.Equal(t, append([]byte{byte(len(expected))}, expected...), row)
			_, err = packets.ReadPacket()
			require.NoError(t, err)
		}
		require.Equal(t, []int{1, 0}, scalarTreeCounts)
		require.Equal(t, []int{1, 0}, registrySizes)
	})
}

func TestPrefetchBatchPointGet(t *testing.T) {
	store := testkit.CreateMockStore(t)

	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}
	tk := testkit.NewTestKit(t, store)
	cc.SetCtx(&TiDBContext{Session: tk.Session()})
	ctx := context.Background()
	tk.MustExec("use test")
	tk.MustExec("create table prefetch (a int primary key, b int)")
	tk.MustExec("insert prefetch values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
	tk.MustExec("begin optimistic")
	tk.MustExec("delete from prefetch where a = 1")

	// enable multi-statement
	capabilities := cc.ctx.GetSessionVars().ClientCapability
	capabilities ^= mysql.ClientMultiStatements
	cc.ctx.SetClientCapability(capabilities)
	query := "delete from prefetch where a in (2,3);" +
		"delete from prefetch where a in (4,5);"
	err := cc.handleQuery(ctx, query)
	require.NoError(t, err)
	txn, err := tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	snap := txn.GetSnapshot()
	//nolint:forcetypeassert
	require.Equal(t, 4, snap.(snapshotCache).SnapCacheHitCount())
	tk.MustExec("commit")
	tk.MustQuery("select * from prefetch").Check(testkit.Rows())
}

func TestPrefetchPartitionTable(t *testing.T) {
	store := testkit.CreateMockStore(t)

	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}
	tk := testkit.NewTestKit(t, store)
	cc.SetCtx(&TiDBContext{Session: tk.Session()})
	ctx := context.Background()
	tk.MustExec("use test")
	tk.MustExec("create table prefetch (a int primary key, b int) partition by hash(a) partitions 4")
	tk.MustExec("insert prefetch values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
	tk.MustExec("begin optimistic")
	tk.MustExec("delete from prefetch where a = 1")

	// enable multi-statement
	capabilities := cc.ctx.GetSessionVars().ClientCapability
	capabilities ^= mysql.ClientMultiStatements
	cc.ctx.SetClientCapability(capabilities)
	query := "delete from prefetch where a = 2;" +
		"delete from prefetch where a = 3;" +
		"delete from prefetch where a in (4,5);"
	err := cc.handleQuery(ctx, query)
	require.NoError(t, err)
	txn, err := tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	snap := txn.GetSnapshot()
	//nolint:forcetypeassert
	require.Equal(t, 4, snap.(snapshotCache).SnapCacheHitCount())
	tk.MustExec("commit")
	tk.MustQuery("select * from prefetch").Check(testkit.Rows())
}

func TestTiFlashFallback(t *testing.T) {
	store := testkit.CreateMockStore(t,
		mockstore.WithClusterInspector(func(c testutils.Cluster) {
			//nolint:forcetypeassert
			mockCluster := c.(*unistore.Cluster)
			_, _, region1 := mockstore.BootstrapWithSingleStore(c)
			store := c.AllocID()
			peer := c.AllocID()
			mockCluster.AddStore(store, "tiflash0", &metapb.StoreLabel{Key: "engine", Value: "tiflash"})
			mockCluster.AddPeer(region1, store, peer)
		}),
		mockstore.WithStoreType(mockstore.EmbedUnistore),
	)

	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_allow_tiflash_cop=ON")
	cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})

	tk.MustExec("drop table if exists t")
	tk.MustExec("set tidb_cost_model_version=1")
	tk.MustExec("create table t(a int not null primary key, b int not null)")
	tk.MustExec("alter table t set tiflash replica 1")
	tb := external.GetTableByName(t, tk, "test", "t")
	err := domain.GetDomain(tk.Session()).DDLExecutor().UpdateTableReplicaInfo(tk.Session(), tb.Meta().ID, true)
	require.NoError(t, err)

	dml := "insert into t values"
	for i := range 50 {
		dml += fmt.Sprintf("(%v, 0)", i)
		if i != 49 {
			dml += ","
		}
	}
	tk.MustExec(dml)
	tk.MustQuery("select count(*) from t").Check(testkit.Rows("50"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/internal/mpp/ReduceCopNextMaxBackoff", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/copr/ReduceCopNextMaxBackoff", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/internal/mpp/ReduceCopNextMaxBackoff"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/copr/ReduceCopNextMaxBackoff"))
	}()

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/BatchCopRpcErrtiflash0", "return(\"tiflash0\")"))
	// test COM_STMT_EXECUTE
	ctx := context.Background()
	tk.MustExec("set @@tidb_allow_fallback_to_tikv='tiflash'")
	tk.MustExec("set @@tidb_allow_mpp=OFF")
	require.NoError(t, cc.HandleStmtPrepare(ctx, "select sum(a) from t"))
	require.NoError(t, cc.handleStmtExecute(ctx, []byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0}))
	tk.MustQuery("show warnings").Check(testkit.Rows("Error 9012 TiFlash server timeout"))
	require.Contains(t, cc.ctx.GetSessionVars().IsolationReadEngines, kv.TiFlash)

	// test COM_STMT_FETCH (cursor mode)
	require.Error(t, cc.handleStmtExecute(ctx, []byte{0x1, 0x0, 0x0, 0x0, 0x1, 0x1, 0x0, 0x0, 0x0}))
	tk.MustExec("set @@tidb_allow_fallback_to_tikv=''")
	require.Error(t, cc.handleStmtExecute(ctx, []byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0}))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/BatchCopRpcErrtiflash0"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/fetchNextErr", "return(\"firstNext\")"))
	// test COM_STMT_EXECUTE (cursor mode)
	tk.MustExec("set @@tidb_allow_fallback_to_tikv='tiflash'")
	require.NoError(t, cc.handleStmtExecute(ctx, []byte{0x1, 0x0, 0x0, 0x0, 0x1, 0x1, 0x0, 0x0, 0x0}))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/fetchNextErr"))

	// test that TiDB would not retry if the first execution already sends data to client
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/fetchNextErr", "return(\"secondNext\")"))
	tk.MustExec("set @@tidb_allow_fallback_to_tikv='tiflash'")
	require.Error(t, cc.handleQuery(ctx, "select * from t t1 join t t2 on t1.a = t2.a"))
	// Only the first execution will fail: a replay would succeed and hide the error.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/fetchNextErr", `2*return("secondNext")->off`))
	require.Error(t, cc.handleStmtExecute(ctx, []byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0}))
	require.Contains(t, cc.ctx.GetSessionVars().IsolationReadEngines, kv.TiFlash)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/fetchNextErr"))

	// simple TiFlash query (unary + non-streaming)
	tk.MustExec("set @@tidb_allow_batch_cop=0; set @@tidb_allow_mpp=0;")
	require.NoError(t, failpoint.Enable("tikvclient/tikvStoreSendReqResult", "return(\"requestTiFlashError\")"))
	testFallbackWork(t, tk, cc, "select sum(a) from t")
	require.NoError(t, failpoint.Disable("tikvclient/tikvStoreSendReqResult"))

	// TiFlash query based on batch cop (batch + streaming)
	tk.MustExec("set @@tidb_allow_batch_cop=1; set @@tidb_allow_mpp=0;")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/BatchCopRpcErrtiflash0", "return(\"tiflash0\")"))
	testFallbackWork(t, tk, cc, "select count(*) from t")
	if kerneltype.IsClassic() {
		t.Run("write accounting", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set sql_mode='', tidb_allow_fallback_to_tikv='tiflash', tidb_allow_batch_cop=1, tidb_allow_mpp=0, tidb_allow_tiflash_cop=on")
			tk.MustExec("create table keysrc(id int primary key)")
			tk.MustExec("insert into keysrc with recursive s(n) as (select 1 union all select n+1 from s where n < 30) select n from s")
			tk.MustExec("create table dst(id int)")
			tk.MustExec("create resource group key_rg ru_per_sec=10000 query_limit=(processed_keys=100 action=kill)")
			tk.MustExec("set resource group key_rg")
			conn := &clientConn{
				alloc:      arena.NewAllocator(1024),
				chunkAlloc: chunk.NewAllocator(),
				pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
			}
			conn.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})
			// The scalar subquery scans 30 keys before the timeout. Fallback
			// scans those 30 again and another 50 from t.
			sql := "insert into dst select /*+ read_from_storage(tiflash[t]) */ sum(a)+(select sum(id) from keysrc) from t"
			require.ErrorContains(t, conn.handleQuery(t.Context(), sql), "ProcessedKeys = 110(100)")
			stmt, _, _, err := conn.ctx.Prepare(sql)
			require.NoError(t, err)
			require.ErrorContains(t, conn.executePlanCacheStmt(t.Context(), stmt, nil, false), "ProcessedKeys = 110(100)")
			tk.MustQuery("select * from dst").Check(testkit.Rows())
			testWriteFallbackRUReporting(t, tk, conn)
		})
	}
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/BatchCopRpcErrtiflash0"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/batchCopRecvTimeout", "return(true)"))
	testFallbackWork(t, tk, cc, "select count(*) from t")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/batchCopRecvTimeout"))

	// TiFlash MPP query (MPP + streaming)
	tk.MustExec("set @@tidb_allow_batch_cop=0; set @@tidb_allow_mpp=1;")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/mppDispatchTimeout", "return(true)"))
	testFallbackWork(t, tk, cc, "select * from t t1 join t t2 on t1.a = t2.a")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/mppDispatchTimeout"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/mppRecvTimeout", "return(-1)"))
	testFallbackWork(t, tk, cc, "select * from t t1 join t t2 on t1.a = t2.a")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/mppRecvTimeout"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/establishMppConnectionErr", "return(true)"))
	testFallbackWork(t, tk, cc, "select * from t t1 join t t2 on t1.a = t2.a")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/establishMppConnectionErr"))

	// When fallback is not set, TiFlash mpp will return the original error message
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/mppDispatchTimeout", "return(true)"))
	tk.MustExec("set @@tidb_allow_fallback_to_tikv=''")
	tk.MustExec("set @@tidb_allow_mpp=ON")
	tk.MustExec("set @@tidb_enforce_mpp=ON")
	tk.MustExec("set @@tidb_isolation_read_engines='tiflash,tidb'")
	err = cc.handleQuery(ctx, "select count(*) from t")
	require.Error(t, err)
	require.NotEqual(t, err.Error(), tikverr.ErrTiFlashServerTimeout.Error())
}

func testFallbackWork(t *testing.T, tk *testkit.TestKit, cc *clientConn, sql string) {
	ctx := context.Background()
	tk.MustExec("set @@tidb_allow_fallback_to_tikv=''")
	require.Error(t, tk.QueryToErr(sql))
	tk.MustExec("set @@tidb_allow_fallback_to_tikv='tiflash'")

	require.NoError(t, cc.handleQuery(ctx, sql))
	tk.MustQuery("show warnings").Check(testkit.Rows("Error 9012 TiFlash server timeout"))
}

// For issue https://github.com/pingcap/tidb/issues/25069
func TestShowErrors(t *testing.T) {
	store := testkit.CreateMockStore(t)
	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}
	ctx := context.Background()
	tk := testkit.NewTestKit(t, store)
	cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})

	err := cc.handleQuery(ctx, "create database if not exists test;")
	require.NoError(t, err)
	err = cc.handleQuery(ctx, "use test;")
	require.NoError(t, err)

	stmts, err := cc.ctx.Parse(ctx, "drop table idontexist")
	require.NoError(t, err)
	_, err = cc.ctx.ExecuteStmt(ctx, stmts[0])
	require.Error(t, err)
	tk.MustQuery("show errors").Check(testkit.Rows("Error 1051 Unknown table 'test.idontexist'"))
}

func TestHandleAuthPlugin(t *testing.T) {
	store := testkit.CreateMockStore(t)

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)
	ctx := context.Background()

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER unativepassword")
	defer func() {
		tk.MustExec("DROP USER unativepassword")
	}()

	// 5.7 or newer client trying to authenticate with mysql_native_password
	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp := handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthNativePassword,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)

	// 8.0 or newer client trying to authenticate with caching_sha2_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthCachingSha2Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthNativePassword), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// client trying to authenticate with tidb_sm3_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthTiDBSM3Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthNativePassword), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// MySQL 5.1 or older client, without authplugin support
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)

	// === Target account has mysql_native_password ===
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeUser", "return(\"mysql_native_password\")"))

	// 5.7 or newer client trying to authenticate with mysql_native_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthNativePassword,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthNativePassword), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// 8.0 or newer client trying to authenticate with caching_sha2_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthCachingSha2Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthNativePassword), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// client trying to authenticate with tidb_sm3_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthTiDBSM3Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthNativePassword), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// MySQL 5.1 or older client, without authplugin support
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeUser"))

	// === Target account has caching_sha2_password ===
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeUser", "return(\"caching_sha2_password\")"))

	// 5.7 or newer client trying to authenticate with mysql_native_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthNativePassword,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthCachingSha2Password), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// 8.0 or newer client trying to authenticate with caching_sha2_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthCachingSha2Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthCachingSha2Password), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// client trying to authenticate with tidb_sm3_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthTiDBSM3Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthCachingSha2Password), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// MySQL 5.1 or older client, without authplugin support
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.Error(t, err)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeUser"))

	// === Target account has tidb_sm3_password ===
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeUser", "return(\"tidb_sm3_password\")"))

	// 5.7 or newer client trying to authenticate with mysql_native_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthNativePassword,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthTiDBSM3Password), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// 8.0 or newer client trying to authenticate with caching_sha2_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthCachingSha2Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthTiDBSM3Password), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// client trying to authenticate with tidb_sm3_password
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthTiDBSM3Password,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthTiDBSM3Password), resp.Auth)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))

	// MySQL 5.1 or older client, without authplugin support
	cc = &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "unativepassword",
	}
	resp = handshake.Response41{
		Capability: mysql.ClientProtocol41,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.Error(t, err)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeUser"))
}

func TestChangeUserAuth(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create user user1")

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0

	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)

	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		peerHost:     "localhost",
		collation:    mysql.DefaultCollationID,
		capability:   defaultCapability,
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "root",
	}
	ctx := context.Background()
	se, _ := session.CreateSession4Test(store)
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	cc.SetCtx(tc)

	data := []byte{}
	data = append(data, "user1"...)
	data = append(data, 0)
	data = append(data, 1)
	data = append(data, 0)
	data = append(data, "test"...)
	data = append(data, 0)
	data = append(data, 0, 0)
	data = append(data, "unknown"...)
	data = append(data, 0)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/ChangeUserAuthSwitch", fmt.Sprintf("return(\"%s\")", t.Name())))
	err = cc.handleChangeUser(ctx, data)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/ChangeUserAuthSwitch"))
	require.EqualError(t, err, t.Name())
	require.Same(t, tc, cc.getCtx())
	require.Equal(t, "root", cc.user)
}

func TestChangeUserAuthSwitch(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER low_priv")
	salt := []byte("12345678901234567890")
	scramble := func(plugin, password string) []byte {
		if password == "" {
			return []byte{}
		}
		hash := auth.Sha256Hash
		if plugin == mysql.AuthNativePassword {
			hash = auth.Sha1Hash
		} else if plugin == mysql.AuthTiDBSM3Password {
			hash = auth.Sm3Hash
		}
		stage1 := hash([]byte(password))
		stage2 := hash(stage1)
		var mask []byte
		if plugin == mysql.AuthNativePassword {
			mask = hash(append(append([]byte{}, salt...), stage2...))
		} else {
			mask = hash(append(stage2, salt...))
		}
		for i := range stage1 {
			stage1[i] ^= mask[i]
		}
		return stage1
	}
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	for _, testCase := range []struct {
		name             string
		plugin           string
		password         string
		emptySwitch      bool
		noSwitch         bool
		wrongPassword    bool
		omitContinuation bool
	}{
		{name: "native_empty", plugin: mysql.AuthNativePassword},
		{name: "native_empty_response", plugin: mysql.AuthNativePassword, password: "password", emptySwitch: true},
		{name: "native_no_switch", plugin: mysql.AuthNativePassword, password: "password", noSwitch: true},
		{name: "sha2", plugin: mysql.AuthCachingSha2Password, password: "password"},
		{name: "sha2_empty", plugin: mysql.AuthCachingSha2Password},
		{name: "sha2_wrong_password", plugin: mysql.AuthCachingSha2Password, password: "password", wrongPassword: true},
		{name: "sha2_read_error", plugin: mysql.AuthCachingSha2Password, password: "password", omitContinuation: true},
		{name: "sm3", plugin: mysql.AuthTiDBSM3Password, password: "password"},
		{name: "sm3_empty", plugin: mysql.AuthTiDBSM3Password},
		{name: "sm3_read_error", plugin: mysql.AuthTiDBSM3Password, password: "password", omitContinuation: true},
	} {
		for _, emptyPlugin := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/empty_plugin=%t", testCase.name, emptyPlugin), func(t *testing.T) {
				// A full authentication caches the caching_sha2_password digest, so a
				// reused account would take the fast path in the second subtest.
				userName := fmt.Sprintf("%s_%t", testCase.name, emptyPlugin)
				tk.MustExec(fmt.Sprintf("CREATE USER '%s' IDENTIFIED WITH %s BY '%s'", userName, testCase.plugin, testCase.password))
				var input, output bytes.Buffer
				needFullAuth := testCase.plugin != mysql.AuthNativePassword && testCase.password != ""
				if !testCase.noSwitch {
					response := scramble(testCase.plugin, testCase.password)
					if testCase.emptySwitch {
						response = []byte{}
					}
					input.Write(append([]byte{byte(len(response)), 0, 0, 1}, response...))
					if needFullAuth && !testCase.omitContinuation {
						password := testCase.password
						if testCase.wrongPassword {
							password = "wrong_password"
						}
						response = append([]byte(password), 0)
						input.Write(append([]byte{byte(len(response)), 0, 0, 3}, response...))
					}
				}
				brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: input})
				pkt := packetio.New(brc)
				pkt.SetBufWriter(bufio.NewWriter(&output))
				// Cover both synchronous authentication and the post-handshake reader.
				if emptyPlugin {
					pkt.StartReadLoop()
					t.Cleanup(func() { require.NoError(t, brc.Close()) })
				}
				cc := &clientConn{
					connectionID: 1,
					alloc:        arena.NewAllocator(1024),
					chunkAlloc:   chunk.NewAllocator(),
					peerHost:     "localhost",
					collation:    mysql.DefaultCollationID,
					capability:   mysql.ClientProtocol41 | mysql.ClientPluginAuth,
					pkt:          pkt,
					bufReadConn:  brc,
					server:       srv,
					user:         "low_priv",
					authPlugin:   mysql.AuthNativePassword,
					salt:         salt,
					tlsConnState: &tls.ConnectionState{HandshakeComplete: true},
				}
				se, err := session.CreateSession4Test(store)
				require.NoError(t, err)
				require.NoError(t, se.Auth(&auth.UserIdentity{Username: "low_priv", Hostname: "localhost"}, nil, nil, nil))
				oldCtx := &TiDBContext{Session: se, stmts: make(map[int]*TiDBStatement)}
				cc.SetCtx(oldCtx)
				defer func() { require.NoError(t, cc.getCtx().Close()) }()

				initialAuth := scramble(mysql.AuthNativePassword, "password")
				data := append([]byte(userName), 0, byte(len(initialAuth)))
				data = append(data, initialAuth...)
				data = append(data, 0, 0, 0) // empty database and two-byte character set
				if testCase.noSwitch {
					data = append(data, mysql.AuthNativePassword...)
					data = append(data, 0)
				} else if emptyPlugin {
					data = append(data, 0)
				}
				err = cc.handleChangeUser(context.Background(), data)
				denied := testCase.emptySwitch || testCase.wrongPassword || testCase.omitContinuation
				if denied {
					if testCase.omitContinuation {
						require.ErrorIs(t, err, io.EOF)
					} else {
						require.ErrorContains(t, err, "Access denied")
					}
					require.Same(t, oldCtx, cc.getCtx())
					require.Equal(t, "low_priv", cc.user)
					require.Equal(t, mysql.AuthNativePassword, cc.authPlugin)
					testkit.NewTestKitWithSession(t, store, se).MustQuery("SELECT CURRENT_USER()").Check(testkit.Rows("low_priv@%"))
				} else {
					require.NoError(t, err)
					require.Equal(t, userName, cc.ctx.GetSessionVars().User.Username)
				}
				require.NoError(t, cc.flush(context.Background()))
				packets := packetio.New(serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: output}))
				if !testCase.noSwitch {
					response, err := packets.ReadPacket()
					require.NoError(t, err)
					expected := append([]byte{mysql.AuthSwitchRequest}, testCase.plugin...)
					expected = append(expected, 0)
					expected = append(expected, salt...)
					require.Equal(t, append(expected, 0), response)
					packets.SetSequence(2)
					if needFullAuth {
						response, err = packets.ReadPacket()
						require.NoError(t, err)
						require.Equal(t, []byte{1, 4}, response)
						packets.SetSequence(4)
					}
				}
				if !denied {
					response, err := packets.ReadPacket()
					require.NoError(t, err)
					require.Equal(t, mysql.OKHeader, response[0])
				}
				if denied || testCase.plugin == mysql.AuthNativePassword {
					return
				}

				// The next change uses the negotiated plugin and must authenticate
				// without another plugin switch.
				nextUser := userName + "_next"
				tk.MustExec(fmt.Sprintf("CREATE USER IF NOT EXISTS '%s' IDENTIFIED WITH %s BY '%s'", nextUser, testCase.plugin, testCase.password))
				require.Equal(t, testCase.plugin, cc.authPlugin)
				var continuation bytes.Buffer
				if needFullAuth {
					response := append([]byte(testCase.password), 0)
					continuation.Write(append([]byte{byte(len(response)), 0, 0, 1}, response...))
				}
				if emptyPlugin {
					// Stop the old reader before replacing its transport for the next exchange.
					require.NoError(t, brc.Close())
					cc.pkt = nil
				}
				cc.setConn(&testutil.BytesConn{Buffer: continuation})
				cc.pkt.SetBufWriter(bufio.NewWriter(&output))
				cc.pkt.SetSequence(0)
				output.Reset()
				if emptyPlugin {
					cc.pkt.StartReadLoop()
					nextConn := cc.bufReadConn
					t.Cleanup(func() { require.NoError(t, nextConn.Close()) })
				}
				initialAuth = scramble(testCase.plugin, testCase.password)
				data = append([]byte(nextUser), 0, byte(len(initialAuth)))
				data = append(data, initialAuth...)
				data = append(data, 0, 0, 0) // empty database and two-byte character set
				data = append(data, testCase.plugin...)
				data = append(data, 0)
				require.NoError(t, cc.handleChangeUser(context.Background(), data))
				require.Equal(t, nextUser, cc.ctx.GetSessionVars().User.Username)
				require.NoError(t, cc.flush(context.Background()))
				packets = packetio.New(serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: output}))
				if needFullAuth {
					response, err := packets.ReadPacket()
					require.NoError(t, err)
					require.Equal(t, []byte{1, 4}, response)
					packets.SetSequence(2)
				}
				response, err := packets.ReadPacket()
				require.NoError(t, err)
				require.Equal(t, mysql.OKHeader, response[0])
			})
		}
	}
}

// TestChangeUserCachingSha2FastAuth checks that COM_CHANGE_USER to a cached
// caching_sha2_password account is answered with fastAuthOk, with and without a plugin switch.
func TestChangeUserCachingSha2FastAuth(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER low_priv")
	tk.MustExec("CREATE USER sha2fast IDENTIFIED WITH caching_sha2_password BY 'password'")
	salt := []byte("12345678901234567890")
	scramble := auth.CachingSha2Scramble("password", salt)

	primer, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	require.NoError(t, primer.Auth(&auth.UserIdentity{Username: "sha2fast", Hostname: "localhost"}, []byte("password"), salt, nil))
	primer.Close()

	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	for _, authSwitch := range []bool{false, true} {
		t.Run(fmt.Sprintf("auth_switch=%t", authSwitch), func(t *testing.T) {
			connPlugin := mysql.AuthCachingSha2Password
			var input, output bytes.Buffer
			if authSwitch {
				connPlugin = mysql.AuthNativePassword
				// The reply to the switch request. No full authentication follows.
				input.Write(append([]byte{byte(len(scramble)), 0, 0, 1}, scramble...))
			}
			brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: input})
			pkt := packetio.New(brc)
			pkt.SetBufWriter(bufio.NewWriter(&output))
			cc := &clientConn{
				connectionID: 1,
				alloc:        arena.NewAllocator(1024),
				chunkAlloc:   chunk.NewAllocator(),
				peerHost:     "localhost",
				collation:    mysql.DefaultCollationID,
				capability:   mysql.ClientProtocol41 | mysql.ClientPluginAuth,
				pkt:          pkt,
				bufReadConn:  brc,
				server:       srv,
				user:         "low_priv",
				authPlugin:   connPlugin,
				salt:         salt,
				tlsConnState: &tls.ConnectionState{HandshakeComplete: true},
			}
			se, err := session.CreateSession4Test(store)
			require.NoError(t, err)
			require.NoError(t, se.Auth(&auth.UserIdentity{Username: "low_priv", Hostname: "localhost"}, nil, nil, nil))
			cc.SetCtx(&TiDBContext{Session: se, stmts: make(map[int]*TiDBStatement)})
			defer func() { require.NoError(t, cc.getCtx().Close()) }()

			data := append([]byte("sha2fast"), 0, byte(len(scramble)))
			data = append(data, scramble...)
			data = append(data, 0, 0, 0) // empty database and two-byte character set
			data = append(data, connPlugin...)
			data = append(data, 0)
			require.NoError(t, cc.handleChangeUser(context.Background(), data))
			require.Equal(t, "sha2fast", cc.ctx.GetSessionVars().User.Username)
			require.Equal(t, mysql.AuthCachingSha2Password, cc.authPlugin)
			require.NoError(t, cc.flush(context.Background()))

			packets := packetio.New(serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: output}))
			if authSwitch {
				response, err := packets.ReadPacket()
				require.NoError(t, err)
				expected := append([]byte{mysql.AuthSwitchRequest}, mysql.AuthCachingSha2Password...)
				expected = append(expected, 0)
				expected = append(expected, salt...)
				require.Equal(t, append(expected, 0), response)
				packets.SetSequence(2)
			}
			response, err := packets.ReadPacket()
			require.NoError(t, err)
			require.Equal(t, []byte{1, 3}, response)
			response, err = packets.ReadPacket()
			require.NoError(t, err)
			require.Equal(t, mysql.OKHeader, response[0])
			_, err = packets.ReadPacket()
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

// TestHandshakeCachingSha2FastAuthAfterSwitch checks that the scramble a client sends in
// reply to an auth switch request is accepted through fast authentication, without TLS.
func TestHandshakeCachingSha2FastAuthAfterSwitch(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER sha2switch IDENTIFIED WITH caching_sha2_password BY 'password'")
	salt := []byte("12345678901234567890")
	scramble := auth.CachingSha2Scramble("password", salt)

	primer, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	require.NoError(t, primer.Auth(&auth.UserIdentity{Username: "sha2switch", Hostname: "localhost"}, []byte("password"), salt, nil))
	primer.Close()

	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	var input, output bytes.Buffer
	// The reply to the switch request. No full authentication follows.
	input.Write(append([]byte{byte(len(scramble)), 0, 0, 1}, scramble...))
	brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: input})
	pkt := packetio.New(brc)
	pkt.SetBufWriter(bufio.NewWriter(&output))
	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		peerHost:     "localhost",
		collation:    mysql.DefaultCollationID,
		capability:   mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		pkt:          pkt,
		bufReadConn:  brc,
		server:       srv,
		user:         "sha2switch",
		authPlugin:   mysql.AuthNativePassword,
		salt:         salt,
	}
	resp := handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthNativePassword,
		Auth:       []byte("a native scramble..."),
	}
	require.NoError(t, cc.handleAuthPlugin(context.Background(), &resp))
	defer func() { require.NoError(t, cc.getCtx().Close()) }()
	require.Equal(t, mysql.AuthCachingSha2Password, resp.AuthPlugin)
	require.Equal(t, scramble, resp.Auth)

	authData, err := cc.authSha(context.Background(), resp)
	require.NoError(t, err)
	require.NoError(t, cc.openSessionAndDoAuth(authData, resp.AuthPlugin, 0))
	require.Equal(t, "sha2switch", cc.ctx.GetSessionVars().User.Username)
	require.Nil(t, cc.ctx.GetSessionVars().TLSConnectionState)

	packets := packetio.New(serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: output}))
	response, err := packets.ReadPacket()
	require.NoError(t, err)
	expected := append([]byte{mysql.AuthSwitchRequest}, mysql.AuthCachingSha2Password...)
	expected = append(expected, 0)
	expected = append(expected, salt...)
	require.Equal(t, append(expected, 0), response)
	packets.SetSequence(2)
	response, err = packets.ReadPacket()
	require.NoError(t, err)
	require.Equal(t, []byte{1, 3}, response)
	_, err = packets.ReadPacket()
	require.ErrorIs(t, err, io.EOF)
}

func TestChangeUserAuthSocket(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER low_priv")
	tk.MustExec("CREATE USER socket_user IDENTIFIED WITH auth_socket")
	tk.MustExec("CREATE USER socket_mapped IDENTIFIED WITH auth_socket AS 'socket_os_user'")

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()
	t.Cleanup(func() { mockOSUserForAuthSocketTest.Store(nil) })

	for _, protocol := range []struct {
		name       string
		capability uint32
		plugin     []byte
	}{
		{name: "legacy", capability: mysql.ClientProtocol41},
		{name: "empty_plugin", capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth, plugin: []byte{0}},
		{name: "omitted_plugin", capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth},
		{name: "native_plugin", capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth, plugin: append([]byte(mysql.AuthNativePassword), 0)},
	} {
		t.Run(protocol.name, func(t *testing.T) {
			for _, testCase := range []struct {
				name   string
				user   string
				auth   string
				unix   bool
				osUser string
				denied bool
			}{
				{name: "tcp_forged_username", user: "socket_user", auth: "socket_user", denied: true},
				{name: "tcp_empty_auth", user: "socket_user", denied: true},
				{name: "tcp_forged_mapping", user: "socket_mapped", auth: "socket_os_user", denied: true},
				{name: "unix_forged_username", user: "socket_user", auth: "socket_user", unix: true, osUser: "other_os_user", denied: true},
				{name: "unix_empty_auth", user: "socket_user", unix: true, osUser: "other_os_user", denied: true},
				{name: "unix_forged_mapping", user: "socket_mapped", auth: "socket_os_user", unix: true, osUser: "other_os_user", denied: true},
				{name: "unix_matching_username", user: "socket_user", auth: "untrusted_client_data", unix: true, osUser: "socket_user"},
				{name: "unix_matching_mapping", user: "socket_mapped", unix: true, osUser: "socket_os_user"},
			} {
				t.Run(testCase.name, func(t *testing.T) {
					mockOSUserForAuthSocketTest.Store(&testCase.osUser)
					cc := &clientConn{
						connectionID:  1,
						alloc:         arena.NewAllocator(1024),
						chunkAlloc:    chunk.NewAllocator(),
						peerHost:      "localhost",
						collation:     mysql.DefaultCollationID,
						capability:    protocol.capability,
						pkt:           packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
						server:        srv,
						user:          "low_priv",
						dbname:        "test",
						authPlugin:    mysql.AuthNativePassword,
						isUnixSocket:  testCase.unix,
						socketCredUID: uint32(os.Getuid()),
					}
					se, err := session.CreateSession4Test(store)
					require.NoError(t, err)
					require.NoError(t, se.Auth(&auth.UserIdentity{Username: "low_priv", Hostname: "localhost"}, nil, nil, nil))
					oldCtx := &TiDBContext{Session: se, stmts: make(map[int]*TiDBStatement)}
					cc.SetCtx(oldCtx)
					defer func() { require.NoError(t, cc.getCtx().Close()) }()

					data := append([]byte(testCase.user), 0, byte(len(testCase.auth)))
					data = append(data, testCase.auth...)
					data = append(data, 0, 0, 0) // empty database and two-byte character set
					data = append(data, protocol.plugin...)
					err = cc.handleChangeUser(context.Background(), data)
					if testCase.denied {
						require.ErrorContains(t, err, "Access denied")
						require.Same(t, oldCtx, cc.getCtx())
						require.Equal(t, "low_priv", cc.user)
						require.Equal(t, "test", cc.dbname)
						require.Equal(t, mysql.AuthNativePassword, cc.authPlugin)
						require.Equal(t, "low_priv", cc.ctx.GetSessionVars().User.Username)
						testkit.NewTestKitWithSession(t, store, cc.ctx.Session).
							MustQuery("SELECT CURRENT_USER()").Check(testkit.Rows("low_priv@%"))
						return
					}
					require.NoError(t, err)
					require.Equal(t, testCase.user, cc.ctx.GetSessionVars().User.Username)
					require.Equal(t, mysql.AuthSocket, cc.ctx.GetSessionVars().User.AuthPlugin)
				})
			}
		})
	}
}

func TestChangeUserAuthFailureRestoresOldSession(t *testing.T) {
	store := testkit.CreateMockStore(t)

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0

	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)
	defer srv.Close()

	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		peerHost:     "localhost",
		collation:    mysql.DefaultCollationID,
		capability:   mysql.ClientProtocol41,
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "root",
		dbname:       "old_db",
	}
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	require.NoError(t, se.Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	cc.SetCtx(tc)

	data := []byte{}
	data = append(data, "missing_user"...)
	data = append(data, 0)
	data = append(data, 0)
	data = append(data, "new_db"...)
	data = append(data, 0)
	data = append(data, 0, 0)
	err = cc.handleChangeUser(context.Background(), data)
	require.Error(t, err)
	require.Same(t, tc, cc.getCtx())
	require.Equal(t, "root", cc.user)
	require.Equal(t, "old_db", cc.dbname)
	require.Equal(t, "root", cc.ctx.GetSessionVars().User.Username)
}

func TestAuthPlugin2(t *testing.T) {
	store := testkit.CreateMockStore(t)

	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0

	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)

	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "root",
	}
	ctx := context.Background()
	se, _ := session.CreateSession4Test(store)
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	cc.SetCtx(tc)

	resp := handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
	}

	cc.isUnixSocket = true
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	respAuthSwitch, err := cc.checkAuthPlugin(ctx, &resp)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))
	require.Equal(t, []byte(mysql.AuthNativePassword), respAuthSwitch)
	require.NoError(t, err)
}

func TestAuthSessionTokenPlugin(t *testing.T) {
	// create the cert
	tempDir := t.TempDir()
	certPath := filepath.Join(tempDir, "test1_cert.pem")
	keyPath := filepath.Join(tempDir, "test1_key.pem")
	err := util.CreateCertificates(certPath, keyPath, 1024, x509.RSA, x509.UnknownSignatureAlgorithm)
	require.NoError(t, err)

	cfg := config.GetGlobalConfig()
	cfg.Security.SessionTokenSigningCert = certPath
	cfg.Security.SessionTokenSigningKey = keyPath
	cfg.Port = 0
	cfg.Status.StatusPort = 0

	// The global config is read during creating the store.
	store := testkit.CreateMockStore(t)
	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)
	ctx := context.Background()

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER auth_session_token")
	tk.MustExec("CREATE USER another_user")

	tc, err := drv.OpenCtx(uint64(0), 0, uint8(mysql.DefaultCollationID), "", nil, nil)
	require.NoError(t, err)
	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "auth_session_token",
	}
	cc.SetCtx(tc)
	// create a token without TLS
	tk1 := testkit.NewTestKitWithSession(t, store, tc.Session)
	tc.Session.GetSessionVars().ConnectionInfo = cc.connectInfo()
	tk1.Session().Auth(&auth.UserIdentity{Username: "auth_session_token", Hostname: "localhost"}, nil, nil, nil)
	tk1.MustQuery("show session_states")

	// create a token with TLS
	cc.tlsConn = tls.Client(nil, &tls.Config{})
	tc.Session.GetSessionVars().ConnectionInfo = cc.connectInfo()
	tk1.Session().Auth(&auth.UserIdentity{Username: "auth_session_token", Hostname: "localhost"}, nil, nil, nil)
	tk1.MustQuery("show session_states")

	// create a token with UnixSocket
	cc.tlsConn = nil
	cc.isUnixSocket = true
	tc.Session.GetSessionVars().ConnectionInfo = cc.connectInfo()
	rows := tk1.MustQuery("show session_states").Rows()
	//nolint:forcetypeassert
	tokenBytes := []byte(rows[0][1].(string))

	// auth with the token
	resp := handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthTiDBSessionToken,
		Auth:       tokenBytes,
	}
	err = cc.handleAuthPlugin(ctx, &resp)
	require.NoError(t, err)
	err = cc.openSessionAndDoAuth(resp.Auth, resp.AuthPlugin, resp.ZstdLevel)
	require.NoError(t, err)

	// Migration may change the peer address while matching the same wildcard account.
	cc.peerHost = "192.0.2.1"
	err = cc.openSessionAndDoAuth(resp.Auth, resp.AuthPlugin, resp.ZstdLevel)
	require.NoError(t, err)
	cc.peerHost = "localhost"

	// login succeeds even if the password expires now
	tk.MustExec("ALTER USER auth_session_token PASSWORD EXPIRE")
	err = cc.openSessionAndDoAuth([]byte{}, mysql.AuthNativePassword, 0)
	require.ErrorContains(t, err, "Your password has expired")
	err = cc.openSessionAndDoAuth(resp.Auth, resp.AuthPlugin, resp.ZstdLevel)
	require.NoError(t, err)

	// wrong token should fail
	tokenBytes[0] ^= 0xff
	err = cc.openSessionAndDoAuth(resp.Auth, resp.AuthPlugin, resp.ZstdLevel)
	require.ErrorContains(t, err, "Access denied")
	tokenBytes[0] ^= 0xff

	// using the token to auth with another user should fail
	cc.user = "another_user"
	err = cc.openSessionAndDoAuth(resp.Auth, resp.AuthPlugin, resp.ZstdLevel)
	require.ErrorContains(t, err, "Access denied")

	// Case-distinct usernames and different matched hosts are separate accounts.
	tk.MustExec("CREATE USER 'AUTH_SESSION_TOKEN'@'%' IDENTIFIED BY 'other-password'")
	tk.MustExec("CREATE USER 'auth_session_token'@'localhost' IDENTIFIED BY 'other-password'")
	tk.MustExec("GRANT ALL ON *.* TO 'AUTH_SESSION_TOKEN'@'%', 'auth_session_token'@'localhost'")
	cc.user = "AUTH_SESSION_TOKEN"
	err = cc.openSessionAndDoAuth(resp.Auth, resp.AuthPlugin, resp.ZstdLevel)
	require.ErrorContains(t, err, "Access denied")
	cc.user = "auth_session_token"
	err = cc.openSessionAndDoAuth(resp.Auth, resp.AuthPlugin, resp.ZstdLevel)
	require.ErrorContains(t, err, "Access denied")
}

func TestMaxAllowedPacket(t *testing.T) {
	// Test cases from issue 31422: https://github.com/pingcap/tidb/issues/31422
	// The string "SELECT length('') as len;" has 25 chars,
	// so if the string inside '' has a length of 999, the total query reaches the max allowed packet size.

	const maxAllowedPacket = 1024
	var (
		inBuffer  bytes.Buffer
		readBytes []byte
	)

	// The length of total payload is (25 + 999 = 1024).
	bytes := append([]byte{0x00, 0x04, 0x00, 0x00}, fmt.Appendf(nil, "SELECT length('%s') as len;", strings.Repeat("a", 999))...)
	_, err := inBuffer.Write(bytes)
	require.NoError(t, err)
	brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: inBuffer})
	pkt := packetio.New(brc)
	pkt.SetMaxAllowedPacket(maxAllowedPacket)
	readBytes, err = pkt.ReadPacket()
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("SELECT length('%s') as len;", strings.Repeat("a", 999)), string(readBytes))
	require.Equal(t, uint8(1), pkt.Sequence())

	// The length of total payload is (25 + 1000 = 1025).
	inBuffer.Reset()
	bytes = append([]byte{0x01, 0x04, 0x00, 0x00}, fmt.Appendf(nil, "SELECT length('%s') as len;", strings.Repeat("a", 1000))...)
	_, err = inBuffer.Write(bytes)
	require.NoError(t, err)
	brc = serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: inBuffer})
	pkt = packetio.New(brc)
	pkt.SetMaxAllowedPacket(maxAllowedPacket)
	_, err = pkt.ReadPacket()
	require.Error(t, err)

	// The length of total payload is (25 + 488 = 513).
	// Two separate packets would NOT exceed the limitation of maxAllowedPacket.
	inBuffer.Reset()
	bytes = append([]byte{0x01, 0x02, 0x00, 0x00}, fmt.Appendf(nil, "SELECT length('%s') as len;", strings.Repeat("a", 488))...)
	_, err = inBuffer.Write(bytes)
	require.NoError(t, err)
	brc = serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: inBuffer})
	pkt = packetio.New(brc)
	pkt.SetMaxAllowedPacket(maxAllowedPacket)
	readBytes, err = pkt.ReadPacket()
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("SELECT length('%s') as len;", strings.Repeat("a", 488)), string(readBytes))
	require.Equal(t, uint8(1), pkt.Sequence())
	inBuffer.Reset()
	bytes = append([]byte{0x01, 0x02, 0x00, 0x01}, fmt.Appendf(nil, "SELECT length('%s') as len;", strings.Repeat("b", 488))...)
	_, err = inBuffer.Write(bytes)
	require.NoError(t, err)
	brc = serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: inBuffer})
	pkt.SetBufferedReadConn(brc)
	readBytes, err = pkt.ReadPacket()
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("SELECT length('%s') as len;", strings.Repeat("b", 488)), string(readBytes))
	require.Equal(t, uint8(2), pkt.Sequence())

	if kerneltype.IsNextGen() {
		originalMode := deploymode.Get()
		originalMaxAllowedPacket := config.GetGlobalConfig().MaxAllowedPacket
		t.Cleanup(func() {
			require.NoError(t, deploymode.Set(originalMode))
			config.UpdateGlobal(func(c *config.Config) {
				c.MaxAllowedPacket = originalMaxAllowedPacket
			})
		})

		require.NoError(t, deploymode.Set(deploymode.Starter))
		config.UpdateGlobal(func(c *config.Config) {
			c.MaxAllowedPacket = maxAllowedPacket
		})

		store := testkit.CreateMockStore(t)
		tc, err := NewTiDBDriver(store).OpenCtx(1, 0, mysql.DefaultCollationID, "", nil, nil)
		require.NoError(t, err)
		require.False(t, tc.GetSessionVars().CommonGlobalLoaded)
		require.Equal(t, uint64(maxAllowedPacket), tc.GetSessionVars().MaxAllowedPacket)

		inBuffer.Reset()
		bytes = append([]byte{0x00, 0x08, 0x00, 0x00}, strings.Repeat("a", 2048)...)
		_, err = inBuffer.Write(bytes)
		require.NoError(t, err)
		brc = serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: inBuffer})
		cc := &clientConn{pkt: packetio.New(brc)}
		cc.SetCtx(tc)
		_, err = cc.readPacket()
		require.ErrorContains(t, err, "Got a packet bigger than 'max_allowed_packet' bytes")
	}
}

func TestOkEof(t *testing.T) {
	store := testkit.CreateMockStore(t)

	var outBuffer bytes.Buffer
	tidbdrv := NewTiDBDriver(store)
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	defer server.Close()

	cc := &clientConn{
		connectionID: 1,
		salt:         []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14},
		server:       server,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuffer)),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		alloc:        arena.NewAllocator(512),
		chunkAlloc:   chunk.NewAllocator(),
		capability:   mysql.ClientProtocol41 | mysql.ClientDeprecateEOF,
	}

	tk := testkit.NewTestKit(t, store)
	ctx := &TiDBContext{Session: tk.Session()}
	cc.SetCtx(ctx)

	err = cc.writeOK(context.Background())
	require.NoError(t, err)
	require.Equal(t, []byte{0x7, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0}, outBuffer.Bytes())

	outBuffer.Reset()
	err = cc.writeEOF(context.Background(), cc.ctx.Status())
	require.NoError(t, err)
	err = cc.flush(context.TODO())
	require.NoError(t, err)
	require.Equal(t, mysql.EOFHeader, outBuffer.Bytes()[4])
	require.Equal(t, []byte{0x7, 0x0, 0x0, 0x1, 0xfe, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0}, outBuffer.Bytes())
}

func TestExtensionChangeUser(t *testing.T) {
	defer extension.Reset()
	extension.Reset()

	logged := false
	var logTp extension.ConnEventTp
	var logInfo *extension.ConnEventInfo
	require.NoError(t, extension.Register("test", extension.WithSessionHandlerFactory(func() *extension.SessionHandler {
		return &extension.SessionHandler{
			OnConnectionEvent: func(tp extension.ConnEventTp, info *extension.ConnEventInfo) {
				require.False(t, logged)
				logTp = tp
				logInfo = info
				logged = true
			},
		}
	})))

	extensions, err := extension.GetExtensions()
	require.NoError(t, err)

	store := testkit.CreateMockStore(t)

	var outBuffer bytes.Buffer
	tidbdrv := NewTiDBDriver(store)
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	defer server.Close()

	cc := &clientConn{
		connectionID: 1,
		salt:         []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14},
		server:       server,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuffer)),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		alloc:        arena.NewAllocator(512),
		chunkAlloc:   chunk.NewAllocator(),
		capability:   mysql.ClientProtocol41,
		extensions:   extensions.NewSessionExtensions(),
	}

	tk := testkit.NewTestKit(t, store)
	ctx := &TiDBContext{Session: tk.Session()}
	cc.SetCtx(ctx)
	tk.MustExec("create user user1")
	tk.MustExec("create user user2")
	tk.MustExec("create database db1")
	tk.MustExec("create database db2")
	tk.MustExec("grant select on db1.* to user1@'%'")
	tk.MustExec("grant select on db2.* to user2@'%'")

	// change user.
	doDispatch := func(req dispatchInput) {
		inBytes := append([]byte{req.com}, req.in...)
		err = cc.dispatch(context.Background(), packetio.Command{Type: inBytes[0], Data: inBytes[1:]})
		require.Equal(t, req.err, err)
		if err == nil {
			err = cc.flush(context.TODO())
			require.NoError(t, err)
			require.Equal(t, req.out, outBuffer.Bytes())
		} else {
			_ = cc.flush(context.TODO())
		}
		outBuffer.Reset()
	}

	expectedConnInfo := extension.ConnEventInfo{
		ConnectionInfo: cc.connectInfo(),
		ActiveRoles:    []*auth.RoleIdentity{},
	}
	expectedConnInfo.User = "user1"
	expectedConnInfo.DB = "db1"

	require.False(t, logged)
	userData := append([]byte("user1"), 0x0, 0x0)
	userData = append(userData, []byte("db1")...)
	userData = append(userData, 0x0)
	doDispatch(dispatchInput{
		com: mysql.ComChangeUser,
		in:  userData,
		err: nil,
		out: []byte{0x7, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
	})
	require.True(t, logged)
	require.Equal(t, extension.ConnReset, logTp)
	require.Equal(t, expectedConnInfo.ActiveRoles, logInfo.ActiveRoles)
	require.Equal(t, expectedConnInfo.Error, logInfo.Error)
	require.Equal(t, *(expectedConnInfo.ConnectionInfo), *(logInfo.ConnectionInfo))

	logged = false
	logTp = 0
	logInfo = nil
	expectedConnInfo.User = "user2"
	expectedConnInfo.DB = "db2"
	userData = append([]byte("user2"), 0x0, 0x0)
	userData = append(userData, []byte("db2")...)
	userData = append(userData, 0x0)
	doDispatch(dispatchInput{
		com: mysql.ComChangeUser,
		in:  userData,
		err: nil,
		out: []byte{0x7, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
	})
	require.True(t, logged)
	require.Equal(t, extension.ConnReset, logTp)
	require.Equal(t, expectedConnInfo.ActiveRoles, logInfo.ActiveRoles)
	require.Equal(t, expectedConnInfo.Error, logInfo.Error)
	require.Equal(t, *(expectedConnInfo.ConnectionInfo), *(logInfo.ConnectionInfo))

	logged = false
	logTp = 0
	logInfo = nil
	doDispatch(dispatchInput{
		com: mysql.ComResetConnection,
		in:  nil,
		err: nil,
		out: []byte{0x7, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0},
	})
	require.True(t, logged)
	require.Equal(t, extension.ConnReset, logTp)
	require.Equal(t, expectedConnInfo.ActiveRoles, logInfo.ActiveRoles)
	require.Equal(t, expectedConnInfo.Error, logInfo.Error)
	require.Equal(t, *(expectedConnInfo.ConnectionInfo), *(logInfo.ConnectionInfo))
}

func TestAuthSha(t *testing.T) {
	store := testkit.CreateMockStore(t)

	var outBuffer bytes.Buffer
	tidbdrv := NewTiDBDriver(store)
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	server, err := NewServer(cfg, tidbdrv)
	require.NoError(t, err)
	defer server.Close()

	cc := &clientConn{
		connectionID: 1,
		salt:         []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14},
		server:       server,
		pkt:          packetio.NewForTest(bufio.NewWriter(&outBuffer)),
		collation:    mysql.DefaultCollationID,
		peerHost:     "localhost",
		alloc:        arena.NewAllocator(512),
		chunkAlloc:   chunk.NewAllocator(),
		capability:   mysql.ClientProtocol41,
	}

	tk := testkit.NewTestKit(t, store)
	ctx := &TiDBContext{Session: tk.Session()}
	cc.SetCtx(ctx)

	resp := handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		AuthPlugin: mysql.AuthCachingSha2Password,
		Auth:       []byte{}, // No password
	}

	authData, err := cc.authSha(context.Background(), resp)
	require.NoError(t, err)

	// If no password is specified authSha() should return an empty byte slice
	// which differs from when a password is specified as that should trigger
	// fastAuthFail and the rest of the auth process.
	require.Equal(t, authData, []byte{})
	require.Empty(t, outBuffer.Bytes())

	// Without a cache entry the server asks for the full authentication (0x04) and reads the password.
	tk.MustExec("CREATE USER sha2user IDENTIFIED WITH caching_sha2_password BY 'secret'")
	cc.user = "sha2user"
	resp.Auth = auth.CachingSha2Scramble("secret", cc.salt)

	fullAuthReply := append([]byte("secret"), 0)
	inBuffer := bytes.NewBuffer(append([]byte{byte(len(fullAuthReply)), 0, 0, 1}, fullAuthReply...))
	brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: *inBuffer})
	cc.pkt = packetio.New(brc)
	cc.pkt.SetBufWriter(bufio.NewWriter(&outBuffer))
	cc.bufReadConn = brc

	authData, err = cc.authSha(context.Background(), resp)
	require.NoError(t, err)
	require.Equal(t, []byte("secret"), authData)
	require.Equal(t, []byte{2, 0, 0, 0, 1, 4}, outBuffer.Bytes())
	outBuffer.Reset()

	// After a full authentication a valid scramble is accepted (0x03) without reading another packet.
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "sha2user", Hostname: "localhost"}, []byte("secret"), cc.salt, nil))
	cc.pkt = packetio.NewForTest(bufio.NewWriter(&outBuffer))

	authData, err = cc.authSha(context.Background(), resp)
	require.NoError(t, err)
	require.Equal(t, resp.Auth, authData)
	require.Equal(t, []byte{2, 0, 0, 0, 1, 3}, outBuffer.Bytes())
	outBuffer.Reset()

	// A scramble for the wrong password still triggers the full authentication.
	resp.Auth = auth.CachingSha2Scramble("wrong", cc.salt)
	inBuffer = bytes.NewBuffer(append([]byte{byte(len(fullAuthReply)), 0, 0, 1}, fullAuthReply...))
	brc = serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: *inBuffer})
	cc.pkt = packetio.New(brc)
	cc.pkt.SetBufWriter(bufio.NewWriter(&outBuffer))
	cc.bufReadConn = brc

	authData, err = cc.authSha(context.Background(), resp)
	require.NoError(t, err)
	require.Equal(t, []byte("secret"), authData)
	require.Equal(t, []byte{2, 0, 0, 0, 1, 4}, outBuffer.Bytes())
}

// TestAuthShaScrambleInPlaceOfPassword checks that after fastAuthFail a valid scramble is
// not accepted in the packet that carries the password, while a password is.
func TestAuthShaScrambleInPlaceOfPassword(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// 32 bytes, the length of a scramble.
	password := "0123456789abcdef0123456789abcdef"
	tk.MustExec("CREATE USER sha2slot IDENTIFIED WITH caching_sha2_password BY '" + password + "'")
	salt := []byte("12345678901234567890")

	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	login := func() error {
		se, err := session.CreateSession4Test(store)
		require.NoError(t, err)
		defer se.Close()
		return se.Auth(&auth.UserIdentity{Username: "sha2slot", Hostname: "localhost"}, []byte(password), salt, nil)
	}
	// authSha sends a wrong scramble as the handshake response and then continuation.
	authSha := func(continuation []byte) ([]byte, error) {
		var input, output bytes.Buffer
		input.Write(append([]byte{byte(len(continuation)), 0, 0, 1}, continuation...))
		brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: input})
		pkt := packetio.New(brc)
		pkt.SetBufWriter(bufio.NewWriter(&output))
		cc := &clientConn{
			connectionID: 1,
			salt:         salt,
			server:       srv,
			pkt:          pkt,
			bufReadConn:  brc,
			collation:    mysql.DefaultCollationID,
			peerHost:     "localhost",
			alloc:        arena.NewAllocator(512),
			chunkAlloc:   chunk.NewAllocator(),
			capability:   mysql.ClientProtocol41,
			user:         "sha2slot",
		}
		se, err := session.CreateSession4Test(store)
		require.NoError(t, err)
		defer se.Close()
		cc.SetCtx(&TiDBContext{Session: se, stmts: make(map[int]*TiDBStatement)})
		authData, err := cc.authSha(context.Background(), handshake.Response41{
			Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
			AuthPlugin: mysql.AuthCachingSha2Password,
			Auth:       auth.CachingSha2Scramble("guess", salt),
		})
		require.Equal(t, []byte{2, 0, 0, 0, 1, 4}, output.Bytes())
		return authData, err
	}

	require.NoError(t, login())

	// The password itself is passed on, although it is as long as a scramble.
	authData, err := authSha(append([]byte(password), 0))
	require.NoError(t, err)
	require.Equal(t, []byte(password), authData)

	// The scramble of the right password is refused with the error a wrong password gets.
	_, err = authSha(auth.CachingSha2Scramble(password, salt))
	require.ErrorContains(t, err, "Access denied")
}

// TestAuthShaFastAuthAtConnectionLimit checks that authSha answers fastAuthFail for a
// valid scramble while the user is at its connection limit, where the login is refused
// before the password is checked.
func TestAuthShaFastAuthAtConnectionLimit(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER sha2limit IDENTIFIED WITH caching_sha2_password BY 'secret' WITH MAX_USER_CONNECTIONS 1")
	salt := []byte("12345678901234567890")

	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	newConn := func(pkt *packetio.PacketIO) *clientConn {
		cc := &clientConn{
			connectionID: 1,
			salt:         salt,
			server:       srv,
			pkt:          pkt,
			collation:    mysql.DefaultCollationID,
			peerHost:     "localhost",
			alloc:        arena.NewAllocator(512),
			chunkAlloc:   chunk.NewAllocator(),
			capability:   mysql.ClientProtocol41,
			user:         "sha2limit",
		}
		se, err := session.CreateSession4Test(store)
		require.NoError(t, err)
		t.Cleanup(se.Close)
		cc.SetCtx(&TiDBContext{Session: se, stmts: make(map[int]*TiDBStatement)})
		return cc
	}
	// reply returns the answer of authSha to the scramble of the right password, and the
	// result of the login that follows on the same connection.
	reply := func() (byte, error) {
		var input, output bytes.Buffer
		input.Write([]byte{7, 0, 0, 1, 's', 'e', 'c', 'r', 'e', 't', 0})
		brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: input})
		pkt := packetio.New(brc)
		pkt.SetBufWriter(bufio.NewWriter(&output))
		cc := newConn(pkt)
		cc.bufReadConn = brc
		authData, err := cc.authSha(context.Background(), handshake.Response41{
			Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
			AuthPlugin: mysql.AuthCachingSha2Password,
			Auth:       auth.CachingSha2Scramble("secret", salt),
		})
		require.NoError(t, err)
		require.Len(t, output.Bytes(), 6)
		return output.Bytes()[5], cc.openSessionAndDoAuth(authData, mysql.AuthCachingSha2Password, 0)
	}
	const fastAuthOk, fastAuthFail = 3, 4

	limited := newConn(packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))))
	require.NoError(t, limited.ctx.Auth(&auth.UserIdentity{Username: "sha2limit", Hostname: "localhost"}, []byte("secret"), salt, nil))
	answer, err := reply()
	require.NoError(t, err)
	require.EqualValues(t, fastAuthOk, answer)

	release, err := limited.increaseUserConnectionsCount()
	require.NoError(t, err)
	core, logs := observer.New(zap.ErrorLevel)
	restoreLog := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{})
	defer restoreLog()
	// The login is refused although the password sent after fastAuthFail is right. The
	// refusal is logged once, by the login and not by authSha.
	answer, err = reply()
	require.True(t, errors.ErrorEqual(err, servererr.ErrTooManyUserConnections), "%v", err)
	require.EqualValues(t, fastAuthFail, answer)
	require.Equal(t, 1, logs.FilterMessage("the maximum allowed connections exceeded").Len())

	release()
	answer, err = reply()
	require.NoError(t, err)
	require.EqualValues(t, fastAuthOk, answer)
}

// TestAuthShaFailedLoginTracking checks that authSha always asks an account with
// FAILED_LOGIN_ATTEMPTS for the full authentication. Its reply to the scramble would
// otherwise tell whether a guessed password is right before the guess is counted.
func TestAuthShaFailedLoginTracking(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER sha2track IDENTIFIED WITH caching_sha2_password BY 'secret' FAILED_LOGIN_ATTEMPTS 2 PASSWORD_LOCK_TIME 1")
	salt := []byte("12345678901234567890")

	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	login := func(authData []byte) error {
		se, err := session.CreateSession4Test(store)
		require.NoError(t, err)
		defer se.Close()
		return se.Auth(&auth.UserIdentity{Username: "sha2track", Hostname: "localhost"}, authData, salt, nil)
	}
	scramble := auth.CachingSha2Scramble("secret", salt)
	// exchange sends the scramble of the right password as the handshake response and
	// continuation after fastAuthFail. It returns what authSha passes on to Auth.
	exchange := func(continuation []byte) []byte {
		var input, output bytes.Buffer
		input.Write(append([]byte{byte(len(continuation)), 0, 0, 1}, continuation...))
		brc := serverutil.NewBufferedReadConn(&testutil.BytesConn{Buffer: input})
		pkt := packetio.New(brc)
		pkt.SetBufWriter(bufio.NewWriter(&output))
		cc := &clientConn{
			connectionID: 1,
			salt:         salt,
			server:       srv,
			pkt:          pkt,
			bufReadConn:  brc,
			collation:    mysql.DefaultCollationID,
			peerHost:     "localhost",
			alloc:        arena.NewAllocator(512),
			chunkAlloc:   chunk.NewAllocator(),
			capability:   mysql.ClientProtocol41,
			user:         "sha2track",
		}
		se, err := session.CreateSession4Test(store)
		require.NoError(t, err)
		defer se.Close()
		cc.SetCtx(&TiDBContext{Session: se, stmts: make(map[int]*TiDBStatement)})
		authData, err := cc.authSha(context.Background(), handshake.Response41{
			Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
			AuthPlugin: mysql.AuthCachingSha2Password,
			Auth:       scramble,
		})
		require.NoError(t, err)
		require.Equal(t, []byte{2, 0, 0, 0, 1, 4}, output.Bytes())
		return authData
	}

	// A full authentication does not make the next one fast.
	require.NoError(t, login([]byte("secret")))
	require.Equal(t, []byte("secret"), exchange([]byte("secret\x00")))
	require.NoError(t, login([]byte("secret")))

	// A scramble is never accepted, so one sent in place of the password is checked as a
	// password and counted as a failed login. The exchange itself is not counted, so the
	// account is locked by the second failed login, not by the first.
	require.Equal(t, scramble, exchange(scramble))
	require.ErrorContains(t, login(scramble), "(using password: YES)")
	require.ErrorContains(t, login(scramble), "Account is blocked")
	require.ErrorContains(t, login([]byte("secret")), "Account is blocked")
}

func TestProcessInfoForExecuteCommand(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}
	ctx := context.Background()

	tk.MustExec("use test")
	cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})

	tk.MustExec("create table t (col1 int)")

	// simple prepare and execute
	require.NoError(t, cc.HandleStmtPrepare(ctx, "select sum(col1) from t"))
	require.NoError(t, cc.handleStmtExecute(ctx, []byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0}))
	require.Equal(t, cc.ctx.Session.ShowProcess().Info, "select sum(col1) from t")

	// prepare and execute with params
	require.NoError(t, cc.HandleStmtPrepare(ctx, "select sum(col1) from t where col1 < ? and col1 > 100"))
	// 1 params, length of nullBitMap is 1, `0x8, 0x0` represents the type, and the following `0x10, 0x0....` is the param
	// 10
	require.NoError(t, cc.handleStmtExecute(ctx, []byte{0x2, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0,
		0x1, 0x8, 0x0,
		0x0A, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0}))
	require.Equal(t, cc.ctx.Session.ShowProcess().Info, "select sum(col1) from t where col1 < ? and col1 > 100")
}

func TestLDAPAuthSwitch(t *testing.T) {
	store := testkit.CreateMockStore(t)
	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	drv := NewTiDBDriver(store)
	srv, err := NewServer(cfg, drv)
	require.NoError(t, err)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER test_simple_ldap IDENTIFIED WITH authentication_ldap_simple AS 'uid=test_simple_ldap,dc=example,dc=com'")

	cc := &clientConn{
		connectionID: 1,
		alloc:        arena.NewAllocator(1024),
		chunkAlloc:   chunk.NewAllocator(),
		pkt:          packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
		server:       srv,
		user:         "test_simple_ldap",
	}
	se, _ := session.CreateSession4Test(store)
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	cc.SetCtx(tc)
	cc.isUnixSocket = true

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch", "return(1)"))
	respAuthSwitch, err := cc.checkAuthPlugin(context.Background(), &handshake.Response41{
		Capability: mysql.ClientProtocol41 | mysql.ClientPluginAuth,
		User:       "test_simple_ldap",
	})
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeAuthSwitch"))
	require.NoError(t, err)
	require.Equal(t, []byte(mysql.AuthMySQLClearPassword), respAuthSwitch)
}

func TestEmptyOrgName(t *testing.T) {
	inputs := []dispatchInput{
		{
			com: mysql.ComQuery,
			in:  append([]byte("SELECT DATE_FORMAT(CONCAT('2023-07-0', a), '%Y')  AS 'YEAR' FROM test.t"), 0x0),
			err: nil,
			out: []byte{0x1, 0x0, 0x0, 0x0, 0x1, // 1 column
				0x1a, 0x0, 0x0,
				0x1, 0x3, 0x64, 0x65, 0x66, // catalog
				0x0,                         // schema
				0x0,                         // table name
				0x0,                         // org table
				0x4, 0x59, 0x45, 0x41, 0x52, // name 'YEAR'
				0x0, // org name
				0xc, 0x2e, 0x0, 0x2c, 0x0, 0x0, 0x0, 0xfd, 0x0, 0x0, 0x1f, 0x0, 0x0, 0x1, 0x0, 0x0, 0x2, 0xfe, 0x5, 0x0,
				0x0, 0x3, 0x4, 0x32, 0x30, 0x32, 0x33, 0x1, 0x0, 0x0, 0x4, 0xfe},
		},
	}

	testDispatch(t, inputs, 0)
}

func TestStats(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	stats := &compressionStats{}

	// No compression
	vars := tk.Session().GetSessionVars()
	m, err := stats.Stats(vars)
	require.NoError(t, err)
	require.Equal(t, "OFF", m["Compression"])
	require.Equal(t, "", m["Compression_algorithm"])
	require.Equal(t, 0, m["Compression_level"])

	// zlib compression
	vars.CompressionAlgorithm = mysql.CompressionZlib
	m, err = stats.Stats(vars)
	require.NoError(t, err)
	require.Equal(t, "ON", m["Compression"])
	require.Equal(t, "zlib", m["Compression_algorithm"])
	require.Equal(t, mysql.ZlibCompressDefaultLevel, m["Compression_level"])

	// zstd compression, with level 1
	vars.CompressionAlgorithm = mysql.CompressionZstd
	vars.CompressionLevel = 1
	m, err = stats.Stats(vars)
	require.NoError(t, err)
	require.Equal(t, "ON", m["Compression"])
	require.Equal(t, "zstd", m["Compression_algorithm"])
	require.Equal(t, 1, m["Compression_level"])
}

func TestCloseConn(t *testing.T) {
	var outBuffer bytes.Buffer

	store, _ := testkit.CreateMockStoreAndDomain(t)
	cfg := serverutil.NewTestConfig()
	cfg.Port = 0
	cfg.Status.StatusPort = 0
	drv := NewTiDBDriver(store)
	server, err := NewServer(cfg, drv)
	require.NoError(t, err)

	cc := &clientConn{
		connectionID: 0,
		salt: []byte{
			0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A,
			0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14,
		},
		server:     server,
		pkt:        packetio.NewForTest(bufio.NewWriter(&outBuffer)),
		collation:  mysql.DefaultCollationID,
		peerHost:   "localhost",
		alloc:      arena.NewAllocator(512),
		chunkAlloc: chunk.NewAllocator(),
		capability: mysql.ClientProtocol41,
	}

	var wg sync.WaitGroup
	const numGoroutines = 10
	wg.Add(numGoroutines)
	for range numGoroutines {
		go func() {
			defer wg.Done()
			err := closeConn(cc)
			require.NoError(t, err)
		}()
	}
	wg.Wait()
}

func TestConnAddMetrics(t *testing.T) {
	// Test env setup
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table query_total_test (id int primary key)")

	srv, err := NewServer(serverutil.NewTestConfig(), NewTiDBDriver(store))
	require.NoError(t, err)
	defer srv.Close()

	var response bytes.Buffer
	cc := &clientConn{
		server:     srv,
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(&response)),
	}
	tc := &TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)}
	cc.SetCtx(tc)
	vars := tk.Session().GetSessionVars()
	tc.SetClientCapability(vars.ClientCapability | mysql.ClientMultiStatements)
	ctx := context.Background()
	metricGroup := resourcegroup.DefaultResourceGroupName

	// checkOutcome dispatches a command and checks its result and counter changes.
	checkOutcome := func(command packetio.Command, cmdLabel, result, sqlType string) {
		t.Helper()
		total := metrics.QueryTotalCounter.WithLabelValues(cmdLabel, result, metricGroup)
		typed := metrics.QueryBySQLTypeTotalCounter.WithLabelValues(cmdLabel, result, metricGroup, sqlType)
		totalBefore, typedBefore := promtestutils.ToFloat64(total), promtestutils.ToFloat64(typed)
		defaultTotal := metrics.QueryTotalCounter.WithLabelValues(cmdLabel, result, resourcegroup.DefaultResourceGroupName)
		defaultTyped := metrics.QueryBySQLTypeTotalCounter.WithLabelValues(cmdLabel, result, resourcegroup.DefaultResourceGroupName, sqlType)
		defaultTotalBefore, defaultTypedBefore := promtestutils.ToFloat64(defaultTotal), promtestutils.ToFloat64(defaultTyped)
		start := time.Now()
		err := cc.dispatch(ctx, command)
		if result == "Error" {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		cc.addQueryMetrics(command.Type, start, err)
		require.Equal(t, totalBefore+1, promtestutils.ToFloat64(total), "%s/%s/%s", cmdLabel, result, metricGroup)
		require.Equal(t, typedBefore+1, promtestutils.ToFloat64(typed), "%s/%s/%s/%s", cmdLabel, result, metricGroup, sqlType)
		if metricGroup != resourcegroup.DefaultResourceGroupName {
			require.Equal(t, defaultTotalBefore, promtestutils.ToFloat64(defaultTotal), "%s/%s/default", cmdLabel, result)
			require.Equal(t, defaultTypedBefore, promtestutils.ToFloat64(defaultTyped), "%s/%s/default/%s", cmdLabel, result, sqlType)
		}
	}

	// checkQuery checks the result and counters for a text SQL command.
	checkQuery := func(sql, result, sqlType string) {
		t.Helper()
		checkOutcome(packetio.Command{Type: mysql.ComQuery, Data: []byte(sql)}, "Query", result, sqlType)
	}

	prepareBinary := func(sql string) packetio.Command {
		t.Helper()
		response.Reset()
		checkOutcome(packetio.Command{Type: mysql.ComStmtPrepare, Data: []byte(sql)}, "StmtPrepare", "OK", "Other")
		// The prepare response contains the statement ID after the packet header and status byte.
		const statementIDOffset = 5
		require.GreaterOrEqual(t, response.Len(), statementIDOffset+4)
		stmtID := binary.LittleEndian.Uint32(response.Bytes()[statementIDOffset:])
		stmt := tc.GetStatement(int(stmtID))
		require.NotNil(t, stmt)
		t.Cleanup(func() { require.NoError(t, stmt.Close()) })

		payload := make([]byte, 9)
		binary.LittleEndian.PutUint32(payload, stmtID)
		payload[5] = 1 // Iteration count.
		return packetio.Command{Type: mysql.ComStmtExecute, Data: payload}
	}

	const setOperation = "select 1 union all select 2"
	// Check default resource group counters
	require.Equal(t, resourcegroup.DefaultResourceGroupName, vars.ResourceGroupName)
	checkQuery("select id from query_total_test", "OK", "Select")
	checkQuery(setOperation, "OK", "Select")
	checkQuery("select 1 intersect select 1", "OK", "Select")
	checkQuery("select 1 except select 2", "OK", "Select")
	checkQuery("select missing_col from query_total_test", "Error", "Select")
	checkQuery("select from", "Error", "Other")
	checkQuery("select 1; insert into query_total_test values (1)", "OK", "Other")
	checkQuery("insert into query_total_test values (3)", "OK", "Insert")

	// Check that an empty resource group uses the same counters as the default group.
	vars.ResourceGroupName = ""
	checkQuery("select 1", "OK", "Select")
	checkQuery("select from", "Error", "Other")
	// An uncached command still uses the empty resource group label.
	metricGroup = ""
	checkOutcome(packetio.Command{Type: mysql.ComEnd}, fmt.Sprint(mysql.ComEnd), "Error", "Other")
	vars.ResourceGroupName = resourcegroup.DefaultResourceGroupName
	metricGroup = resourcegroup.DefaultResourceGroupName

	// Check counters not in cache
	checkOutcome(packetio.Command{Type: mysql.ComCreateDB}, fmt.Sprint(mysql.ComCreateDB), "Error", "Other")
	checkOutcome(packetio.Command{Type: mysql.ComEnd}, fmt.Sprint(mysql.ComEnd), "Error", "Other")

	// Check that prepare/execute statements are counted correctly
	execute := prepareBinary("insert into query_total_test values (2)")
	checkOutcome(execute, "StmtExecute", "OK", "Insert")
	checkOutcome(execute, "StmtExecute", "Error", "Insert")
	checkOutcome(packetio.Command{Type: mysql.ComStmtExecute, Data: make([]byte, 9)}, "StmtExecute", "Error", "Other")
	checkOutcome(prepareBinary(setOperation), "StmtExecute", "OK", "Select")

	// Check non-default resource groups
	tk.MustExec("create resource group query_total_test RU_PER_SEC = UNLIMITED")
	tk.MustExec("set resource group query_total_test")
	metricGroup = "query_total_test"
	tk.MustExec("prepare query_total_read from 'select id from query_total_test'")
	checkQuery("execute query_total_read", "OK", "Select")
	tk.MustExec(fmt.Sprintf("prepare query_total_set_operation from '%s'", setOperation))
	checkQuery("execute query_total_set_operation", "OK", "Select")
	checkQuery("execute missing_statement", "Error", "Other")
	// The earlier execution inserted this key, so it still fails in the named group.
	checkOutcome(execute, "StmtExecute", "Error", "Insert")

	// Reusing metric labels must not keep the first query packet alive.
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) { c.Status.RecordDBLabel = true })
	const query = "select /*+ resource_group(query_total_test) */ id from test.query_total_test where id = 1"
	data := []byte(query + " /*" + strings.Repeat("x", 64<<10) + "*/")
	checkOutcome(packetio.Command{Type: mysql.ComQuery, Data: data}, "Query", "OK", "Select")
	checkQuery(query, "OK", "Select")
	t.Run("database label", func(t *testing.T) {
		require.Equal(t, "test", cc.cmdMetrics.db)
		require.NotSame(t, &data[strings.Index(query, "test.query_total_test")], unsafe.StringData(cc.cmdMetrics.db))
	})
	t.Run("resource group label", func(t *testing.T) {
		require.Equal(t, metricGroup, cc.cmdMetrics.group)
		require.NotSame(t, &data[strings.Index(query, metricGroup)], unsafe.StringData(cc.cmdMetrics.group))
	})

	count, err := promtestutils.GatherAndCount(prometheus.DefaultGatherer, "tidb_server_query_by_sql_type_total")
	require.NoError(t, err)
	require.Positive(t, count)
}

func TestConnIACacheMetrics(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	cc := &clientConn{}
	cc.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})
	vars := tk.Session().GetSessionVars()
	vars.StmtCtx.StmtType = "Select"
	dbNames := metricsutil.GetDBNames(vars)
	require.Len(t, dbNames, 1)
	hits := metrics.IACacheHitCount.WithLabelValues("Select", dbNames[0])
	misses := metrics.IARemoteReadSegmentCount.WithLabelValues("Select", dbNames[0])

	for _, tt := range []struct {
		name string
		scan *tikvutil.ScanDetail
	}{
		{"cache only", &tikvutil.ScanDetail{IaCacheHitCount: 7}},
		{"remote only", &tikvutil.ScanDetail{IaRemoteReadSegmentCount: 3}},
		{"mixed", &tikvutil.ScanDetail{IaCacheHitCount: 5, IaRemoteReadSegmentCount: 2}},
		{"zero", &tikvutil.ScanDetail{}},
		{"no scan details", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			vars.StmtCtx.SyncExecDetails.Reset()
			vars.StmtCtx.MergeScanDetail(tt.scan)
			hitsBefore, missesBefore := promtestutils.ToFloat64(hits), promtestutils.ToFloat64(misses)
			cc.addQueryMetrics(mysql.ComQuery, time.Now(), nil)
			var wantHits, wantMisses float64
			if tt.scan != nil {
				wantHits = float64(tt.scan.IaCacheHitCount)
				wantMisses = float64(tt.scan.IaRemoteReadSegmentCount)
			}
			require.Equal(t, wantHits, promtestutils.ToFloat64(hits)-hitsBefore)
			require.Equal(t, wantMisses, promtestutils.ToFloat64(misses)-missesBefore)
		})
	}
	// Switching labels must rebind the scan counters too.
	for _, stmtType := range []string{"Update", "Select"} {
		vars.StmtCtx.StmtType = stmtType
		vars.StmtCtx.SyncExecDetails.Reset()
		vars.StmtCtx.MergeScanDetail(&tikvutil.ScanDetail{IaCacheHitCount: 2})
		counter := metrics.IACacheHitCount.WithLabelValues(stmtType, dbNames[0])
		before := promtestutils.ToFloat64(counter)
		cc.addQueryMetrics(mysql.ComQuery, time.Now(), nil)
		require.Equal(t, before+2, promtestutils.ToFloat64(counter))
	}
	count, err := promtestutils.GatherAndCount(prometheus.DefaultGatherer, "tidb_server_ia_cache_hit_count")
	require.NoError(t, err)
	require.Positive(t, count)
}

func TestStatementDurationMetrics(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table statement_duration (id int primary key, v int)")
	cc := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        packetio.NewForTest(bufio.NewWriter(bytes.NewBuffer(nil))),
	}
	tc := &TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)}
	cc.SetCtx(tc)
	vars := tk.Session().GetSessionVars()
	// Isolate observations from bootstrap and background internal SQL without resetting global metrics.
	tk.MustExec("create resource group statement_duration_test RU_PER_SEC = UNLIMITED")
	tk.MustExec("set resource group statement_duration_test")
	tc.SetClientCapability(vars.ClientCapability | mysql.ClientMultiStatements)
	ctx := context.Background()
	readHistogram := func(observer prometheus.Observer) *dto.Metric {
		metric, ok := observer.(prometheus.Metric)
		require.True(t, ok)
		value := &dto.Metric{}
		require.NoError(t, metric.Write(value))
		return value
	}
	statementMetric := func(sqlType string) *dto.Metric {
		return readHistogram(metrics.QueryDurationHistogram.WithLabelValues(sqlType, "", vars.ResourceGroupName))
	}

	t.Run("multi statement timing", func(t *testing.T) {
		insertBefore := statementMetric("Insert").GetHistogram()
		updateBefore := statementMetric("Update").GetHistogram()
		var statementTypes []string
		tk.Session().SetValue(breakpoint.NotifyBreakPointFuncKey, func(_ string) {
			statementTypes = append(statementTypes, vars.StmtCtx.StmtType)
			if vars.StmtCtx.StmtType == "Insert" {
				// Simulate a slow INSERT and parsing without sleeping. The UPDATE must get its own clock.
				vars.StartTime = vars.StartTime.Add(-time.Hour)
				vars.DurationParse = time.Minute
			}
		})
		t.Cleanup(func() { tk.Session().ClearValue(breakpoint.NotifyBreakPointFuncKey) })
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/util/breakpoint/"+sessiontxn.BreakPointBeforeExecutorFirstRun, "return")
		start := time.Now()
		err := cc.handleQuery(ctx, "insert into statement_duration values (1, 0); update statement_duration set v = v + 1 where id = 1")
		require.NoError(t, err)
		elapsed := time.Since(start).Seconds()
		require.Equal(t, []string{"Insert", "Update"}, statementTypes)
		insert := statementMetric("Insert").GetHistogram()
		update := statementMetric("Update").GetHistogram()
		require.Equal(t, insertBefore.GetSampleCount()+1, insert.GetSampleCount())
		require.Equal(t, updateBefore.GetSampleCount()+1, update.GetSampleCount())
		require.GreaterOrEqual(t, insert.GetSampleSum()-insertBefore.GetSampleSum(), (time.Hour + time.Minute).Seconds())
		for i, bucket := range insert.GetBucket() {
			if bucket.GetUpperBound() < (time.Hour + time.Minute).Seconds() {
				require.Equal(t, insertBefore.GetBucket()[i].GetCumulativeCount(), bucket.GetCumulativeCount())
			}
		}
		// Bound by the measured whole command, not a fixed latency ceiling that flakes on slow CI.
		require.LessOrEqual(t, update.GetSampleSum()-updateBefore.GetSampleSum(), elapsed)

		// The server histogram still measures one whole command, labeled as MultiStmt.
		dbNames := metricsutil.GetDBNames(vars)
		require.Len(t, dbNames, 1)
		query := metrics.CommandDurationHistogram.WithLabelValues("MultiStmt", dbNames[0], vars.ResourceGroupName)
		lastStmtQuery := metrics.CommandDurationHistogram.WithLabelValues("Update", dbNames[0], vars.ResourceGroupName)
		lastStmtQueryBefore := readHistogram(lastStmtQuery).GetHistogram().GetSampleCount()
		queryBefore := readHistogram(query).GetHistogram()
		cc.addQueryMetrics(mysql.ComQuery, start, nil)
		queryAfter := readHistogram(query).GetHistogram()
		require.Equal(t, queryBefore.GetSampleCount()+1, queryAfter.GetSampleCount())
		require.Equal(t, lastStmtQueryBefore, readHistogram(lastStmtQuery).GetHistogram().GetSampleCount())
		require.GreaterOrEqual(t, queryAfter.GetSampleSum()-queryBefore.GetSampleSum(), elapsed)
		require.LessOrEqual(t, queryAfter.GetSampleSum()-queryBefore.GetSampleSum(), time.Since(start).Seconds())
		require.Equal(t, update.GetSampleCount(), statementMetric("Update").GetHistogram().GetSampleCount())

		labels := map[string]string{}
		for _, label := range statementMetric("Insert").GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		require.Equal(t, map[string]string{"sql_type": "Insert", "db": "", "resource_group": vars.ResourceGroupName}, labels)
		buckets := prometheus.ExponentialBuckets(0.0005, 2, 29)
		require.Len(t, insert.GetBucket(), len(buckets))
		for i, upperBound := range buckets {
			require.Equal(t, upperBound, insert.GetBucket()[i].GetUpperBound())
		}
		require.Positive(t, promtestutils.CollectAndCount(metrics.QueryDurationHistogram, "tidb_server_handle_query_duration_seconds"))
		require.Positive(t, promtestutils.CollectAndCount(metrics.CommandDurationHistogram, "tidb_server_handle_command_duration_seconds"))
	})

	t.Run("database labels", func(t *testing.T) {
		restoreConfig := config.RestoreFunc()
		t.Cleanup(restoreConfig)
		config.UpdateGlobal(func(conf *config.Config) { conf.Status.RecordDBLabel = true })
		tk.MustExec("create database statement_duration_other")
		tk.MustExec("create table statement_duration_other.t (id int primary key)")
		t.Cleanup(func() { tk.MustExec("drop database statement_duration_other") })
		byDB := func(db string) *dto.Histogram {
			return readHistogram(metrics.QueryDurationHistogram.WithLabelValues("Select", db, vars.ResourceGroupName)).GetHistogram()
		}
		testBefore, otherBefore := byDB("test"), byDB("statement_duration_other")
		emptyBefore := byDB("").GetSampleCount()
		start := time.Now()
		require.NoError(t, cc.handleQuery(ctx, "select * from test.statement_duration; select * from statement_duration_other.t"))
		require.Equal(t, testBefore.GetSampleCount()+1, byDB("test").GetSampleCount())
		require.Equal(t, otherBefore.GetSampleCount()+1, byDB("statement_duration_other").GetSampleCount())
		// Keep the command's original last-statement DB labeling; statements use their own DBs.
		command := metrics.CommandDurationHistogram.WithLabelValues("MultiStmt", "statement_duration_other", vars.ResourceGroupName)
		commandBefore := readHistogram(command).GetHistogram().GetSampleCount()
		cc.addQueryMetrics(mysql.ComQuery, start, nil)
		require.Equal(t, commandBefore+1, readHistogram(command).GetHistogram().GetSampleCount())

		testBefore, otherBefore = byDB("test"), byDB("statement_duration_other")
		require.NoError(t, cc.handleQuery(ctx, "select a.id from test.statement_duration a join test.statement_duration b on a.id = b.id join statement_duration_other.t c on a.id = c.id"))
		testAfter, otherAfter := byDB("test"), byDB("statement_duration_other")
		// A cross-DB statement is observed once per distinct DB, even with multiple tables in one DB.
		require.Equal(t, testBefore.GetSampleCount()+1, testAfter.GetSampleCount())
		require.Equal(t, otherBefore.GetSampleCount()+1, otherAfter.GetSampleCount())
		require.InDelta(t, testAfter.GetSampleSum()-testBefore.GetSampleSum(), otherAfter.GetSampleSum()-otherBefore.GetSampleSum(), 1e-9)
		require.Equal(t, emptyBefore, byDB("").GetSampleCount())

		// A statement without table references falls back to the current database.
		require.NoError(t, cc.handleQuery(ctx, "select 1"))
		require.Equal(t, testAfter.GetSampleCount()+1, byDB("test").GetSampleCount())
		require.Equal(t, otherAfter.GetSampleCount(), byDB("statement_duration_other").GetSampleCount())
	})

	t.Run("command label boundaries", func(t *testing.T) {
		checkCommand := func(cmd byte, err error, label string) {
			dbNames := metricsutil.GetDBNames(vars)
			require.Len(t, dbNames, 1)
			multi := metrics.CommandDurationHistogram.WithLabelValues("MultiStmt", dbNames[0], vars.ResourceGroupName)
			single := metrics.CommandDurationHistogram.WithLabelValues("Select", dbNames[0], vars.ResourceGroupName)
			multiBefore := readHistogram(multi).GetHistogram().GetSampleCount()
			singleBefore := readHistogram(single).GetHistogram().GetSampleCount()
			cc.addQueryMetrics(cmd, time.Now(), err)
			if label == "MultiStmt" {
				multiBefore++
			} else {
				singleBefore++
			}
			require.Equal(t, multiBefore, readHistogram(multi).GetHistogram().GetSampleCount())
			require.Equal(t, singleBefore, readHistogram(single).GetHistogram().GetSampleCount())
		}
		for _, tt := range []struct {
			sql     string
			label   string
			wantErr bool
		}{
			{"select 1; select 2", "MultiStmt", false},
			{"select * from statement_duration_missing; select 2", "MultiStmt", true},
			{"select 1", "Select", false},
			{"select 'a;b';", "Select", false},
			{"", "Select", false},
			{"select from", "Select", true},
		} {
			// Every case follows a multi-statement request to catch stale session state.
			require.NoError(t, cc.handleQuery(ctx, "select 1; select 2"))
			err := cc.handleQuery(ctx, tt.sql)
			require.Equal(t, tt.wantErr, err != nil, tt.sql)
			checkCommand(mysql.ComQuery, err, tt.label)
		}

		require.NoError(t, cc.handleQuery(ctx, "select 1; select 2"))
		checkCommand(mysql.ComPing, nil, "Select")
		stmt, _, _, err := tc.Prepare("select 1")
		require.NoError(t, err)
		defer func() { require.NoError(t, stmt.Close()) }()
		rs, err := stmt.Execute(ctx, nil)
		require.NoError(t, err)
		rs.Close()
		checkCommand(mysql.ComStmtExecute, nil, "Select")

		capability, mode := vars.ClientCapability, vars.MultiStatementMode
		t.Cleanup(func() {
			tc.SetClientCapability(capability)
			vars.MultiStatementMode = mode
		})
		tc.SetClientCapability(capability &^ mysql.ClientMultiStatements)
		vars.MultiStatementMode = variable.OffInt
		err = cc.handleQuery(ctx, "select 1; select 2")
		require.Error(t, err)
		checkCommand(mysql.ComQuery, err, "MultiStmt")
	})

	t.Run("prepared execute and resultset close", func(t *testing.T) {
		before := statementMetric("Select").GetHistogram().GetSampleCount()
		stmt, _, _, err := tc.Prepare("select v from statement_duration where id = 1")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, stmt.Close()) })
		require.Equal(t, before, statementMetric("Select").GetHistogram().GetSampleCount())
		for i := uint64(0); i < 2; i++ {
			rs, err := stmt.Execute(ctx, nil)
			require.NoError(t, err)
			require.NotNil(t, rs)
			require.Equal(t, before+i, statementMetric("Select").GetHistogram().GetSampleCount())
			rs.Close()
			require.Equal(t, before+i+1, statementMetric("Select").GetHistogram().GetSampleCount())
			rs.Close()
			require.Equal(t, before+i+1, statementMetric("Select").GetHistogram().GetSampleCount())
		}
	})

	t.Run("text prepare and execute", func(t *testing.T) {
		prepareBefore := statementMetric("Prepare").GetHistogram().GetSampleCount()
		selectBefore := statementMetric("Select").GetHistogram().GetSampleCount()
		require.NoError(t, cc.handleQuery(ctx, "prepare duration_stmt from 'select 1'; execute duration_stmt; deallocate prepare duration_stmt"))
		require.Equal(t, prepareBefore+1, statementMetric("Prepare").GetHistogram().GetSampleCount())
		require.Equal(t, selectBefore+1, statementMetric("Select").GetHistogram().GetSampleCount())
	})

	t.Run("parse and compile errors", func(t *testing.T) {
		before := statementMetric("Select").GetHistogram().GetSampleCount()
		require.Error(t, cc.handleQuery(ctx, "select from"))
		require.Error(t, cc.handleQuery(ctx, "select * from statement_duration_missing"))
		require.Equal(t, before, statementMetric("Select").GetHistogram().GetSampleCount())
	})

	for _, withParseError := range []bool{false, true} {
		name := "compile error then binary execute"
		if withParseError {
			name = "compile error then parse error then binary execute"
		}
		t.Run(name, func(t *testing.T) {
			// Prepare first: preparing after the error could hide stale parse timing.
			stmt, _, _, err := tc.Prepare("select 1")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, stmt.Close()) })
			t.Cleanup(func() { vars.DurationParse = 0 })
			before := statementMetric("Select").GetHistogram()
			stmts, err := tk.Session().Parse(ctx, "select * from test.statement_duration_missing")
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			// Deterministically model an expensive successful parse followed by an early
			// compile error, which does not reach FinishExecuteStmt.
			vars.DurationParse = time.Hour
			rs, err := tk.Session().ExecuteStmt(ctx, stmts[0])
			require.EqualError(t, err, "[schema:1146]Table 'test.statement_duration_missing' doesn't exist")
			require.Nil(t, rs)
			if withParseError {
				_, err = tk.Session().Parse(ctx, "select from")
				require.Error(t, err)
				// Keep going on failure so the same red run also exposes the metric leak.
				if vars.DurationParse != 0 {
					t.Errorf("Parse error retained stale DurationParse: %s", vars.DurationParse)
				}
			}
			require.Equal(t, before.GetSampleCount(), statementMetric("Select").GetHistogram().GetSampleCount())
			require.Equal(t, before.GetSampleSum(), statementMetric("Select").GetHistogram().GetSampleSum())

			start := time.Now()
			preparedRS, err := stmt.Execute(ctx, nil)
			require.NoError(t, err)
			require.NotNil(t, preparedRS)
			t.Cleanup(func() { preparedRS.Close() })
			// Check before Close resets timing: binary execution has no parse cost.
			if vars.DurationParse != 0 {
				t.Errorf("binary execution inherited stale DurationParse: %s", vars.DurationParse)
			}
			require.Equal(t, before.GetSampleCount(), statementMetric("Select").GetHistogram().GetSampleCount())
			preparedRS.Close()
			elapsed := time.Since(start).Seconds()
			after := statementMetric("Select").GetHistogram()
			require.Equal(t, before.GetSampleCount()+1, after.GetSampleCount())
			require.Zero(t, vars.DurationParse)
			// Use the whole measured execution interval rather than a fixed CI latency limit.
			require.LessOrEqual(t, after.GetSampleSum()-before.GetSampleSum(), elapsed)
		})
	}

	t.Run("binary protocol execute after compile error", func(t *testing.T) {
		stmt, _, _, err := tc.Prepare("select 1")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, stmt.Close()) })
		t.Cleanup(func() { vars.DurationParse = 0 })
		stmts, err := tk.Session().Parse(ctx, "select * from test.statement_duration_missing")
		require.NoError(t, err)
		// Model an expensive parse without sleeping; compilation fails before statement cleanup.
		vars.DurationParse = time.Hour
		rs, err := tk.Session().ExecuteStmt(ctx, stmts[0])
		require.EqualError(t, err, "[schema:1146]Table 'test.statement_duration_missing' doesn't exist")
		require.Nil(t, rs)
		before := statementMetric("Select").GetHistogram()
		data := make([]byte, 9)
		binary.LittleEndian.PutUint32(data, uint32(stmt.ID()))
		data[5] = 1 // iteration count; no parameters and no cursor
		start := time.Now()
		require.NoError(t, cc.handleStmtExecute(ctx, data))
		after := statementMetric("Select").GetHistogram()
		require.Equal(t, before.GetSampleCount()+1, after.GetSampleCount())
		require.LessOrEqual(t, after.GetSampleSum()-before.GetSampleSum(), time.Since(start).Seconds())
	})

	t.Run("execution error", func(t *testing.T) {
		require.NoError(t, cc.handleQuery(ctx, "insert into statement_duration values (2, 0)"))
		before := statementMetric("Insert").GetHistogram().GetSampleCount()
		require.Error(t, cc.handleQuery(ctx, "insert into statement_duration values (2, 2)"))
		require.Equal(t, before+1, statementMetric("Insert").GetHistogram().GetSampleCount())
	})

	t.Run("nested restricted SQL", func(t *testing.T) {
		showBefore := statementMetric("Show").GetHistogram()
		selectBefore := statementMetric("Select").GetHistogram()
		internalBefore := statementMetric(metrics.LblInternal).GetHistogram()
		command := metrics.CommandDurationHistogram.WithLabelValues(metrics.LblInternal, "", vars.ResourceGroupName)
		commandBefore := readHistogram(command).GetHistogram().GetSampleCount()

		var outerStartTime time.Time
		tk.Session().SetValue(breakpoint.NotifyBreakPointFuncKey, func(_ string) {
			if !vars.InRestrictedSQL && vars.StmtCtx.StmtType == "Show" {
				// Simulate outer execution and parsing before the nested SQL, without sleeping.
				vars.StartTime = vars.StartTime.Add(-time.Hour)
				vars.DurationParse = time.Minute
				outerStartTime = vars.StartTime
			}
		})
		t.Cleanup(func() { tk.Session().ClearValue(breakpoint.NotifyBreakPointFuncKey) })
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/util/breakpoint/"+sessiontxn.BreakPointBeforeExecutorFirstRun, "return")

		// SHOW TABLE STATUS runs restricted SQL on the current session. Its inner
		// result set must remain internal, without hiding or resetting the outer statement.
		start := time.Now()
		require.NoError(t, cc.handleQuery(ctx, "show table status from test"))
		elapsed := time.Since(start).Seconds()
		require.False(t, outerStartTime.IsZero())
		show := statementMetric("Show").GetHistogram()
		require.Equal(t, showBefore.GetSampleCount()+1, show.GetSampleCount())
		require.GreaterOrEqual(t, show.GetSampleSum()-showBefore.GetSampleSum(), (time.Hour + time.Minute).Seconds())
		for i, bucket := range show.GetBucket() {
			if bucket.GetUpperBound() < (time.Hour + time.Minute).Seconds() {
				require.Equal(t, showBefore.GetBucket()[i].GetCumulativeCount(), bucket.GetCumulativeCount())
			}
		}
		require.Equal(t, outerStartTime, vars.StartTime)
		require.Zero(t, vars.DurationParse)
		require.Equal(t, selectBefore.GetSampleCount(), statementMetric("Select").GetHistogram().GetSampleCount())
		internal := statementMetric(metrics.LblInternal).GetHistogram()
		require.Equal(t, internalBefore.GetSampleCount()+1, internal.GetSampleCount())
		require.LessOrEqual(t, internal.GetSampleSum()-internalBefore.GetSampleSum(), elapsed)
		require.Equal(t, commandBefore+1, readHistogram(command).GetHistogram().GetSampleCount())
		require.False(t, vars.InRestrictedSQL)
		require.False(t, vars.StmtCtx.InRestrictedSQL)
		require.Equal(t, "Show", vars.StmtCtx.StmtType)

		// The next user statement must not inherit the outer statement's synthetic timing.
		start = time.Now()
		require.NoError(t, cc.handleQuery(ctx, "select 1"))
		elapsed = time.Since(start).Seconds()
		selectAfter := statementMetric("Select").GetHistogram()
		require.Equal(t, selectBefore.GetSampleCount()+1, selectAfter.GetSampleCount())
		require.LessOrEqual(t, selectAfter.GetSampleSum()-selectBefore.GetSampleSum(), elapsed)
	})

	t.Run("internal result set close", func(t *testing.T) {
		before := statementMetric("Select").GetHistogram().GetSampleCount()
		internalCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnOthers)
		rs, err := tk.Session().ExecuteInternal(internalCtx, "select 1")
		require.NoError(t, err)
		require.NotNil(t, rs)
		require.False(t, vars.InRestrictedSQL)
		require.True(t, vars.StmtCtx.InRestrictedSQL)
		require.NoError(t, rs.Next(internalCtx, rs.NewChunk(nil)))
		require.NoError(t, rs.Close())
		// The restored session flag must not turn an internal statement into a user sample.
		require.Equal(t, before, statementMetric("Select").GetHistogram().GetSampleCount())
	})

	t.Run("restricted helper retains internal sample", func(t *testing.T) {
		internalBefore := statementMetric(metrics.LblInternal).GetHistogram()
		command := metrics.CommandDurationHistogram.WithLabelValues(metrics.LblInternal, "", vars.ResourceGroupName)
		commandBefore := readHistogram(command).GetHistogram()
		selectBefore := statementMetric("Select").GetHistogram().GetSampleCount()
		internalCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnOthers)
		_, _, err := tk.Session().GetRestrictedSQLExecutor().ExecRestrictedSQL(internalCtx, nil, "select /*+ RESOURCE_GROUP(statement_duration_test) */ 1")
		require.NoError(t, err)
		internalAfter := statementMetric(metrics.LblInternal).GetHistogram()
		commandAfter := readHistogram(command).GetHistogram()
		require.Equal(t, internalBefore.GetSampleCount()+1, internalAfter.GetSampleCount())
		require.Equal(t, commandBefore.GetSampleCount()+1, commandAfter.GetSampleCount())
		require.InDelta(t, internalAfter.GetSampleSum()-internalBefore.GetSampleSum(), commandAfter.GetSampleSum()-commandBefore.GetSampleSum(), 1e-9)
		require.Equal(t, selectBefore, statementMetric("Select").GetHistogram().GetSampleCount())
	})

	t.Run("restricted SQL", func(t *testing.T) {
		before := statementMetric("Select").GetHistogram().GetSampleCount()
		vars.InRestrictedSQL = true
		t.Cleanup(func() { vars.InRestrictedSQL = false })
		internalCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnOthers)
		require.NoError(t, cc.handleQuery(internalCtx, "select v from statement_duration where id = 1"))
		require.Equal(t, before, statementMetric("Select").GetHistogram().GetSampleCount())
	})
}

func TestIssue54335(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	// There is no underlying netCon, use failpoint to avoid panic
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/server/FakeClientConn", "return(1)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/server/FakeClientConn"))
	}()

	connID := uint64(1)
	se.SetConnectionID(connID)
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
	}
	cc := &clientConn{
		connectionID: connID,
		server: &Server{
			capability: defaultCapability,
		},
		pkt:        packetio.NewForTest(bufio.NewWriter(io.Discard)),
		alloc:      arena.NewAllocator(32 * 1024),
		chunkAlloc: chunk.NewAllocator(),
	}
	cc.SetCtx(tc)
	srv := &Server{
		clients: map[uint64]*clientConn{
			connID: cc,
		},
		dom: dom,
	}
	handle := dom.ExpensiveQueryHandle().SetSessionManager(srv)
	go handle.Run()

	session.MustExec(t, se, "use test;")
	session.MustExec(t, se, "CREATE TABLE testTable2 (id bigint,  age int)")
	str := fmt.Sprintf("insert into testTable2 values(%d, %d)", 1, 1)
	session.MustExec(t, se, str)
	for range 14 {
		session.MustExec(t, se, "insert into testTable2 select * from testTable2")
	}

	times := 100
	for ; times > 0; times-- {
		// Test with -race
		_ = cc.handleQuery(context.Background(), "select /*+ MAX_EXECUTION_TIME(1)*/  * FROM testTable2;")
	}
}

func TestParseHandshakeAttrsTruncation(t *testing.T) {
	// Save and restore global atomic counters.
	origSize := vardef.ConnectAttrsSize.Load()
	origLongest := vardef.ConnectAttrsLongestSeen.Load()
	origLost := vardef.ConnectAttrsLost.Load()
	defer func() {
		vardef.ConnectAttrsSize.Store(origSize)
		vardef.ConnectAttrsLongestSeen.Store(origLongest)
		vardef.ConnectAttrsLost.Store(origLost)
	}()

	t.Run("exceeds limit truncation", func(t *testing.T) {
		vardef.ConnectAttrsSize.Store(5) // very small limit
		vardef.ConnectAttrsLongestSeen.Store(0)
		vardef.ConnectAttrsLost.Store(0)

		// Construct payload
		// Capability: ClientProtocol41 | ClientConnectAtts
		var clientCap uint32 = mysql.ClientProtocol41 | mysql.ClientConnectAtts

		var buf bytes.Buffer
		// Header (32 bytes)
		binary.Write(&buf, binary.LittleEndian, clientCap)
		binary.Write(&buf, binary.LittleEndian, uint32(0)) // MaxPacketSize
		buf.WriteByte(0)                                   // Collation
		buf.Write(make([]byte, 23))                        // Reserved

		// Body
		buf.WriteString("root")
		buf.WriteByte(0) // User null-term

		buf.WriteByte(0) // Auth null-term

		// Attrs: "ab":"cd" (4), "ef":"gh" (4). Total = 8. Limit = 5.
		attrsBuf := bytes.NewBuffer(nil)
		// K1
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("ab")
		// V1
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("cd")
		// K2
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("ef")
		// V2
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("gh")

		attrsBytes := attrsBuf.Bytes()
		buf.WriteByte(byte(len(attrsBytes))) // 12 bytes total length (includes len enc overhead or just payload?)
		// ParseLengthEncodedInt parses the integer. It returns the integer value.
		// HandshakeResponseBody uses this value as the length of the *bytes* to consume for attributes.
		// The bytes consumed are then passed to parseAttrs.
		// parseAttrs expects `[len][str][len][str]`.
		// So `attrsBytes` is correct.
		buf.Write(attrsBytes)

		data := buf.Bytes()

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.NoError(t, err)

		// Check truncation
		require.Len(t, p.Attrs, 2)
		require.Equal(t, "cd", p.Attrs["ab"])
		val, ok := p.Attrs["_truncated"]
		require.True(t, ok)
		require.Equal(t, "4", val)

		require.Equal(t, int64(1), vardef.ConnectAttrsLost.Load())
		require.Equal(t, int64(8), vardef.ConnectAttrsLongestSeen.Load()) // 4+4=8
	})

	t.Run("limit 0 disables collection", func(t *testing.T) {
		vardef.ConnectAttrsSize.Store(0)
		vardef.ConnectAttrsLongestSeen.Store(0)
		vardef.ConnectAttrsLost.Store(0)

		var clientCap uint32 = mysql.ClientProtocol41 | mysql.ClientConnectAtts
		var buf bytes.Buffer
		binary.Write(&buf, binary.LittleEndian, clientCap)
		binary.Write(&buf, binary.LittleEndian, uint32(0))
		buf.WriteByte(0)
		buf.Write(make([]byte, 23))
		buf.WriteString("root")
		buf.WriteByte(0)
		buf.WriteByte(0)

		attrsBuf := bytes.NewBuffer(nil)
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("ab")
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("cd")
		attrsBytes := attrsBuf.Bytes()
		buf.WriteByte(byte(len(attrsBytes)))
		buf.Write(attrsBytes)
		data := buf.Bytes()

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.NoError(t, err)

		require.Len(t, p.Attrs, 0)
		require.Equal(t, int64(0), vardef.ConnectAttrsLost.Load())
		require.Equal(t, int64(0), vardef.ConnectAttrsLongestSeen.Load())
	})

	t.Run("limit 65536 acceptance", func(t *testing.T) {
		vardef.ConnectAttrsSize.Store(65536)
		vardef.ConnectAttrsLongestSeen.Store(0)
		vardef.ConnectAttrsLost.Store(0)

		var clientCap uint32 = mysql.ClientProtocol41 | mysql.ClientConnectAtts
		var buf bytes.Buffer
		binary.Write(&buf, binary.LittleEndian, clientCap)
		binary.Write(&buf, binary.LittleEndian, uint32(0))
		buf.WriteByte(0)
		buf.Write(make([]byte, 23))
		buf.WriteString("root")
		buf.WriteByte(0)
		buf.WriteByte(0)

		attrsBuf := bytes.NewBuffer(nil)
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("ab")
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("cd")
		attrsBytes := attrsBuf.Bytes()
		buf.WriteByte(byte(len(attrsBytes)))
		buf.Write(attrsBytes)
		data := buf.Bytes()

		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.NoError(t, err)

		// 65536 should easily accept everything
		require.Len(t, p.Attrs, 1)
		require.Equal(t, "cd", p.Attrs["ab"])

		require.Equal(t, int64(0), vardef.ConnectAttrsLost.Load())
		require.Equal(t, int64(4), vardef.ConnectAttrsLongestSeen.Load())
	})

	t.Run("limit 1MiB rejection", func(t *testing.T) {
		// Construct payload declaring > 1 MiB of attributes.
		var clientCap uint32 = mysql.ClientProtocol41 | mysql.ClientConnectAtts

		var buf bytes.Buffer
		// Header (32 bytes)
		binary.Write(&buf, binary.LittleEndian, clientCap)
		binary.Write(&buf, binary.LittleEndian, uint32(0))
		buf.WriteByte(0)
		buf.Write(make([]byte, 23))
		// Body
		buf.WriteString("root")
		buf.WriteByte(0)
		buf.WriteByte(0)

		// Encode a length-encoded integer of 1<<20 + 1 (1 MiB + 1 byte).
		// 0xfd prefix = 3-byte little-endian integer (range 65536–16777215).
		// 1048577 = 0x100001 → LE bytes: 0x01, 0x00, 0x10.
		buf.WriteByte(0xfd)
		buf.WriteByte(0x01)
		buf.WriteByte(0x00)
		buf.WriteByte(0x10)

		// The 1 MiB check fires before the bounds-check on
		// data[offset : offset+num], so no panic is expected.

		data := buf.Bytes()
		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.Error(t, err)
		require.Contains(t, err.Error(), "connection refused: session connection attributes exceed the 1 MiB hard limit")
	})

	t.Run("no limit", func(t *testing.T) {
		vardef.ConnectAttrsSize.Store(-1) // -1 means no limit up to 64KB
		vardef.ConnectAttrsLongestSeen.Store(0)
		vardef.ConnectAttrsLost.Store(0)

		var clientCap uint32 = mysql.ClientProtocol41 | mysql.ClientConnectAtts

		var buf bytes.Buffer
		// Header (32 bytes)
		binary.Write(&buf, binary.LittleEndian, clientCap)
		binary.Write(&buf, binary.LittleEndian, uint32(0))
		buf.WriteByte(0)
		buf.Write(make([]byte, 23))
		// Body
		buf.WriteString("root")
		buf.WriteByte(0)
		buf.WriteByte(0)

		// Attrs: "ab":"cd", "ef":"gh". Total = 8.
		attrsBuf := bytes.NewBuffer(nil)
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("ab")
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("cd")
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("ef")
		attrsBuf.WriteByte(2)
		attrsBuf.WriteString("gh")

		attrsBytes := attrsBuf.Bytes()
		buf.WriteByte(byte(len(attrsBytes)))
		buf.Write(attrsBytes)

		data := buf.Bytes()
		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.NoError(t, err)

		// All attrs should be accepted, no truncation.
		require.Len(t, p.Attrs, 2)
		require.Equal(t, "cd", p.Attrs["ab"])
		require.Equal(t, "gh", p.Attrs["ef"])
		_, hasTruncated := p.Attrs["_truncated"]
		require.False(t, hasTruncated)

		require.Equal(t, int64(0), vardef.ConnectAttrsLost.Load())
		require.Equal(t, int64(8), vardef.ConnectAttrsLongestSeen.Load())
	})

	t.Run("longest_seen not updated for large payloads", func(t *testing.T) {
		// Attrs >= 64KB should NOT update LongestSeen.
		vardef.ConnectAttrsSize.Store(-1) // Limit mapped to 65536 max internally
		vardef.ConnectAttrsLongestSeen.Store(100)
		vardef.ConnectAttrsLost.Store(0)

		var clientCap uint32 = mysql.ClientProtocol41 | mysql.ClientConnectAtts

		var buf bytes.Buffer
		binary.Write(&buf, binary.LittleEndian, clientCap)
		binary.Write(&buf, binary.LittleEndian, uint32(0))
		buf.WriteByte(0)
		buf.Write(make([]byte, 23))
		buf.WriteString("root")
		buf.WriteByte(0)
		buf.WriteByte(0)

		// Build attrs: one key "k" with a 70000-byte value (total > 64KB).
		attrsBuf := bytes.NewBuffer(nil)
		attrsBuf.WriteByte(1) // key length = 1
		attrsBuf.WriteByte('k')
		// value length = 70000 → needs 3-byte length-encoded int: 0xfd + 3 LE bytes
		valLen := 70000
		attrsBuf.WriteByte(0xfd)
		attrsBuf.WriteByte(byte(valLen))
		attrsBuf.WriteByte(byte(valLen >> 8))
		attrsBuf.WriteByte(byte(valLen >> 16))
		attrsBuf.Write(make([]byte, valLen)) // value payload

		attrsBytes := attrsBuf.Bytes()
		// Encode overall attrs length as 3-byte length-encoded int.
		attrsLen := len(attrsBytes)
		buf.WriteByte(0xfd)
		buf.WriteByte(byte(attrsLen))
		buf.WriteByte(byte(attrsLen >> 8))
		buf.WriteByte(byte(attrsLen >> 16))
		buf.Write(attrsBytes)

		data := buf.Bytes()
		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.NoError(t, err)

		// Attrs are truncated (totalSize=70001 > effectiveLimit=65536, because
		// limit=-1 maps to effectiveLimit=65536 internally), but LongestSeen
		// should NOT be updated because totalSize >= 64KB.
		require.Equal(t, int64(100), vardef.ConnectAttrsLongestSeen.Load(),
			"LongestSeen should not be updated for payloads >= 64KB")
	})

	t.Run("underscore-prefixed attrs include reserved key", func(t *testing.T) {
		// Keep underscore-prefixed attributes from clients for MySQL parity and
		// observability. The client-provided "_truncated" is retained when no
		// truncation occurs; if truncation happens, server may overwrite it.
		vardef.ConnectAttrsSize.Store(-1) // Limit mapped to 65536 max internally
		vardef.ConnectAttrsLongestSeen.Store(0)
		vardef.ConnectAttrsLost.Store(0)

		var clientCap uint32 = mysql.ClientProtocol41 | mysql.ClientConnectAtts

		var buf bytes.Buffer
		binary.Write(&buf, binary.LittleEndian, clientCap)
		binary.Write(&buf, binary.LittleEndian, uint32(0))
		buf.WriteByte(0)
		buf.Write(make([]byte, 23))
		buf.WriteString("root")
		buf.WriteByte(0)
		buf.WriteByte(0)

		// Attrs:
		//   "_client_name":"Go-MySQL-Driver"  → must be kept
		//   "_os":"linux"                     → must be kept
		//   "_program_name":"mysql"           → must be kept
		//   "_custom":"val"                   → must be kept
		//   "_truncated":"fake"               → kept (may be overwritten by server on truncation)
		//   "app_name":"myapp"                → must be kept
		attrsBuf := bytes.NewBuffer(nil)
		for _, kv := range [][2]string{
			{"_client_name", "Go-MySQL-Driver"},
			{"_os", "linux"},
			{"_program_name", "mysql"},
			{"_custom", "val"},
			{"_truncated", "fake"},
			{"app_name", "myapp"},
		} {
			attrsBuf.WriteByte(byte(len(kv[0])))
			attrsBuf.WriteString(kv[0])
			attrsBuf.WriteByte(byte(len(kv[1])))
			attrsBuf.WriteString(kv[1])
		}

		attrsBytes := attrsBuf.Bytes()
		buf.WriteByte(byte(len(attrsBytes)))
		buf.Write(attrsBytes)

		data := buf.Bytes()
		var p handshake.Response41
		offset, err := parse.HandshakeResponseHeader(context.Background(), &p, data)
		require.NoError(t, err)

		err = parse.HandshakeResponseBody(context.Background(), &p, data, offset)
		require.NoError(t, err)

		// All keys are kept.
		require.Len(t, p.Attrs, 6)
		require.Equal(t, "Go-MySQL-Driver", p.Attrs["_client_name"])
		require.Equal(t, "linux", p.Attrs["_os"])
		require.Equal(t, "mysql", p.Attrs["_program_name"])
		require.Equal(t, "val", p.Attrs["_custom"])
		require.Equal(t, "fake", p.Attrs["_truncated"])
		require.Equal(t, "myapp", p.Attrs["app_name"])

		require.Equal(t, int64(0), vardef.ConnectAttrsLost.Load())
	})
}
