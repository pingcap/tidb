// Copyright 2015 PingCAP, Inc.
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

// The MIT License (MIT)
//
// Copyright (c) 2014 wandoulabs
// Copyright (c) 2014 siddontang
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of
// this software and associated documentation files (the "Software"), to deal in
// the Software without restriction, including without limitation the rights to
// use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
// the Software, and to permit persons to whom the Software is furnished to do so,
// subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.

package server

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/tls"
	stderrors "errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"         //nolint:goimports
	_ "net/http/pprof" // #nosec G108 for pprof
	"os"
	"os/user"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/blacktear23/go-proxyprotocol"
	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	autoid "github.com/pingcap/tidb/pkg/autoid_service"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/mppcoordmanager"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/infoschema/issyncer/mdldef"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/plugin"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	servererr "github.com/pingcap/tidb/pkg/server/err"
	"github.com/pingcap/tidb/pkg/server/internal/advertisedstatus"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/coldpath"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/kvcache"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/pingcap/tidb/pkg/util/sys/linux"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	tlsutil "github.com/pingcap/tidb/pkg/util/tls"
	uatomic "go.uber.org/atomic"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

var (
	serverPID int
	osUser    string
	osVersion string
	// RunInGoTest represents whether we are run code in test.
	RunInGoTest bool
	// RunInGoTestChan is used to control the RunInGoTest.
	RunInGoTestChan chan struct{}
)

func init() {
	serverPID = os.Getpid()
	currentUser, err := user.Current()
	if err != nil {
		osUser = ""
	} else {
		osUser = currentUser.Name
	}
	osVersion, err = linux.OSVersion()
	if err != nil {
		osVersion = ""
	}
}

// DefaultCapability is the capability of the server when it is created using the default configuration.
// When server is configured with SSL, the server will have extra capabilities compared to DefaultCapability.
const defaultCapability = mysql.ClientLongPassword | mysql.ClientLongFlag |
	mysql.ClientConnectWithDB | mysql.ClientProtocol41 |
	mysql.ClientTransactions | mysql.ClientSecureConnection | mysql.ClientFoundRows |
	mysql.ClientMultiStatements | mysql.ClientMultiResults | mysql.ClientLocalFiles |
	mysql.ClientConnectAtts | mysql.ClientPluginAuth | mysql.ClientInteractive |
	mysql.ClientDeprecateEOF | mysql.ClientCompress | mysql.ClientZstdCompressionAlgorithm

const normalClosedConnsCapacity = 1000

// Server is the MySQL protocol server
type Server struct {
	cfg               *config.Config
	tlsConfig         unsafe.Pointer // *tls.Config
	driver            IDriver
	listener          net.Listener
	socket            net.Listener
	concurrentLimiter *util.TokenLimiter

	rwlock  sync.RWMutex
	clients map[uint64]*clientConn
	// gracefulShutdownCond is used by Starter graceful shutdown to wait until all connections are closed.
	gracefulShutdownCond *sync.Cond

	normalClosedConnsMutex sync.Mutex
	normalClosedConns      *kvcache.SimpleLRUCache

	userResLock  sync.RWMutex // userResLock used to protect userResource
	userResource map[string]*userResourceLimits

	capability uint32
	dom        *domain.Domain

	statusInitOnce   sync.Once
	statusInitCtx    context.Context
	statusInitCancel context.CancelFunc

	// statusMu serializes status service initialization and shutdown, including AutoID.
	// Once statusClosed is set, no initializer may publish resources or add to statusWG.
	statusMu       sync.Mutex
	statusClosed   bool
	statusWG       util.WaitGroupWrapper
	statusAddr     string
	statusListener net.Listener
	statusServer   atomic.Pointer[http.Server]
	grpcServer     *grpc.Server
	inShutdownMode *uatomic.Bool
	health         *uatomic.Bool
	forceShutdown  *uatomic.Bool

	sessionMapMutex     sync.Mutex
	internalSessions    map[any]struct{}
	autoIDService       *autoid.Service
	authTokenCancelFunc context.CancelFunc
	wg                  sync.WaitGroup
	printMDLLogTime     time.Time
	needRequestMgrFree  *uatomic.Bool

	StandbyController
}

// NewTestServer creates a new Server for test.
func NewTestServer(cfg *config.Config) *Server {
	s := &Server{
		cfg:                cfg,
		clients:            make(map[uint64]*clientConn),
		health:             uatomic.NewBool(false),
		inShutdownMode:     uatomic.NewBool(false),
		forceShutdown:      uatomic.NewBool(false),
		needRequestMgrFree: uatomic.NewBool(false),
	}
	s.gracefulShutdownCond = sync.NewCond(&s.rwlock)
	return s
}

// Socket returns the server's socket file.
func (s *Server) Socket() net.Listener {
	return s.socket
}

// Listener returns the server's listener.
func (s *Server) Listener() net.Listener {
	return s.listener
}

// ListenAddr returns the server's listener's network address.
func (s *Server) ListenAddr() net.Addr {
	return s.listener.Addr()
}

// StatusListenerAddr returns the server's status listener's network address.
func (s *Server) StatusListenerAddr() net.Addr {
	return s.statusListener.Addr()
}

// BitwiseXorCapability gets the capability of the server.
func (s *Server) BitwiseXorCapability(capability uint32) {
	s.capability ^= capability
}

// BitwiseOrAssignCapability adds the capability to the server.
func (s *Server) BitwiseOrAssignCapability(capability uint32) {
	s.capability |= capability
}

// GetStatusServerAddr gets statusServer address for MppCoordinatorManager usage
func (s *Server) GetStatusServerAddr() (on bool, addr string) {
	if !s.fullStatusServerEnabled() {
		return false, ""
	}
	if strings.Contains(s.statusAddr, config.DefStatusHost) {
		if len(s.cfg.AdvertiseAddress) != 0 {
			return true, strings.ReplaceAll(s.statusAddr, config.DefStatusHost, s.cfg.AdvertiseAddress)
		}
		return false, ""
	}
	return true, s.statusAddr
}

type normalCloseConnKey struct {
	keyspaceName string
	connID       string
}

func (k normalCloseConnKey) Hash() []byte {
	return []byte(fmt.Sprintf("%s-%s", k.keyspaceName, k.connID))
}

// SetNormalClosedConn sets the normal closed connection message by specified connID.
func (s *Server) SetNormalClosedConn(keyspaceName, connID, msg string) {
	if connID == "" {
		return
	}

	s.normalClosedConnsMutex.Lock()
	defer s.normalClosedConnsMutex.Unlock()
	s.normalClosedConns.Put(normalCloseConnKey{keyspaceName: keyspaceName, connID: connID}, msg)
}

// GetNormalClosedConn gets the normal closed connection message.
func (s *Server) GetNormalClosedConn(keyspaceName, connID string) string {
	if connID == "" {
		return ""
	}

	s.normalClosedConnsMutex.Lock()
	defer s.normalClosedConnsMutex.Unlock()
	v, ok := s.normalClosedConns.Get(normalCloseConnKey{keyspaceName: keyspaceName, connID: connID})
	if !ok {
		return ""
	}
	return v.(string)
}

// ConnectionCount gets current connection count.
func (s *Server) ConnectionCount() int {
	s.rwlock.RLock()
	cnt := len(s.clients)
	s.rwlock.RUnlock()
	return cnt
}

func (s *Server) getToken() *util.Token {
	start := time.Now()
	tok := s.concurrentLimiter.Get()
	metrics.TokenGauge.Inc()
	// Note that data smaller than one microsecond is ignored, because that case can be viewed as non-block.
	metrics.GetTokenDurationHistogram.Observe(float64(time.Since(start).Nanoseconds() / 1e3))
	return tok
}

func (s *Server) releaseToken(token *util.Token) {
	s.concurrentLimiter.Put(token)
	metrics.TokenGauge.Dec()
}

// SetDomain use to set the server domain.
func (s *Server) SetDomain(dom *domain.Domain) {
	s.dom = dom
}

// newConn creates a new *clientConn from a net.Conn.
// It allocates a connection ID and random salt data for authentication.
func (s *Server) newConn(conn net.Conn) *clientConn {
	cc := newClientConn(s)
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		if err := tcpConn.SetKeepAlive(s.cfg.Performance.TCPKeepAlive); err != nil {
			logutil.BgLogger().Error("failed to set tcp keep alive option", zap.Error(err))
		}
		if err := tcpConn.SetNoDelay(s.cfg.Performance.TCPNoDelay); err != nil {
			logutil.BgLogger().Error("failed to set tcp no delay option", zap.Error(err))
		}
	}
	cc.setConn(conn)
	cc.salt = newAuthSalt(authSaltLength)
	metrics.ConnGauge.WithLabelValues(resourcegroup.DefaultResourceGroupName).Inc()
	return cc
}

// authSaltLength is the length of the auth plugin data (scramble) sent in the
// initial handshake packet.
const authSaltLength = 20

// newAuthSalt returns size bytes of auth plugin data (the challenge nonce used
// by mysql_native_password, caching_sha2_password and tidb_sm3_password).
// The nonce must be unpredictable to prevent replay of a captured auth
// response, so it is read from crypto/rand. Like MySQL's generate_user_salt,
// each byte is masked to 7 bits and 0 and '$' are bumped by one so the
// result is a legal UTF-8 string without NUL or '$'.
func newAuthSalt(size int) []byte {
	buf := make([]byte, size)
	// crypto/rand.Read never returns an error; it crashes the process if the
	// system random source fails.
	_, _ = cryptorand.Read(buf)
	for i := range buf {
		buf[i] &= 0x7f
		if buf[i] == 0 || buf[i] == '$' {
			buf[i]++
		}
	}
	return buf
}

// NewServer creates a new Server.
func NewServer(cfg *config.Config, driver IDriver) (*Server, error) {
	s := &Server{
		cfg:                cfg,
		driver:             driver,
		concurrentLimiter:  util.NewTokenLimiter(cfg.TokenLimit),
		clients:            make(map[uint64]*clientConn),
		normalClosedConns:  kvcache.NewSimpleLRUCache(normalClosedConnsCapacity, 0, 0),
		userResource:       make(map[string]*userResourceLimits),
		internalSessions:   make(map[any]struct{}, 100),
		health:             uatomic.NewBool(false),
		inShutdownMode:     uatomic.NewBool(false),
		forceShutdown:      uatomic.NewBool(false),
		printMDLLogTime:    time.Now(),
		needRequestMgrFree: uatomic.NewBool(false),
	}
	s.gracefulShutdownCond = sync.NewCond(&s.rwlock)
	s.capability = defaultCapability
	setSystemTimeZoneVariable()

	tlsConfig, autoReload, err := util.LoadTLSCertificates(
		s.cfg.Security.SSLCA, s.cfg.Security.SSLKey, s.cfg.Security.SSLCert,
		s.cfg.Security.AutoTLS, s.cfg.Security.RSAKeySize)

	// LoadTLSCertificates will auto generate certificates if autoTLS is enabled.
	// It only returns an error if certificates are specified and invalid.
	// In which case, we should halt server startup as a misconfiguration could
	// lead to a connection downgrade.
	if err != nil {
		return nil, errors.Trace(err)
	}

	// Automatically reload auto-generated certificates.
	// The certificates are re-created every 30 days and are valid for 90 days.
	if autoReload {
		go func() {
			for range time.Tick(time.Hour * 24 * 30) { // 30 days
				logutil.BgLogger().Info("Rotating automatically created TLS Certificates")
				tlsConfig, _, err = util.LoadTLSCertificates(
					s.cfg.Security.SSLCA, s.cfg.Security.SSLKey, s.cfg.Security.SSLCert,
					s.cfg.Security.AutoTLS, s.cfg.Security.RSAKeySize)
				if err != nil {
					logutil.BgLogger().Warn("TLS Certificate rotation failed", zap.Error(err))
				}
				atomic.StorePointer(&s.tlsConfig, unsafe.Pointer(tlsConfig))
			}
		}()
	}

	if tlsConfig != nil {
		setSSLVariable(s.cfg.Security.SSLCA, s.cfg.Security.SSLKey, s.cfg.Security.SSLCert)
		atomic.StorePointer(&s.tlsConfig, unsafe.Pointer(tlsConfig))
		logutil.BgLogger().Info("mysql protocol server secure connection is enabled",
			zap.Bool("client verification enabled", len(variable.GetSysVar("ssl_ca").Value) > 0))
	}
	if s.tlsConfig != nil {
		s.capability |= mysql.ClientSSL
	}
	variable.RegisterStatistics(s)
	return s, nil
}

// InitTiDBListener prepares the MySQL protocol listener before activation succeeds.
func (s *Server) InitTiDBListener() error {
	return s.initTiDBListener()
}

func (s *Server) initTiDBListener() (err error) {
	socketOnly := diagnosticmode.Enabled() && s.cfg.Security.SkipGrantTable
	needTCPListener := s.cfg.Host != "" && (s.cfg.Port != 0 || (RunInGoTest && !socketOnly))
	needUnixSocket := s.cfg.Socket != ""
	if socketOnly && (needTCPListener || s.listener != nil || !needUnixSocket) {
		return errors.New("diagnostic mode with skip-grant-table requires a Unix socket and no MySQL TCP listener")
	}
	if (!needTCPListener || s.listener != nil) && (!needUnixSocket || s.socket != nil) &&
		(s.listener != nil || s.socket != nil) {
		return nil
	}
	if needTCPListener && s.listener == nil {
		addr := net.JoinHostPort(s.cfg.Host, strconv.Itoa(int(s.cfg.Port)))
		tcpProto := "tcp"
		if s.cfg.EnableTCP4Only {
			tcpProto = "tcp4"
		}
		if s.listener, err = net.Listen(tcpProto, addr); err != nil {
			return errors.Trace(err)
		}
		logutil.BgLogger().Info("server is running MySQL protocol", zap.String("addr", addr))
		if RunInGoTest && s.cfg.Port == 0 {
			s.cfg.Port = uint(s.listener.Addr().(*net.TCPAddr).Port)
		}
	}

	if needUnixSocket && s.socket == nil {
		if err := cleanupStaleSocket(s.cfg.Socket); err != nil {
			return errors.Trace(err)
		}

		if s.socket, err = net.Listen("unix", s.cfg.Socket); err != nil {
			return errors.Trace(err)
		}
		logutil.BgLogger().Info("server is running MySQL protocol", zap.String("socket", s.cfg.Socket))
	}

	if s.socket == nil && s.listener == nil {
		err = errors.New("Server not configured to listen on either -socket or -host and -port")
		return errors.Trace(err)
	}

	if s.cfg.ProxyProtocol.Networks != "" {
		proxyTarget := s.listener
		if proxyTarget == nil {
			proxyTarget = s.socket
		}
		ppListener, err := proxyprotocol.NewLazyListener(proxyTarget, s.cfg.ProxyProtocol.Networks,
			int(s.cfg.ProxyProtocol.HeaderTimeout), s.cfg.ProxyProtocol.Fallbackable)
		if err != nil {
			logutil.BgLogger().Error("ProxyProtocol networks parameter invalid")
			return errors.Trace(err)
		}
		if s.listener != nil {
			s.listener = ppListener
			logutil.BgLogger().Info("server is running MySQL protocol (through PROXY protocol)", zap.String("host", s.cfg.Host))
		} else {
			s.socket = ppListener
			logutil.BgLogger().Info("server is running MySQL protocol (through PROXY protocol)", zap.String("socket", s.cfg.Socket))
		}
	}
	return nil
}

func (s *Server) initHTTPListener() (err error) {
	if s.cfg.Status.ReportStatus {
		if err = s.listenStatusHTTPServer(); err != nil {
			return errors.Trace(err)
		}
	}

	// Automatically reload JWKS for tidb_auth_token.
	if len(s.cfg.Security.AuthTokenJWKS) > 0 {
		var (
			timeInterval time.Duration
			err          error
			ctx          context.Context
		)
		if timeInterval, err = time.ParseDuration(s.cfg.Security.AuthTokenRefreshInterval); err != nil {
			logutil.BgLogger().Error("Fail to parse security.auth-token-refresh-interval. Use default value",
				zap.String("security.auth-token-refresh-interval", s.cfg.Security.AuthTokenRefreshInterval))
			timeInterval = config.DefAuthTokenRefreshInterval
		}
		ctx, s.authTokenCancelFunc = context.WithCancel(context.Background())
		if err = privileges.GlobalJWKS.LoadJWKS4AuthToken(ctx, &s.wg, s.cfg.Security.AuthTokenJWKS, timeInterval); err != nil {
			logutil.BgLogger().Error("Fail to load JWKS from the path", zap.String("jwks", s.cfg.Security.AuthTokenJWKS))
		}
	}
	return
}

func cleanupStaleSocket(socket string) error {
	sockStat, err := os.Stat(socket)
	if err != nil {
		return nil
	}

	if sockStat.Mode().Type() != os.ModeSocket {
		return fmt.Errorf(
			"the specified socket file %s is a %s instead of a socket file",
			socket, sockStat.Mode().String())
	}

	if _, err = net.Dial("unix", socket); err == nil {
		return fmt.Errorf("unix socket %s exists and is functional, not removing it", socket)
	}

	if err2 := os.Remove(socket); err2 != nil {
		return fmt.Errorf("failed to cleanup stale Unix socket file %s: %w", socket, err)
	}

	return nil
}

func setSSLVariable(ca, key, cert string) {
	variable.SetSysVar("have_openssl", "YES")
	variable.SetSysVar("have_ssl", "YES")
	variable.SetSysVar("ssl_cert", cert)
	variable.SetSysVar("ssl_key", key)
	variable.SetSysVar("ssl_ca", ca)
}

// Export config-related metrics
func (s *Server) reportConfig() {
	metrics.ConfigStatus.WithLabelValues("token-limit").Set(float64(s.cfg.TokenLimit))
	metrics.ConfigStatus.WithLabelValues("max_connections").Set(float64(s.cfg.Instance.MaxConnections))
}

// Run runs the server.
func (s *Server) Run(dom *domain.Domain) error {
	// The plaintext slow-query worker is independent of tidb_redact_log.
	// Tests start it explicitly when they exercise slow-query cache behavior.
	if !intest.InTest {
		executor.StartSlowQueryCache()
	}
	metrics.ServerEventCounter.WithLabelValues(metrics.ServerStart).Inc()
	s.reportConfig()

	// Start HTTP API to report tidb info such as TPS.
	if s.cfg.Status.ReportStatus {
		err := s.startStatusHTTP()
		if err != nil {
			log.Error("failed to create the server", zap.Error(err), zap.Stack("stack"))
			return err
		}
		mppcoordmanager.InstanceMPPCoordinatorManager.InitServerAddr(s.GetStatusServerAddr())
	}
	if config.GetGlobalConfig().Performance.ForceInitStats && dom != nil {
		<-dom.StatsHandle().InitStatsDone
	}
	// If error should be reported and exit the server it can be sent on this
	// channel. Otherwise, end with sending a nil error to signal "done"
	errChan := make(chan error, 2)
	err := s.initTiDBListener()
	if err != nil {
		log.Error("failed to create the server", zap.Error(err), zap.Stack("stack"))
		return err
	}
	// Register error API is not thread-safe, the caller MUST NOT register errors after initialization.
	// To prevent misuse, set a flag to indicate that register new error will panic immediately.
	// For regression of issue like https://github.com/pingcap/tidb/issues/28190
	terror.RegisterFinish()
	go s.startNetworkListener(s.listener, false, errChan)
	go s.startNetworkListener(s.socket, true, errChan)
	// The diagnostic HTTP allowlist does not expose /info for this identity check.
	if s.fullStatusServerEnabled() {
		endpointCheckCtx, cancelEndpointCheck := context.WithCancel(context.Background())
		defer cancelEndpointCheck()
		advertisedstatus.Start(endpointCheckCtx, advertisedstatus.Options{
			ReportStatus:     s.cfg.Status.ReportStatus,
			StatusListener:   s.statusListener,
			AdvertiseAddress: s.cfg.AdvertiseAddress,
			LocalID:          s.dom.DDL().GetID(),
		})
	}
	if RunInGoTest && !isClosed(RunInGoTestChan) {
		close(RunInGoTestChan)
	}
	s.health.Store(true)
	err = <-errChan
	if err != nil {
		return err
	}
	return <-errChan
}

// isClosed is to check if the channel is closed
func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
	}

	return false
}

func (s *Server) startNetworkListener(listener net.Listener, isUnixSocket bool, errChan chan error) {
	if listener == nil {
		errChan <- nil
		return
	}
	for {
		conn, err := listener.Accept()
		if err != nil {
			if opErr, ok := err.(*net.OpError); ok {
				if opErr.Err.Error() == "use of closed network connection" {
					if s.inShutdownMode.Load() {
						errChan <- nil
					} else {
						errChan <- err
					}
					return
				}
			}

			// If we got PROXY protocol error, we should continue to accept.
			if proxyprotocol.IsProxyProtocolError(err) {
				logutil.BgLogger().Error("PROXY protocol failed", zap.Error(err))
				continue
			}

			logutil.BgLogger().Error("accept failed", zap.Error(err))
			errChan <- err
			return
		}

		logutil.BgLogger().Debug("accept new connection success")

		clientConn := s.newConn(conn)
		if isUnixSocket {
			// When PROXY protocol is enabled the accepted conn may be wrapped by
			// the PROXY-protocol conn, which exposes NetConn() since
			// go-proxyprotocol v1.0.8. Unwrap it to reach the underlying
			// *net.UnixConn; a raw conn (for example when the client address is
			// not in the allowed networks) is left as-is.
			sockConn := conn
			if underlay, ok := sockConn.(proxyprotocol.UnderlayConn); ok {
				sockConn = underlay.NetConn()
			}
			uc, ok := sockConn.(*net.UnixConn)
			if !ok {
				logutil.BgLogger().Error("Expected UNIX socket, but got something else")
				return
			}

			clientConn.isUnixSocket = true
			clientConn.peerHost = "localhost"
			clientConn.socketCredUID, err = linux.GetSockUID(*uc)
			if err != nil {
				logutil.BgLogger().Error("Failed to get UNIX socket peer credentials", zap.Error(err))
				return
			}
		}

		err = nil
		if !clientConn.ppEnabled {
			// Check audit plugins when ProxyProtocol not enabled
			err = s.checkAuditPlugin(clientConn)
		}
		if err != nil {
			continue
		}

		if s.dom != nil && s.dom.IsLostConnectionToPD() {
			logutil.BgLogger().Warn("reject connection due to lost connection to PD")
			terror.Log(clientConn.Close())
			continue
		}

		go s.onConn(clientConn)
	}
}

func (*Server) checkAuditPlugin(clientConn *clientConn) error {
	return plugin.ForeachPlugin(plugin.Audit, func(p *plugin.Plugin) error {
		authPlugin := plugin.DeclareAuditManifest(p.Manifest)
		if authPlugin.OnConnectionEvent == nil {
			return nil
		}
		host, _, err := clientConn.PeerHost("", false)
		if err != nil {
			logutil.BgLogger().Error("get peer host failed", zap.Error(err))
			terror.Log(clientConn.Close())
			return errors.Trace(err)
		}
		if err = authPlugin.OnConnectionEvent(context.Background(), plugin.PreAuth,
			&variable.ConnectionInfo{Host: host}); err != nil {
			logutil.BgLogger().Info("do connection event failed", zap.Error(err))
			terror.Log(clientConn.Close())
			return errors.Trace(err)
		}
		return nil
	})
}

// Initialize independently of statusMu so shutdown can cancel an initializer
// that is holding the lifecycle lock while waiting for its AutoID lease.
func (s *Server) statusInitializationContext() context.Context {
	s.statusInitOnce.Do(func() {
		s.statusInitCtx, s.statusInitCancel = context.WithCancel(context.Background())
	})
	return s.statusInitCtx
}

func (s *Server) cancelStatusInitialization() {
	s.statusInitializationContext()
	s.statusInitCancel()
}

func (s *Server) startShutdown() {
	logutil.BgLogger().Info("setting tidb-server to report unhealthy (shutting-down)")
	s.health.Store(false)
	s.cancelStatusInitialization()
	// Finish any in-progress service initialization before Starter relinquishes
	// AutoID ownership, and prevent pending initializers from starting it again.
	s.statusMu.Lock()
	s.statusClosed = true
	s.statusMu.Unlock()
	// give the load balancer a chance to receive a few unhealthy health reports
	// before acquiring the s.rwlock and blocking connections.
	waitTime := time.Duration(s.cfg.GracefulWaitBeforeShutdown) * time.Second
	if waitTime > 0 {
		logutil.BgLogger().Info("waiting for stray connections before starting shutdown process", zap.Duration("waitTime", waitTime))
		time.Sleep(waitTime)
	}
	if deploymode.IsStarter() && s.StandbyController != nil {
		s.enterShutdownMode()
		s.OnServerShutdown(s)
	}
}

func (s *Server) enterShutdownMode() {
	if s.inShutdownMode == nil {
		s.inShutdownMode = uatomic.NewBool(false)
	}
	s.inShutdownMode.Store(true)
}

func (s *Server) closeListener() {
	s.cancelStatusInitialization()
	if s.listener != nil {
		err := s.listener.Close()
		terror.Log(errors.Trace(err))
		s.listener = nil
	}
	if s.socket != nil {
		err := s.socket.Close()
		terror.Log(errors.Trace(err))
		s.socket = nil
	}
	s.statusMu.Lock()
	s.statusClosed = true
	if s.statusListener != nil {
		if err := s.statusListener.Close(); err != nil && !stderrors.Is(err, net.ErrClosed) {
			terror.Log(errors.Trace(err))
		}
	}
	if statusServer := s.statusServer.Load(); statusServer != nil {
		err := statusServer.Close()
		terror.Log(errors.Trace(err))
		s.statusServer.Store(nil)
	}
	if s.grpcServer != nil {
		s.grpcServer.Stop()
		s.grpcServer = nil
	}
	s.statusMu.Unlock()
	if !deploymode.IsStarter() || s.StandbyController == nil {
		s.AutoIDServiceClose()
	}
	if s.authTokenCancelFunc != nil {
		s.authTokenCancelFunc()
	}
	s.wg.Wait()
	metrics.ServerEventCounter.WithLabelValues(metrics.ServerStop).Inc()
}

// SetForceShutdown sets the force shutdown flag.
func (s *Server) SetForceShutdown() {
	s.forceShutdown.Store(true)
}

// GetForceShutdown gets the force shutdown flag.
func (s *Server) GetForceShutdown() bool {
	return s.forceShutdown.Load()
}

// SetNeedRequestMgrFree sets the need request manager free flag.
func (s *Server) SetNeedRequestMgrFree() {
	s.needRequestMgrFree.Store(true)
}

// GetNeedRequestMgrFree gets the need request manager free flag.
func (s *Server) GetNeedRequestMgrFree() bool {
	return s.needRequestMgrFree.Load()
}

// Close closes the server.
func (s *Server) Close() {
	s.startShutdown()
	s.rwlock.Lock() // prevent new connections
	s.enterShutdownMode()
	s.closeListener()
	s.rwlock.Unlock()
	// Startup callbacks may need rwlock. Join initialization and serving only
	// after closing their resources and releasing the client-connection lock.
	s.statusWG.Wait()
}

func (s *Server) registerConn(conn *clientConn) bool {
	s.rwlock.Lock()
	defer s.rwlock.Unlock()

	logger := logutil.BgLogger()
	if s.inShutdownMode.Load() {
		logger.Info("close connection directly when shutting down")
		terror.Log(closeConn(conn))
		return false
	}
	s.clients[conn.connectionID] = conn
	return true
}

func (s *Server) notifyGracefulShutdownCondIfNeededLocked() {
	if deploymode.IsStarter() && len(s.clients) == 0 && s.gracefulShutdownCond != nil && s.StandbyController != nil {
		s.gracefulShutdownCond.Broadcast()
	}
}

// onConn runs in its own goroutine, handles queries from this connection.
func (s *Server) onConn(conn *clientConn) {
	if s.StandbyController != nil {
		s.StandbyController.OnConnActive()
	}

	// init the connInfo
	_, _, err := conn.PeerHost("", false)
	if err != nil {
		coldpath.Run(func() {
			logutil.BgLogger().With(zap.Uint64("conn", conn.connectionID)).
				Error("get peer host failed", zap.Error(err))
		})
		terror.Log(conn.Close())
		return
	}

	extensions, err := extension.GetExtensions()
	if err != nil {
		coldpath.Run(func() {
			logutil.BgLogger().With(zap.Uint64("conn", conn.connectionID)).
				Error("error in get extensions", zap.Error(err))
		})
		terror.Log(conn.Close())
		return
	}

	if sessExtensions := extensions.NewSessionExtensions(); sessExtensions != nil {
		conn.extensions = sessExtensions
		conn.onExtensionConnEvent(extension.ConnConnected, nil)
		defer func() {
			conn.onExtensionConnEvent(extension.ConnDisconnected, nil)
		}()
	}

	ctx := logutil.WithConnID(context.Background(), conn.connectionID)

	if err := conn.handshake(ctx); err != nil {
		conn.handleHandshakeError(ctx, err)
		return
	}

	conn.logConnectionEvent(ctx, "login_success")

	defer func() {
		terror.Log(conn.Close())
		logutil.Logger(ctx).Debug("connection closed")
	}()

	releaseUserConnection, err := conn.increaseUserConnectionsCount()
	if err != nil {
		coldpath.Run(func() {
			logutil.BgLogger().With(zap.Uint64("conn", conn.connectionID)).
				Warn("failed to increase the count of connections", zap.Error(err),
					zap.String("remote addr", conn.bufReadConn.RemoteAddr().String()))
		})
		return
	}
	defer releaseUserConnection()

	// The handshake is complete. Start observing disconnects before publishing
	// the connection, so KILL and shutdown cannot race with reader startup.
	conn.pkt.StartReadLoop()
	if !s.registerConn(conn) {
		return
	}

	sessionVars := conn.ctx.GetSessionVars()
	sessionVars.ConnectionInfo = conn.connectInfo()
	conn.onExtensionConnEvent(extension.ConnHandshakeAccepted, nil)
	err = plugin.ForeachPlugin(plugin.Audit, func(p *plugin.Plugin) error {
		authPlugin := plugin.DeclareAuditManifest(p.Manifest)
		if authPlugin.OnConnectionEvent != nil {
			return authPlugin.OnConnectionEvent(context.Background(), plugin.Connected, sessionVars.ConnectionInfo)
		}
		return nil
	})
	if err != nil {
		return
	}

	connectedTime := time.Now()
	conn.Run(ctx)

	err = plugin.ForeachPlugin(plugin.Audit, func(p *plugin.Plugin) error {
		authPlugin := plugin.DeclareAuditManifest(p.Manifest)
		if authPlugin.OnConnectionEvent != nil {
			sessionVars.ConnectionInfo.Duration = float64(time.Since(connectedTime)) / float64(time.Millisecond)
			err := authPlugin.OnConnectionEvent(context.Background(), plugin.Disconnect, sessionVars.ConnectionInfo)
			if err != nil {
				coldpath.Run(func() {
					logutil.BgLogger().Warn("do connection event failed", zap.String("plugin", authPlugin.Name), zap.Error(err))
				})
			}
		}
		return nil
	})
	if err != nil {
		return
	}
}

// Keep cold handshake rejection, audit reporting, and error logging out of
// Server.onConn's stack frame.
//
//go:noinline
func (cc *clientConn) handleHandshakeError(ctx context.Context, err error) {
	cc.onExtensionConnEvent(extension.ConnHandshakeRejected, err)
	if plugin.IsEnable(plugin.Audit) && cc.getCtx() != nil {
		cc.getCtx().GetSessionVars().ConnectionInfo = cc.connectInfo()
		err = plugin.ForeachPlugin(plugin.Audit, func(p *plugin.Plugin) error {
			authPlugin := plugin.DeclareAuditManifest(p.Manifest)
			if authPlugin.OnConnectionEvent != nil {
				pluginCtx := context.WithValue(context.Background(), plugin.RejectReasonCtxValue{}, err.Error())
				return authPlugin.OnConnectionEvent(pluginCtx, plugin.Reject, cc.ctx.GetSessionVars().ConnectionInfo)
			}
			return nil
		})
		terror.Log(err)
	}
	switch errors.Cause(err) {
	case io.EOF:
		// `EOF` means the connection is closed normally, we do not treat it as a noticeable error and log it in 'DEBUG' level.
		logutil.BgLogger().With(zap.Uint64("conn", cc.connectionID)).
			Debug("EOF", zap.String("remote addr", cc.bufReadConn.RemoteAddr().String()))
	case servererr.ErrConCount:
		if err := cc.writeError(ctx, err); err != nil {
			logutil.BgLogger().With(zap.Uint64("conn", cc.connectionID)).
				Warn("error in writing errConCount", zap.Error(err),
					zap.String("remote addr", cc.bufReadConn.RemoteAddr().String()))
		}
	default:
		metrics.HandShakeErrorCounter.Inc()
		logutil.BgLogger().With(zap.Uint64("conn", cc.connectionID)).
			Warn("Server.onConn handshake", zap.Error(err),
				zap.String("remote addr", cc.bufReadConn.RemoteAddr().String()))
	}
	terror.Log(cc.Close())
}

func (cc *clientConn) logConnectionEvent(ctx context.Context, event string) {
	if !vardef.EnableConnectionEventLog.Load() {
		return
	}
	connType, _ := cc.connTypeAndTLSState()
	var tlsVersion, cipherSuite string
	// Read the TLS state even for a Unix socket connection: in Starter mode the
	// gateway forwards its TLS state over the socket, and Ssl_version and
	// Ssl_cipher report it as well.
	if tlsState := cc.getTLSState(); tlsState != nil {
		tlsVersion = tlsutil.VersionName(tlsState.Version)
		cipherSuite = tlsutil.CipherSuiteName(tlsState.CipherSuite)
	}
	logutil.Logger(ctx).Info("connection event",
		zap.String("event", event),
		zap.Stringer("user", cc.getCtx().GetSessionVars().User),
		zap.String("remoteAddr", cc.bufReadConn.RemoteAddr().String()),
		zap.String("connectionType", connType),
		zap.String("tlsVersion", tlsVersion),
		zap.String("cipherSuite", cipherSuite))
}

// connTypeAndTLSState returns the connection type, and the TLS state when the
// connection uses TLS (nil otherwise).
func (cc *clientConn) connTypeAndTLSState() (string, *tls.ConnectionState) {
	if cc.isUnixSocket {
		return variable.ConnTypeUnixSocket, nil
	}
	if tlsState := cc.getTLSState(); tlsState != nil {
		return variable.ConnTypeTLS, tlsState
	}
	return variable.ConnTypeSocket, nil
}

func (cc *clientConn) connectInfo() *variable.ConnectionInfo {
	connType, tlsState := cc.connTypeAndTLSState()
	sslVersion := ""
	if tlsState != nil {
		sslVersionNum := tlsState.Version
		switch sslVersionNum {
		case tls.VersionTLS12:
			sslVersion = "TLSv1.2"
		case tls.VersionTLS13:
			sslVersion = "TLSv1.3"
		default:
			sslVersion = fmt.Sprintf("Unknown TLS version: %d", sslVersionNum)
		}
	}
	connInfo := &variable.ConnectionInfo{
		ConnectionID:      cc.connectionID,
		ConnectionType:    connType,
		Host:              cc.peerHost,
		ClientIP:          cc.peerHost,
		ClientPort:        cc.peerPort,
		ServerID:          1,
		ServerIP:          cc.serverHost,
		ServerPort:        int(cc.server.cfg.Port),
		User:              cc.user,
		ServerOSLoginUser: osUser,
		OSVersion:         osVersion,
		ServerVersion:     mysql.TiDBReleaseVersion,
		SSLVersion:        sslVersion,
		PID:               serverPID,
		DB:                cc.dbname,
		AuthMethod:        cc.authPlugin,
		Attributes:        cc.attrs,
	}
	return connInfo
}

func (s *Server) checkConnectionCount() error {
	// When the value of Instance.MaxConnections is 0, the number of connections is unlimited.
	if int(s.cfg.Instance.MaxConnections) == 0 {
		return nil
	}

	conns := s.ConnectionCount()

	if conns >= int(s.cfg.Instance.MaxConnections) {
		logutil.BgLogger().Error("too many connections",
			zap.Uint32("max connections", s.cfg.Instance.MaxConnections), zap.Error(servererr.ErrConCount))
		return servererr.ErrConCount
	}
	return nil
}

// ShowProcessList implements the SessionManager interface.
func (s *Server) ShowProcessList() map[uint64]*sessmgr.ProcessInfo {
	rs := s.GetUserProcessList()
	if s.dom != nil {
		maps.Copy(rs, s.dom.SysProcTracker().GetSysProcessList())
	}
	return rs
}

// GetUserProcessList returns all process info that are created by user.
func (s *Server) GetUserProcessList() map[uint64]*sessmgr.ProcessInfo {
	// The first ShowProcess after a statement may compress its plan. Take a
	// snapshot of the sessions so that work doesn't block connection changes.
	s.rwlock.RLock()
	sessions := make([]*TiDBContext, 0, len(s.clients))
	for _, client := range s.clients {
		if ctx := client.getCtx(); ctx != nil {
			sessions = append(sessions, ctx)
		}
	}
	s.rwlock.RUnlock()

	rs := make(map[uint64]*sessmgr.ProcessInfo, len(sessions))
	for _, ctx := range sessions {
		if pi := ctx.ShowProcess(); pi != nil {
			rs[pi.ID] = pi
		}
	}
	return rs
}

// GetClientCapabilityList returns all client capability.
func (s *Server) GetClientCapabilityList() map[uint64]uint32 {
	s.rwlock.RLock()
	defer s.rwlock.RUnlock()
	rs := make(map[uint64]uint32)
	for id, client := range s.clients {
		if client.ctx.Session != nil {
			rs[id] = client.capability
		}
	}
	return rs
}

// ShowTxnList shows all txn info for displaying in `TIDB_TRX`.
// Internal sessions are not taken into consideration.
func (s *Server) ShowTxnList() []*txninfo.TxnInfo {
	s.rwlock.RLock()
	defer s.rwlock.RUnlock()
	rs := make([]*txninfo.TxnInfo, 0, len(s.clients))
	for _, client := range s.clients {
		if client.ctx.Session != nil {
			info := client.ctx.Session.TxnInfo()
			if info != nil && info.ProcessInfo != nil {
				rs = append(rs, info)
			}
		}
	}
	return rs
}

// ShowInternalTxnList exposes internal transactions to unauthenticated system
// queries that drain database writes; ordinary TIDB_TRX visibility is unchanged.
func (s *Server) ShowInternalTxnList() []*txninfo.TxnInfo {
	s.sessionMapMutex.Lock()
	defer s.sessionMapMutex.Unlock()
	var result []*txninfo.TxnInfo
	for se := range s.internalSessions {
		if provider, ok := se.(interface{ TxnInfo() *txninfo.TxnInfo }); ok {
			if info := provider.TxnInfo(); info != nil && info.ProcessInfo != nil {
				result = append(result, info)
			}
		}
	}
	return result
}

// UpdateProcessCPUTime updates specific process's tidb CPU time when the process is still running
// It implements ProcessCPUTimeUpdater interface
func (s *Server) UpdateProcessCPUTime(connID uint64, sqlID uint64, cpuTime time.Duration) {
	s.rwlock.RLock()
	conn, ok := s.clients[connID]
	s.rwlock.RUnlock()
	if !ok {
		return
	}
	vars := conn.ctx.GetSessionVars()
	if vars != nil {
		vars.SQLCPUUsages.MergeTidbCPUTime(sqlID, cpuTime)
	}
}

// GetProcessInfo implements the SessionManager interface.
func (s *Server) GetProcessInfo(id uint64) (*sessmgr.ProcessInfo, bool) {
	s.rwlock.RLock()
	conn, ok := s.clients[id]
	s.rwlock.RUnlock()
	if !ok {
		if s.dom != nil {
			if pinfo, ok2 := s.dom.SysProcTracker().GetSysProcessList()[id]; ok2 {
				return pinfo, true
			}
		}
		return &sessmgr.ProcessInfo{}, false
	}
	return conn.ctx.ShowProcess(), ok
}

// Metadata scans hold the connection registry lock. Avoid publishing a plan
// for every session while connections are waiting to register or close.
func (ctx *TiDBContext) processInfoIDAndStmtCtx() (uint64, *stmtctx.StatementContext, bool) {
	if ctx == nil || ctx.Session == nil {
		return 0, nil, false
	}
	if provider, ok := ctx.Session.(interface {
		ProcessInfoIDAndStmtCtx() (uint64, *stmtctx.StatementContext, bool)
	}); ok {
		return provider.ProcessInfoIDAndStmtCtx()
	}
	if pi := ctx.ShowProcess(); pi != nil {
		return pi.ID, pi.StmtCtx, true
	}
	return 0, nil, false
}

// GetConAttrs returns the connection attributes
func (s *Server) GetConAttrs(user *auth.UserIdentity) map[uint64]map[string]string {
	s.rwlock.RLock()
	defer s.rwlock.RUnlock()
	rs := make(map[uint64]map[string]string)
	for _, client := range s.clients {
		if user != nil {
			if user.Username != client.user {
				continue
			}
			if user.Hostname != client.peerHost {
				continue
			}
		}
		if id, _, ok := client.getCtx().processInfoIDAndStmtCtx(); ok {
			rs[id] = client.attrs
		}
	}
	return rs
}

// Kill implements the SessionManager interface.
func (s *Server) Kill(connectionID uint64, query bool, maxExecutionTime bool, runaway bool) {
	s.kill(connectionID, query, maxExecutionTime, runaway, "")
}

// KillWithNormalCloseMsg implements the sessmgr.NormalCloseKiller interface.
func (s *Server) KillWithNormalCloseMsg(connectionID uint64, query bool, maxExecutionTime bool, runaway bool, normalCloseMsg string) {
	s.kill(connectionID, query, maxExecutionTime, runaway, normalCloseMsg)
}

// KillRemote authorizes the target session and interrupts it if it is still current.
func (s *Server) KillRemote(ctx context.Context, connectionID uint64, query bool, authorize func(*auth.UserIdentity) error) error {
	return s.killAuthorizedSession(ctx, connectionID, query, sessmgr.NormalCloseMsgKillStmtFromRemote, authorize)
}

// KillLocalSQL authorizes and interrupts the target of a local SQL KILL.
func (s *Server) KillLocalSQL(connectionID uint64, query bool, authorize func(*auth.UserIdentity) error) error {
	return s.killAuthorizedSession(context.Background(), connectionID, query, sessmgr.NormalCloseMsgKillStmt, authorize)
}

func (s *Server) killAuthorizedSession(ctx context.Context, connectionID uint64, query bool, normalCloseMsg string, authorize func(*auth.UserIdentity) error) error {
	if authorize == nil {
		return errors.New("KILL requires authorization")
	}
	s.rwlock.RLock()
	conn := s.clients[connectionID]
	s.rwlock.RUnlock()
	if conn == nil {
		if s.dom == nil || !s.dom.HasSysProcess(connectionID) {
			return nil
		}
		if err := authorize(nil); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		killed, err := s.dom.KillSysProcessWithContext(ctx, connectionID)
		if killed {
			metrics.ServerEventCounter.WithLabelValues(metrics.EventKill).Inc()
		}
		return err
	}

	conn.ctx.RLock()
	target := conn.ctx.TiDBContext
	previous := conn.ctx.changeUserFrom
	var identity auth.UserIdentity
	if !query && previous != nil {
		// KILL CONNECTION can interrupt the handshake. Check the last
		// authenticated account, including its SEM restrictions.
		identity = previous.authenticatedUser
	} else if target != nil {
		identity = target.authenticatedUser
	}
	conn.ctx.RUnlock()
	if identity.AuthUsername == "" && identity.AuthHostname == "" {
		return errors.New("KILL target has no authenticated session")
	}

	// Checking the target's privileges can load account data from the store.
	if err := authorize(&identity); err != nil {
		return err
	}
	killer, err := s.interruptAuthorizedSession(ctx, connectionID, conn, target, previous, query, normalCloseMsg)
	if err != nil {
		return err
	}
	killer.FinishResultSet()
	return nil
}

func (s *Server) interruptAuthorizedSession(ctx context.Context, connectionID uint64, conn *clientConn, target, previous *TiDBContext, query bool, normalCloseMsg string) (*sqlkiller.SQLKiller, error) {
	s.rwlock.RLock()
	defer s.rwlock.RUnlock()
	conn.ctx.RLock()
	defer conn.ctx.RUnlock()
	// CHANGE USER can finish authentication without replacing target again.
	if s.clients[connectionID] != conn || conn.ctx.TiDBContext != target || conn.ctx.changeUserFrom != previous {
		return nil, errors.New("KILL target session changed")
	}
	// The RPC can expire during authorization or while waiting for these locks.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	metrics.ServerEventCounter.WithLabelValues(metrics.EventKill).Inc()
	return s.signalKillLocked(conn, query, false, false, normalCloseMsg), nil
}

func (s *Server) kill(connectionID uint64, query bool, maxExecutionTime bool, runaway bool, normalCloseMsg string) {
	logutil.BgLogger().Info("kill", zap.Uint64("conn", connectionID),
		zap.Bool("query", query), zap.Bool("maxExecutionTime", maxExecutionTime), zap.Bool("runawayExceed", runaway))
	metrics.ServerEventCounter.WithLabelValues(metrics.EventKill).Inc()

	s.rwlock.RLock()
	defer s.rwlock.RUnlock()
	conn, ok := s.clients[connectionID]
	if !ok {
		if s.dom != nil {
			s.dom.SysProcTracker().KillSysProcess(connectionID)
		}
		return
	}

	conn.ctx.RLock()
	killer := s.signalKillLocked(conn, query, maxExecutionTime, runaway, normalCloseMsg)
	conn.ctx.RUnlock()
	killer.FinishResultSet()
}

// signalKillLocked requires conn.ctx.RLock. Finish the result set after releasing it.
func (s *Server) signalKillLocked(conn *clientConn, query, maxExecutionTime, runaway bool, normalCloseMsg string) *sqlkiller.SQLKiller {
	if !query {
		// Mark the client connection status as WaitShutdown, when clientConn.Run detect
		// this, it will end the dispatch loop and exit.
		conn.setStatusLocked(connStatusWaitShutdown)
		if conn.bufReadConn != nil {
			// When attempting to 'kill connection' and TiDB is stuck in the network stack while writing packets,
			// we can quickly exit the network stack and terminate the SQL execution by setting WriteDeadline.
			if err := conn.bufReadConn.SetWriteDeadline(time.Now()); err != nil {
				logutil.BgLogger().Warn("error setting write deadline for kill.", zap.Error(err))
			}
			conn.bufReadConn.AbortReads()
		}
		if normalCloseMsg != "" && s.StandbyController != nil {
			tidbGatewayConnID := conn.attrs[tidbGatewayAttrsConnKey]
			s.SetNormalClosedConn(keyspace.GetKeyspaceNameBySettings(), tidbGatewayConnID, normalCloseMsg)
		}
	}
	return signalQueryKill(conn, maxExecutionTime, runaway)
}

// UpdateTLSConfig implements the SessionManager interface.
func (s *Server) UpdateTLSConfig(cfg *tls.Config) {
	atomic.StorePointer(&s.tlsConfig, unsafe.Pointer(cfg))
}

// GetTLSConfig implements the SessionManager interface.
func (s *Server) GetTLSConfig() *tls.Config {
	return (*tls.Config)(atomic.LoadPointer(&s.tlsConfig))
}

func signalQueryKill(conn *clientConn, maxExecutionTime, runaway bool) *sqlkiller.SQLKiller {
	sessVars := conn.ctx.GetSessionVars()
	if runaway {
		sessVars.SQLKiller.SendKillSignal(sqlkiller.RunawayQueryExceeded)
	} else if maxExecutionTime {
		sessVars.SQLKiller.SendKillSignal(sqlkiller.MaxExecTimeExceeded)
	} else {
		sessVars.SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	}
	conn.cancelDispatch()
	return &sessVars.SQLKiller
}

// KillSysProcesses kill sys processes such as auto analyze.
func (s *Server) KillSysProcesses() {
	if s.dom == nil {
		return
	}
	sysProcTracker := s.dom.SysProcTracker()
	for connID := range sysProcTracker.GetSysProcessList() {
		sysProcTracker.KillSysProcess(connID)
	}
}

// KillAllConnections implements the SessionManager interface.
// KillAllConnections kills all connections.
func (s *Server) KillAllConnections() {
	logutil.BgLogger().Info("kill all connections.", zap.String("category", "server"))

	s.rwlock.Lock()
	defer s.rwlock.Unlock()
	for _, conn := range s.clients {
		conn.ctx.RLock()
		conn.setStatusLocked(connStatusShutdown)
		conn.ctx.RUnlock()
		if err := conn.closeWithoutLock(); err != nil {
			terror.Log(err)
		}
		signalQueryKill(conn, false, false).FinishResultSet()
	}

	s.KillSysProcesses()
}

// DrainClients drain all connections in drainWait.
// After drainWait duration, we kill all connections still not quit explicitly and wait for cancelWait.
func (s *Server) DrainClients(drainWait time.Duration, cancelWait time.Duration) {
	logger := logutil.BgLogger()
	logger.Info("start drain clients")

	conns := make(map[uint64]*clientConn)

	s.rwlock.Lock()
	maps.Copy(conns, s.clients)
	s.rwlock.Unlock()

	allDone := make(chan struct{})
	quitWaitingForConns := make(chan struct{})
	defer close(quitWaitingForConns)
	go func() {
		defer close(allDone)
		for _, conn := range conns {
			// Wait for the connections with explicit transaction or an executing auto-commit query.
			if conn.getStatus() == connStatusReading && !conn.getCtx().GetSessionVars().InTxn() {
				// The waitgroup is not protected by the `quitWaitingForConns`. However, the implementation
				// of `client-go` will guarantee this `Wait` will return at least after killing the
				// connections. We also wait for a similar `WaitGroup` on the store after killing the connections.
				//
				// Therefore, it'll not cause goroutine leak. Even if, it's not a big issue when the TiDB is
				// going to shutdown.
				//
				// It should be waited for connections in all status, even if it's not in transactions and is reading
				// from the client. Because it may run background commit goroutines at any time.
				conn.getCtx().Session.GetCommitWaitGroup().Wait()

				continue
			}
			select {
			case <-conn.quit:
			case <-quitWaitingForConns:
				return
			}

			// Wait for the commit wait group after waiting for the `conn.quit` channel to make sure the foreground
			// process has finished to avoid the situation that after waiting for the wait group, the transaction starts
			// a new background goroutine and increase the wait group.
			conn.getCtx().Session.GetCommitWaitGroup().Wait()
		}
	}()

	select {
	case <-allDone:
		logger.Info("all sessions quit in drain wait time")
	case <-time.After(drainWait):
		logger.Info("timeout waiting all sessions quit")
	}

	s.KillAllConnections()

	select {
	case <-allDone:
	case <-time.After(cancelWait):
		logger.Warn("some sessions do not quit in cancel wait time")
	}

	// Set the duration to wait in seconds
	waitTime := 15

	logger.Info(fmt.Sprintf("Waiting for %d seconds...", waitTime))

	for i := waitTime; i > 0; i-- {
		logger.Info(fmt.Sprintf("Remaining time: %d seconds", i))
		time.Sleep(time.Second)
	}

	logger.Info("Time's up!")
}

// ServerID implements SessionManager interface.
func (s *Server) ServerID() uint64 {
	return s.dom.ServerID()
}

// StoreInternalSession implements SessionManager interface.
// @param addr	The address of a session.session struct variable
func (s *Server) StoreInternalSession(se any) {
	s.sessionMapMutex.Lock()
	s.internalSessions[se] = struct{}{}
	metrics.InternalSessions.Set(float64(len(s.internalSessions)))
	s.sessionMapMutex.Unlock()
}

// ContainsInternalSession implements SessionManager interface.
func (s *Server) ContainsInternalSession(se any) bool {
	s.sessionMapMutex.Lock()
	defer s.sessionMapMutex.Unlock()
	_, ok := s.internalSessions[se]
	return ok
}

// InternalSessionCount implements sessionmgr.InfoSchemaCoordinator interface.
func (s *Server) InternalSessionCount() int {
	s.sessionMapMutex.Lock()
	defer s.sessionMapMutex.Unlock()
	return len(s.internalSessions)
}

// DeleteInternalSession implements SessionManager interface.
// @param addr	The address of a session.session struct variable
func (s *Server) DeleteInternalSession(se any) {
	s.sessionMapMutex.Lock()
	delete(s.internalSessions, se)
	metrics.InternalSessions.Set(float64(len(s.internalSessions)))
	s.sessionMapMutex.Unlock()
}

// GetInternalSessionStartTSList implements SessionManager interface.
func (s *Server) GetInternalSessionStartTSList() []uint64 {
	s.sessionMapMutex.Lock()
	defer s.sessionMapMutex.Unlock()
	tsList := make([]uint64, 0, len(s.internalSessions))
	for se := range s.internalSessions {
		if ts, processInfoID := session.GetStartTSFromSession(se); ts != 0 {
			if statsutil.GlobalAutoAnalyzeProcessList.Contains(processInfoID) {
				continue
			}
			tsList = append(tsList, ts)
		}
	}
	return tsList
}

// InternalSessionExists is used for test
func (s *Server) InternalSessionExists(se any) bool {
	s.sessionMapMutex.Lock()
	_, ok := s.internalSessions[se]
	s.sessionMapMutex.Unlock()
	return ok
}

// setSysTimeZoneOnce is used for parallel run tests. When several servers are running,
// only the first will actually do setSystemTimeZoneVariable, thus we can avoid data race.
var setSysTimeZoneOnce = &sync.Once{}

func setSystemTimeZoneVariable() {
	setSysTimeZoneOnce.Do(func() {
		tz, err := timeutil.GetSystemTZ()
		if err != nil {
			logutil.BgLogger().Error(
				"Error getting SystemTZ, use default value instead",
				zap.Error(err),
				zap.String("default system_time_zone", variable.GetSysVar("system_time_zone").Value))
			return
		}
		variable.SetSysVar("system_time_zone", tz)
	})
}

// CheckOldRunningTxn implements SessionManager interface.
func (s *Server) CheckOldRunningTxn(jobs map[int64]*mdldef.JobMDL) {
	printLog := s.checkClientsOldRunningTxn(jobs)
	s.checkInternalSessionsOldRunningTxn(jobs, printLog)
}

// checkClientsOldRunningTxn checks the transactions running on external connections and
// reports whether the blocking log should be printed in this round.
func (s *Server) checkClientsOldRunningTxn(jobs map[int64]*mdldef.JobMDL) (printLog bool) {
	s.rwlock.RLock()
	defer s.rwlock.RUnlock()

	if time.Since(s.printMDLLogTime) > 10*time.Second {
		printLog = true
		s.printMDLLogTime = time.Now()
	}
	for _, client := range s.clients {
		se := client.ctx.Session
		if se != nil {
			variable.RemoveLockDDLJobs(se.GetSessionVars(), jobs, printLog)
		}
	}
	return printLog
}

// checkInternalSessionsOldRunningTxn checks the transactions running on registered internal
// sessions (TTL, MV maintenance, stats, ...), which may access user tables too.
//
// Snapshot the list first and inspect sessions outside sessionMapMutex: inspecting one can
// block on its TxnCtxMu, and holding sessionMapMutex during that would block the pool's
// Store/DeleteInternalSession calls.
func (s *Server) checkInternalSessionsOldRunningTxn(jobs map[int64]*mdldef.JobMDL, printLog bool) {
	s.sessionMapMutex.Lock()
	internalSessions := make([]any, 0, len(s.internalSessions))
	for se := range s.internalSessions {
		internalSessions = append(internalSessions, se)
	}
	s.sessionMapMutex.Unlock()
	for _, se := range internalSessions {
		if sv, ok := se.(interface{ GetSessionVars() *variable.SessionVars }); ok {
			variable.RemoveLockDDLJobs(sv.GetSessionVars(), jobs, printLog)
		}
	}
}

// KillNonFlashbackClusterConn implements SessionManager interface.
func (s *Server) KillNonFlashbackClusterConn() {
	s.rwlock.RLock()
	connIDs := make([]uint64, 0, len(s.clients))
	for _, client := range s.clients {
		ctx := client.getCtx()
		if ctx == nil || ctx.Session == nil {
			continue
		}
		if _, sc, _ := ctx.processInfoIDAndStmtCtx(); sc != nil {
			if ddl, ok := sc.GetPlan().(*core.DDL); ok {
				if _, flashback := ddl.Statement.(*ast.FlashBackToTimestampStmt); flashback {
					continue
				}
			}
		}
		connIDs = append(connIDs, client.connectionID)
	}
	s.rwlock.RUnlock()
	for _, id := range connIDs {
		s.Kill(id, false, false, false)
	}
}

// GetStatusVars is getting the per process status variables from the server
func (s *Server) GetStatusVars() map[uint64]map[string]string {
	s.rwlock.RLock()
	defer s.rwlock.RUnlock()
	rs := make(map[uint64]map[string]string)
	for _, client := range s.clients {
		if connState := client.getTLSState(); connState != nil {
			if id, _, ok := client.getCtx().processInfoIDAndStmtCtx(); ok {
				rs[id] = map[string]string{
					"Ssl_cipher":  tlsutil.CipherSuiteName(connState.CipherSuite),
					"Ssl_version": tlsutil.VersionName(connState.Version),
				}
			}
		}
	}
	return rs
}

// Health returns if the server is healthy (begin to shut down)
func (s *Server) Health() bool {
	return s.health.Load()
}

// AutoIDServiceClose closes the auto ID service.
func (s *Server) AutoIDServiceClose() {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	if s.autoIDService != nil {
		s.autoIDService.Close()
		s.autoIDService = nil
	}
}

// IsAutoIDOwner checks if the auto ID service is the owner.
func (s *Server) IsAutoIDOwner() bool {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	return s.autoIDService != nil && s.autoIDService.IsOwner()
}

// WaitZeroConn waits until all client connections are closed.
func (s *Server) WaitZeroConn() {
	if s.gracefulShutdownCond == nil {
		return
	}
	s.rwlock.Lock()
	defer s.rwlock.Unlock()
	for len(s.clients) > 0 {
		s.gracefulShutdownCond.Wait()
	}
}
