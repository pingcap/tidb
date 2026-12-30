// Copyright 2020 PingCAP, Inc.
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

package globalkilltest

import (
	"context"
	"crypto/tls"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
)

var (
	logLevel       = flag.String("L", "info", "test log level")
	serverLogLevel = flag.String("server_log_level", "info", "server log level")
	tmpPath        = flag.String("tmp", "/tmp/tidb_globalkilltest", "temporary files path")

	tidbBinaryPath = flag.String("s", "bin/globalkilltest_tidb-server", "tidb server binary path")
	legacyTiDBPath = flag.String("legacy_tidb", "", "TiDB binary for the mixed-version test")
	clusterTLS     = flag.Bool("cluster_tls", false, "enable cluster mutual TLS for the test")
	pdBinaryPath   = flag.String("p", "bin/pd-server", "pd server binary path")
	tikvBinaryPath = flag.String("k", "bin/tikv-server", "tikv server binary path")
	tidbStartPort  = flag.Int("tidb_start_port", 5000, "first tidb server listening port")
	tidbStatusPort = flag.Int("tidb_status_port", 8000, "first tidb server status port")

	pdClientPath = flag.String("pd", "127.0.0.1:2379", "pd client path")

	// nolint: unused, deadcode
	lostConnectionToPDTimeout = flag.Int("conn_lost", 5, "lost connection to PD timeout, should be the same as TiDB ldflag <ldflagLostConnectionToPDTimeout>")

	// nolint: unused, deadcode
	timeToCheckPDConnectionRestored = flag.Int("conn_restored", 1, "time to check PD connection restored, should be the same as TiDB ldflag <ldflagServerIDTimeToCheckPDConnectionRestored>")
)

const (
	waitToStartup    = 500 * time.Millisecond
	msgErrConnectPD  = "connect PD err: %v. Establish a cluster with PD & TiKV, and provide PD client path by `--pd=<ip:port>[,<ip:port>]"
	timeoutConnectDB = 20 * time.Second
)

// GlobalKillSuite is used for automated test of "Global Kill" feature.
// See https://github.com/pingcap/tidb/blob/master/docs/design/2020-06-01-global-kill.md.
type GlobalKillSuite struct {
	enable32Bits bool

	pdCli *clientv3.Client
	pdErr error

	clusterID string
	pdProc    *exec.Cmd
	tikvProc  *exec.Cmd
	caPath    string
	certPath  string
	keyPath   string
	tlsConfig *tls.Config
	configDir string
}

func createGlobalKillSuite(t *testing.T, enable32bits bool) *GlobalKillSuite {
	s := new(GlobalKillSuite)
	s.enable32Bits = enable32bits
	s.configDir = t.TempDir()
	if *clusterTLS {
		s.caPath, s.certPath, s.keyPath, s.tlsConfig = clusterTestCertificates(t, s.configDir)
	}

	for _, filename := range []string{"config.toml", "config-64.toml", "tikv.toml"} {
		config, err := os.ReadFile(filename)
		require.NoError(t, err)
		if filename != "tikv.toml" {
			config = append(config, "\nsplit-table = false\n"...)
		}
		if *clusterTLS {
			if filename == "tikv.toml" {
				config = fmt.Appendf(config, "\n[security]\nca-path = %q\ncert-path = %q\nkey-path = %q\n", s.caPath, s.certPath, s.keyPath)
			} else {
				config = fmt.Appendf(config, "\n[security]\ncluster-ssl-ca = %q\ncluster-ssl-cert = %q\ncluster-ssl-key = %q\ncluster-verify-cn = [\"globalkilltest\"]\n", s.caPath, s.certPath, s.keyPath)
			}
		}
		require.NoError(t, os.WriteFile(filepath.Join(s.configDir, filename), config, 0600))
	}
	require.NoError(t, os.WriteFile(filepath.Join(s.configDir, "pd.toml"), []byte("[replication]\nmax-replicas = 1\n"), 0600))

	err := logutil.InitLogger(&logutil.LogConfig{Config: log.Config{Level: *logLevel}})
	require.NoError(t, err)

	s.clusterID = time.Now().Format(time.RFC3339Nano)
	t.Cleanup(func() { require.NoError(t, s.cleanCluster()) })
	err = s.startCluster()
	require.NoError(t, err)
	s.pdCli, s.pdErr = s.connectPD()
	t.Cleanup(func() {
		if s.pdCli != nil {
			require.NoError(t, s.pdCli.Close())
		}
	})

	return s
}

// Conn is wrapper of DB connection.
type Conn struct {
	db     *sql.DB
	conn   *sql.Conn
	connID uint64
}

func (c *Conn) Close() {
	c.conn.Close()
	c.db.Close()
}

func (c *Conn) mustBe32(t *testing.T) {
	require.Lessf(t, c.connID, uint64(1<<32), "connID %x", c.connID)
}

func (c *Conn) mustBe64(t *testing.T) {
	require.Greaterf(t, c.connID, uint64(1<<32), "connID %x", c.connID)
}

func (s *GlobalKillSuite) connectPD() (cli *clientv3.Client, err error) {
	etcdLogCfg := zap.NewProductionConfig()
	etcdLogCfg.Level = zap.NewAtomicLevelAt(zap.ErrorLevel)
	wait := 250 * time.Millisecond
	backoffConfig := backoff.DefaultConfig
	backoffConfig.MaxDelay = 3 * time.Second
	for i := range 5 {
		log.Info(fmt.Sprintf("trying to connect pd, attempt %d", i))
		cli, err = clientv3.New(clientv3.Config{
			LogConfig:        &etcdLogCfg,
			Endpoints:        strings.Split(*pdClientPath, ","),
			TLS:              s.tlsConfig,
			AutoSyncInterval: 30 * time.Second,
			DialTimeout:      5 * time.Second,
			DialOptions: []grpc.DialOption{
				grpc.WithConnectParams(grpc.ConnectParams{
					Backoff: backoffConfig,
				}),
			},
		})
		if err == nil {
			break
		}
		time.Sleep(wait)
		wait = wait * 2
	}
	if err != nil {
		return nil, errors.Trace(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // use `Sync` to test connection, and get current members.
	err = cli.Sync(ctx)
	cancel()
	if err != nil {
		cli.Close()
		return nil, errors.Trace(err)
	}
	log.Info("pd connected")
	return cli, nil
}

func (s *GlobalKillSuite) startTiKV(dataDir string) (err error) {
	s.tikvProc = exec.Command(*tikvBinaryPath,
		fmt.Sprintf("--pd=%s", *pdClientPath),
		fmt.Sprintf("--data-dir=%s/tikv-%s", *tmpPath, dataDir),
		"--addr=127.0.0.1:20160",
		fmt.Sprintf("--log-file=%s/tikv.log", *tmpPath),
		"--advertise-addr=127.0.0.1:20160",
		"--config="+filepath.Join(s.configDir, "tikv.toml"),
	)
	log.Info("starting tikv", zap.Any("cmd", s.tikvProc))
	err = s.tikvProc.Start()
	if err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(checkTiKVStatus(s.tlsConfig))
}

func (s *GlobalKillSuite) startPD(dataDir string) (err error) {
	args := []string{
		"--name=pd",
		"--config=" + filepath.Join(s.configDir, "pd.toml"),
		fmt.Sprintf("--log-file=%s/pd.log", *tmpPath),
		"--client-urls=" + clusterURL(*pdClientPath, s.tlsConfig),
		fmt.Sprintf("--data-dir=%s/pd-%s", *tmpPath, dataDir),
	}
	if s.tlsConfig != nil {
		args = append(args, "--cacert="+s.caPath, "--cert="+s.certPath, "--key="+s.keyPath)
	}
	s.pdProc = exec.Command(*pdBinaryPath, args...)
	log.Info("starting pd", zap.Any("cmd", s.pdProc))
	err = s.pdProc.Start()
	if err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(checkPDHealth(*pdClientPath, s.tlsConfig))
}

func (s *GlobalKillSuite) startCluster() (err error) {
	err = s.startPD(s.clusterID)
	if err != nil {
		return errors.Trace(err)
	}

	err = s.startTiKV(s.clusterID)
	if err != nil {
		return errors.Trace(err)
	}
	return nil
}

func (s *GlobalKillSuite) stopPD() (err error) {
	if s.pdProc == nil || s.pdProc.Process == nil {
		log.Info("PD already killed")
		return nil
	}
	if err = s.pdProc.Process.Kill(); err != nil {
		return errors.Trace(err)
	}
	if err = s.pdProc.Wait(); err != nil && err.Error() != "signal: killed" {
		return errors.Trace(err)
	}
	s.pdProc = nil
	return nil
}

func (s *GlobalKillSuite) stopTiKV() (err error) {
	if s.tikvProc == nil || s.tikvProc.Process == nil {
		log.Info("TiKV already killed")
		return nil
	}
	if err = s.tikvProc.Process.Kill(); err != nil {
		return errors.Trace(err)
	}
	if err = s.tikvProc.Wait(); err != nil && err.Error() != "signal: killed" {
		return errors.Trace(err)
	}
	s.tikvProc = nil
	return nil
}

func (s *GlobalKillSuite) cleanCluster() (err error) {
	if err = s.stopPD(); err != nil {
		return errors.Trace(err)
	}
	if err = s.stopTiKV(); err != nil {
		return errors.Trace(err)
	}
	log.Info("cluster cleaned")
	return nil
}

func (s *GlobalKillSuite) getTiDBConfigPath() string {
	if s.enable32Bits {
		return filepath.Join(s.configDir, "config.toml")
	}
	return filepath.Join(s.configDir, "config-64.toml")
}

func (s *GlobalKillSuite) startTiDBWithoutPD(port int, statusPort int) (cmd *exec.Cmd, err error) {
	cmd = exec.Command(*tidbBinaryPath,
		"--store=mocktikv",
		fmt.Sprintf("-L=%s", *serverLogLevel),
		fmt.Sprintf("--path=%s/mocktikv", *tmpPath),
		fmt.Sprintf("-P=%d", port),
		"--advertise-address=127.0.0.1",
		fmt.Sprintf("--status=%d", statusPort),
		fmt.Sprintf("--log-file=%s/tidb%d.log", *tmpPath, port),
		fmt.Sprintf("--log-slow-query=%s/tidb-slow%d.log", *tmpPath, port),
		fmt.Sprintf("--config=%s", s.getTiDBConfigPath()))
	return s.startTiDB(cmd, statusPort)
}

func (s *GlobalKillSuite) startTiDBWithPD(port int, statusPort int, pdPath string) (cmd *exec.Cmd, err error) {
	return s.startTiDBWithBinary(*tidbBinaryPath, port, statusPort, pdPath, fmt.Sprintf("%s/tidb%d.log", *tmpPath, port), *serverLogLevel)
}

func (s *GlobalKillSuite) startTiDBWithBinary(binary string, port int, statusPort int, pdPath, logFile, level string) (*exec.Cmd, error) {
	cmd := exec.Command(binary,
		"--store=tikv",
		"-L="+level,
		fmt.Sprintf("--path=%s", pdPath),
		fmt.Sprintf("-P=%d", port),
		"--advertise-address=127.0.0.1",
		fmt.Sprintf("--status=%d", statusPort),
		"--log-file="+logFile,
		fmt.Sprintf("--log-slow-query=%s/tidb-slow%d.log", *tmpPath, port),
		fmt.Sprintf("--config=%s", s.getTiDBConfigPath()))
	return s.startTiDB(cmd, statusPort)
}

func (s *GlobalKillSuite) startTiDB(cmd *exec.Cmd, statusPort int) (*exec.Cmd, error) {
	log.Info("starting tidb", zap.Any("cmd", cmd))
	if err := cmd.Start(); err != nil {
		return nil, errors.Trace(err)
	}
	if err := checkTiDBStatus(statusPort, s.tlsConfig); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, errors.Trace(err)
	}
	return cmd, nil
}

func (s *GlobalKillSuite) mustStartTiDBWithPD(t *testing.T, port int, statusPort int, pdPath string) *exec.Cmd {
	cmd, err := s.startTiDBWithPD(port, statusPort, pdPath)
	require.Nil(t, err)
	return cmd
}

func (s *GlobalKillSuite) stopService(name string, cmd *exec.Cmd, graceful bool) (err error) {
	log.Info("stopping: " + cmd.String())
	defer func() {
		log.Info("stopped: " + cmd.String())
	}()
	if graceful {
		// TiDB reserves SIGINT for forced shutdown and exits with status 130.
		if err = cmd.Process.Signal(syscall.SIGTERM); err != nil {
			return errors.Trace(err)
		}
		ch := make(chan error, 1)
		go func() {
			ch <- cmd.Wait()
		}()
		select {
		case err = <-ch:
			if err != nil {
				return err
			}
			log.Info(fmt.Sprintf("service \"%s\" stopped gracefully", name))
			return nil
		case <-time.After(60 * time.Second):
			err = fmt.Errorf("service \"%s\" can't gracefully stop in time", name)
			if killErr := cmd.Process.Kill(); killErr != nil && !errors.ErrorEqual(killErr, os.ErrProcessDone) {
				return errors.Annotate(err, killErr.Error())
			}
			<-ch
			return err
		}
	}

	if err = cmd.Process.Kill(); err != nil {
		return errors.Trace(err)
	}
	time.Sleep(1 * time.Second)
	log.Info("service killed", zap.String("name", name))
	return nil
}

func (s *GlobalKillSuite) connectTiDB(port int) (db *sql.DB, err error) {
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	dsn := fmt.Sprintf("root@(%s)/test", addr)
	sleepTime := 250 * time.Millisecond
	sleepTimeLimit := 1 * time.Second
	startTime := time.Now()
	for i := 0; time.Since(startTime) < timeoutConnectDB; i++ {
		db, err = sql.Open("mysql", dsn)
		if err != nil {
			log.Warn("open addr failed",
				zap.String("addr", addr),
				zap.Int("retry count", i),
				zap.Error(err),
			)
			continue
		}
		err = db.Ping()
		if err == nil {
			break
		}
		log.Warn("ping addr failed",
			zap.String("addr", addr),
			zap.Int("retry count", i),
			zap.Error(err),
		)

		db.Close()
		time.Sleep(sleepTime)
		if sleepTime < sleepTimeLimit {
			sleepTime += sleepTime
		}
	}
	if err != nil {
		log.Error("connect to server addr failed",
			zap.String("addr", addr),
			zap.Duration("take time", time.Since(startTime)),
			zap.Error(err),
		)
		return nil, errors.Trace(err)
	}
	db.SetMaxOpenConns(10)

	log.Info("connect to server ok", zap.String("addr", addr))
	return db, nil
}

func (s *GlobalKillSuite) mustConnectTiDB(t *testing.T, port int) Conn {
	ctx := context.TODO()

	db, err := s.connectTiDB(port)
	require.Nil(t, err)

	conn, err := db.Conn(ctx)
	require.NoError(t, err)

	var connID uint64
	err = conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connID)
	require.NoError(t, err)

	log.Info("connect to server ok", zap.Int("port", port), zap.Uint64("connID", connID))
	return Conn{db, conn, connID}
}

type sleepResult struct {
	elapsed time.Duration
	err     error
}

func (s *GlobalKillSuite) testKillByCtrlC(t *testing.T, port int, sleepTime int) time.Duration {
	cli := exec.Command("mysql",
		"-h127.0.0.1",
		fmt.Sprintf("-P%d", port),
		"-uroot",
		"-e", fmt.Sprintf("SELECT SLEEP(%d);", sleepTime))
	log.Info("run mysql cli", zap.Any("cli", cli))

	ch := make(chan sleepResult)
	go func() {
		startTS := time.Now()
		err := cli.Run()
		if err != nil {
			ch <- sleepResult{err: errors.Trace(err)}
			return
		}

		elapsed := time.Since(startTS)
		log.Info("mysql cli takes", zap.Duration("elapsed", elapsed))
		ch <- sleepResult{elapsed: elapsed}
	}()

	time.Sleep(waitToStartup)               // wait before mysql cli running.
	err := cli.Process.Signal(os.Interrupt) // send "CTRL-C".
	require.NoError(t, err)

	r := <-ch
	require.NoError(t, err)
	if s.enable32Bits {
		require.Less(t, r.elapsed, time.Duration(sleepTime)*time.Second)
	} else {
		require.GreaterOrEqual(t, r.elapsed, time.Duration(sleepTime)*time.Second)
	}
	return r.elapsed
}

func sleepRoutine(ctx context.Context, sleepTime int, conn *sql.Conn, connID uint64, ch chan<- sleepResult) {
	var err error
	startTS := time.Now()
	sql := fmt.Sprintf("SELECT SLEEP(%d);", sleepTime)
	if connID > 0 {
		log.Info("exec sql", zap.String("sql", sql), zap.String("conn", "0x"+strconv.FormatUint(connID, 16)))
	} else {
		log.Info("exec sql", zap.String("sql", sql))
	}
	rows, err := conn.QueryContext(ctx, sql)
	if err != nil {
		ch <- sleepResult{err: err}
		return
	}
	rows.Next()
	if err := rows.Err(); err != nil {
		ch <- sleepResult{err: err}
		return
	}
	if err = rows.Close(); err != nil {
		ch <- sleepResult{err: err}
	}

	elapsed := time.Since(startTS)
	log.Info("sleepRoutine takes", zap.Duration("elapsed", elapsed))
	ch <- sleepResult{elapsed: elapsed}
}

func testKillQuery(t *testing.T, targetDB, issuerDB *sql.DB) {
	t.Helper()
	connectCtx, cancelConnect := context.WithTimeout(context.Background(), timeoutConnectDB)
	defer cancelConnect()
	target, err := targetDB.Conn(connectCtx)
	require.NoError(t, err)
	defer target.Close()
	issuer, err := issuerDB.Conn(connectCtx)
	require.NoError(t, err)
	defer issuer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeoutConnectDB)
	defer cancel()
	checkKillQuery(ctx, t, targetDB, target, issuer, "")
}

func checkKillQuery(ctx context.Context, t *testing.T, observer *sql.DB, target, issuer *sql.Conn, wantWarning string) {
	t.Helper()
	var id uint64
	require.NoError(t, target.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id))
	// Pin both connections so a reconnect cannot look like a successful interruption.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	query := "SELECT SLEEP(30)"
	var release func()
	if wantWarning != "" {
		query, release = holdTargetQuery(ctx, t, observer, id)
	}
	done := make(chan error, 1)
	var result int
	go func() {
		done <- target.QueryRowContext(ctx, query).Scan(&result)
	}()
	isRunning := func() bool {
		var running int
		err := observer.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.processlist WHERE ID = ? AND INFO = ?", id, query).Scan(&running)
		return err == nil && running == 1
	}
	require.Eventually(t, isRunning, 5*time.Second, 50*time.Millisecond, "query did not start on connection %d", id)

	_, err := issuer.ExecContext(ctx, fmt.Sprintf("KILL QUERY %d", id))
	require.NoError(t, err)
	if wantWarning == "" {
		requireNoKillWarnings(ctx, t, issuer)
	} else {
		requireKillWarning(ctx, t, issuer, wantWarning)
		require.True(t, isRunning(), "query on connection %d ended before the lock was released", id)
		release()
	}
	err = <-done
	if wantWarning == "" && err != nil {
		// The process list can show the query before SLEEP is evaluated.
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1317, mysqlErr.Number, "ER_QUERY_INTERRUPTED")
	} else {
		require.NoError(t, err)
		require.Equal(t, 1, result)
	}
	var after uint64
	require.NoError(t, target.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&after))
	require.Equal(t, id, after)
}

func holdTargetQuery(ctx context.Context, t *testing.T, db *sql.DB, targetID uint64) (string, func()) {
	t.Helper()
	lockName := fmt.Sprintf("globalkilltest_rejected_query_%d", targetID)
	acquireSQL := fmt.Sprintf("SELECT GET_LOCK('%s', 60)", lockName)
	releaseSQL := fmt.Sprintf("SELECT RELEASE_LOCK('%s')", lockName)
	holder, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		defer holder.Close()
		cleanupCtx, cancel := context.WithTimeout(context.Background(), timeoutConnectDB)
		defer cancel()
		_, _ = holder.ExecContext(cleanupCtx, releaseSQL)
	})
	var acquired int
	require.NoError(t, holder.QueryRowContext(ctx, acquireSQL).Scan(&acquired))
	require.Equal(t, 1, acquired)

	// The target waits for the holder to release the lock, then acquires and releases it.
	query := fmt.Sprintf("SELECT IF(GET_LOCK('%s', 60) = 1, RELEASE_LOCK('%s'), 0)", lockName, lockName)
	return query, func() {
		var released int
		require.NoError(t, holder.QueryRowContext(ctx, releaseSQL).Scan(&released))
		require.Equal(t, 1, released)
	}
}

func checkRejectedKillConnection(ctx context.Context, t *testing.T, target, issuer *sql.Conn, id uint64, wantWarning string) {
	t.Helper()
	_, err := issuer.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", id))
	require.NoError(t, err)
	requireKillWarning(ctx, t, issuer, wantWarning)
	require.NoError(t, target.PingContext(ctx))
}

func requireKillWarning(ctx context.Context, t *testing.T, issuer *sql.Conn, want string) {
	t.Helper()
	var level, warning string
	var code int
	require.NoError(t, issuer.QueryRowContext(ctx, "SHOW WARNINGS").Scan(&level, &code, &warning))
	require.Contains(t, warning, want)
	firstLine, _, _ := strings.Cut(warning, "\n")
	t.Logf("%s %d: %s", level, code, firstLine)
}

func requireNoKillWarnings(ctx context.Context, t *testing.T, issuer *sql.Conn) {
	t.Helper()
	var level, warning string
	var code int
	err := issuer.QueryRowContext(ctx, "SHOW WARNINGS").Scan(&level, &code, &warning)
	require.ErrorIs(t, err, sql.ErrNoRows, "unexpected KILL warning %d: %s", code, warning)
}

// [Test Scenario 1] A TiDB without PD, killed by Ctrl+C, and killed by KILL.
func TestWithoutPD(t *testing.T) {
	doTestWithoutPD(t, false)
}

func TestWithoutPD32(t *testing.T) {
	doTestWithoutPD(t, true)
}

func doTestWithoutPD(t *testing.T, enable32Bits bool) {
	s := createGlobalKillSuite(t, enable32Bits)
	var err error
	port := *tidbStartPort
	tidb, err := s.startTiDBWithoutPD(port, *tidbStatusPort)
	require.NoError(t, err)
	defer s.stopService("tidb", tidb, true)

	db, err := s.connectTiDB(port)
	require.NoError(t, err)
	defer func() {
		err := db.Close()
		require.NoError(t, err)
	}()

	// Test mysql client CTRL-C
	// mysql client "CTRL-C" truncate connection id to 32bits, and is ignored by TiDB.
	s.testKillByCtrlC(t, port, 2)

	// Test KILL statement
	testKillQuery(t, db, db)
}

// [Test Scenario 2] One TiDB with PD, killed by Ctrl+C, and killed by KILL.
func TestOneTiDB(t *testing.T) {
	doTestOneTiDB(t, false)
}

func TestOneTiDB32(t *testing.T) {
	doTestOneTiDB(t, true)
}

func doTestOneTiDB(t *testing.T, enable32Bits bool) {
	s := createGlobalKillSuite(t, enable32Bits)
	port := *tidbStartPort + 1
	tidb, err := s.startTiDBWithPD(port, *tidbStatusPort+1, *pdClientPath)
	require.NoError(t, err)
	defer s.stopService("tidb", tidb, true)

	db, err := s.connectTiDB(port)
	require.NoError(t, err)
	defer func() {
		err := db.Close()
		require.NoError(t, err)
	}()

	const sleepTime = 2

	// Test mysql client CTRL-C
	// mysql client "CTRL-C" truncate connection id to 32bits, and is ignored by TiDB.
	// see TiDB's logging for the truncation warning.
	s.testKillByCtrlC(t, port, sleepTime)

	// Test KILL statement
	testKillQuery(t, db, db)
}

// [Test Scenario 3] Multiple TiDB nodes, killed {local,remote} by {Ctrl-C,KILL}.
func TestMultipleTiDB(t *testing.T) {
	doTestMultipleTiDB(t, false)
}

func TestMultipleTiDB32(t *testing.T) {
	doTestMultipleTiDB(t, true)
}

func TestMultipleTiDBRollingUpgrade(t *testing.T) {
	if *legacyTiDBPath == "" {
		t.Skip("legacy TiDB binary required")
	}
	s := createGlobalKillSuite(t, false)
	require.NoError(t, s.pdErr)
	newPort, oldPort := *tidbStartPort+1, *tidbStartPort+2
	newStatusPort, oldStatusPort := *tidbStatusPort+1, *tidbStatusPort+2
	tidbNew, err := s.startTiDBWithPD(newPort, newStatusPort, *pdClientPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.stopService("new TiDB", tidbNew, true)) }()

	if !t.Run("mixed versions", func(t *testing.T) {
		legacyLog := filepath.Join(*tmpPath, "legacy-"+s.clusterID+".log")
		// v8.5.6 logs recovered worker panics at WARN. Keep the INFO startup
		// marker as a positive check even when -server_log_level is error.
		tidbOld, err := s.startTiDBWithBinary(*legacyTiDBPath, oldPort, oldStatusPort, *pdClientPath, legacyLog, "info")
		require.NoError(t, err)
		defer func() {
			require.NoError(t, s.stopService("legacy TiDB", tidbOld, true))
			// Older coprocessor workers recover a panic and return a SQL warning.
			data, err := os.ReadFile(legacyLog)
			require.NoError(t, err)
			legacyOutput := string(data)
			require.True(t, strings.Contains(legacyOutput, "server is running MySQL protocol"), "missing legacy TiDB startup log in %s", legacyLog)
			require.False(t, strings.Contains(legacyOutput, "copIteratorWork meet panic"), "see %s", legacyLog)
		}()
		for _, tc := range []struct {
			name                   string
			issuerPort, targetPort int
			warning                string
		}{
			{name: "new to old", issuerPort: newPort, targetPort: oldPort, warning: "unsupported request type"},
			{name: "old to new", issuerPort: oldPort, targetPort: newPort, warning: "legacy KILL is unsupported across versions. Run KILL on the target TiDB instance"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				issuer := s.mustConnectTiDB(t, tc.issuerPort)
				defer issuer.Close()
				target := s.mustConnectTiDB(t, tc.targetPort)
				defer target.Close()
				ctx, cancel := context.WithTimeout(context.Background(), timeoutConnectDB)
				defer cancel()
				t.Run("QUERY", func(t *testing.T) {
					checkKillQuery(ctx, t, target.db, target.conn, issuer.conn, tc.warning)
				})
				t.Run("CONNECTION", func(t *testing.T) {
					checkRejectedKillConnection(ctx, t, target.conn, issuer.conn, target.connID, tc.warning)
				})
			})
		}
	}) {
		return
	}

	// Rejoin the cluster with the new binary and verify remote KILL works again.
	upgraded, err := s.startTiDBWithPD(oldPort, oldStatusPort, *pdClientPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.stopService("upgraded TiDB", upgraded, true)) }()
	issuer, err := s.connectTiDB(newPort)
	require.NoError(t, err)
	defer issuer.Close()
	target, err := s.connectTiDB(oldPort)
	require.NoError(t, err)
	defer target.Close()
	testKillQuery(t, target, issuer)
	testKillQuery(t, issuer, target)
}

func doTestMultipleTiDB(t *testing.T, enable32Bits bool) {
	s := createGlobalKillSuite(t, enable32Bits)
	require.NoErrorf(t, s.pdErr, msgErrConnectPD, s.pdErr)

	// tidb1 & conn1a,conn1b
	port1 := *tidbStartPort + 1
	tidb1, err := s.startTiDBWithPD(port1, *tidbStatusPort+1, *pdClientPath)
	require.NoError(t, err)
	defer s.stopService("tidb1", tidb1, true)

	db1a, err := s.connectTiDB(port1)
	require.NoError(t, err)
	defer db1a.Close()

	db1b, err := s.connectTiDB(port1)
	require.NoError(t, err)
	defer db1b.Close()

	// tidb2 & conn2
	port2 := *tidbStartPort + 2
	tidb2, err := s.startTiDBWithPD(port2, *tidbStatusPort+2, *pdClientPath)
	require.NoError(t, err)
	defer s.stopService("tidb2", tidb2, true)

	db2, err := s.connectTiDB(port2)
	require.NoError(t, err)
	defer db2.Close()

	const sleepTime = 2

	// kill local by CTRL-C
	// mysql client "CTRL-C" truncate connection id to 32bits, and is ignored by TiDB.
	// see TiDB's logging for the truncation warning.
	s.testKillByCtrlC(t, port1, sleepTime)

	// kill local by KILL
	testKillQuery(t, db1a, db1b)

	// kill remotely
	testKillQuery(t, db1a, db2)

	setupCtx, cancelSetup := context.WithTimeout(context.Background(), timeoutConnectDB)
	defer cancelSetup()
	for _, stmt := range []string{
		"CREATE USER global_kill_owner",
		"CREATE USER global_kill_operator",
		"CREATE ROLE global_kill_role",
		"GRANT CONNECTION_ADMIN ON *.* TO global_kill_role",
		"GRANT global_kill_role TO global_kill_operator",
	} {
		_, err := db1a.ExecContext(setupCtx, stmt)
		require.NoError(t, err)
	}

	connect := func(ctx context.Context, t *testing.T, name string, port int) *sql.Conn {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s@tcp(127.0.0.1:%d)/", name, port))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		require.Eventually(t, func() bool { return db.PingContext(ctx) == nil }, 5*time.Second, 100*time.Millisecond)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	for _, tc := range []struct {
		name, issuer string
		activateRole bool
	}{
		{name: "same account", issuer: "global_kill_owner"},
		{name: "active role", issuer: "global_kill_operator", activateRole: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), timeoutConnectDB)
			defer cancel()
			issuer := connect(ctx, t, tc.issuer, port1)
			target := connect(ctx, t, "global_kill_owner", port2)
			var connectionID uint64
			require.NoError(t, target.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connectionID))
			if tc.activateRole {
				_, err := issuer.ExecContext(ctx, "SET ROLE NONE")
				require.NoError(t, err)
				checkKillQuery(ctx, t, db2, target, issuer, "CONNECTION_ADMIN")
				checkRejectedKillConnection(ctx, t, target, issuer, connectionID, "CONNECTION_ADMIN")
				_, err = issuer.ExecContext(ctx, "SET ROLE global_kill_role")
				require.NoError(t, err)
			}
			checkKillQuery(ctx, t, db2, target, issuer, "")
			_, err := issuer.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", connectionID))
			require.NoError(t, err)
			requireNoKillWarnings(ctx, t, issuer)
			require.Error(t, target.PingContext(ctx))
			require.NoError(t, ctx.Err())
		})
	}

	t.Run("same username different host", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), timeoutConnectDB)
		defer cancel()
		const user = "global_kill_host_owner"
		_, err := db1a.ExecContext(ctx, "CREATE USER '"+user+"'@'%'")
		require.NoError(t, err)
		issuer := connect(ctx, t, user, port1)
		var account string
		require.NoError(t, issuer.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&account))
		require.Equal(t, user+"@%", account)

		// The open issuer keeps its matched account. New connections match the exact host.
		_, err = db1a.ExecContext(ctx, "CREATE USER '"+user+"'@'127.0.0.1'")
		require.NoError(t, err)
		_, err = db2.ExecContext(ctx, "FLUSH PRIVILEGES")
		require.NoError(t, err)
		for _, tc := range []struct {
			name string
			port int
		}{
			{name: "local", port: port1},
			{name: "remote", port: port2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), timeoutConnectDB)
				defer cancel()
				target := connect(ctx, t, user, tc.port)
				var account string
				var id uint64
				require.NoError(t, target.QueryRowContext(ctx, "SELECT CURRENT_USER(), CONNECTION_ID()").Scan(&account, &id))
				require.Equal(t, user+"@127.0.0.1", account)
				if tc.port == port1 {
					_, err := issuer.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", id))
					require.ErrorContains(t, err, "CONNECTION_ADMIN")
					require.NoError(t, target.PingContext(ctx))
				} else {
					checkRejectedKillConnection(ctx, t, target, issuer, id, "CONNECTION_ADMIN")
				}
			})
		}
	})
}

func TestLostConnection(t *testing.T) {
	doTestLostConnection(t, false)
}

func TestLostConnection32(t *testing.T) {
	doTestLostConnection(t, true)
}

func doTestLostConnection(t *testing.T, enable32Bits bool) {
	s := createGlobalKillSuite(t, enable32Bits)
	require.NoErrorf(t, s.pdErr, msgErrConnectPD, s.pdErr)

	// tidb1
	port1 := *tidbStartPort + 1
	tidb1, err := s.startTiDBWithPD(port1, *tidbStatusPort+1, *pdClientPath)
	require.NoError(t, err)
	defer s.stopService("tidb1", tidb1, true)

	db1, err := s.connectTiDB(port1)
	require.NoError(t, err)
	defer db1.Close()

	// tidb2
	port2 := *tidbStartPort + 2
	tidb2, err := s.startTiDBWithPD(port2, *tidbStatusPort+2, *pdClientPath)
	require.NoError(t, err)
	defer s.stopService("tidb2", tidb2, true)

	db2, err := s.connectTiDB(port2)
	require.NoError(t, err)
	defer db2.Close()

	// verify it's working.
	ctx := context.TODO()
	conn1, err := db1.Conn(ctx)
	require.NoError(t, err)
	defer conn1.Close()
	err = conn1.PingContext(ctx)
	require.NoError(t, err)

	// a running sql
	sqlTime := *lostConnectionToPDTimeout + 10
	ch := make(chan sleepResult)
	go sleepRoutine(ctx, sqlTime, conn1, 0, ch)
	time.Sleep(waitToStartup) // wait go-routine to start.

	// disconnect to PD by shutting down PD process.
	log.Info("shutdown PD to simulate lost connection to PD.")
	err = s.stopPD()
	log.Info(fmt.Sprintf("pd shutdown: %v", err))
	require.NoError(t, err)

	// wait for "lostConnectionToPDTimeout" elapsed.
	// delay additional 3 seconds for TiDB would have a small interval to detect lost connection more than "lostConnectionToPDTimeout".
	sleepTime := time.Duration(*lostConnectionToPDTimeout+3) * time.Second
	log.Info("sleep to wait for TiDB had detected lost connection", zap.Duration("sleepTime", sleepTime))
	time.Sleep(sleepTime)

	// check running sql
	// [Test Scenario 4] Existing connections are killed after PD lost connection for long time.
	r := <-ch
	log.Info("sleepRoutine err", zap.Error(r.err))
	require.NotNil(t, r.err)
	require.Equal(t, r.err.Error(), "invalid connection")

	// check new connection.
	// [Test Scenario 5] New connections are not accepted after PD lost connection for long time.
	log.Info("check connection after lost connection to PD.")
	_, err = s.connectTiDB(port1)
	log.Info("connectTiDB err", zap.Error(err))
	require.NotNil(t, err)
	require.Equal(t, err.Error(), "driver: bad connection")

	err = s.stopTiKV()
	require.NoError(t, err)
	// restart cluster to restore connection.
	err = s.startCluster()
	require.NoError(t, err)

	// wait for "timeToCheckPDConnectionRestored" elapsed.
	// delay additional 3 seconds for TiDB would have a small interval to detect lost connection restored more than "timeToCheckPDConnectionRestored".
	sleepTime = time.Duration(*timeToCheckPDConnectionRestored+3) * time.Second
	log.Info("sleep to wait for TiDB had detected lost connection restored", zap.Duration("sleepTime", sleepTime))
	time.Sleep(sleepTime)

	// check restored
	{
		// [Test Scenario 6] New connections are accepted after PD lost connection for long time and then recovered.
		db1, err := s.connectTiDB(port1)
		require.NoError(t, err)
		defer func() {
			err := db1.Close()
			require.NoError(t, err)
		}()

		db2, err := s.connectTiDB(port2)
		require.NoError(t, err)
		defer func() {
			err := db2.Close()
			require.NoError(t, err)
		}()

		// [Test Scenario 7] Connections can be killed after PD lost connection for long time and then recovered.
		testKillQuery(t, db1, db1)
		testKillQuery(t, db1, db2)
	}
}

func TestServerIDUpgradeAndDowngrade(t *testing.T) {
	s := createGlobalKillSuite(t, true)
	require.NoErrorf(t, s.pdErr, msgErrConnectPD, s.pdErr)

	connect := func(idx int) Conn {
		return s.mustConnectTiDB(t, *tidbStartPort+idx)
	}

	// MaxTiDB32 is determined by `github.com/pingcap/tidb/pkg/util/globalconn.ldflagServerIDBits32`
	// See the ldflags in `Makefile`.
	// Also see `Domain.proposeServerID`.
	const MaxTiDB32 = 2 // (3^2 -1) x 0.9
	const MaxTiDB64 = 2

	// Startup MAX_TIDB_32 number of TiDBs.
	tidbs := make([]*exec.Cmd, MaxTiDB32*2)
	defer func() {
		for i := range tidbs {
			if tidbs[i] != nil {
				s.stopService(fmt.Sprintf("tidb%v", i), tidbs[i], true)
			}
		}
	}()
	{
		for i := range MaxTiDB32 {
			tidbs[i] = s.mustStartTiDBWithPD(t, *tidbStartPort+i, *tidbStatusPort+i, *pdClientPath)
		}
		for i := range MaxTiDB32 {
			conn := connect(i)
			conn.mustBe32(t)
			conn.Close()
		}
	}

	// Upgrade to 64 bits due to ServerID used up.
	{
		for i := MaxTiDB32; i < MaxTiDB32+MaxTiDB64; i++ {
			tidbs[i] = s.mustStartTiDBWithPD(t, *tidbStartPort+i, *tidbStatusPort+i, *pdClientPath)
		}
		for i := MaxTiDB32; i < MaxTiDB32+MaxTiDB64; i++ {
			conn := connect(i)
			conn.mustBe64(t)
			conn.Close()
		}
	}

	// Close TiDBs to downgrade to 32 bits.
	{
		for i := MaxTiDB32 / 2; i < MaxTiDB32+MaxTiDB64; i++ {
			s.stopService(fmt.Sprintf("tidb%v", i), tidbs[i], true)
			tidbs[i] = nil
		}

		dbIdx := MaxTiDB32 + MaxTiDB64
		tidb := s.mustStartTiDBWithPD(t, *tidbStartPort+dbIdx, *tidbStatusPort+dbIdx, *pdClientPath)
		defer s.stopService(fmt.Sprintf("tidb%v", dbIdx), tidb, true)
		conn := connect(dbIdx)
		conn.mustBe32(t)
		conn.Close()
	}
}

func TestConnIDUpgradeAndDowngrade(t *testing.T) {
	s := createGlobalKillSuite(t, true)
	require.NoErrorf(t, s.pdErr, msgErrConnectPD, s.pdErr)

	connect := func() Conn {
		return s.mustConnectTiDB(t, *tidbStartPort)
	}

	tidb := s.mustStartTiDBWithPD(t, *tidbStartPort, *tidbStatusPort, *pdClientPath)
	defer s.stopService("tidb0", tidb, true)

	// MaxConn32 is determined by `github.com/pingcap/tidb/pkg/util/globalconn.ldflagLocalConnIDBits32`
	// See the ldflags in `Makefile`.
	// Also see `LockFreeCircularPool.Cap`.
	const MaxConn32 = 1<<4 - 1

	conns32 := make(map[uint64]Conn)
	defer func() {
		for _, conn := range conns32 {
			conn.Close()
		}
	}()
	// 32 bits connection ID
	for range MaxConn32 {
		conn := connect()
		require.Lessf(t, conn.connID, uint64(1<<32), "connID %x", conn.connID)
		conns32[conn.connID] = conn
	}
	// 32bits pool is full, should upgrade to 64 bits
	for i := MaxConn32; i < MaxConn32*2; i++ {
		conn := connect()
		conn.mustBe64(t)
		conn.Close()
	}

	// Release more than half of 32 bits connections, should downgrade to 32 bits
	count := MaxConn32/2 + 1
	for connID, conn := range conns32 {
		conn.Close()
		delete(conns32, connID)
		count--
		if count == 0 {
			break
		}
	}
	conn := connect()
	conn.mustBe32(t)
	conn.Close()
}

func TestKillQueryOnIdleConnection(t *testing.T) {
	s := createGlobalKillSuite(t, true)
	require.NoErrorf(t, s.pdErr, msgErrConnectPD, s.pdErr)

	// tidb1 & conn1a,conn1b
	port1 := *tidbStartPort + 1
	tidb1, err := s.startTiDBWithPD(port1, *tidbStatusPort+1, *pdClientPath)
	require.NoError(t, err)
	defer s.stopService("tidb1", tidb1, true)

	db1, err := s.connectTiDB(port1)
	require.NoError(t, err)
	defer db1.Close()

	db2, err := s.connectTiDB(port1)
	require.NoError(t, err)
	defer db2.Close()

	ctx := context.TODO()
	conn1, err := db1.Conn(ctx)
	require.NoError(t, err)
	defer conn1.Close()

	var connID1 uint64
	err = conn1.QueryRowContext(ctx, "SELECT CONNECTION_ID();").Scan(&connID1)
	require.NoError(t, err)

	conn2, err := db2.Conn(ctx)
	require.NoError(t, err)
	defer conn2.Close()

	rows, err := conn1.QueryContext(ctx, "select 1")
	require.NoError(t, err)
	require.True(t, rows.Next())
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	_, err = conn2.ExecContext(ctx, fmt.Sprintf("KILL QUERY %v", connID1))
	require.NoError(t, err)
	// verify connection is still alive
	rows, err = conn1.QueryContext(ctx, "select 1")
	require.NoError(t, err)
	require.True(t, rows.Next())
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	_, err = conn2.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %v", connID1))
	require.NoError(t, err)
	// verify connection is closed
	_, err = conn1.ExecContext(ctx, "select 1")
	require.Error(t, err)
}
