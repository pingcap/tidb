// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package serverinfo

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"maps"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/ddl/util"
	tidbkv "github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/owner"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/etcd"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/versioninfo"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

// MinStartTSReporter is an interface for reporting the minimum start timestamp
// of all sessions on a server, it's related to GC.
type MinStartTSReporter interface {
	ReportMinStartTS(store tidbkv.Storage, session *concurrency.Session)
}

// Syncer is used to sync server information.
type Syncer struct {
	etcdCli         *clientv3.Client
	reporter        MinStartTSReporter
	info            atomic.Pointer[ServerInfo]
	serverInfoPath  string
	endpointClaim   *statusEndpointClaim
	session         *concurrency.Session
	topologySession *concurrency.Session

	leaseMu          sync.RWMutex
	leaseID          clientv3.LeaseID
	leaseConfirmed   bool
	leaseValidUntil  time.Time
	leaseWatchCancel context.CancelFunc
	onLeaseLost      func()
	onLeaseRestored  func()
	// notifyMu serializes lease-loss notifications against RunIfCurrentLease so
	// a delayed stale-lease watcher can never stop a newly recovered validator,
	// and a reload for a lease that already died can never resume validation.
	// Lock order: notifyMu -> leaseMu (and notifyMu -> validator.mux).
	notifyMu sync.Mutex
}

// serverInfoKeyPath returns the etcd key path for the given server ID under
// ServerInformationPath.
func serverInfoKeyPath(id string) string {
	return fmt.Sprintf("%s/%s", ServerInformationPath, id)
}

type syncerOptions struct {
	skipStatusEndpointClaim bool
	disableRPC              bool
}

// SyncerOption configures a Syncer during construction.
type SyncerOption func(*syncerOptions)

// WithoutStatusEndpointClaim prevents the Syncer from claiming the configured status endpoint.
// It is intended only for the non-serving Domain created while initializing global variables.
// A serving primary TiDB Domain must keep the default endpoint-claim behavior.
func WithoutStatusEndpointClaim() SyncerOption {
	return func(options *syncerOptions) {
		options.skipStatusEndpointClaim = true
	}
}

// WithDisableRPC marks the published server info as ineligible for TiDB RPC.
// Domain passes it when the domain is started as standalone BR.
func WithDisableRPC() SyncerOption {
	return func(options *syncerOptions) {
		options.disableRPC = true
	}
}

// NewSyncer creates a new Syncer instance.
func NewSyncer(
	uuid string,
	serverIDGetter func() uint64,
	etcdCli *clientv3.Client,
	reporter MinStartTSReporter,
	options ...SyncerOption,
) *Syncer {
	s := newSyncer(uuid, serverIDGetter, etcdCli, reporter, "", options...)
	info := s.GetLocalServerInfo()
	metrics.ServerInfo.WithLabelValues(mysql.TiDBReleaseVersion, info.GitHash).Set(float64(info.StartTimestamp))
	return s
}

// NewCrossKSSyncer creates a new Syncer instance for cross keyspace scenarios.
func NewCrossKSSyncer(
	uuid string,
	serverIDGetter func() uint64,
	etcdCli *clientv3.Client,
	reporter MinStartTSReporter,
	targetKS string,
) *Syncer {
	return newSyncer(uuid, serverIDGetter, etcdCli, reporter, targetKS)
}

func newSyncer(
	uuid string,
	serverIDGetter func() uint64,
	etcdCli *clientv3.Client,
	reporter MinStartTSReporter,
	assumedKS string,
	options ...SyncerOption,
) *Syncer {
	args := &syncerOptions{}
	for _, option := range options {
		option(args)
	}
	info := getServerInfo(uuid, serverIDGetter, assumedKS, args.disableRPC)
	claimEnabled := config.GetGlobalConfig().Status.ReportStatus && !args.skipStatusEndpointClaim
	is := &Syncer{
		etcdCli:        etcdCli,
		reporter:       reporter,
		serverInfoPath: serverInfoKeyPath(uuid),
		endpointClaim:  newStatusEndpointClaim(etcdCli, info, claimEnabled),
	}
	is.info.Store(info)
	return is
}

// NewSessionAndStoreServerInfo creates a new etcd session and stores server info to etcd.
func (s *Syncer) NewSessionAndStoreServerInfo(ctx context.Context) error {
	if s.etcdCli == nil {
		return nil
	}
	s.cleanupStaleServerAndOwnerInfo(ctx)
	logPrefix := fmt.Sprintf("[Info-syncer] %s", s.serverInfoPath)
	grantStart := time.Now()
	session, err := tidbutil.NewSessionWithMetricLabel(ctx, logPrefix, "server-info-syncer", s.etcdCli, tidbutil.NewSessionDefaultRetryCnt, util.SessionTTL)
	if err != nil {
		return err
	}
	s.setSession(session)

	// Endpoint claim attempts are best-effort; conflicts and operation errors must not block server info registration.
	s.endpointClaim.tryAcquireAndReport(ctx, session.Lease())

	storeRev, storeErr := s.putInitialServerInfo(ctx, session.Lease())
	if storeErr == nil {
		s.startLeaseWatch(ctx, session, grantStart, storeRev)
		return nil
	}

	// Release any endpoint claim that may have been created by this failed registration.
	s.cleanupFailedRegistration(session)
	return storeErr
}

func (s *Syncer) cleanupFailedRegistration(session *concurrency.Session) {
	s.invalidateCurrentLease(true)
	lease := session.Lease()
	session.Orphan()

	cleanupCtx, cancel := context.WithTimeout(context.Background(), KeyOpDefaultTimeout)
	defer cancel()
	if err := s.endpointClaim.remove(cleanupCtx, lease); err != nil {
		fields := s.endpointClaim.cleanupFields(lease)
		logutil.BgLogger().Warn("failed to remove advertised status endpoint claim",
			append(fields, zap.Error(err))...)
	}
	if _, err := s.etcdCli.Revoke(cleanupCtx, lease); err != nil {
		fields := s.endpointClaim.cleanupFields(lease)
		logutil.BgLogger().Warn("failed to revoke server info lease",
			append(fields, zap.Error(err))...)
	}
}

// putInitialServerInfo writes the initial /tidb/server/info/<id> key bound to
// leaseID and returns the etcd revision at which it was stored.
func (s *Syncer) putInitialServerInfo(ctx context.Context, leaseID clientv3.LeaseID) (int64, error) {
	if diagnosticmode.Enabled() || s.etcdCli == nil {
		return 0, nil
	}
	info := s.info.Load()
	infoBuf, err := info.Marshal()
	if err != nil {
		return 0, errors.Trace(err)
	}
	str := string(hack.String(infoBuf))
	var lastErr error
	for range KeyOpDefaultRetryCnt {
		if err = ctx.Err(); err != nil {
			return 0, errors.Trace(err)
		}
		opCtx, cancel := context.WithTimeout(ctx, etcd.KeyOpDefaultTimeout)
		resp, putErr := s.etcdCli.Put(opCtx, s.serverInfoPath, str, clientv3.WithLease(leaseID))
		cancel()
		if putErr == nil {
			var rev int64
			if resp != nil && resp.Header != nil {
				rev = resp.Header.Revision
			}
			return rev, nil
		}
		lastErr = putErr
		time.Sleep(etcd.KeyOpRetryInterval)
	}
	return 0, errors.Trace(lastErr)
}

// putServerInfoWithLeaseCAS updates /tidb/server/info/<id> only if the key is
// still owned by leaseID, preventing a delayed metadata refresh from
// reattaching the key onto a superseded lease.
func (s *Syncer) putServerInfoWithLeaseCAS(ctx context.Context, leaseID clientv3.LeaseID, val string) error {
	var lastErr error
	for range KeyOpDefaultRetryCnt {
		if err := ctx.Err(); err != nil {
			return errors.Trace(err)
		}
		opCtx, cancel := context.WithTimeout(ctx, KeyOpDefaultTimeout)
		resp, err := s.etcdCli.Txn(opCtx).
			If(clientv3.Compare(clientv3.LeaseValue(s.serverInfoPath), "=", int64(leaseID))).
			Then(clientv3.OpPut(s.serverInfoPath, val, clientv3.WithLease(leaseID))).
			Commit()
		cancel()
		if err != nil {
			lastErr = err
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if !resp.Succeeded {
			return errors.Errorf("[info-syncer] update server info aborted: %s lease changed", s.serverInfoPath)
		}
		return nil
	}
	return errors.Trace(lastErr)
}

// StoreServerInfo refreshes self server static information in etcd under the
// current session's lease without overwriting a newer lease's registration.
func (s *Syncer) StoreServerInfo(ctx context.Context) error {
	if diagnosticmode.Enabled() {
		return nil
	}
	if s.etcdCli == nil {
		return nil
	}
	info := s.info.Load()
	infoBuf, err := info.Marshal()
	if err != nil {
		return errors.Trace(err)
	}
	str := string(hack.String(infoBuf))
	session := s.currentSession()
	if session == nil {
		return errors.New("[info-syncer] server info session is not initialized")
	}
	return s.putServerInfoWithLeaseCAS(ctx, session.Lease(), str)
}

// GetLocalServerInfo returns self server information.
func (s *Syncer) GetLocalServerInfo() *ServerInfo {
	return s.info.Load()
}

// GetServerInfoByID gets server information by ID.
func (s *Syncer) GetServerInfoByID(ctx context.Context, id string) (*ServerInfo, error) {
	localInfo := s.info.Load()
	if s.etcdCli == nil || id == localInfo.ID {
		return localInfo, nil
	}
	key := serverInfoKeyPath(id)
	infoMap, err := getInfo(ctx, s.etcdCli, key, KeyOpDefaultRetryCnt, KeyOpDefaultTimeout)
	if err != nil {
		return nil, err
	}
	info, ok := infoMap[id]
	if !ok {
		return nil, errors.Errorf("[info-syncer] get %s failed", key)
	}
	return info, nil
}

// UpdateServerLabel updates the labels of the local server information in etcd.
func (s *Syncer) UpdateServerLabel(ctx context.Context, labels map[string]string) error {
	if diagnosticmode.Enabled() {
		return nil
	}
	// when etcdCli is nil, the server infos are generated from the latest config, no need to update.
	if s.etcdCli == nil {
		return nil
	}
	dynamicInfo := s.cloneDynamicServerInfo()
	changed := false
	for k, v := range labels {
		if dynamicInfo.Labels[k] != v {
			changed = true
			dynamicInfo.Labels[k] = v
		}
	}
	if !changed {
		return nil
	}
	info := s.GetLocalServerInfo().Clone()
	info.DynamicInfo = *dynamicInfo
	infoBuf, err := info.Marshal()
	if err != nil {
		return errors.Trace(err)
	}
	str := string(hack.String(infoBuf))
	session := s.currentSession()
	if session == nil {
		return errors.New("[info-syncer] server info session is not initialized")
	}
	if err := s.putServerInfoWithLeaseCAS(ctx, session.Lease(), str); err != nil {
		return err
	}
	// update the dynamic info in the global info syncer after put etcd success.
	s.setDynamicServerInfo(dynamicInfo)
	return nil
}

// cloneDynamicServerInfo returns a clone of the dynamic server info.
func (s *Syncer) cloneDynamicServerInfo() *DynamicInfo {
	return s.info.Load().DynamicInfo.Clone()
}

// setDynamicServerInfo updates the dynamic server info.
func (s *Syncer) setDynamicServerInfo(ds *DynamicInfo) {
	staticInfo := s.info.Load()
	newInfo := &ServerInfo{
		StaticInfo:  staticInfo.StaticInfo,
		DynamicInfo: *ds,
	}
	s.info.Store(newInfo)
}

// GetAllServerInfo returns all server information from etcd.
func (s *Syncer) GetAllServerInfo(ctx context.Context) (map[string]*ServerInfo, error) {
	failpoint.Inject("mockGetAllServerInfo", func(val failpoint.Value) {
		res := make(map[string]*ServerInfo)
		err := json.Unmarshal([]byte(val.(string)), &res)
		failpoint.Return(res, err)
	})
	allInfo := make(map[string]*ServerInfo)
	if s.etcdCli == nil {
		info := s.info.Load()
		allInfo[info.ID] = getServerInfo(info.ID, info.ServerIDGetter, "", info.DisableRPC)
		return allInfo, nil
	}
	allInfo, err := getInfo(ctx, s.etcdCli, ServerInformationPath, KeyOpDefaultRetryCnt, KeyOpDefaultTimeout, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	return allInfo, nil
}

// Done returns a channel that closes when the info syncer is no longer being refreshed.
func (s *Syncer) Done() <-chan struct{} {
	if s.etcdCli == nil {
		return make(chan struct{}, 1)
	}
	session := s.currentSession()
	if session == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return session.Done()
}

// Restart the info syncer with new session leaseID and store server info to etcd again.
func (s *Syncer) Restart(ctx context.Context) error {
	return s.NewSessionAndStoreServerInfo(ctx)
}

// cleanupStaleServerAndOwnerInfo removes stale server info and corresponding
// DDL owner election key left behind by a previous instance of this server
// that shared the same IP+Port but exited without proper cleanup (e.g. OOM,
// kill -9). Assumed participants do not represent process incarnations, so
// matching their addresses does not establish that another member is stale.
// This is best-effort: any error is logged and startup continues.
func (s *Syncer) cleanupStaleServerAndOwnerInfo(ctx context.Context) {
	info := s.info.Load()
	if info.IsAssumed() {
		return
	}
	allInfo, err := getInfo(ctx, s.etcdCli, ServerInformationPath, KeyOpDefaultRetryCnt, KeyOpDefaultTimeout, clientv3.WithPrefix())
	if err != nil {
		logutil.BgLogger().Warn("failed to get all server info for stale cleanup", zap.Error(err))
		return
	}

	for id, si := range allInfo {
		if id == info.ID || si.IsAssumed() {
			continue
		}
		if si.IP != info.IP || si.Port != info.Port {
			continue
		}
		logutil.BgLogger().Info("found stale server info with same IP+Port, cleaning up",
			zap.String("staleID", id),
			zap.String("ip", si.IP),
			zap.Uint("port", si.Port))

		// Delete the stale DDL owner election key whose value matches the stale UUID.
		owner.DeleteOwnerKeyByID(ctx, s.etcdCli, util.DDLOwnerKey, id)

		// Delete the stale server info.
		staleInfoPath := serverInfoKeyPath(id)
		if err := etcd.DeleteKeyFromEtcd(staleInfoPath, s.etcdCli, KeyOpDefaultRetryCnt, KeyOpDefaultTimeout); err != nil {
			logutil.BgLogger().Warn("failed to delete stale server info", zap.String("path", staleInfoPath), zap.Error(err))
		}
	}
}

// RemoveServerInfo remove self server static information from etcd.
func (s *Syncer) RemoveServerInfo() {
	if s.etcdCli == nil {
		return
	}
	if session := s.currentSession(); session != nil {
		lease := session.Lease()
		ctx, cancel := context.WithTimeout(context.Background(), KeyOpDefaultTimeout)
		if err := s.endpointClaim.remove(ctx, lease); err != nil {
			fields := s.endpointClaim.cleanupFields(lease)
			logutil.BgLogger().Error("failed to remove advertised status endpoint claim",
				append(fields, zap.Error(err))...)
		}
		cancel()
	}
	if diagnosticmode.Enabled() {
		return
	}
	s.invalidateCurrentLease(true)
	err := etcd.DeleteKeyFromEtcd(s.serverInfoPath, s.etcdCli, KeyOpDefaultRetryCnt, KeyOpDefaultTimeout)
	if err != nil {
		logutil.BgLogger().Error("remove server info failed", zap.Error(err))
	}
}

// RevokeSession stops refreshing the current server-info session and revokes its lease.
// The caller must stop ServerInfoSyncLoop first so it cannot recreate the session.
func (s *Syncer) RevokeSession() {
	session := s.currentSession()
	if s.etcdCli == nil || session == nil {
		return
	}
	s.invalidateCurrentLease(true)
	lease := session.Lease()
	session.Orphan()

	ctx, cancel := context.WithTimeout(context.Background(), KeyOpDefaultTimeout)
	defer cancel()
	if _, err := s.etcdCli.Revoke(ctx, lease); err != nil {
		logutil.BgLogger().Warn("revoke server info lease failed",
			zap.Int64("lease", int64(lease)),
			zap.Stringer("serverInfo", s.GetLocalServerInfo()),
			zap.Error(err))
	}
}

func (s *Syncer) currentSession() *concurrency.Session {
	s.leaseMu.RLock()
	session := s.session
	s.leaseMu.RUnlock()
	return session
}

func (s *Syncer) setSession(session *concurrency.Session) {
	s.leaseMu.Lock()
	s.session = session
	s.leaseMu.Unlock()
}

// CurrentLeaseID returns the currently confirmed active server-info lease ID, or 0 if invalid.
func (s *Syncer) CurrentLeaseID() clientv3.LeaseID {
	s.leaseMu.RLock()
	id := s.leaseID
	s.leaseMu.RUnlock()
	return id
}

// SetLeaseCallbacks registers callbacks invoked when the server-info etcd lease
// is lost and after it is re-registered in ServerInfoSyncLoop.
// onRestored should be non-blocking (e.g., signaling a schema sync loop).
func (s *Syncer) SetLeaseCallbacks(onLost func(), onRestored func()) {
	s.notifyMu.Lock()
	s.leaseMu.Lock()
	s.onLeaseLost = onLost
	s.onLeaseRestored = onRestored
	alreadyLost := s.etcdCli != nil && !diagnosticmode.Enabled() && s.session != nil && s.leaseID == 0
	s.leaseMu.Unlock()
	if alreadyLost && onLost != nil {
		onLost()
	}
	s.notifyMu.Unlock()
}

// RunIfCurrentLease executes fn serialized against lease-loss notifications if
// and only if leaseID is still the active, watch-confirmed server-info lease.
func (s *Syncer) RunIfCurrentLease(leaseID clientv3.LeaseID, fn func()) bool {
	if leaseID == 0 {
		return false
	}
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	s.leaseMu.RLock()
	current := s.leaseID == leaseID && s.leaseConfirmed
	s.leaseMu.RUnlock()
	if !current {
		return false
	}
	fn()
	return true
}

// IsLeaseValid reports whether this server's /tidb/server/info etcd lease is
// currently confirmed live (watch-established and key-verified) within its
// fail-closed safety margin at now.
func (s *Syncer) IsLeaseValid(now time.Time) bool {
	if s.etcdCli == nil || diagnosticmode.Enabled() {
		return true
	}
	s.leaseMu.RLock()
	valid := s.leaseID != 0 && s.leaseConfirmed && !s.leaseValidUntil.IsZero() && !now.After(s.leaseValidUntil)
	s.leaseMu.RUnlock()
	return valid
}

func leaseValidDeadline(reqStart time.Time, ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	// Fail closed before etcd can expire the server-side lease, covering bounded
	// clock-rate drift. Because reqStart is captured before the RPC leaves TiDB,
	// arbitrarily delayed responses can never extend validity past server expiry.
	// Etcd renews every TTL/3, so reserving TTL/6 (15s for the 90s default)
	// leaves TTL/2 headroom for healthy renewals.
	margin := ttl / 6
	if margin <= 0 {
		margin = time.Millisecond
	}
	return reqStart.Add(ttl - margin)
}

func (s *Syncer) startLeaseWatch(ctx context.Context, session *concurrency.Session, grantStart time.Time, storeRev int64) {
	if s.etcdCli == nil || diagnosticmode.Enabled() {
		return
	}
	leaseID := session.Lease()
	initialTTL := time.Duration(util.SessionTTL) * time.Second
	watchCtx, watchCancel := context.WithCancel(ctx)

	s.leaseMu.Lock()
	prevCancel := s.leaseWatchCancel
	s.leaseWatchCancel = watchCancel
	s.leaseID = leaseID
	s.leaseConfirmed = false
	s.leaseValidUntil = leaseValidDeadline(grantStart, initialTTL)
	s.leaseMu.Unlock()
	if prevCancel != nil {
		prevCancel()
	}

	renewInterval := max(initialTTL/3, 100*time.Millisecond)
	var watchRev int64
	if storeRev > 0 {
		watchRev = storeRev + 1
	}
	// Establish the revision-anchored watch inside the worker goroutine so
	// registration and ServerInfoSyncLoop never block on watch stream setup.
	// Validation stays fail-closed (leaseConfirmed=false) until the watch is
	// established and ownership is reconciled.
	go s.watchLeaseLoop(watchCtx, watchCancel, session, leaseID, watchRev, renewInterval)
}

func (s *Syncer) openWatchAsync(attemptCtx context.Context, rev int64) <-chan clientv3.WatchChan {
	ch := make(chan clientv3.WatchChan, 1)
	go func() {
		opts := []clientv3.OpOption{clientv3.WithCreatedNotify()}
		if rev > 0 {
			opts = append(opts, clientv3.WithRev(rev))
		}
		ch <- s.etcdCli.Watch(attemptCtx, s.serverInfoPath, opts...)
	}()
	return ch
}

func (s *Syncer) confirmLease(leaseID clientv3.LeaseID) bool {
	s.leaseMu.Lock()
	if s.leaseID != leaseID {
		s.leaseMu.Unlock()
		return false
	}
	newlyConfirmed := !s.leaseConfirmed
	s.leaseConfirmed = true
	s.leaseMu.Unlock()
	return newlyConfirmed
}

func (s *Syncer) unconfirmLease(leaseID clientv3.LeaseID) {
	s.leaseMu.Lock()
	if s.leaseID != leaseID || !s.leaseConfirmed {
		s.leaseMu.Unlock()
		return
	}
	s.leaseConfirmed = false
	s.leaseMu.Unlock()

	s.notifyLostIfUnconfirmed()
}

func (s *Syncer) watchLeaseLoop(
	watchCtx context.Context,
	watchCancel context.CancelFunc,
	session *concurrency.Session,
	leaseID clientv3.LeaseID,
	initialRev int64,
	renewInterval time.Duration,
) {
	defer watchCancel()
	ticker := time.NewTicker(renewInterval)
	defer ticker.Stop()

	var keyWatchCh clientv3.WatchChan
	var currentWatchCancel context.CancelFunc
	cancelCurrentWatch := func() {
		if currentWatchCancel != nil {
			currentWatchCancel()
			currentWatchCancel = nil
		}
		keyWatchCh = nil
	}
	defer cancelCurrentWatch()

	startWatchAttempt := func(rev int64) <-chan clientv3.WatchChan {
		cancelCurrentWatch()
		attemptCtx, attemptCancel := context.WithCancel(watchCtx)
		currentWatchCancel = attemptCancel
		return s.openWatchAsync(attemptCtx, rev)
	}

	pendingWatchCh := startWatchAttempt(initialRev)
	var retryWatchTimer *time.Timer
	var retryWatchCh <-chan time.Time
	stopRetryTimer := func() {
		if retryWatchTimer != nil {
			retryWatchTimer.Stop()
			retryWatchTimer = nil
			retryWatchCh = nil
		}
	}
	defer stopRetryTimer()

	scheduleWatchRetry := func() {
		if retryWatchTimer == nil {
			retryWatchTimer = time.NewTimer(min(time.Second, renewInterval))
			retryWatchCh = retryWatchTimer.C
		}
	}

	reconcileAndRewatch := func() bool {
		rev, alive, err := s.reconcileKeyOwnership(watchCtx, leaseID, renewInterval)
		if err != nil {
			scheduleWatchRetry()
			return true
		}
		if !alive {
			if s.CurrentLeaseID() == leaseID {
				s.handleLeaseLost(leaseID)
				session.Orphan()
			}
			return false
		}
		pendingWatchCh = startWatchAttempt(rev + 1)
		return true
	}

	for {
		select {
		case <-session.Done():
			s.handleLeaseLost(leaseID)
			return
		case <-watchCtx.Done():
			s.handleLeaseLost(leaseID)
			return
		case wch := <-pendingWatchCh:
			pendingWatchCh = nil
			keyWatchCh = wch
		case <-retryWatchCh:
			stopRetryTimer()
			if !reconcileAndRewatch() {
				return
			}
		case wresp, ok := <-keyWatchCh:
			if !ok || wresp.Err() != nil {
				cancelCurrentWatch()
				if watchCtx.Err() != nil {
					s.handleLeaseLost(leaseID)
					return
				}
				// Fence validation while watch coverage is interrupted; it will
				// resume via notifyLeaseRestored after reconciliation and re-watch.
				s.unconfirmLease(leaseID)
				if !reconcileAndRewatch() {
					return
				}
				continue
			}
			for _, ev := range wresp.Events {
				if ev.Type == mvccpb.DELETE || (ev.Kv != nil && ev.Kv.Lease != int64(leaseID)) {
					// Ignore events caused by a newer local Restart replacing this watcher.
					if s.CurrentLeaseID() != leaseID {
						return
					}
					logutil.BgLogger().Warn("server info key deleted or reassigned in etcd, invalidating lease",
						zap.String("key", s.serverInfoPath),
						zap.Int64("expectedLease", int64(leaseID)),
						zap.Stringer("eventType", ev.Type))
					s.handleLeaseLost(leaseID)
					session.Orphan()
					return
				}
			}
			if wresp.Created {
				// Confirm current ownership before opening the membership gate and
				// notifying SyncLoop to resume validation.
				_, alive, err := s.reconcileKeyOwnership(watchCtx, leaseID, renewInterval)
				if err != nil {
					cancelCurrentWatch()
					s.unconfirmLease(leaseID)
					scheduleWatchRetry()
					continue
				}
				if !alive {
					if s.CurrentLeaseID() == leaseID {
						s.handleLeaseLost(leaseID)
						session.Orphan()
					}
					return
				}
				if s.confirmLease(leaseID) {
					s.notifyLeaseRestored()
				}
			}
		case <-ticker.C:
			getRev, ok := s.renewAndVerifyLease(watchCtx, leaseID, renewInterval)
			if !ok {
				if s.CurrentLeaseID() == leaseID {
					s.handleLeaseLost(leaseID)
					session.Orphan()
				}
				return
			}
			if keyWatchCh == nil && pendingWatchCh == nil && getRev > 0 {
				stopRetryTimer()
				pendingWatchCh = startWatchAttempt(getRev + 1)
			}
		}
	}
}

func (s *Syncer) reconcileKeyOwnership(ctx context.Context, leaseID clientv3.LeaseID, renewInterval time.Duration) (rev int64, alive bool, err error) {
	opTimeout := min(KeyOpDefaultTimeout*3, renewInterval)
	reqCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	getResp, err := s.etcdCli.Get(reqCtx, s.serverInfoPath)
	if err != nil {
		return 0, false, err
	}
	if getResp.Header != nil {
		rev = getResp.Header.Revision
	}
	if len(getResp.Kvs) == 0 || getResp.Kvs[0].Lease != int64(leaseID) {
		logutil.BgLogger().Warn("server info key missing or owned by different lease during watch reconciliation",
			zap.String("key", s.serverInfoPath),
			zap.Int64("expectedLease", int64(leaseID)))
		return rev, false, nil
	}
	return rev, true, nil
}

// renewAndVerifyLease renews leaseID with a known request-start timestamp and
// verifies /tidb/server/info/<id> is still attached to leaseID.
// Returns (getRev, false) only when etcd confirms the lease or key ownership is lost.
func (s *Syncer) renewAndVerifyLease(ctx context.Context, leaseID clientv3.LeaseID, renewInterval time.Duration) (int64, bool) {
	reqStart := time.Now()
	opTimeout := min(KeyOpDefaultTimeout*3, renewInterval)
	reqCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	resp, err := s.etcdCli.KeepAliveOnce(reqCtx, leaseID)
	if err != nil {
		return 0, !stderrors.Is(err, rpctypes.ErrLeaseNotFound)
	}
	if resp == nil || resp.TTL <= 0 {
		return 0, false
	}

	getResp, err := s.etcdCli.Get(reqCtx, s.serverInfoPath)
	if err != nil {
		// Transient read error: do not advance leaseValidUntil, but keep retrying
		// until leaseValidUntil expires or ownership is confirmed.
		return 0, true
	}
	var rev int64
	if getResp.Header != nil {
		rev = getResp.Header.Revision
	}
	if len(getResp.Kvs) == 0 || getResp.Kvs[0].Lease != int64(leaseID) {
		logutil.BgLogger().Warn("server info key missing or owned by different lease during keepalive check",
			zap.String("key", s.serverInfoPath),
			zap.Int64("expectedLease", int64(leaseID)))
		return rev, false
	}
	s.refreshLeaseValidUntil(leaseID, reqStart, time.Duration(resp.TTL)*time.Second)
	return rev, true
}

func (s *Syncer) refreshLeaseValidUntil(leaseID clientv3.LeaseID, reqStart time.Time, ttl time.Duration) {
	deadline := leaseValidDeadline(reqStart, ttl)
	s.leaseMu.Lock()
	if s.leaseID == leaseID {
		s.leaseValidUntil = deadline
	}
	s.leaseMu.Unlock()
}

func (s *Syncer) handleLeaseLost(leaseID clientv3.LeaseID) {
	s.leaseMu.Lock()
	if s.leaseID != leaseID {
		s.leaseMu.Unlock()
		return
	}
	s.leaseID = 0
	s.leaseConfirmed = false
	s.leaseValidUntil = time.Time{}
	s.leaseMu.Unlock()

	s.notifyLostIfUnconfirmed()
}

func (s *Syncer) invalidateCurrentLease(notify bool) {
	s.leaseMu.Lock()
	prevCancel := s.leaseWatchCancel
	s.leaseWatchCancel = nil
	s.leaseID = 0
	s.leaseConfirmed = false
	s.leaseValidUntil = time.Time{}
	s.leaseMu.Unlock()
	if prevCancel != nil {
		prevCancel()
	}
	if notify {
		s.notifyLostIfUnconfirmed()
	}
}

func (s *Syncer) notifyLostIfUnconfirmed() {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	s.leaseMu.RLock()
	unconfirmed := s.leaseID == 0 || !s.leaseConfirmed
	onLost := s.onLeaseLost
	s.leaseMu.RUnlock()
	if unconfirmed && onLost != nil {
		onLost()
	}
}

func (s *Syncer) notifyLeaseRestored() {
	s.leaseMu.RLock()
	onRestored := s.onLeaseRestored
	s.leaseMu.RUnlock()
	if onRestored != nil {
		onRestored()
	}
}

// ServerInfoSyncLoop syncs the server information periodically.
func (s *Syncer) ServerInfoSyncLoop(ctx context.Context, store tidbkv.Storage, exitCh chan struct{}) {
	defer func() {
		logutil.BgLogger().Info("server info sync loop exited.")
	}()

	defer tidbutil.Recover(metrics.LabelDomain, "ServerInfoSyncLoop", nil, false)

	ticker := time.NewTicker(minTSReportInterval)
	defer ticker.Stop()
	for {
		// Prioritize exit and session recovery over periodic min-start-TS reporting.
		select {
		case <-exitCh:
			return
		case <-s.Done():
			if s.handleSessionDone(ctx, exitCh) {
				return
			}
		default:
			select {
			case <-ticker.C:
				if s.reporter != nil {
					s.reporter.ReportMinStartTS(store, s.currentSession())
				}
			case <-s.Done():
				if s.handleSessionDone(ctx, exitCh) {
					return
				}
			case <-exitCh:
				return
			}
		}
	}
}

func (s *Syncer) handleSessionDone(ctx context.Context, exitCh <-chan struct{}) bool {
	// Recheck exitCh because select does not prioritize it when both channels are ready.
	if isExitRequested(exitCh) {
		return true
	}
	s.invalidateCurrentLease(true)
	logutil.BgLogger().Info("server info syncer need to restart")
	if err := s.Restart(ctx); err != nil {
		logutil.BgLogger().Error("server info syncer restart failed", zap.Error(err))
		return false
	}
	logutil.BgLogger().Info("server info syncer restarted")
	// notifyLeaseRestored is invoked by watchLeaseLoop once the revision-anchored
	// watch is established and key ownership is confirmed.
	return false
}

func isExitRequested(exitCh <-chan struct{}) bool {
	select {
	case <-exitCh:
		return true
	default:
		return false
	}
}

// NewTopologySessionAndStoreServerInfo creates a new etcd session and stores server info to etcd.
func (s *Syncer) NewTopologySessionAndStoreServerInfo(ctx context.Context) error {
	if s.etcdCli == nil {
		return nil
	}
	info := s.GetLocalServerInfo()
	logPrefix := fmt.Sprintf("[topology-syncer] %s/%s", TopologyInformationPath, net.JoinHostPort(info.IP, strconv.Itoa(int(info.Port))))
	session, err := tidbutil.NewSession(ctx, logPrefix, s.etcdCli, tidbutil.NewSessionDefaultRetryCnt, TopologySessionTTL)
	if err != nil {
		return err
	}

	s.topologySession = session
	return s.StoreTopologyInfo(ctx)
}

// StoreTopologyInfo stores the topology of tidb to etcd.
func (s *Syncer) StoreTopologyInfo(ctx context.Context) error {
	if diagnosticmode.Enabled() {
		return nil
	}
	if s.etcdCli == nil {
		return nil
	}
	info := s.info.Load()
	topologyInfo := info.ToTopologyInfo()
	infoBuf, err := json.Marshal(topologyInfo)
	if err != nil {
		return errors.Trace(err)
	}
	str := string(hack.String(infoBuf))
	key := fmt.Sprintf("%s/%s/info", TopologyInformationPath, net.JoinHostPort(info.IP, strconv.Itoa(int(info.Port))))
	// Note: no lease is required here.
	err = util.PutKVToEtcd(ctx, s.etcdCli, KeyOpDefaultRetryCnt, key, str)
	if err != nil {
		return err
	}
	// Initialize ttl.
	return s.updateTopologyAliveness(ctx)
}

// refreshTopology refreshes etcd topology with ttl stored in "/topology/tidb/ip:port/ttl".
func (s *Syncer) updateTopologyAliveness(ctx context.Context) error {
	if diagnosticmode.Enabled() {
		return nil
	}
	if s.etcdCli == nil {
		return nil
	}
	info := s.GetLocalServerInfo()
	key := fmt.Sprintf("%s/%s/ttl", TopologyInformationPath, net.JoinHostPort(info.IP, strconv.Itoa(int(info.Port))))
	return util.PutKVToEtcd(ctx, s.etcdCli, KeyOpDefaultRetryCnt, key,
		fmt.Sprintf("%v", time.Now().UnixNano()),
		clientv3.WithLease(s.topologySession.Lease()))
}

// GetAllTiDBTopology gets all tidb topology
func (s *Syncer) GetAllTiDBTopology(ctx context.Context) ([]*TopologyInfo, error) {
	topos := make([]*TopologyInfo, 0)
	if s.etcdCli == nil {
		return topos, nil
	}
	response, err := s.etcdCli.Get(ctx, TopologyInformationPath, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	for _, kv := range response.Kvs {
		if !strings.HasSuffix(string(kv.Key), "/info") {
			continue
		}
		var topo *TopologyInfo
		err = json.Unmarshal(kv.Value, &topo)
		if err != nil {
			return nil, err
		}
		topos = append(topos, topo)
	}
	return topos, nil
}

// RemoveTopologyInfo remove self server topology information from etcd.
func (s *Syncer) RemoveTopologyInfo() {
	if diagnosticmode.Enabled() {
		return
	}
	if s.etcdCli == nil {
		return
	}
	info := s.info.Load()
	prefix := fmt.Sprintf(
		"%s/%s",
		TopologyInformationPath,
		net.JoinHostPort(info.IP, strconv.Itoa(int(info.Port))),
	)
	err := util.DeleteKeysWithPrefixFromEtcd(prefix, s.etcdCli, KeyOpDefaultRetryCnt, KeyOpDefaultTimeout)
	if err != nil {
		logutil.BgLogger().Error("remove topology info failed", zap.Error(err))
	}
}

// TopologyDone returns a channel that closes when the topology syncer is no longer being refreshed.
func (s *Syncer) TopologyDone() <-chan struct{} {
	if s.etcdCli == nil {
		return make(chan struct{}, 1)
	}
	return s.topologySession.Done()
}

// RestartTopology restart the topology syncer with new session leaseID and store server info to etcd again.
func (s *Syncer) RestartTopology(ctx context.Context) error {
	return s.NewTopologySessionAndStoreServerInfo(ctx)
}

// TopologySyncLoop syncs the topology information periodically.
func (s *Syncer) TopologySyncLoop(exitCh chan struct{}) {
	defer tidbutil.Recover(metrics.LabelDomain, "TopologySyncLoop", nil, false)
	ticker := time.NewTicker(TopologyTimeToRefresh)
	defer func() {
		ticker.Stop()
		logutil.BgLogger().Info("topology sync loop exited.")
	}()

	for {
		select {
		case <-ticker.C:
			err := s.StoreTopologyInfo(context.Background())
			if err != nil {
				logutil.BgLogger().Warn("refresh topology in loop failed", zap.Error(err))
			}
		case <-s.TopologyDone():
			logutil.BgLogger().Info("server topology syncer need to restart")
			if err := s.RestartTopology(context.Background()); err != nil {
				logutil.BgLogger().Warn("server topology syncer restart failed", zap.Error(err))
			} else {
				logutil.BgLogger().Info("server topology syncer restarted")
			}
		case <-exitCh:
			return
		}
	}
}

// getInfo gets server information from etcd according to the key and opts.
func getInfo(ctx context.Context, etcdCli *clientv3.Client, key string, retryCnt int, timeout time.Duration, opts ...clientv3.OpOption) (map[string]*ServerInfo, error) {
	var err error
	var resp *clientv3.GetResponse
	allInfo := make(map[string]*ServerInfo)
	for range retryCnt {
		select {
		case <-ctx.Done():
			err = errors.Trace(ctx.Err())
			return nil, err
		default:
		}
		childCtx, cancel := context.WithTimeout(ctx, timeout)
		resp, err = etcdCli.Get(childCtx, key, opts...)
		cancel()
		if err != nil {
			logutil.BgLogger().Info("get key failed", zap.String("key", key), zap.Error(err))
			time.Sleep(200 * time.Millisecond)
			continue
		}
		for _, kv := range resp.Kvs {
			info := &ServerInfo{}
			err = info.Unmarshal(kv.Value)
			if err != nil {
				logutil.BgLogger().Info("get key failed", zap.String("key", string(kv.Key)), zap.ByteString("value", kv.Value),
					zap.Error(err))
				return nil, errors.Trace(err)
			}
			allInfo[info.ID] = info
		}
		return allInfo, nil
	}
	return nil, errors.Trace(err)
}

// getServerInfo gets self tidb server information.
func getServerInfo(id string, serverIDGetter func() uint64, assumedKS string, disableRPC bool) *ServerInfo {
	cfg := config.GetGlobalConfig()
	info := &ServerInfo{
		StaticInfo: StaticInfo{
			ID:                   id,
			IP:                   cfg.AdvertiseAddress,
			Port:                 cfg.Port,
			StatusPort:           cfg.Status.StatusPort,
			Lease:                cfg.Lease,
			StartTimestamp:       time.Now().Unix(),
			Keyspace:             config.GetGlobalKeyspaceName(),
			AssumedKeyspace:      assumedKS,
			ServerIDGetter:       serverIDGetter,
			DisableRPC:           disableRPC,
			SchemaReadOnly:       true,
			StorageClassInterval: true,
		},
		DynamicInfo: DynamicInfo{
			Labels: maps.Clone(cfg.Labels),
		},
	}
	info.Version = mysql.ServerVersion
	info.GitHash = versioninfo.TiDBGitHash

	failpoint.Inject("mockServerInfo", func(val failpoint.Value) {
		if val.(bool) {
			info.StartTimestamp = 1282967700
			info.Labels = map[string]string{
				"foo": "bar",
			}
		}
	})

	return info
}
