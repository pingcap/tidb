// Copyright 2022 PingCAP, Inc.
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

package sessmgr

import (
	"crypto/tls"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/infoschema/issyncer/mdldef"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/session/cursor"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/util/disk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/ppcpuusage"
	"github.com/tikv/client-go/v2/oracle"
)

// OOMAlarmVariablesInfo is a struct for OOM alarm variables.
type OOMAlarmVariablesInfo struct {
	SessionAnalyzeVersion         int
	SessionEnabledRateLimitAction bool
	SessionMemQuotaQuery          int64
}

// ProcessInfo is a struct used for show processlist statement.
type ProcessInfo struct {
	RedactPlanValues    bool
	PlanExplainRows     [][]string
	Time                time.Time
	ExpensiveLogTime    time.Time
	ExpensiveTxnLogTime time.Time
	CurTxnCreateTime    time.Time
	Plan                any
	CursorTracker       cursor.Tracker
	StmtCtx             *stmtctx.StatementContext
	// SQLCPUUsage should be set nil for sleep command
	SQLCPUUsage           *ppcpuusage.SQLCPUUsages
	RefCountOfStmtCtx     *stmtctx.ReferenceCount
	MemTracker            *memory.Tracker
	DiskTracker           *disk.Tracker
	RunawayChecker        resourcegroup.RunawayChecker
	StatsInfo             func(any) map[string]uint64
	RuntimeStatsColl      *execdetails.RuntimeStatsColl
	User                  string
	Digest                string
	Host                  string
	DB                    string
	Info                  string
	Port                  string
	ResourceGroupName     string
	SessionAlias          string
	RedactSQL             string
	briefBinaryPlan       *BriefBinaryPlanHolder
	IndexNames            []string
	TableIDs              []int64
	OOMAlarmVariablesInfo OOMAlarmVariablesInfo
	ID                    uint64
	CurTxnStartTS         uint64
	// MaxExecutionTime is the statement timeout in milliseconds; zero disables it.
	// If the query takes too long, kill it.
	MaxExecutionTime uint64
	State            uint16
	Command          byte
}

// Clone return a shallow clone copy of this processInfo.
func (pi *ProcessInfo) Clone() *ProcessInfo {
	cp := *pi
	return &cp
}

// BriefBinaryPlanHolder lazily computes and caches a statement's brief binary
// plan so SetProcessInfo does not serialize plans on the hot query path when no
// consumer (such as EXPLAIN FOR CONNECTION or OOM alarm) inspects them.
// Keeping the synchronization state behind a pointer allows ProcessInfo.Clone()
// to remain a shallow copy while sharing the materialized result safely.
type BriefBinaryPlanHolder struct {
	mu                  sync.Mutex
	observed            atomic.Bool
	includeRuntimeStats atomic.Bool
	scalarSubQs         []any
	build               func(includeRuntimeStats bool) string
	val                 string
	builtWithRuntime    bool
	done                bool
	invalidated         bool
	detached            bool
}

// NewBriefBinaryPlanHolder creates a lazy BriefBinaryPlanHolder backed by build.
func NewBriefBinaryPlanHolder(build func() string, scalarSubQs ...[]any) *BriefBinaryPlanHolder {
	if build == nil {
		return nil
	}
	return NewBriefBinaryPlanHolderWithRuntime(func(bool) string {
		return build()
	}, true, scalarSubQs...)
}

// NewBriefBinaryPlanHolderWithRuntime creates a lazy BriefBinaryPlanHolder whose
// builder receives whether post-execution runtime stats should be included.
func NewBriefBinaryPlanHolderWithRuntime(build func(includeRuntimeStats bool) string, includeRuntimeStats bool, scalarSubQs ...[]any) *BriefBinaryPlanHolder {
	if build == nil {
		return nil
	}
	var subQs []any
	if len(scalarSubQs) > 0 {
		subQs = scalarSubQs[0]
	}
	h := &BriefBinaryPlanHolder{
		scalarSubQs: subQs,
		build:       build,
	}
	if includeRuntimeStats {
		h.includeRuntimeStats.Store(true)
	}
	return h
}

// EnableRuntimeStats upgrades a holder created before execution (ComQuery) so
// lazy materialization after ComSleep includes post-execution runtime stats.
// Returns false if the holder was already materialized without runtime stats.
func (h *BriefBinaryPlanHolder) EnableRuntimeStats() bool {
	if h == nil {
		return false
	}
	h.includeRuntimeStats.Store(true)
	if !h.observed.Load() {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return !(h.done && !h.builtWithRuntime)
}

// MarkObserved records that this ProcessInfo was exposed to an external caller
// via ShowProcess() / GetProcessInfo(), so FinalizeOnStmtReset will materialize
// the snapshot before the owning session mutates StmtCtx or cached plans.
func (h *BriefBinaryPlanHolder) MarkObserved() {
	if h != nil {
		h.observed.Store(true)
	}
}

// Get materializes (if still pending) and returns the brief binary plan string,
// along with whether the snapshot is still valid.
func (h *BriefBinaryPlanHolder) Get() (string, bool) {
	if h == nil {
		return "", false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.done {
		if h.build != nil {
			withRuntime := h.includeRuntimeStats.Load()
			h.val = h.build(withRuntime)
			h.builtWithRuntime = withRuntime
			h.build = nil
		}
		h.done = true
	}
	return h.val, !h.invalidated
}

// HasPlan reports whether the holder can still produce or already holds a non-empty
// brief binary plan without triggering lazy materialization.
func (h *BriefBinaryPlanHolder) HasPlan() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.invalidated {
		return false
	}
	if h.done {
		return len(h.val) > 0
	}
	return h.build != nil
}

// Invalidate detaches an unmaterialized builder without building it.
// Already-materialized plan strings remain intact.
func (h *BriefBinaryPlanHolder) Invalidate() {
	if h == nil {
		return
	}
	h.mu.Lock()
	if !h.done {
		h.build = nil
		h.done = true
		h.invalidated = true
	}
	h.detached = true
	h.mu.Unlock()
}

// FinalizeOnStmtReset runs on the owning session right before ResetContextOfStmt
// mutates StmtCtx, PlanCacheParams, or cached plans for the next statement.
// Unobserved holders are invalidated with zero serialization cost; externally
// observed holders are materialized once before session state is recycled.
func (h *BriefBinaryPlanHolder) FinalizeOnStmtReset() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.done {
		if h.observed.Load() && h.build != nil {
			withRuntime := h.includeRuntimeStats.Load()
			h.val = h.build(withRuntime)
			h.builtWithRuntime = withRuntime
		} else {
			h.invalidated = true
		}
		h.build = nil
		h.done = true
	}
	h.detached = true
}

// WithLivePlanGuard executes fn under h.mu only while the owning session is still
// attached to this statement (has not yet entered ResetContextOfStmt for a later
// statement). If already detached, it returns ran=false without calling fn.
func (h *BriefBinaryPlanHolder) WithLivePlanGuard(fn func(scalarSubQs []any) error) (bool, error) {
	if h == nil {
		return false, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.detached || h.invalidated {
		return false, nil
	}
	return true, fn(h.scalarSubQs)
}

// IsMaterializedForTest reports whether the brief binary plan has been built
// (excluding invalidated holders).
func (h *BriefBinaryPlanHolder) IsMaterializedForTest() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.done && !h.invalidated
}

// MarkBriefBinaryPlanObserved marks the holder as externally observed.
func (pi *ProcessInfo) MarkBriefBinaryPlanObserved() {
	if pi == nil {
		return
	}
	pi.briefBinaryPlan.MarkObserved()
}

// GetBriefBinaryPlan returns the brief binary plan, materializing it on demand.
func (pi *ProcessInfo) GetBriefBinaryPlan() string {
	if pi == nil {
		return ""
	}
	val, _ := pi.briefBinaryPlan.Get()
	return val
}

// GetBriefBinaryPlanIfValid returns the brief binary plan and whether the
// snapshot has not been invalidated by a subsequent statement on the session.
func (pi *ProcessInfo) GetBriefBinaryPlanIfValid() (string, bool) {
	if pi == nil {
		return "", false
	}
	return pi.briefBinaryPlan.Get()
}

// HasBriefBinaryPlan reports whether ProcessInfo holds a valid pending or
// materialized brief binary plan without forcing serialization.
func (pi *ProcessInfo) HasBriefBinaryPlan() bool {
	if pi == nil {
		return false
	}
	return pi.briefBinaryPlan.HasPlan()
}

// InvalidateBriefBinaryPlan detaches an unmaterialized brief binary plan.
func (pi *ProcessInfo) InvalidateBriefBinaryPlan() {
	if pi == nil {
		return
	}
	pi.briefBinaryPlan.Invalidate()
}

// FinalizeBriefBinaryPlanOnStmtReset finalizes or invalidates the holder when
// the owning session starts resetting statement context for a new statement.
func (pi *ProcessInfo) FinalizeBriefBinaryPlanOnStmtReset() {
	if pi == nil {
		return
	}
	pi.briefBinaryPlan.FinalizeOnStmtReset()
}

// WithLivePlanGuard runs fn under the holder lock if the statement is still attached.
func (pi *ProcessInfo) WithLivePlanGuard(fn func(scalarSubQs []any) error) (bool, error) {
	if pi == nil {
		return false, nil
	}
	return pi.briefBinaryPlan.WithLivePlanGuard(fn)
}

// BriefBinaryPlanHolder returns the underlying lazy brief binary plan holder.
func (pi *ProcessInfo) BriefBinaryPlanHolder() *BriefBinaryPlanHolder {
	if pi == nil {
		return nil
	}
	return pi.briefBinaryPlan
}

// SetBriefBinaryPlanHolder sets the lazy brief binary plan holder.
func (pi *ProcessInfo) SetBriefBinaryPlanHolder(h *BriefBinaryPlanHolder) {
	if pi == nil {
		return
	}
	pi.briefBinaryPlan = h
}

// ProcessInfoPeeker returns the current ProcessInfo without marking its lazy
// brief binary plan as externally observed.
type ProcessInfoPeeker interface {
	PeekProcessInfo() *ProcessInfo
}

// PeekProcessInfo returns s's ProcessInfo without marking it externally observed
// when s implements ProcessInfoPeeker, falling back to ShowProcess() otherwise.
func PeekProcessInfo(s any) *ProcessInfo {
	if s == nil {
		return nil
	}
	if peeker, ok := s.(ProcessInfoPeeker); ok {
		return peeker.PeekProcessInfo()
	}
	if sp, ok := s.(interface{ ShowProcess() *ProcessInfo }); ok {
		return sp.ShowProcess()
	}
	return nil
}

// ToRowForShow returns []interface{} for the row data of "SHOW [FULL] PROCESSLIST".
func (pi *ProcessInfo) ToRowForShow(full bool) []any {
	var info any
	if len(pi.Info) > 0 {
		if full {
			info = pi.Info
		} else {
			info = fmt.Sprintf("%.100v", pi.Info)
		}
	}
	t := uint64(time.Since(pi.Time) / time.Second)
	var db any
	if len(pi.DB) > 0 {
		db = pi.DB
	}
	var host string
	if pi.Port != "" {
		host = net.JoinHostPort(pi.Host, pi.Port)
	} else {
		host = pi.Host
	}
	return []any{
		pi.ID,
		pi.User,
		host,
		db,
		mysql.Command2Str[pi.Command],
		t,
		serverStatus2Str(pi.State),
		info,
	}
}

func (pi *ProcessInfo) String() string {
	rows := pi.ToRowForShow(false)
	return fmt.Sprintf("{id:%v, user:%v, host:%v, db:%v, command:%v, time:%v, state:%v, info:%v}", rows...)
}

func (pi *ProcessInfo) txnStartTs(tz *time.Location) (txnStart string) {
	if pi.CurTxnStartTS > 0 {
		physicalTime := oracle.GetTimeFromTS(pi.CurTxnStartTS)
		txnStart = fmt.Sprintf("%s(%d)", physicalTime.In(tz).Format("01-02 15:04:05.000"), pi.CurTxnStartTS)
	}
	return
}

// ToRow returns []interface{} for the row data of
// "SELECT * FROM INFORMATION_SCHEMA.PROCESSLIST".
func (pi *ProcessInfo) ToRow(tz *time.Location) []any {
	bytesConsumed := int64(0)
	diskConsumed := int64(0)
	var memArbitration, memWaitArbitrateStartTime, memWaitArbitrateBytes any
	var affectedRows any
	if pi.RefCountOfStmtCtx != nil && pi.RefCountOfStmtCtx.TryIncrease() {
		defer pi.RefCountOfStmtCtx.Decrease()
		if pi.StmtCtx != nil {
			if pi.MemTracker != nil {
				bytesConsumed = pi.MemTracker.BytesConsumed()
			}
			if dur := pi.StmtCtx.MemTracker.MemArbitration(); dur > 0 {
				memArbitration = dur.Seconds()
			}
			if ts, sz := pi.StmtCtx.MemTracker.WaitArbitrate(); sz > 0 {
				memWaitArbitrateStartTime = ts.In(tz).Format("2006-01-02 15:04:05.999")
				memWaitArbitrateBytes = sz
			}
			if pi.DiskTracker != nil {
				diskConsumed = pi.DiskTracker.BytesConsumed()
			}
			affectedRows = pi.StmtCtx.AffectedRows()
		}
	}

	var cpuUsages ppcpuusage.CPUUsages
	if pi.SQLCPUUsage != nil {
		cpuUsages = pi.SQLCPUUsage.GetCPUUsages()
	}
	return append(pi.ToRowForShow(true), pi.Digest,
		bytesConsumed,
		memArbitration, memWaitArbitrateStartTime, memWaitArbitrateBytes,
		diskConsumed,
		pi.txnStartTs(tz), pi.ResourceGroupName, pi.SessionAlias, affectedRows, cpuUsages.TidbCPUTime.Nanoseconds(), cpuUsages.TikvCPUTime.Nanoseconds())
}

// ascServerStatus is a slice of all defined server status in ascending order.
var ascServerStatus = []uint16{
	mysql.ServerStatusInTrans,
	mysql.ServerStatusAutocommit,
	mysql.ServerMoreResultsExists,
	mysql.ServerStatusNoGoodIndexUsed,
	mysql.ServerStatusNoIndexUsed,
	mysql.ServerStatusCursorExists,
	mysql.ServerStatusLastRowSend,
	mysql.ServerStatusDBDropped,
	mysql.ServerStatusNoBackslashEscaped,
	mysql.ServerStatusMetadataChanged,
	mysql.ServerStatusWasSlow,
	mysql.ServerPSOutParams,
}

// mapServerStatus2Str is the map for server status to string.
var mapServerStatus2Str = map[uint16]string{
	mysql.ServerStatusInTrans:            "in transaction",
	mysql.ServerStatusAutocommit:         "autocommit",
	mysql.ServerMoreResultsExists:        "more results exists",
	mysql.ServerStatusNoGoodIndexUsed:    "no good index used",
	mysql.ServerStatusNoIndexUsed:        "no index used",
	mysql.ServerStatusCursorExists:       "cursor exists",
	mysql.ServerStatusLastRowSend:        "last row send",
	mysql.ServerStatusDBDropped:          "db dropped",
	mysql.ServerStatusNoBackslashEscaped: "no backslash escaped",
	mysql.ServerStatusMetadataChanged:    "metadata changed",
	mysql.ServerStatusWasSlow:            "was slow",
	mysql.ServerPSOutParams:              "ps out params",
}

// serverStatus2Str convert server status to string.
// Param state is a bit-field. (e.g. 0x0003 = "in transaction; autocommit").
func serverStatus2Str(state uint16) string {
	// l collect server status strings.
	//nolint: prealloc
	var l []string
	// check each defined server status, if match, append to collector.
	for _, s := range ascServerStatus {
		if state&s == 0 {
			continue
		}
		l = append(l, mapServerStatus2Str[s])
	}
	return strings.Join(l, "; ")
}

// InfoSchemaCoordinator is an interface for InfoSchema related operations.
// online schema change requires that there are at most 2 consecutive and compatible
// schema versions can coexist in the system, we need this interface to coordinate
// the InfoSchema changes and sessions.
type InfoSchemaCoordinator interface {
	// StoreInternalSession puts the internal session pointer to the map in the Manager.
	StoreInternalSession(se any)
	// DeleteInternalSession deletes the internal session pointer from the map in the Manager.
	DeleteInternalSession(se any)
	// ContainsInternalSession checks if the internal session pointer is in the map in the Manager.
	// it's for test only.
	ContainsInternalSession(se any) bool
	// InternalSessionCount returns the number of internal sessions in the Manager.
	// it's for test only.
	InternalSessionCount() int
	// CheckOldRunningTxn checks if there are old transactions accessing tables
	// in the DDL jobs with older schema version, if so, we remove the jobs from
	// the input param.
	CheckOldRunningTxn(jobs map[int64]*mdldef.JobMDL)
	// KillNonFlashbackClusterConn kill all non flashback cluster connections.
	// after flashback cluster, we need to kill all connections except the one
	// initiating the flashback, to make sure they use the latest info.
	KillNonFlashbackClusterConn()
}

const (
	// NormalCloseMsgKillStmt marks a connection closed by a SQL KILL statement.
	NormalCloseMsgKillStmt = "kill stmt"
	// NormalCloseMsgKillStmtFromRemote marks a connection closed by a SQL KILL statement redirected from another TiDB node.
	NormalCloseMsgKillStmtFromRemote = "kill stmt from remote"
)

// NormalCloseKiller is implemented by session managers that can record why a killed connection is treated as normally closed.
type NormalCloseKiller interface {
	KillWithNormalCloseMsg(connectionID uint64, query bool, maxExecutionTime bool, runaway bool, normalCloseMsg string)
}

// KillWithNormalCloseMsg kills a connection and records a normal-close reason when the session manager supports it.
func KillWithNormalCloseMsg(sm Manager, connectionID uint64, query bool, maxExecutionTime bool, runaway bool, normalCloseMsg string) {
	if normalCloseMsg != "" {
		if killer, ok := sm.(NormalCloseKiller); ok {
			killer.KillWithNormalCloseMsg(connectionID, query, maxExecutionTime, runaway, normalCloseMsg)
			return
		}
	}
	sm.Kill(connectionID, query, maxExecutionTime, runaway)
}

// Manager is an interface for session manage. Show processlist and
// kill statement rely on this interface.
type Manager interface {
	InfoSchemaCoordinator
	ShowProcessList() map[uint64]*ProcessInfo
	ShowTxnList() []*txninfo.TxnInfo
	GetProcessInfo(id uint64) (*ProcessInfo, bool)
	Kill(connectionID uint64, query bool, maxExecutionTime bool, runaway bool)
	KillAllConnections()
	UpdateTLSConfig(cfg *tls.Config)
	ServerID() uint64
	// GetInternalSessionStartTSList gets all startTS of every transactions running in the current internal sessions.
	GetInternalSessionStartTSList() []uint64
	// GetConAttrs gets the connection attributes
	GetConAttrs(user *auth.UserIdentity) map[uint64]map[string]string

	// GetStatusVars gets status variables
	// This returns a map with the processid as key and the value is another map
	// with the key and value of each available status variable.
	GetStatusVars() map[uint64]map[string]string
}
