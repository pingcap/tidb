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
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strings"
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
	BriefBinaryPlan       string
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

// RemoteKiller authorizes and interrupts the same authenticated session.
// The required callback runs without connection or process locks. A nil
// account asks whether the caller can interrupt internal processes.
type RemoteKiller interface {
	KillRemote(ctx context.Context, connectionID uint64, query bool, authorize func(*auth.UserIdentity) error) error
}

// LocalSQLKiller applies SQL KILL authorization to the current local session.
// The authorization callback has the same contract as RemoteKiller.
type LocalSQLKiller interface {
	KillLocalSQL(connectionID uint64, query bool, authorize func(*auth.UserIdentity) error) error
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
