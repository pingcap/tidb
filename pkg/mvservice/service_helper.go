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

package mvservice

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	meta "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/sysproctrack"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics"
	statsautoanalyzeexec "github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/exec"
	"github.com/pingcap/tidb/pkg/statistics/handle/lockstats"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/types"
	basic "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	disttaskutil "github.com/pingcap/tidb/pkg/util/disttask"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
)

const (
	historyGCDeleteBatchSize        = 10000
	refreshAlertWriteBatchSize      = 128
	mvHistoryHeartbeatTimeout       = 24 * time.Hour
	mvHistoryOrphanedStatus         = "orphaned"
	mvRefreshHistoryOrphanedReason  = "task heartbeat expired before refresh history finalize"
	mvLogPurgeHistoryOrphanedReason = "task heartbeat expired before purge history finalize"
	mvLogAccumulationCountTimeout   = time.Minute
)

// StatsHandle is the part of the stats handle that the MV service uses. It reads the stats of
// MV log tables, and takes the process IDs of the analyze statements that it runs.
type StatsHandle interface {
	statstypes.NonPseudoPhysicalTableStatsGetter

	// ProcIDs returns the generator of the process IDs of the analyze statements.
	ProcIDs() statsutil.AutoAnalyzeProcIDGenerator
}

type serviceHelper struct {
	// The single active repair batch advances this cursor.
	repairAfterType string
	repairAfterID   int64

	durationObserverCache durationObserverCache
	runEventCounterCache  runEventCounterCache
	statsHandleGetter     func() StatsHandle
	sysProcTracker        sysproctrack.Tracker
	isAutoAnalyzeStopped  func() bool

	reportCache struct {
		refresh     taskExecutorReportCache
		purge       taskExecutorReportCache
		mlogAnalyze taskExecutorReportCache
	}
}

type taskExecutorReportCache struct {
	submittedCount    int64
	finishedCount     int64
	failedCount       int64
	timeoutCount      int64
	rejectedCount     int64
	backpressureCount int64
}

type mviewMetricTypeResultKey struct {
	typ    string
	result string
}

type durationObserverCache struct {
	mu   sync.RWMutex
	data map[mviewMetricTypeResultKey]prometheus.Observer
}

func newDurationObserverCache(capacity int) durationObserverCache {
	if capacity < 0 {
		capacity = 0
	}
	return durationObserverCache{
		data: make(map[mviewMetricTypeResultKey]prometheus.Observer, capacity),
	}
}

type runEventCounterCache struct {
	mu   sync.RWMutex
	data map[mviewMetricComponentTypeKey]prometheus.Counter
}

func newRunEventCounterCache(capacity int) runEventCounterCache {
	if capacity < 0 {
		capacity = 0
	}
	return runEventCounterCache{
		data: make(map[mviewMetricComponentTypeKey]prometheus.Counter, capacity),
	}
}

type mviewMetricComponentTypeKey struct {
	component string
	typ       string
}

// newServiceHelper builds a default helper used by MVService.
func newServiceHelper(statsHandleGetter func() StatsHandle, sysProcTracker sysproctrack.Tracker) *serviceHelper {
	return &serviceHelper{
		durationObserverCache: newDurationObserverCache(8),
		runEventCounterCache:  newRunEventCounterCache(16),
		statsHandleGetter:     statsHandleGetter,
		sysProcTracker:        sysProcTracker,
	}
}

func (*serviceHelper) serverFilter(s serverInfo) bool {
	return true
}

func appendMViewIDInCondition(sql *strings.Builder, mviewIDs []int64) {
	sql.WriteString("(")
	for i, mviewID := range mviewIDs {
		if i > 0 {
			sql.WriteString(",")
		}
		sqlescape.MustFormatSQL(sql, "%?", mviewID)
	}
	sql.WriteString(")")
}

func buildDeleteResolvedMVRefreshAlertSQL(mviewIDs []int64) string {
	var sql strings.Builder
	sql.WriteString("DELETE FROM mysql.tidb_mview_refresh_alert WHERE MVIEW_ID IN ")
	appendMViewIDInCondition(&sql, mviewIDs)
	sql.WriteString(" AND REFRESH_FAILED IS NULL")
	return sql.String()
}

func buildClearResolvedMVRefreshAlertLevelSQL(updatedAt time.Time, mviewIDs []int64) string {
	var sql strings.Builder
	sqlescape.MustFormatSQL(&sql, "UPDATE mysql.tidb_mview_refresh_alert SET ALERT_LEVEL = NULL, UPDATE_TIME = %? WHERE MVIEW_ID IN ", updatedAt.Round(0))
	appendMViewIDInCondition(&sql, mviewIDs)
	sql.WriteString(" AND REFRESH_FAILED IS NOT NULL AND ALERT_LEVEL IS NOT NULL")
	return sql.String()
}

func buildUpsertMVRefreshAlertSQL(updatedAt time.Time, states []refreshAlertTask) string {
	var sql strings.Builder
	sql.WriteString(`INSERT INTO mysql.tidb_mview_refresh_alert (
MVIEW_ID,
MVIEW_SCHEMA,
MVIEW_NAME,
ALERT_LEVEL,
LAST_SUCCESS_SNAPSHOT_TIME,
UPDATE_TIME
) VALUES `)
	for i, state := range states {
		if i > 0 {
			sql.WriteString(",")
		}
		var lastSuccessTime any
		if !state.lastSuccessTime.IsZero() {
			lastSuccessTime = state.lastSuccessTime.Round(0)
		}
		sqlescape.MustFormatSQL(
			&sql,
			"(%?, %?, %?, %?, %?, %?)",
			state.mviewID,
			state.schemaName,
			state.mviewName,
			state.alertLevel,
			lastSuccessTime,
			updatedAt.Round(0),
		)
	}
	sql.WriteString(` ON DUPLICATE KEY UPDATE
MVIEW_SCHEMA = VALUES(MVIEW_SCHEMA),
MVIEW_NAME = VALUES(MVIEW_NAME),
ALERT_LEVEL = VALUES(ALERT_LEVEL),
LAST_SUCCESS_SNAPSHOT_TIME = VALUES(LAST_SUCCESS_SNAPSHOT_TIME),
UPDATE_TIME = VALUES(UPDATE_TIME)`)
	return sql.String()
}

func buildCleanupStaleMVRefreshAlertSQL() string {
	return `DELETE a
FROM mysql.tidb_mview_refresh_alert AS a
LEFT JOIN mysql.tidb_mview_refresh_info AS i ON a.MVIEW_ID = i.MVIEW_ID
WHERE i.MVIEW_ID IS NULL OR (a.ALERT_LEVEL IS NULL AND a.REFRESH_FAILED IS NULL)`
}

func buildClearDisabledMVRefreshAlertLevelSQL() string {
	return `UPDATE mysql.tidb_mview_refresh_alert AS a
JOIN mysql.tidb_mview_refresh_info AS i ON a.MVIEW_ID = i.MVIEW_ID
SET a.ALERT_LEVEL = NULL, a.UPDATE_TIME = NOW(6)
WHERE i.NEXT_REFRESH_UNIX_SECONDS IS NULL AND a.ALERT_LEVEL IS NOT NULL`
}

func (*serviceHelper) SyncMVRefreshAlertStates(
	ctx context.Context,
	sysSessionPool basic.SessionPool,
	updatedAt time.Time,
	states []refreshAlertTask,
) error {
	if len(states) == 0 {
		return nil
	}
	se, err := sysSessionPool.Get()
	if err != nil {
		return err
	}
	defer sysSessionPool.Put(se)

	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)

	resolvedIDs := make([]int64, 0, len(states))
	upsertStates := make([]refreshAlertTask, 0, len(states))
	for _, state := range states {
		if state.mviewID <= 0 {
			continue
		}
		if state.metadataUnresolved {
			continue
		}
		if state.alertLevel == "" {
			resolvedIDs = append(resolvedIDs, state.mviewID)
			continue
		}
		upsertStates = append(upsertStates, state)
	}

	for start := 0; start < len(resolvedIDs); start += refreshAlertWriteBatchSize {
		end := min(start+refreshAlertWriteBatchSize, len(resolvedIDs))
		ids := resolvedIDs[start:end]
		if _, err := execRCRestrictedSQLWithSession(ctx, sctx, buildDeleteResolvedMVRefreshAlertSQL(ids), nil); err != nil {
			return err
		}
		if _, err := execRCRestrictedSQLWithSession(ctx, sctx, buildClearResolvedMVRefreshAlertLevelSQL(updatedAt, ids), nil); err != nil {
			return err
		}
	}
	for start := 0; start < len(upsertStates); start += refreshAlertWriteBatchSize {
		end := min(start+refreshAlertWriteBatchSize, len(upsertStates))
		if _, err := execRCRestrictedSQLWithSession(ctx, sctx, buildUpsertMVRefreshAlertSQL(updatedAt, upsertStates[start:end]), nil); err != nil {
			return err
		}
	}
	return nil
}

func (*serviceHelper) CleanupStaleMVRefreshAlerts(
	ctx context.Context,
	sysSessionPool basic.SessionPool,
) error {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	if _, err := execRCRestrictedSQLWithSessionPool(ctx, sysSessionPool, buildClearDisabledMVRefreshAlertLevelSQL(), nil); err != nil {
		return err
	}
	_, err := execRCRestrictedSQLWithSessionPool(ctx, sysSessionPool, buildCleanupStaleMVRefreshAlertSQL(), nil)
	return err
}

func (*serviceHelper) getServerInfo() (serverInfo, error) {
	localSrv, err := infosync.GetServerInfo()
	if err != nil {
		return serverInfo{}, err
	}
	return serverInfo{
		ID:             localSrv.ID,
		IP:             localSrv.IP,
		Port:           localSrv.Port,
		StartTimestamp: localSrv.StartTimestamp,
	}, nil
}

func (*serviceHelper) getAllServerInfo(ctx context.Context) (map[string]serverInfo, error) {
	allServers, err := infosync.GetAllServerInfo(ctx)
	if err != nil {
		return nil, err
	}
	return latestServerInfosByInstance(allServers), nil
}

func latestServerInfosByInstance(allServers map[string]*serverinfo.ServerInfo) map[string]serverInfo {
	servers := make(map[string]serverInfo, len(allServers))
	instanceToID := make(map[string]string, len(allServers))
	for _, srv := range allServers {
		if srv == nil {
			continue
		}
		instance := disttaskutil.GenerateExecID(srv)
		info := serverInfo{
			ID:             srv.ID,
			IP:             srv.IP,
			Port:           srv.Port,
			StartTimestamp: srv.StartTimestamp,
		}
		if existingID, ok := instanceToID[instance]; ok {
			existing := servers[existingID]
			// A fast restart can leave both the old and new ddl_id visible in infosync.
			// Keep the latest entry for the same IP:Port so ownership stays on the live node.
			if info.StartTimestamp <= existing.StartTimestamp {
				continue
			}
			delete(servers, existingID)
		}
		instanceToID[instance] = info.ID
		servers[info.ID] = info
	}
	return servers
}

func resolveMVIdentityByID(
	ctx context.Context,
	sctx sessionctx.Context,
	mviewID int64,
) (schemaName, mviewName string, alertWarningSec, alertOverdueSec int64, found bool, err error) {
	if mviewID <= 0 {
		return "", "", 0, 0, false, errors.New("mview id is invalid")
	}
	infoSchema := sctx.GetLatestISWithoutSessExt().(infoschema.InfoSchema)
	mviewTable, ok := infoSchema.TableByID(ctx, mviewID)
	if !ok {
		return "", "", 0, 0, false, nil
	}
	mviewMeta := mviewTable.Meta()
	if mviewMeta == nil {
		return "", "", 0, 0, false, errors.New("mview metadata is invalid")
	}
	if mviewMeta.MaterializedView != nil {
		alertWarningSec = max(0, mviewMeta.MaterializedView.AlertWarningSec)
		alertOverdueSec = max(0, mviewMeta.MaterializedView.AlertOverdueSec)
	}
	dbInfo, ok := infoSchema.SchemaByID(mviewMeta.DBID)
	if !ok || dbInfo == nil {
		return "", "", 0, 0, false, errors.New("mview metadata is invalid")
	}
	schemaName = dbInfo.Name.L
	mviewName = mviewMeta.Name.L
	if schemaName == "" || mviewName == "" {
		return "", "", 0, 0, false, errors.New("mview metadata is invalid")
	}
	return schemaName, mviewName, alertWarningSec, alertOverdueSec, true, nil
}

func resolveMVLogMetaByID(
	ctx context.Context,
	sctx sessionctx.Context,
	mlogID int64,
) (infoSchema infoschema.InfoSchema, mLogMeta *meta.TableInfo, mLogInfo *meta.MaterializedViewLogInfo, found bool, err error) {
	if mlogID <= 0 {
		return nil, nil, nil, false, errors.New("materialized view log id is invalid")
	}
	infoSchema = sctx.GetLatestISWithoutSessExt().(infoschema.InfoSchema)
	mLogTbl, ok := infoSchema.TableByID(ctx, mlogID)
	if !ok {
		return nil, nil, nil, false, nil
	}
	mLogMeta = mLogTbl.Meta()
	if mLogMeta == nil || mLogMeta.MaterializedViewLog == nil {
		return nil, nil, nil, false, nil
	}
	return infoSchema, mLogMeta, mLogMeta.MaterializedViewLog, true, nil
}

func resolveMVLogIdentityFromMeta(infoSchema infoschema.InfoSchema, mLogMeta *meta.TableInfo) (schemaName, mlogName string, found bool) {
	dbInfo, ok := infoSchema.SchemaByID(mLogMeta.DBID)
	if !ok || dbInfo == nil {
		return "", "", false
	}
	schemaName = dbInfo.Name.L
	mlogName = mLogMeta.Name.L
	if schemaName == "" || mlogName == "" {
		return "", "", false
	}
	return schemaName, mlogName, true
}

func resolveMVLogAccumulationAlertByID(
	ctx context.Context,
	sctx sessionctx.Context,
	mlogID int64,
) (schemaName, mlogName string, alertRows uint64, enabled bool, found bool, err error) {
	infoSchema, mLogMeta, mLogInfo, found, err := resolveMVLogMetaByID(ctx, sctx, mlogID)
	if err != nil || !found {
		return "", "", 0, false, false, err
	}
	alertRows, enabled = mLogInfo.EffectiveLogAccumulationAlertRows()
	if !enabled {
		return "", "", alertRows, false, true, nil
	}
	schemaName, mlogName, found = resolveMVLogIdentityFromMeta(infoSchema, mLogMeta)
	if !found {
		return "", "", 0, false, false, nil
	}
	return schemaName, mlogName, alertRows, true, true, nil
}

func resolveMVLogIdentityByID(
	ctx context.Context,
	sctx sessionctx.Context,
	mlogID int64,
) (schemaName, mlogName string, found bool, err error) {
	infoSchema, mLogMeta, _, found, err := resolveMVLogMetaByID(ctx, sctx, mlogID)
	if err != nil || !found {
		return "", "", false, err
	}
	schemaName, mlogName, found = resolveMVLogIdentityFromMeta(infoSchema, mLogMeta)
	if !found {
		return "", "", false, nil
	}
	return schemaName, mlogName, true, nil
}

// RefreshMV executes one incremental refresh round for a materialized view.
//
// It:
// 1. Gets a system session from the pool.
// 2. Resolves schema/table names from MVIEW_ID.
// 3. Executes `REFRESH MATERIALIZED VIEW ... FAST`.
// 4. Reads NEXT_REFRESH_UNIX_SECONDS from mysql.tidb_mview_refresh_info.
//
// The returned error only represents execution failures. A zero nextRefresh means
// no further scheduling is needed (for example, the MV metadata was removed).
func (*serviceHelper) RefreshMV(ctx context.Context, sysSessionPool basic.SessionPool, mviewID int64) (nextRefresh time.Time, err error) {
	const (
		refreshMVSQL    = `REFRESH MATERIALIZED VIEW %n.%n FAST`
		findNextTimeSQL = `SELECT NEXT_REFRESH_UNIX_SECONDS FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID = %? AND NEXT_REFRESH_UNIX_SECONDS IS NOT NULL`
	)
	startAt := mvsNow()
	var schemaName, mviewName string
	defer func() {
		if err == nil {
			return
		}
		logutil.BgLogger().Warn(
			"refresh materialized view failed",
			zap.Int64("mview_id", mviewID),
			zap.String("schema", schemaName),
			zap.String("mview", mviewName),
			zap.Duration("elapsed", mvsSince(startAt)),
			zap.Error(err),
		)
	}()

	se, err := sysSessionPool.Get()
	if err != nil {
		return time.Time{}, err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)

	sctx := se.(sessionctx.Context)
	schemaName, mviewName, _, _, found, err := resolveMVIdentityByID(ctx, sctx, mviewID)
	if err != nil {
		return time.Time{}, err
	}
	if !found {
		return time.Time{}, nil
	}

	restoreRefreshSessionVars, err := applyMVRefreshSessionVarsFromGlobal(ctx, sctx.GetSessionVars())
	if err != nil {
		return time.Time{}, err
	}
	defer restoreRefreshSessionVars()

	if _, err = execRCRestrictedSQLWithSession(ctx, sctx, refreshMVSQL, []any{schemaName, mviewName}); err != nil {
		if isMVTaskCanceledManually(err) {
			return time.Time{}, errMVTaskCanceledManually
		}
		return time.Time{}, err
	}

	rows, err := execRCRestrictedSQLWithSession(ctx, sctx, findNextTimeSQL, []any{mviewID})
	if err != nil {
		return time.Time{}, err
	}
	if len(rows) == 0 || rows[0].IsNull(0) {
		return time.Time{}, nil
	}
	nextRefresh = mvsUnix(rows[0].GetInt64(0), 0)
	return nextRefresh, nil
}

func getGlobalSystemVarBestEffort(ctx context.Context, sessVars *variable.SessionVars, varName string) (string, bool) {
	val, err := sessVars.GetGlobalSystemVar(ctx, varName)
	if err != nil {
		logutil.BgLogger().Warn(
			"mv service: failed to read global session var, fallback to current session value",
			zap.String("var", varName),
			zap.Error(err),
		)
		return "", false
	}
	return val, true
}

func applyMVRefreshSessionVarsFromGlobal(ctx context.Context, sessVars *variable.SessionVars) (func(), error) {
	if sessVars == nil {
		return nil, errors.New("mv service: session vars is nil")
	}

	target := variable.CaptureMViewExecutionSessionVars(sessVars)
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMViewMaintainMemQuota); ok {
		target.MaintainMemQuota = variable.TidbOptInt64(val, target.MaintainMemQuota)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMaxTiFlashThreads); ok {
		target.TiFlashMaxThreads = variable.TidbOptInt64(val, target.TiFlashMaxThreads)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMaxBytesBeforeTiFlashExternalJoin); ok {
		target.TiFlashMaxBytesBeforeExtJoin = variable.TidbOptInt64(val, target.TiFlashMaxBytesBeforeExtJoin)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMaxBytesBeforeTiFlashExternalGroupBy); ok {
		target.TiFlashMaxBytesBeforeExtAgg = variable.TidbOptInt64(val, target.TiFlashMaxBytesBeforeExtAgg)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMaxBytesBeforeTiFlashExternalSort); ok {
		target.TiFlashMaxBytesBeforeExtSort = variable.TidbOptInt64(val, target.TiFlashMaxBytesBeforeExtSort)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiFlashMemQuotaQueryPerNode); ok {
		target.TiFlashMemQuotaQueryPerNode = variable.TidbOptInt64(val, target.TiFlashMemQuotaQueryPerNode)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiFlashQuerySpillRatio); ok {
		querySpillRatio, err := strconv.ParseFloat(val, 64)
		if err != nil {
			logutil.BgLogger().Warn(
				"mv service: failed to parse global session var, fallback to current session value",
				zap.String("var", vardef.TiFlashQuerySpillRatio),
				zap.String("value", val),
				zap.Error(err),
			)
		} else {
			target.TiFlashQuerySpillRatio = querySpillRatio
		}
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiFlashFineGrainedShuffleStreamCount); ok {
		target.FineGrainedStreamCount = variable.TidbOptInt64(val, target.FineGrainedStreamCount)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiFlashFineGrainedShuffleBatchSize); ok {
		target.FineGrainedBatchSize = uint64(variable.TidbOptInt64(val, int64(target.FineGrainedBatchSize)))
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMViewMaintainImportThreads); ok {
		target.ImportThreads = variable.TidbOptInt(val, target.ImportThreads)
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMViewMaintainImportDiskQuota); ok {
		target.ImportDiskQuota = val
	}
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMViewMaintainIsolationReadEngines); ok {
		target.IsolationReadEngines = val
	}
	return applyRefreshSessionVars(sessVars, target)
}

type mviewMaintenanceSessionVarApplySpec struct {
	varName        string
	originValue    string
	targetValue    string
	onApplyError   func(error)
	onRestoreError func(error)
}

func applyMVMaintenanceSessionVarBestEffort(
	sessVars *variable.SessionVars,
	spec mviewMaintenanceSessionVarApplySpec,
) (func(), error) {
	if sessVars == nil {
		return nil, errors.New("mv service: session vars is nil")
	}
	if spec.originValue == spec.targetValue {
		return func() {}, nil
	}

	if err := sessVars.SetSystemVar(spec.varName, spec.targetValue); err != nil {
		if spec.onApplyError != nil {
			spec.onApplyError(err)
		}
		return func() {}, nil
	}
	return func() {
		if err := sessVars.SetSystemVar(spec.varName, spec.originValue); err != nil && spec.onRestoreError != nil {
			spec.onRestoreError(err)
		}
	}, nil
}

func applyMVMaintenanceSessionVarsFromGlobal(ctx context.Context, sessVars *variable.SessionVars) (func(), error) {
	if sessVars == nil {
		return nil, errors.New("mv service: session vars is nil")
	}

	originMaintainMemQuota := sessVars.MViewMaintainMemQuota
	targetMaintainMemQuota := originMaintainMemQuota
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMViewMaintainMemQuota); ok {
		targetMaintainMemQuota = variable.TidbOptInt64(val, originMaintainMemQuota)
	}
	restoreMaintainMemQuota, err := applyMVMaintenanceSessionVarBestEffort(
		sessVars,
		mviewMaintenanceSessionVarApplySpec{
			varName:     vardef.TiDBMViewMaintainMemQuota,
			originValue: strconv.FormatInt(originMaintainMemQuota, 10),
			targetValue: strconv.FormatInt(targetMaintainMemQuota, 10),
			onApplyError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to apply maintenance session var from global setting, fallback to current session value",
					zap.String("var", vardef.TiDBMViewMaintainMemQuota),
					zap.Int64("value", targetMaintainMemQuota),
					zap.Error(err),
				)
			},
			onRestoreError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to restore tidb_mv_maintain_mem_quota after maintenance",
					zap.Int64("originMaintainMemQuota", originMaintainMemQuota),
					zap.Int64("currentMaintainMemQuota", targetMaintainMemQuota),
					zap.Error(err),
				)
			},
		},
	)
	if err != nil {
		return nil, err
	}

	originIsolationReadEngines := sessVars.MViewMaintainIsolationReadEngines
	targetIsolationReadEngines := originIsolationReadEngines
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMViewMaintainIsolationReadEngines); ok {
		targetIsolationReadEngines = val
	}
	restoreIsolationReadEngines, err := applyMVMaintenanceSessionVarBestEffort(
		sessVars,
		mviewMaintenanceSessionVarApplySpec{
			varName:     vardef.TiDBMViewMaintainIsolationReadEngines,
			originValue: originIsolationReadEngines,
			targetValue: targetIsolationReadEngines,
			onApplyError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to apply maintenance isolation read engines from global setting, fallback to current session value",
					zap.String("var", vardef.TiDBMViewMaintainIsolationReadEngines),
					zap.String("origin", originIsolationReadEngines),
					zap.String("target", targetIsolationReadEngines),
					zap.Error(err),
				)
			},
			onRestoreError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to restore tidb_mv_maintain_isolation_read_engines after maintenance",
					zap.String("originIsolationReadEngines", originIsolationReadEngines),
					zap.String("currentIsolationReadEngines", targetIsolationReadEngines),
					zap.Error(err),
				)
			},
		},
	)
	if err != nil {
		restoreMaintainMemQuota()
		return nil, err
	}
	originPurgeBatchSize := sessVars.MLogPurgeBatchSize
	targetPurgeBatchSize := originPurgeBatchSize
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMLogPurgeBatchSize); ok {
		targetPurgeBatchSize = variable.TidbOptInt(val, originPurgeBatchSize)
	}
	restorePurgeBatchSize, err := applyMVMaintenanceSessionVarBestEffort(
		sessVars,
		mviewMaintenanceSessionVarApplySpec{
			varName:     vardef.TiDBMLogPurgeBatchSize,
			originValue: strconv.Itoa(originPurgeBatchSize),
			targetValue: strconv.Itoa(targetPurgeBatchSize),
			onApplyError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to apply purge batch size from global setting, fallback to current session value",
					zap.String("var", vardef.TiDBMLogPurgeBatchSize),
					zap.Int("origin", originPurgeBatchSize),
					zap.Int("target", targetPurgeBatchSize),
					zap.Error(err),
				)
			},
			onRestoreError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to restore tidb_mlog_purge_batch_size after maintenance",
					zap.Int("originPurgeBatchSize", originPurgeBatchSize),
					zap.Int("currentPurgeBatchSize", targetPurgeBatchSize),
					zap.Error(err),
				)
			},
		},
	)
	if err != nil {
		restoreIsolationReadEngines()
		restoreMaintainMemQuota()
		return nil, err
	}
	originPurgeMinRate := sessVars.MLogPurgeMinRate
	targetPurgeMinRate := originPurgeMinRate
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMLogPurgeMinRate); ok {
		targetPurgeMinRate = variable.TidbOptInt(val, originPurgeMinRate)
	}
	restorePurgeMinRate, err := applyMVMaintenanceSessionVarBestEffort(
		sessVars,
		mviewMaintenanceSessionVarApplySpec{
			varName:     vardef.TiDBMLogPurgeMinRate,
			originValue: strconv.Itoa(originPurgeMinRate),
			targetValue: strconv.Itoa(targetPurgeMinRate),
			onApplyError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to apply purge min rate from global setting, fallback to current session value",
					zap.String("var", vardef.TiDBMLogPurgeMinRate),
					zap.Int("origin", originPurgeMinRate),
					zap.Int("target", targetPurgeMinRate),
					zap.Error(err),
				)
			},
			onRestoreError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to restore tidb_mlog_purge_min_rate after maintenance",
					zap.Int("originPurgeMinRate", originPurgeMinRate),
					zap.Int("currentPurgeMinRate", targetPurgeMinRate),
					zap.Error(err),
				)
			},
		},
	)
	if err != nil {
		restorePurgeBatchSize()
		restoreIsolationReadEngines()
		restoreMaintainMemQuota()
		return nil, err
	}
	originPurgeRateBudgetRatio := sessVars.MLogPurgeRateBudgetRatio
	targetPurgeRateBudgetRatio := originPurgeRateBudgetRatio
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMLogPurgeRateBudgetRatio); ok {
		parsed, parseErr := strconv.ParseFloat(val, 64)
		if parseErr != nil {
			logutil.BgLogger().Warn(
				"mv service: failed to parse global session var, fallback to current session value",
				zap.String("var", vardef.TiDBMLogPurgeRateBudgetRatio),
				zap.String("value", val),
				zap.Error(parseErr),
			)
		} else {
			targetPurgeRateBudgetRatio = parsed
		}
	}
	restorePurgeRateBudgetRatio, err := applyMVMaintenanceSessionVarBestEffort(
		sessVars,
		mviewMaintenanceSessionVarApplySpec{
			varName:     vardef.TiDBMLogPurgeRateBudgetRatio,
			originValue: strconv.FormatFloat(originPurgeRateBudgetRatio, 'f', -1, 64),
			targetValue: strconv.FormatFloat(targetPurgeRateBudgetRatio, 'f', -1, 64),
			onApplyError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to apply purge rate budget ratio from global setting, fallback to current session value",
					zap.String("var", vardef.TiDBMLogPurgeRateBudgetRatio),
					zap.Float64("origin", originPurgeRateBudgetRatio),
					zap.Float64("target", targetPurgeRateBudgetRatio),
					zap.Error(err),
				)
			},
			onRestoreError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to restore tidb_mlog_purge_rate_budget_ratio after maintenance",
					zap.Float64("originPurgeRateBudgetRatio", originPurgeRateBudgetRatio),
					zap.Float64("currentPurgeRateBudgetRatio", targetPurgeRateBudgetRatio),
					zap.Error(err),
				)
			},
		},
	)
	if err != nil {
		restorePurgeMinRate()
		restorePurgeBatchSize()
		restoreIsolationReadEngines()
		restoreMaintainMemQuota()
		return nil, err
	}
	originPurgeDeleteTiFlashThreads := sessVars.MLogPurgeDeleteTiFlashThreads
	targetPurgeDeleteTiFlashThreads := originPurgeDeleteTiFlashThreads
	if val, ok := getGlobalSystemVarBestEffort(ctx, sessVars, vardef.TiDBMLogPurgeDeleteTiFlashThreads); ok {
		targetPurgeDeleteTiFlashThreads = variable.TidbOptInt64(val, originPurgeDeleteTiFlashThreads)
	}
	restorePurgeDeleteTiFlashThreads, err := applyMVMaintenanceSessionVarBestEffort(
		sessVars,
		mviewMaintenanceSessionVarApplySpec{
			varName:     vardef.TiDBMLogPurgeDeleteTiFlashThreads,
			originValue: strconv.FormatInt(originPurgeDeleteTiFlashThreads, 10),
			targetValue: strconv.FormatInt(targetPurgeDeleteTiFlashThreads, 10),
			onApplyError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to apply purge delete TiFlash threads from global setting, fallback to current session value",
					zap.String("var", vardef.TiDBMLogPurgeDeleteTiFlashThreads),
					zap.Int64("origin", originPurgeDeleteTiFlashThreads),
					zap.Int64("target", targetPurgeDeleteTiFlashThreads),
					zap.Error(err),
				)
			},
			onRestoreError: func(err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to restore tidb_mlog_purge_delete_tiflash_threads after maintenance",
					zap.Int64("originPurgeDeleteTiFlashThreads", originPurgeDeleteTiFlashThreads),
					zap.Int64("currentPurgeDeleteTiFlashThreads", targetPurgeDeleteTiFlashThreads),
					zap.Error(err),
				)
			},
		},
	)
	if err != nil {
		restorePurgeRateBudgetRatio()
		restorePurgeMinRate()
		restorePurgeBatchSize()
		restoreIsolationReadEngines()
		restoreMaintainMemQuota()
		return nil, err
	}
	return func() {
		restorePurgeDeleteTiFlashThreads()
		restorePurgeRateBudgetRatio()
		restorePurgeMinRate()
		restorePurgeBatchSize()
		restoreIsolationReadEngines()
		restoreMaintainMemQuota()
	}, nil
}

func applyRefreshSessionVars(sessVars *variable.SessionVars, target variable.MViewExecutionSessionVars) (func(), error) {
	return variable.ApplyMViewExecutionSessionVarsWithConfig(
		sessVars,
		target,
		variable.MViewExecutionSessionVarsApplyConfig{
			MaintainMemQuotaVarName:             vardef.TiDBMViewMaintainMemQuota,
			MaintainIsolationReadEnginesVarName: vardef.TiDBMViewMaintainIsolationReadEngines,
			CaptureAppliedVars:                  variable.CaptureMViewExecutionSessionVars,
			BestEffort:                          true,
			OnApplyError: func(name, value string, err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to apply refresh session var from global setting, fallback to current session value",
					zap.String("var", name),
					zap.String("value", value),
					zap.Error(err),
				)
			},
			OnRestoreError: func(name, originValue, currentValue string, err error) {
				logutil.BgLogger().Warn(
					"mv service: failed to restore refresh session var after refresh",
					zap.String("var", name),
					zap.String("origin", originValue),
					zap.String("current", currentValue),
					zap.Error(err),
				)
			},
		},
	)
}

// PurgeMVLog runs one auto-purge round for the specified MV log ID.
//
// Behavior overview:
// 1. Gets a system session from the pool.
// 2. Resolves schema/table names from mlogID.
// 3. Executes `purge materialized view log on <schema>.<table>`.
// 4. Reads NEXT_PURGE_UNIX_SECONDS from mysql.tidb_mlog_purge_info.
func (*serviceHelper) PurgeMVLog(ctx context.Context, sysSessionPool basic.SessionPool, mlogID int64) (nextPurge time.Time, err error) {
	const (
		purgeMVLogSQL   = `PURGE MATERIALIZED VIEW LOG ON %n.%n`
		findNextTimeSQL = `SELECT NEXT_PURGE_UNIX_SECONDS FROM mysql.tidb_mlog_purge_info WHERE MLOG_ID = %? AND NEXT_PURGE_UNIX_SECONDS IS NOT NULL`
	)
	var (
		baseSchema string
		baseTable  string
	)
	startAt := mvsNow()
	defer func() {
		if err == nil {
			return
		}
		logutil.BgLogger().Warn(
			"purge materialized view log failed",
			zap.Int64("mvlog_id", mlogID),
			zap.String("base_table_schema", baseSchema),
			zap.String("base_table_name", baseTable),
			zap.Duration("elapsed", mvsSince(startAt)),
			zap.Error(err),
		)
	}()
	se, err := sysSessionPool.Get()
	if err != nil {
		logutil.BgLogger().Warn("get system session failed for mvlog purge", zap.Int64("mvlog_id", mlogID), zap.Error(err))
		return time.Time{}, err
	}
	defer sysSessionPool.Put(se)
	sctx := se.(sessionctx.Context)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)

	if mlogID <= 0 {
		return time.Time{}, errors.New("materialized view log id is invalid")
	}
	infoSchema := sctx.GetLatestISWithoutSessExt().(infoschema.InfoSchema)
	mLogTbl, ok := infoSchema.TableByID(ctx, mlogID)
	if !ok {
		return time.Time{}, nil
	}
	mLogMeta := mLogTbl.Meta()
	if mLogMeta == nil {
		return time.Time{}, errors.New("materialized view log metadata is invalid")
	}

	mLogInfo := mLogMeta.MaterializedViewLog
	if mLogInfo == nil || mLogInfo.BaseTableID <= 0 {
		return time.Time{}, errors.New("materialized view log metadata is invalid")
	}

	baseTbl, ok := infoSchema.TableByID(ctx, mLogInfo.BaseTableID)
	if !ok {
		return time.Time{}, errors.New("materialized view base table not found")
	}
	baseMeta := baseTbl.Meta()
	if baseMeta == nil {
		return time.Time{}, errors.New("materialized view base table metadata is invalid")
	}
	baseTable = baseMeta.Name.L
	if baseTable == "" {
		return time.Time{}, errors.New("materialized view base table name is empty")
	}
	if dbInfo, ok := infoSchema.SchemaByID(baseMeta.DBID); ok && dbInfo != nil && dbInfo.Name.L != "" {
		baseSchema = dbInfo.Name.L
	}
	if baseSchema == "" {
		return time.Time{}, errors.New("materialized view base table schema name is empty")
	}

	restoreMaintainSessionVars, err := applyMVMaintenanceSessionVarsFromGlobal(ctx, sctx.GetSessionVars())
	if err != nil {
		return time.Time{}, err
	}
	defer restoreMaintainSessionVars()

	if _, err = execRCRestrictedSQLWithSession(ctx, sctx, purgeMVLogSQL, []any{baseSchema, baseTable}); err != nil {
		if isMVTaskCanceledManually(err) {
			return time.Time{}, errMVTaskCanceledManually
		}
		return time.Time{}, err
	}

	rows, err := execRCRestrictedSQLWithSession(ctx, sctx, findNextTimeSQL, []any{mlogID})
	if err != nil {
		return time.Time{}, err
	}
	if len(rows) == 0 || rows[0].IsNull(0) {
		return time.Time{}, nil
	}
	nextPurge = mvsUnix(rows[0].GetInt64(0), 0)
	return nextPurge, nil
}

const (
	lockRefreshNextSQL   = `SELECT NEXT_REFRESH_UNIX_SECONDS FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID = %? FOR UPDATE NOWAIT`
	lockPurgeNextSQL     = `SELECT NEXT_PURGE_UNIX_SECONDS FROM mysql.tidb_mlog_purge_info WHERE MLOG_ID = %? FOR UPDATE NOWAIT`
	updateRefreshNextSQL = `UPDATE mysql.tidb_mview_refresh_info SET NEXT_REFRESH_UNIX_SECONDS = %? WHERE MVIEW_ID = %?`
	updatePurgeNextSQL   = `UPDATE mysql.tidb_mlog_purge_info SET NEXT_PURGE_UNIX_SECONDS = %? WHERE MLOG_ID = %?`
)

func (*serviceHelper) TryBackoffRefreshManualCancel(
	ctx context.Context,
	sysSessionPool basic.SessionPool,
	mviewID int64,
	nextRefresh time.Time,
) (bool, time.Time, error) {
	return tryBackoffMVTaskManualCancel(
		ctx,
		sysSessionPool,
		lockRefreshNextSQL,
		updateRefreshNextSQL,
		mviewID,
		nextRefresh,
		deriveMVRefreshManualCancelNextTime,
	)
}

func (*serviceHelper) TryBackoffPurgeManualCancel(
	ctx context.Context,
	sysSessionPool basic.SessionPool,
	mlogID int64,
	nextPurge time.Time,
) (bool, time.Time, error) {
	return tryBackoffMVTaskManualCancel(
		ctx,
		sysSessionPool,
		lockPurgeNextSQL,
		updatePurgeNextSQL,
		mlogID,
		nextPurge,
		deriveMLogPurgeManualCancelNextTime,
	)
}

type mviewTaskManualCancelNextResolver func(context.Context, sessionctx.Context, int64) (*time.Time, bool, error)

func deriveMVRefreshManualCancelNextTime(
	ctx context.Context,
	sctx sessionctx.Context,
	mviewID int64,
) (*time.Time, bool, error) {
	infoSchema := sctx.GetLatestISWithoutSessExt().(infoschema.InfoSchema)
	mviewTable, ok := infoSchema.TableByID(ctx, mviewID)
	if !ok {
		return nil, false, nil
	}
	mviewMeta := mviewTable.Meta()
	if mviewMeta == nil || mviewMeta.MaterializedView == nil {
		return nil, false, errors.New("materialized view metadata is invalid")
	}
	nextTime, shouldUpdate, err := deriveMaterializedScheduleNextTimeForManualCancel(
		ctx,
		sctx,
		mviewMeta.MaterializedView.RefreshNext,
		mviewMeta.MaterializedView.RefreshScheduleSQLMode,
	)
	if err != nil {
		return nil, false, err
	}
	if shouldUpdate && nextTime == nil {
		if dbInfo, ok := infoschema.SchemaByTable(infoSchema, mviewMeta); ok && dbInfo != nil {
			logManualCancelMaterializedViewRefreshNextTimeUpdateNull(dbInfo.Name.O, mviewMeta.Name.O, mviewMeta.MaterializedView.RefreshNext)
		} else {
			logManualCancelMaterializedViewRefreshNextTimeUpdateNull("", mviewMeta.Name.O, mviewMeta.MaterializedView.RefreshNext)
		}
	}
	return nextTime, shouldUpdate, nil
}

func deriveMLogPurgeManualCancelNextTime(
	ctx context.Context,
	sctx sessionctx.Context,
	mlogID int64,
) (*time.Time, bool, error) {
	infoSchema := sctx.GetLatestISWithoutSessExt().(infoschema.InfoSchema)
	mlogTbl, ok := infoSchema.TableByID(ctx, mlogID)
	if !ok {
		return nil, false, nil
	}
	mlogMeta := mlogTbl.Meta()
	if mlogMeta == nil || mlogMeta.MaterializedViewLog == nil {
		return nil, false, errors.New("materialized view log metadata is invalid")
	}
	nextTime, shouldUpdate, err := deriveMaterializedScheduleNextTimeForManualCancel(
		ctx,
		sctx,
		mlogMeta.MaterializedViewLog.PurgeNext,
		mlogMeta.MaterializedViewLog.PurgeScheduleSQLMode,
	)
	if err != nil {
		return nil, false, err
	}
	if shouldUpdate && nextTime == nil {
		if dbInfo, ok := infoschema.SchemaByTable(infoSchema, mlogMeta); ok && dbInfo != nil {
			logManualCancelMaterializedViewLogPurgeNextTimeUpdateNull(dbInfo.Name.O, mlogMeta.Name.O, mlogMeta.MaterializedViewLog.PurgeNext)
		} else {
			logManualCancelMaterializedViewLogPurgeNextTimeUpdateNull("", mlogMeta.Name.O, mlogMeta.MaterializedViewLog.PurgeNext)
		}
	}
	return nextTime, shouldUpdate, nil
}

func deriveMaterializedScheduleNextTimeForManualCancel(
	ctx context.Context,
	sctx sessionctx.Context,
	nextExpr string,
	scheduleSQLMode mysql.SQLMode,
) (*time.Time, bool, error) {
	nextAt, shouldUpdate, err := expression.DeriveMaterializedScheduleNextTime(
		ctx,
		sctx,
		nextExpr,
		scheduleSQLMode,
	)
	if err != nil {
		return nil, false, err
	}
	if !shouldUpdate || nextAt == nil {
		return nil, shouldUpdate, nil
	}
	nextUnixSeconds, err := expression.MaterializedScheduleTimeToUnixSeconds(nextAt)
	if err != nil {
		return nil, false, err
	}
	nextTime := mvsUnix(*nextUnixSeconds, 0)
	return &nextTime, true, nil
}

func logManualCancelMaterializedViewRefreshNextTimeUpdateNull(
	schemaName string,
	mviewName string,
	nextExpr string,
) {
	if strings.TrimSpace(nextExpr) == "" {
		return
	}
	logutil.BgLogger().Error(
		"refresh MV manual cancel backoff: automatic refresh schedule disabled because NEXT expression evaluated to NULL, updating NEXT_REFRESH_UNIX_SECONDS to NULL",
		zap.String("schemaName", schemaName),
		zap.String("tableName", mviewName),
		zap.String("refreshNext", nextExpr),
	)
}

func logManualCancelMaterializedViewLogPurgeNextTimeUpdateNull(
	schemaName string,
	mlogName string,
	nextExpr string,
) {
	if strings.TrimSpace(nextExpr) == "" {
		return
	}
	logutil.BgLogger().Error(
		"purge MV log manual cancel backoff: automatic purge schedule disabled because NEXT expression evaluated to NULL, updating NEXT_PURGE_UNIX_SECONDS to NULL",
		zap.String("schemaName", schemaName),
		zap.String("tableName", mlogName),
		zap.String("purgeNext", nextExpr),
	)
}

func tryBackoffMVTaskManualCancel(
	ctx context.Context,
	sysSessionPool basic.SessionPool,
	lockSQL string,
	updateSQL string,
	objectID int64,
	nextTime time.Time,
	resolveExpectedNext mviewTaskManualCancelNextResolver,
) (bool, time.Time, error) {
	if objectID <= 0 {
		return false, time.Time{}, errors.New("mv service manual cancel backoff target id is invalid")
	}
	if nextTime.IsZero() {
		return false, time.Time{}, errors.New("mv service manual cancel backoff target time is invalid")
	}
	se, err := sysSessionPool.Get()
	if err != nil {
		return false, time.Time{}, err
	}
	defer sysSessionPool.Put(se)

	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)
	return withLockedMVSchedule(ctx, sctx, objectID, lockSQL, func(row chunk.Row) (time.Time, error) {
		if row.IsNull(0) {
			return time.Time{}, nil
		}
		return backoffMVSchedule(ctx, sctx, objectID, updateSQL, nextTime, resolveExpectedNext)
	})
}

func withLockedMVSchedule(ctx context.Context, sctx sessionctx.Context, objectID int64, lockSQL string, apply func(chunk.Row) (time.Time, error)) (bool, time.Time, error) {
	sqlExec := sctx.GetSQLExecutor()
	if _, err := sqlExec.ExecuteInternal(ctx, "BEGIN PESSIMISTIC"); err != nil {
		return false, time.Time{}, err
	}

	committed := false
	defer func() {
		if !committed {
			// Cancellation must not leave a transaction open on the pooled session.
			_, _ = sqlExec.ExecuteInternal(context.WithoutCancel(ctx), "ROLLBACK")
		}
	}()

	rows, err := execRestrictedSQLWithSession(ctx, sctx, lockSQL, []any{objectID})
	if err != nil {
		if storeerr.ErrLockAcquireFailAndNoWaitSet.Equal(err) {
			return false, time.Time{}, nil
		}
		return false, time.Time{}, err
	}
	if len(rows) == 0 {
		return false, time.Time{}, nil
	}
	next, err := apply(rows[0])
	if err != nil {
		return false, time.Time{}, err
	}
	if _, err := sqlExec.ExecuteInternal(ctx, "COMMIT"); err != nil {
		return false, time.Time{}, err
	}
	committed = true
	return true, next, nil
}

func backoffMVSchedule(ctx context.Context, sctx sessionctx.Context, objectID int64, updateSQL string, nextTime time.Time, resolveExpectedNext mviewTaskManualCancelNextResolver) (time.Time, error) {
	nextTimeLoc := nextTime.Location()
	nextTimeUTC := nextTime.UTC()
	appliedNextUTC := nextTimeUTC
	var appliedNextArg any = nextTimeUTC.Unix()
	clearAppliedNext := false
	resolvedNext, shouldUpdate, err := resolveExpectedNext(ctx, sctx, objectID)
	// If current metadata cannot provide a better schedule, keep the cooldown fallback
	// instead of dropping the persisted backoff on the floor.
	if err == nil {
		if shouldUpdate {
			if resolvedNext == nil {
				appliedNextArg = nil
				clearAppliedNext = true
			} else {
				appliedNextUTC = resolvedNext.UTC()
				if appliedNextUTC.Before(nextTimeUTC) {
					appliedNextUTC = nextTimeUTC
				}
				appliedNextArg = appliedNextUTC.Unix()
			}
		}
	} else {
		logutil.BgLogger().Warn(
			"derive materialized view task next schedule after manual cancel failed, fallback to cooldown",
			zap.Int64("object_id", objectID),
			zap.Time("cooldown_next_time_utc", nextTimeUTC),
			zap.Error(err),
		)
	}
	if _, err := execRCRestrictedSQLWithSession(ctx, sctx, updateSQL, []any{appliedNextArg, objectID}); err != nil {
		return time.Time{}, err
	}
	if clearAppliedNext {
		return time.Time{}, nil
	}
	return appliedNextUTC.In(nextTimeLoc), nil
}

// GetCurrentTSO fetches current cluster TSO from TiDB.
func (*serviceHelper) GetCurrentTSO(_ context.Context, sysSessionPool basic.SessionPool) (uint64, error) {
	se, err := sysSessionPool.Get()
	if err != nil {
		return 0, err
	}
	defer sysSessionPool.Put(se)
	sctx := se.(sessionctx.Context)
	store := sctx.GetStore()
	if store == nil {
		return 0, errors.New("get current tso failed: store is nil")
	}
	ver, err := store.CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return 0, err
	}
	if ver.Ver == 0 {
		return 0, errors.New("get current tso failed: invalid version")
	}
	return ver.Ver, nil
}

const countRefreshHistorySQL = `SELECT COUNT(*), MIN(REFRESH_JOB_ID) FROM mysql.tidb_mview_refresh_hist`
const countLogPurgeHistorySQL = `SELECT COUNT(*), MIN(PURGE_JOB_ID) FROM mysql.tidb_mlog_purge_hist`

func buildMarkRefreshHistoryRunningRowsOrphanedSQL() string {
	return fmt.Sprintf(
		`UPDATE mysql.tidb_mview_refresh_hist FORCE INDEX (idx_refresh_status_start_time)
SET REFRESH_STATUS = '%s',
	REFRESH_END_TIME = IFNULL(REFRESH_END_TIME, NOW(6)),
	REFRESH_DURATION_SEC = IFNULL(REFRESH_DURATION_SEC, CASE WHEN REFRESH_START_TIME IS NULL THEN NULL ELSE TIMESTAMPDIFF(MICROSECOND, REFRESH_START_TIME, NOW(6)) / 1000000.0 END),
	REFRESH_FAILED_REASON = IFNULL(REFRESH_FAILED_REASON, '%s')
WHERE REFRESH_STATUS = 'running'
  AND COALESCE(LAST_HEARTBEAT_TIME, REFRESH_START_TIME) < %%?
ORDER BY REFRESH_JOB_ID
LIMIT %d`,
		mvHistoryOrphanedStatus,
		mvRefreshHistoryOrphanedReason,
		historyGCDeleteBatchSize,
	)
}

func buildMarkLogPurgeHistoryRunningRowsOrphanedSQL() string {
	return fmt.Sprintf(
		`UPDATE mysql.tidb_mlog_purge_hist FORCE INDEX (idx_purge_status_start_time)
SET PURGE_STATUS = '%s',
	PURGE_END_TIME = IFNULL(PURGE_END_TIME, NOW(6)),
	PURGE_DURATION_SEC = IFNULL(PURGE_DURATION_SEC, CASE WHEN PURGE_START_TIME IS NULL THEN NULL ELSE TIMESTAMPDIFF(MICROSECOND, PURGE_START_TIME, NOW(6)) / 1000000.0 END),
	PURGE_FAILED_REASON = IFNULL(PURGE_FAILED_REASON, '%s')
WHERE PURGE_STATUS = 'running'
  AND COALESCE(LAST_HEARTBEAT_TIME, PURGE_START_TIME) < %%?
ORDER BY PURGE_JOB_ID
LIMIT %d`,
		mvHistoryOrphanedStatus,
		mvLogPurgeHistoryOrphanedReason,
		historyGCDeleteBatchSize,
	)
}

func buildDeleteRefreshHistoryByCutoffTSOSQL() string {
	return fmt.Sprintf(
		`DELETE FROM mysql.tidb_mview_refresh_hist WHERE (REFRESH_STATUS IS NULL OR REFRESH_STATUS <> 'running') AND REFRESH_JOB_ID < %%? ORDER BY REFRESH_JOB_ID LIMIT %d`,
		historyGCDeleteBatchSize,
	)
}

func buildDeleteLogPurgeHistoryByCutoffTSOSQL() string {
	return fmt.Sprintf(
		`DELETE FROM mysql.tidb_mlog_purge_hist WHERE (PURGE_STATUS IS NULL OR PURGE_STATUS <> 'running') AND PURGE_JOB_ID < %%? ORDER BY PURGE_JOB_ID LIMIT %d`,
		historyGCDeleteBatchSize,
	)
}

func buildDeleteRefreshHistoryByCountLimitSQL(limit uint64) string {
	return fmt.Sprintf(
		`DELETE FROM mysql.tidb_mview_refresh_hist WHERE (REFRESH_STATUS IS NULL OR REFRESH_STATUS <> 'running') AND REFRESH_JOB_ID >= %%? ORDER BY REFRESH_JOB_ID LIMIT %d`,
		limit,
	)
}

func buildDeleteLogPurgeHistoryByCountLimitSQL(limit uint64) string {
	return fmt.Sprintf(
		`DELETE FROM mysql.tidb_mlog_purge_hist WHERE (PURGE_STATUS IS NULL OR PURGE_STATUS <> 'running') AND PURGE_JOB_ID >= %%? ORDER BY PURGE_JOB_ID LIMIT %d`,
		limit,
	)
}

// PurgeMVHistoryBeforeTSO removes old records from MV history tables.
func (*serviceHelper) PurgeMVHistoryBeforeTSO(
	ctx context.Context,
	sysSessionPool basic.SessionPool,
	currentTSO uint64,
	mviewRefreshRetention time.Duration,
	mlogPurgeRetention time.Duration,
) error {
	markRefreshHistoryRunningRowsOrphanedSQL := buildMarkRefreshHistoryRunningRowsOrphanedSQL()
	markLogPurgeHistoryRunningRowsOrphanedSQL := buildMarkLogPurgeHistoryRunningRowsOrphanedSQL()
	deleteRefreshHistoryByCutoffTSOSQL := buildDeleteRefreshHistoryByCutoffTSOSQL()
	deleteLogPurgeHistoryByCutoffTSOSQL := buildDeleteLogPurgeHistoryByCutoffTSOSQL()

	calcCutoffTSO := func(retention time.Duration) uint64 {
		cutoffTSO := currentTSO
		if retention > 0 {
			cutoffPhysical := max(oracle.ExtractPhysical(currentTSO)-int64(retention/time.Millisecond), 0)
			cutoffTSO = oracle.ComposeTS(cutoffPhysical, 0)
		}
		return cutoffTSO
	}

	se, err := sysSessionPool.Get()
	if err != nil {
		return err
	}
	defer sysSessionPool.Put(se)

	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)

	// History timestamps are DATETIME values in the session time zone.
	// Restricted SQL formats time.Time arguments without a zone offset.
	heartbeatCutoff := oracle.GetTimeFromTS(calcCutoffTSO(mvHistoryHeartbeatTimeout)).In(sctx.GetSessionVars().Location())

	var purgeErrs []error
	if err := reconcileMVHistoryRunningRowsInBatches(ctx, sctx, markRefreshHistoryRunningRowsOrphanedSQL, heartbeatCutoff); err != nil {
		purgeErrs = append(purgeErrs, fmt.Errorf("reconcile stale mview refresh history running rows failed: %w", err))
	}
	if err := purgeMVHistoryByCutoffTSOInBatches(ctx, sctx, deleteRefreshHistoryByCutoffTSOSQL, calcCutoffTSO(mviewRefreshRetention)); err != nil {
		purgeErrs = append(purgeErrs, fmt.Errorf("purge mview refresh history by retention failed: %w", err))
	}
	if err := purgeMVHistoryByCountLimitInBatches(ctx, sctx, countRefreshHistorySQL, buildDeleteRefreshHistoryByCountLimitSQL, defaultMVHistoryGCMaxRecords); err != nil {
		purgeErrs = append(purgeErrs, fmt.Errorf("purge mview refresh history by count limit failed: %w", err))
	}
	if err := reconcileMVHistoryRunningRowsInBatches(ctx, sctx, markLogPurgeHistoryRunningRowsOrphanedSQL, heartbeatCutoff); err != nil {
		purgeErrs = append(purgeErrs, fmt.Errorf("reconcile stale mlog purge history running rows failed: %w", err))
	}
	if err := purgeMVHistoryByCutoffTSOInBatches(ctx, sctx, deleteLogPurgeHistoryByCutoffTSOSQL, calcCutoffTSO(mlogPurgeRetention)); err != nil {
		purgeErrs = append(purgeErrs, fmt.Errorf("purge mlog purge history by retention failed: %w", err))
	}
	if err := purgeMVHistoryByCountLimitInBatches(ctx, sctx, countLogPurgeHistorySQL, buildDeleteLogPurgeHistoryByCountLimitSQL, defaultMVHistoryGCMaxRecords); err != nil {
		purgeErrs = append(purgeErrs, fmt.Errorf("purge mlog purge history by count limit failed: %w", err))
	}
	if len(purgeErrs) > 0 {
		return errors.Join(purgeErrs...)
	}
	return nil
}

func reconcileMVHistoryRunningRowsInBatches(ctx context.Context, sctx sessionctx.Context, sql string, cutoffTime time.Time) error {
	for {
		if _, err := execRCRestrictedSQLWithSession(ctx, sctx, sql, []any{cutoffTime}); err != nil {
			return err
		}
		affectedRows := sctx.GetSessionVars().StmtCtx.AffectedRows()
		if affectedRows < uint64(historyGCDeleteBatchSize) {
			return nil
		}
	}
}

func purgeMVHistoryByCutoffTSOInBatches(ctx context.Context, sctx sessionctx.Context, sql string, cutoffTSO uint64) error {
	for {
		if _, err := execRCRestrictedSQLWithSession(ctx, sctx, sql, []any{cutoffTSO}); err != nil {
			return err
		}
		affectedRows := sctx.GetSessionVars().StmtCtx.AffectedRows()
		if affectedRows < uint64(historyGCDeleteBatchSize) {
			return nil
		}
	}
}

func purgeMVHistoryByCountLimitInBatches(
	ctx context.Context,
	sctx sessionctx.Context,
	countSQL string,
	deleteSQL func(limit uint64) string,
	maxRecords uint64,
) error {
	if maxRecords == 0 {
		return nil
	}
	rows, err := execRCRestrictedSQLWithSession(ctx, sctx, countSQL, nil)
	if err != nil {
		return err
	}
	if len(rows) == 0 || rows[0].IsNull(0) {
		return nil
	}
	totalCount := rows[0].GetInt64(0)
	if totalCount <= 0 || rows[0].IsNull(1) {
		return nil
	}
	totalCountUint := uint64(totalCount)
	if totalCountUint <= maxRecords {
		return nil
	}
	minJobID := rows[0].GetUint64(1)
	remainingDelete := totalCountUint - maxRecords
	for remainingDelete > 0 {
		batchSize := remainingDelete
		if batchSize > uint64(historyGCDeleteBatchSize) {
			batchSize = uint64(historyGCDeleteBatchSize)
		}
		if _, err := execRCRestrictedSQLWithSession(ctx, sctx, deleteSQL(batchSize), []any{minJobID}); err != nil {
			return err
		}
		affectedRows := sctx.GetSessionVars().StmtCtx.AffectedRows()
		if affectedRows == 0 || affectedRows < batchSize {
			return nil
		}
		remainingDelete -= affectedRows
	}
	return nil
}

// RepairPendingMVSchedules processes a page in primary key order. Advance past
// locked or broken rows too, so they cannot starve later pages. The cursor is
// only an optimization. The notifier persists work independently of polling.
func (h *serviceHelper) RepairPendingMVSchedules(ctx context.Context, sysSessionPool basic.SessionPool) error {
	const batchSize = 64
	const sql = `SELECT OBJECT_TYPE, OBJECT_ID, DDL_JOB_ID, SCHEMA_VERSION
FROM mysql.tidb_mvservice_schedule_sync_state
WHERE STATE = 'PENDING' AND (OBJECT_TYPE > %? OR (OBJECT_TYPE = %? AND OBJECT_ID > %?))
ORDER BY OBJECT_TYPE, OBJECT_ID LIMIT %?`
	se, err := sysSessionPool.Get()
	if err != nil {
		return err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)
	rows, err := execRCRestrictedSQLWithSession(ctx, sctx, sql, []any{h.repairAfterType, h.repairAfterType, h.repairAfterID, batchSize})
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		kind, id, jobID := row.GetString(0), row.GetInt64(1), row.GetInt64(2)
		h.repairAfterType, h.repairAfterID = kind, id
		// Do not arm a schedule while its DDL is still synchronizing schemas.
		active, err := execRCRestrictedSQLWithSession(ctx, sctx, "SELECT 1 FROM mysql.tidb_ddl_job WHERE JOB_ID = %?", []any{jobID})
		if err != nil {
			return err
		}
		if len(active) != 0 {
			continue
		}
		err = ddl.RepairMaterializedViewSchedule(ctx, sctx, kind, id, jobID, row.GetInt64(3))
		if err != nil && !storeerr.ErrLockAcquireFailAndNoWaitSet.Equal(err) {
			logutil.BgLogger().Warn("repair materialized view schedule failed",
				zap.Int64("object_id", id), zap.Int64("job_id", jobID), zap.Error(err))
		}
	}
	if len(rows) < batchSize {
		h.repairAfterType, h.repairAfterID = "", 0
	}
	return nil
}

// LoadAllTiDBMVLogPurge loads all scheduled MV log purge tasks from metadata.
func (*serviceHelper) LoadAllTiDBMVLogPurge(ctx context.Context, sysSessionPool basic.SessionPool) (map[int64]*mlogPurgeTask, error) {
	const sql = `SELECT NEXT_PURGE_UNIX_SECONDS, MLOG_ID FROM mysql.tidb_mlog_purge_info WHERE NEXT_PURGE_UNIX_SECONDS IS NOT NULL`
	rows, err := execRCRestrictedSQLWithSessionPool(ctx, sysSessionPool, sql, nil)
	if err != nil {
		return nil, err
	}
	newPending := make(map[int64]*mlogPurgeTask, len(rows))
	for _, row := range rows {
		if row.IsNull(0) || row.IsNull(1) {
			continue
		}
		mlogID := row.GetInt64(1)
		if mlogID <= 0 {
			continue
		}
		nextPurge := mvsUnix(row.GetInt64(0), 0)
		l := &mlogPurgeTask{
			ID:        mlogID,
			nextPurge: nextPurge,
		}
		l.orderTs = l.nextPurge.UnixMilli()
		newPending[mlogID] = l
	}
	return newPending, nil
}

// LoadAllTiDBMVLogAccumulationTasks loads all MV logs that have accumulation alerting enabled.
func (*serviceHelper) LoadAllTiDBMVLogAccumulationTasks(ctx context.Context, sysSessionPool basic.SessionPool) (map[int64]*mlogAccumulationTask, error) {
	const fetchSQL = `SELECT MLOG_ID FROM mysql.tidb_mlog_purge_info`
	se, err := sysSessionPool.Get()
	if err != nil {
		return nil, err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)

	rows, err := execRCRestrictedSQLWithSession(ctx, sctx, fetchSQL, nil)
	if err != nil {
		return nil, err
	}
	tasks := make(map[int64]*mlogAccumulationTask)
	for _, row := range rows {
		if row.IsNull(0) {
			continue
		}
		mlogID := row.GetInt64(0)
		if mlogID <= 0 {
			continue
		}
		schemaName, mlogName, alertRows, enabled, found, err := resolveMVLogAccumulationAlertByID(ctx, sctx, mlogID)
		if err != nil {
			return nil, err
		}
		if !found || !enabled {
			continue
		}
		tasks[mlogID] = &mlogAccumulationTask{
			schemaName: schemaName,
			mlogName:   mlogName,
			alertRows:  alertRows,
		}
	}
	return tasks, nil
}

// LoadTiDBMVLogAccumulationRowCounts loads the current row count for the specified MV log tasks.
func (*serviceHelper) LoadTiDBMVLogAccumulationRowCounts(
	ctx context.Context,
	sysSessionPool basic.SessionPool,
	tasks map[int64]*mlogAccumulationTask,
) (map[int64]uint64, error) {
	const countSQL = `SELECT /*+ read_from_storage(tiflash[%n.%n]) */ COUNT(*) FROM %n.%n`
	if len(tasks) == 0 {
		return map[int64]uint64{}, nil
	}
	se, err := sysSessionPool.Get()
	if err != nil {
		return nil, err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)
	origDistSQLScanConcurrency := sctx.GetSessionVars().DistSQLScanConcurrency()
	sctx.GetSessionVars().SetDistSQLScanConcurrency(1)
	defer sctx.GetSessionVars().SetDistSQLScanConcurrency(origDistSQLScanConcurrency)

	rowCounts := make(map[int64]uint64, len(tasks))
	var countErrs []error
	for mlogID, task := range tasks {
		if task == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			countErrs = append(countErrs, err)
			break
		}
		// Bound each COUNT(*) so one hung MLog cannot pin the scan goroutine
		// and its system session indefinitely.
		queryCtx, cancel := context.WithTimeout(ctx, mvLogAccumulationCountTimeout)
		countRows, err := execRCRestrictedSQLWithSession(queryCtx, sctx, countSQL, []any{
			task.schemaName,
			task.mlogName,
			task.schemaName,
			task.mlogName,
		})
		cancel()
		if err == nil {
			switch {
			case len(countRows) != 1:
				err = fmt.Errorf("unexpected COUNT(*) result length for mvlog accumulation: %d", len(countRows))
			case countRows[0].IsNull(0):
				err = errors.New("unexpected NULL COUNT(*) result for mvlog accumulation")
			case countRows[0].GetInt64(0) < 0:
				err = fmt.Errorf("unexpected negative COUNT(*) result for mvlog accumulation: %d", countRows[0].GetInt64(0))
			default:
				rowCounts[mlogID] = uint64(countRows[0].GetInt64(0))
			}
		}
		if err != nil {
			if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
				continue
			}
			// One failing MLog must not abort counting for the remaining
			// healthy MLogs; report the partial result with the error.
			logutil.BgLogger().Warn(
				"mv service: failed to count mvlog accumulation rows, skipping this mvlog",
				zap.Int64("mvlog_id", mlogID),
				zap.String("schema", task.schemaName),
				zap.String("mvlog", task.mlogName),
				zap.Error(err),
			)
			countErrs = append(countErrs, err)
		}
	}
	if len(countErrs) > 0 {
		return rowCounts, fmt.Errorf(
			"failed to count %d of %d mvlogs for accumulation alerting: %w",
			len(countErrs), len(tasks), errors.Join(countErrs...))
	}
	return rowCounts, nil
}

func (h *serviceHelper) getStatsHandle() (StatsHandle, error) {
	if h == nil || h.statsHandleGetter == nil {
		return nil, errors.New("mv service stats handle getter is nil")
	}
	statsHandle := h.statsHandleGetter()
	if statsHandle == nil {
		return nil, errors.New("mv service stats handle is nil")
	}
	return statsHandle, nil
}

func (*serviceHelper) readMLogAutoAnalyzeRatio(ctx context.Context, sctx sessionctx.Context) float64 {
	ratioText, ok := getGlobalSystemVarBestEffort(ctx, sctx.GetSessionVars(), vardef.TiDBMLogAutoAnalyzeRatio)
	if !ok {
		ratioText = strconv.FormatFloat(vardef.DefMLogAutoAnalyzeRatio, 'f', -1, 64)
	}
	ratio, err := strconv.ParseFloat(ratioText, 64)
	if err != nil {
		logutil.BgLogger().Warn(
			"mv service: failed to parse mlog auto analyze ratio, fallback to default",
			zap.String("var", vardef.TiDBMLogAutoAnalyzeRatio),
			zap.String("value", ratioText),
			zap.Error(err),
		)
		return vardef.DefMLogAutoAnalyzeRatio
	}
	return max(ratio, 0)
}

func needAnalyzeMLog(statsTbl *statistics.Table, ratio float64) (bool, string) {
	if statsTbl == nil || statsTbl.Pseudo || statsTbl.RealtimeCount < statistics.AutoAnalyzeMinCnt {
		return false, ""
	}
	if !statsTbl.IsAnalyzed() {
		return true, "mlog unanalyzed"
	}
	if ratio == 0 {
		return false, ""
	}
	tblCnt := float64(statsTbl.RealtimeCount)
	if histCnt := statsTbl.GetAnalyzeRowCount(); histCnt > 0 {
		tblCnt = histCnt
	}
	if tblCnt <= 0 {
		return false, ""
	}
	if float64(statsTbl.ModifyCount)/tblCnt <= ratio {
		return false, ""
	}
	return true, fmt.Sprintf("too many mlog modifications(%v/%v>%v)", statsTbl.ModifyCount, tblCnt, ratio)
}

func (h *serviceHelper) mlogAnalyzeStopped(ctx context.Context) bool {
	return ctx.Err() != nil || !vardef.RunAutoAnalyze.Load() ||
		(h.isAutoAnalyzeStopped != nil && h.isAutoAnalyzeStopped())
}

func (h *serviceHelper) canAnalyzeMLog(ctx context.Context, sctx sessionctx.Context) bool {
	if h.mlogAnalyzeStopped(ctx) {
		return false
	}
	parameters := statsautoanalyzeexec.GetAutoAnalyzeParameters(sctx)
	start, end, err := statsautoanalyzeexec.ParseAutoAnalysisWindow(
		parameters[vardef.TiDBAutoAnalyzeStartTime],
		parameters[vardef.TiDBAutoAnalyzeEndTime],
	)
	if err != nil {
		logutil.BgLogger().Warn("mv service: failed to parse mlog auto analyze window", zap.Error(err))
		return false
	}
	return timeutil.WithinDayTimePeriod(start, end, mvsNow()) && !h.mlogAnalyzeStopped(ctx)
}

// LoadAllTiDBMVLogAnalyzeTasks loads MV logs that currently need analyze.
func (h *serviceHelper) LoadAllTiDBMVLogAnalyzeTasks(ctx context.Context, sysSessionPool basic.SessionPool) (map[int64]*mlogAnalyzeTask, error) {
	const fetchSQL = `SELECT MLOG_ID FROM mysql.tidb_mlog_purge_info`
	if h.mlogAnalyzeStopped(ctx) {
		return nil, nil
	}
	statsHandle, err := h.getStatsHandle()
	if err != nil {
		return nil, err
	}
	se, err := sysSessionPool.Get()
	if err != nil {
		return nil, err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)

	if !h.canAnalyzeMLog(ctx, sctx) {
		return nil, nil
	}
	lockedTables, err := lockstats.QueryLockedTables(ctx, sctx)
	if err != nil {
		return nil, err
	}
	rows, err := execRCRestrictedSQLWithSession(ctx, sctx, fetchSQL, nil)
	if err != nil {
		return nil, err
	}
	ratio := h.readMLogAutoAnalyzeRatio(ctx, sctx)
	tasks := make(map[int64]*mlogAnalyzeTask)
	for _, row := range rows {
		if row.IsNull(0) {
			continue
		}
		mlogID := row.GetInt64(0)
		if mlogID <= 0 {
			continue
		}
		if _, locked := lockedTables[mlogID]; locked {
			continue
		}
		schemaName, mlogName, found, err := resolveMVLogIdentityByID(ctx, sctx, mlogID)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		statsTbl, found := statsHandle.GetNonPseudoPhysicalTableStats(mlogID)
		if !found {
			continue
		}
		needAnalyze, reason := needAnalyzeMLog(statsTbl, ratio)
		if !needAnalyze {
			continue
		}
		tasks[mlogID] = &mlogAnalyzeTask{
			schemaName: schemaName,
			mlogName:   mlogName,
			reason:     reason,
			ratio:      ratio,
		}
	}
	return tasks, nil
}

// AnalyzeMVLog runs analyze for the specified MV log table once.
func (h *serviceHelper) AnalyzeMVLog(ctx context.Context, sysSessionPool basic.SessionPool, mlogID int64) error {
	const analyzeMLogSQL = `ANALYZE TABLE %n.%n`
	if h.mlogAnalyzeStopped(ctx) {
		return nil
	}
	statsHandle, err := h.getStatsHandle()
	if err != nil {
		return err
	}
	if h.sysProcTracker == nil {
		return errors.New("mv service sys process tracker is nil")
	}
	se, err := sysSessionPool.Get()
	if err != nil {
		return err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)
	restoreStatsVars, err := statsutil.UpdateSCtxVarsForStats(sctx)
	if err != nil {
		return err
	}
	defer restoreStatsVars()

	schemaName, mlogName, found, err := resolveMVLogIdentityByID(ctx, sctx, mlogID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	lockedTables, err := lockstats.QueryLockedTables(ctx, sctx)
	if err != nil {
		return err
	}
	if _, locked := lockedTables[mlogID]; locked {
		return nil
	}
	// A task may have waited in the executor queue or for a pooled session.
	// Recheck current eligibility and controls before starting another ANALYZE.
	ratio := h.readMLogAutoAnalyzeRatio(ctx, sctx)
	statsTbl, found := statsHandle.GetNonPseudoPhysicalTableStats(mlogID)
	if !found {
		return nil
	}
	if needAnalyze, _ := needAnalyzeMLog(statsTbl, ratio); !needAnalyze {
		return nil
	}
	if !h.canAnalyzeMLog(ctx, sctx) {
		return nil
	}
	tableStatsVer := sctx.GetSessionVars().AnalyzeVersion
	needVersionRewriteWarn := !statistics.AnalyzeVersionMatchesForTableStats(statsTbl, tableStatsVer)
	_, _, err = statsautoanalyzeexec.RunAnalyzeStmt(
		sctx,
		statsHandle.ProcIDs(),
		h.sysProcTracker,
		tableStatsVer,
		needVersionRewriteWarn,
		analyzeMLogSQL,
		schemaName,
		mlogName,
	)
	return err
}

// LoadAllTiDBMVRefresh loads scheduled refreshes, including persisted alert state only for alert scans.
func (*serviceHelper) LoadAllTiDBMVRefresh(ctx context.Context, sysSessionPool basic.SessionPool, loadAlerts bool) (map[int64]*mviewTask, error) {
	sql := `SELECT NEXT_REFRESH_UNIX_SECONDS, MVIEW_ID, LAST_SUCCESS_READ_TSO FROM mysql.tidb_mview_refresh_info WHERE NEXT_REFRESH_UNIX_SECONDS IS NOT NULL`
	if loadAlerts {
		sql = `SELECT i.NEXT_REFRESH_UNIX_SECONDS, i.MVIEW_ID, i.LAST_SUCCESS_READ_TSO, a.ALERT_LEVEL, a.LAST_SUCCESS_SNAPSHOT_TIME
FROM mysql.tidb_mview_refresh_info AS i
LEFT JOIN mysql.tidb_mview_refresh_alert AS a ON a.MVIEW_ID = i.MVIEW_ID
WHERE i.NEXT_REFRESH_UNIX_SECONDS IS NOT NULL`
	}
	se, err := sysSessionPool.Get()
	if err != nil {
		return nil, err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	sctx := se.(sessionctx.Context)
	rows, err := execRCRestrictedSQLWithSession(ctx, sctx, sql, nil)
	if err != nil {
		return nil, err
	}
	newPending := make(map[int64]*mviewTask, len(rows))
	for _, row := range rows {
		if row.IsNull(0) || row.IsNull(1) {
			continue
		}
		mviewID := row.GetInt64(1)
		if mviewID <= 0 {
			continue
		}
		nextRefresh := mvsUnix(row.GetInt64(0), 0)
		var lastSuccessReadTSO uint64
		var lastSuccessTime time.Time
		if !row.IsNull(2) {
			tso := row.GetUint64(2)
			if tso > 0 {
				lastSuccessReadTSO = tso
				lastSuccessTime = mvsUnixMilli(oracle.ExtractPhysical(lastSuccessReadTSO))
			}
		}
		m := &mviewTask{
			ID:                 mviewID,
			nextRefresh:        nextRefresh,
			lastSuccessReadTSO: lastSuccessReadTSO,
			lastSuccessTime:    lastSuccessTime,
		}
		if loadAlerts {
			if !row.IsNull(3) {
				m.persistedAlertLevel = row.GetString(3)
			}
			if !row.IsNull(4) && !lastSuccessTime.IsZero() {
				m.persistedAlertSnapshotMatches = row.GetTime(4).CoreTime() == types.FromGoTime(lastSuccessTime)
			}
		}
		schemaName, mviewName, alertWarningSec, alertOverdueSec, found, resolveErr := resolveMVIdentityByID(ctx, sctx, mviewID)
		if resolveErr == nil && found {
			m.schemaName = schemaName
			m.mviewName = mviewName
			m.alertWarningSec = alertWarningSec
			m.alertOverdueSec = alertOverdueSec
		} else {
			m.metadataUnresolved = true
		}
		m.orderTs = m.nextRefresh.UnixMilli()
		newPending[mviewID] = m
	}
	return newPending, nil
}

// execRCRestrictedSQLWithSessionPool executes restricted SQL with a borrowed session.
func execRCRestrictedSQLWithSessionPool(ctx context.Context, sysSessionPool basic.SessionPool, sql string, params []any) ([]chunk.Row, error) {
	se, err := sysSessionPool.Get()
	if err != nil {
		logutil.BgLogger().Warn(
			"get system session for restricted SQL failed",
			zap.String("sql", sql),
			zap.Int("param_count", len(params)),
			zap.Error(err),
		)
		return nil, err
	}
	defer sysSessionPool.Put(se)
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnMViewMaintenance)
	return execRCRestrictedSQLWithSession(ctx, se.(sessionctx.Context), sql, params)
}

// execRCRestrictedSQLWithSession executes SQL through the restricted SQL executor.
func execRCRestrictedSQLWithSession(ctx context.Context, sctx sessionctx.Context, sql string, params []any) ([]chunk.Row, error) {
	r, err := execRestrictedSQLWithSession(ctx, sctx, sql, params)
	if err != nil {
		logutil.BgLogger().Warn(
			"execute restricted SQL failed",
			zap.String("sql", sql),
			zap.Int("param_count", len(params)),
			zap.NamedError("context_error", ctx.Err()),
			zap.Error(err),
		)
	}
	return r, err
}

func execRestrictedSQLWithSession(ctx context.Context, sctx sessionctx.Context, sql string, params []any) ([]chunk.Row, error) {
	r, _, err := sctx.GetRestrictedSQLExecutor().ExecRestrictedSQL(
		ctx,
		[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession},
		sql,
		params...,
	)
	return r, err
}

// RegisterMVService constructs MVService and registers a local DDL handler for
// MV-related DDL events.
// The stats owner calls onDDLHandled for events that trigger a metadata reload.
// Callers may use it to notify other TiDB nodes.
// isAutoAnalyzeStopped prevents queued analysis from starting during domain shutdown.
func RegisterMVService(
	ctx context.Context,
	registerHandler func(notifier.HandlerID, notifier.SchemaChangeHandler),
	se basic.SessionPool,
	statsHandleGetter func() StatsHandle,
	sysProcTracker sysproctrack.Tracker,
	isAutoAnalyzeStopped func() bool,
	onDDLHandled func(),
) *MVService {
	if registerHandler == nil || se == nil || onDDLHandled == nil {
		return nil
	}

	cfg := DefaultMVServiceConfig()
	cfg.TaskBackpressure = TaskBackpressureConfig{
		CPUThreshold: defaultBackpressureCPUThreshold,
		MemThreshold: defaultBackpressureMemThreshold,
		Delay:        defaultTaskBackpressureDelay,
	}
	helper := newServiceHelper(statsHandleGetter, sysProcTracker)
	helper.isAutoAnalyzeStopped = isAutoAnalyzeStopped
	mvService := NewMVService(ctx, se, helper, cfg)
	mvService.NotifyDDLChange() // Trigger one startup refresh so in-memory state catches up with metadata.

	// The notifier callback runs on the stats owner only.
	// Other nodes should be notified through the domain-side registry path.
	registerHandler(notifier.MVServiceHandlerID, func(ctx context.Context, sctx sessionctx.Context, event *notifier.SchemaChangeEvent) error {
		if event != nil && event.GetType() == meta.ActionDropSchema {
			return ddl.HandleMVScheduleEvent(ctx, sctx, event)
		}
		if !shouldHandleMVDDLEvent(event) {
			return nil
		}
		if err := ddl.HandleMVScheduleEvent(ctx, sctx, event); err != nil {
			return err
		}
		onDDLHandled()
		return nil
	})

	return mvService
}

func shouldHandleMVDDLEvent(event *notifier.SchemaChangeEvent) bool {
	if event == nil {
		return false
	}

	switch event.GetType() {
	case meta.ActionCreateTable:
		tbl := event.GetCreateTableInfo()
		return hasMVRelatedTableInfo(tbl)
	case meta.ActionDropTable:
		dropped := event.GetDropTableInfo()
		return hasMVRelatedTableInfo(dropped)
	case meta.ActionAlterMaterializedViewRefresh, meta.ActionAlterMaterializedViewAttributes, meta.ActionAlterMaterializedViewLogPurge, meta.ActionMViewRefreshOutOfPlaceCutover:
		return true
	default:
		// For other DDL types, rely on the periodic metadata refresh.
		return false
	}
}

func hasMVRelatedTableInfo(tbl *meta.TableInfo) bool {
	if tbl == nil {
		return false
	}
	return tbl.MaterializedView != nil || tbl.MaterializedViewLog != nil
}
