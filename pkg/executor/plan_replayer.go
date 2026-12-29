// Copyright 2021 PingCAP, Inc.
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

package executor

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/extstore"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/statistics/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/config"
	"github.com/pingcap/tidb/pkg/util/logutil"
	parserutil "github.com/pingcap/tidb/pkg/util/parser"
	"github.com/pingcap/tidb/pkg/util/replayer"
	"go.uber.org/zap"
)

var _ exec.Executor = &PlanReplayerExec{}
var _ exec.Executor = &PlanReplayerLoadExec{}

func init() {
	plannercore.LoadPlanReplayerForExplainExplore = loadPlanReplayerForExplainExplore
}

// PlanReplayerExec represents a plan replayer executor.
type PlanReplayerExec struct {
	exec.BaseExecutor
	CaptureInfo *PlanReplayerCaptureInfo
	DumpInfo    *PlanReplayerDumpInfo
	endFlag     bool
}

// PlanReplayerCaptureInfo indicates capture info
type PlanReplayerCaptureInfo struct {
	SQLDigest  string
	PlanDigest string
	Remove     bool
}

// PlanReplayerDumpInfo indicates dump info
type PlanReplayerDumpInfo struct {
	ExecStmts         []ast.StmtNode
	Analyze           bool
	HistoricalStatsTS uint64
	StartTS           uint64
	Path              string
	File              io.WriteCloser
	FileName          string
	ctx               sessionctx.Context
}

// Next implements the Executor Next interface.
func (e *PlanReplayerExec) Next(ctx context.Context, req *chunk.Chunk) (err error) {
	req.GrowAndReset(e.MaxChunkSize())
	if e.endFlag {
		return nil
	}
	if e.CaptureInfo != nil {
		if e.CaptureInfo.Remove {
			return e.removeCaptureTask(ctx)
		}
		return e.registerCaptureTask(ctx)
	}
	err = e.createFile(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil && e.DumpInfo != nil && e.DumpInfo.File != nil {
			_ = e.DumpInfo.File.Close()
			e.DumpInfo.File = nil
		}
	}()
	// Note:
	// For the dumping for SQL file case (len(e.DumpInfo.Path) > 0), the DumpInfo.dump() is called in
	// handleFileTransInConn(), which is after TxnManager.OnTxnEnd(), where we can't access the TxnManager anymore.
	// So we must fetch the startTS now.
	startTS, err := sessiontxn.GetTxnManager(e.Ctx()).GetStmtReadTS()
	if err != nil {
		return err
	}
	e.DumpInfo.StartTS = startTS
	if len(e.DumpInfo.Path) > 0 {
		err = e.prepare()
		if err != nil {
			return err
		}
		// As we can only read file from handleSpecialQuery, thus we store the file token in the session var during `dump`
		// and return nil here.
		e.endFlag = true
		return nil
	}
	if e.DumpInfo.ExecStmts == nil {
		return errors.New("plan replayer: sql is empty")
	}
	err = e.DumpInfo.dump(ctx)
	if err != nil {
		return err
	}
	appendPlanReplayerDumpResult(req, e.Ctx().GetSessionVars().LastPlanReplayerToken)
	e.endFlag = true
	return nil
}

// appendPlanReplayerDumpResult renders the `PLAN REPLAYER DUMP` result as Item/Value rows.
// When the token is a presigned download URL (remote object storage on TiDB Cloud), the result
// carries usage guidance plus the URL's validity window; otherwise it is the raw file token used
// to fetch the dump from local storage.
func appendPlanReplayerDumpResult(req *chunk.Chunk, token string) {
	if isPlanReplayerDownloadURL(token) {
		rows := [][2]string{
			{"Download URL", token},
			{"Expires in", domain.PlanReplayerPresignExpire.String()},
			{"Browser", "Open the Download URL directly before it expires"},
			{"curl", fmt.Sprintf("curl -L '%s' -o plan_replayer.zip", token)},
			{"Note", "If the URL expires, rerun PLAN REPLAYER DUMP to get a new one"},
		}
		for _, row := range rows {
			req.AppendString(0, row[0])
			req.AppendString(1, row[1])
		}
		return
	}
	req.AppendString(0, "File token")
	req.AppendString(1, token)
}

// isPlanReplayerDownloadURL reports whether token is a presigned download URL rather than a local
// file token. Local/in-memory storage backends return a bare file name from PresignFile, so an
// http(s) scheme with a host is what distinguishes a real download URL.
func isPlanReplayerDownloadURL(token string) bool {
	u, err := url.Parse(token)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func (e *PlanReplayerExec) removeCaptureTask(ctx context.Context) error {
	ctx1 := kv.WithInternalSourceType(ctx, kv.InternalTxnStatsForegroundPriority)
	exec := e.Ctx().GetRestrictedSQLExecutor()
	_, _, err := exec.ExecRestrictedSQL(ctx1, nil, fmt.Sprintf("delete from mysql.plan_replayer_task where sql_digest = '%s' and plan_digest = '%s'",
		e.CaptureInfo.SQLDigest, e.CaptureInfo.PlanDigest))
	if err != nil {
		logutil.BgLogger().Warn("remove mysql.plan_replayer_status record failed",
			zap.Error(err))
		return err
	}
	err = domain.GetDomain(e.Ctx()).GetPlanReplayerHandle().CollectPlanReplayerTask()
	if err != nil {
		logutil.BgLogger().Warn("collect task failed", zap.Error(err))
	}
	logutil.BgLogger().Info("collect plan replayer task success")
	e.endFlag = true
	return nil
}

func (e *PlanReplayerExec) registerCaptureTask(ctx context.Context) error {
	ctx1 := kv.WithInternalSourceType(ctx, kv.InternalTxnStatsForegroundPriority)
	exists, err := domain.CheckPlanReplayerTaskExists(ctx1, e.Ctx(), e.CaptureInfo.SQLDigest, e.CaptureInfo.PlanDigest)
	if err != nil {
		return err
	}
	if exists {
		return errors.New("plan replayer capture task already exists")
	}
	exec := e.Ctx().GetRestrictedSQLExecutor()
	_, _, err = exec.ExecRestrictedSQL(ctx1, nil, fmt.Sprintf("insert into mysql.plan_replayer_task (sql_digest, plan_digest) values ('%s','%s')",
		e.CaptureInfo.SQLDigest, e.CaptureInfo.PlanDigest))
	if err != nil {
		logutil.BgLogger().Warn("insert mysql.plan_replayer_status record failed",
			zap.Error(err))
		return err
	}
	err = domain.GetDomain(e.Ctx()).GetPlanReplayerHandle().CollectPlanReplayerTask()
	if err != nil {
		logutil.BgLogger().Warn("collect task failed", zap.Error(err))
	}
	logutil.BgLogger().Info("collect plan replayer task success")
	e.endFlag = true
	return nil
}

func (e *PlanReplayerExec) createFile(ctx context.Context) error {
	storage, err := extstore.GetGlobalExtStorage(ctx)
	if err != nil {
		return err
	}
	e.DumpInfo.File, e.DumpInfo.FileName, err = replayer.GeneratePlanReplayerFile(ctx, storage, false, false, false)
	if err != nil {
		return err
	}
	return nil
}

func (e *PlanReplayerDumpInfo) dump(ctx context.Context) (err error) {
	fileName := e.FileName
	zf := e.File
	task := &domain.PlanReplayerDumpTask{
		StartTS:           e.StartTS,
		FileName:          fileName,
		Zf:                zf,
		SessionVars:       e.ctx.GetSessionVars(),
		TblStats:          nil,
		ExecStmts:         e.ExecStmts,
		Analyze:           e.Analyze,
		HistoricalStatsTS: e.HistoricalStatsTS,
	}
	err = domain.DumpPlanReplayerInfo(ctx, e.ctx, task)
	if err != nil {
		return err
	}
	token := e.FileName
	if task.PresignedURL != "" {
		token = task.PresignedURL
	}
	e.ctx.GetSessionVars().LastPlanReplayerToken = token
	return nil
}

func (e *PlanReplayerExec) prepare() error {
	val := e.Ctx().Value(PlanReplayerDumpVarKey)
	if val != nil {
		e.Ctx().SetValue(PlanReplayerDumpVarKey, nil)
		return errors.New("plan replayer: previous plan replayer dump option isn't closed normally, please try again")
	}
	e.Ctx().SetValue(PlanReplayerDumpVarKey, e.DumpInfo)
	return nil
}

// DumpSQLsFromFile dumps plan replayer results for sqls from file
func (e *PlanReplayerDumpInfo) DumpSQLsFromFile(ctx context.Context, b []byte) error {
	sqls := strings.Split(string(b), ";")
	e.ExecStmts = make([]ast.StmtNode, 0)
	for _, sql := range sqls {
		s := strings.Trim(sql, "\n")
		if len(s) < 1 {
			continue
		}
		node, err := e.ctx.GetRestrictedSQLExecutor().ParseWithParams(ctx, s)
		if err != nil {
			return fmt.Errorf("parse sql error, sql:%v, err:%v", s, err)
		}
		e.ExecStmts = append(e.ExecStmts, node)
	}
	return e.dump(ctx)
}

// PlanReplayerLoadExec represents a plan replayer load executor.
type PlanReplayerLoadExec struct {
	exec.BaseExecutor
	info *PlanReplayerLoadInfo
}

// PlanReplayerLoadInfo contains file path and session context.
type PlanReplayerLoadInfo struct {
	Path string
	Ctx  sessionctx.Context
}

type planReplayerDumpKeyType int

func (planReplayerDumpKeyType) String() string {
	return "plan_replayer_dump_var"
}

type planReplayerLoadKeyType int

func (planReplayerLoadKeyType) String() string {
	return "plan_replayer_load_var"
}

// PlanReplayerLoadVarKey is a variable key for plan replayer load.
const PlanReplayerLoadVarKey planReplayerLoadKeyType = 0

// PlanReplayerDumpVarKey is a variable key for plan replayer dump.
const PlanReplayerDumpVarKey planReplayerDumpKeyType = 1

// FileTransInConnHandler handles a session value that needs server-side local
// file transfer before statement completion.
type FileTransInConnHandler func(context.Context, any, func(context.Context, string) ([]byte, error)) error

// FileTransInConnHandlers contains the no-result statements whose payloads
// require the server connection layer to finish local file transfer.
var FileTransInConnHandlers = map[fmt.Stringer]FileTransInConnHandler{
	LoadStatsVarKey:        handleLoadStats,
	PlanReplayerLoadVarKey: handlePlanReplayerLoad,
}

func handleLoadStats(ctx context.Context, value any, readFile func(context.Context, string) ([]byte, error)) error {
	loadStatsInfo, ok := value.(*LoadStatsInfo)
	if !ok || loadStatsInfo == nil {
		return errors.New("load stats: info is empty")
	}
	data, err := readFile(ctx, loadStatsInfo.Path)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	return loadStatsInfo.Update(data)
}

func handlePlanReplayerLoad(ctx context.Context, value any, readFile func(context.Context, string) ([]byte, error)) error {
	planReplayerLoadInfo, ok := value.(*PlanReplayerLoadInfo)
	if !ok || planReplayerLoadInfo == nil {
		return errors.New("plan replayer load: info is empty")
	}
	data, err := readFile(ctx, planReplayerLoadInfo.Path)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	return planReplayerLoadInfo.Update(data)
}

// Next implements the Executor Next interface.
func (e *PlanReplayerLoadExec) Next(_ context.Context, req *chunk.Chunk) error {
	req.GrowAndReset(e.MaxChunkSize())
	if len(e.info.Path) == 0 {
		return errors.New("plan replayer: file path is empty")
	}
	val := e.Ctx().Value(PlanReplayerLoadVarKey)
	if val != nil {
		e.Ctx().SetValue(PlanReplayerLoadVarKey, nil)
		return errors.New("plan replayer: previous plan replayer load option isn't closed normally, please try again")
	}
	e.Ctx().SetValue(PlanReplayerLoadVarKey, e.info)
	return nil
}

func loadPlanReplayerForExplainExplore(ctx sessionctx.Context, path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("plan replayer: file path is empty")
	}

	// #nosec G304 -- EXPLAIN EXPLORE REPLAYER intentionally reads the user-specified replayer file.
	data, err := os.ReadFile(path)
	if err != nil {
		return "", errors.AddStack(err)
	}

	targetSQL, err := extractPlanReplayerTargetSQL(data)
	if err != nil {
		return "", err
	}
	err = (&PlanReplayerLoadInfo{
		Path: path,
		Ctx:  ctx,
	}).Update(data)
	if err != nil {
		return "", err
	}
	return targetSQL, nil
}

func extractPlanReplayerTargetSQL(data []byte) (string, error) {
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return "", errors.AddStack(err)
	}
	for _, zipFile := range z.File {
		if zipFile.Name != "sql/sql0.sql" || !zipFile.Mode().IsRegular() {
			continue
		}
		r, err := zipFile.Open()
		if err != nil {
			return "", errors.AddStack(err)
		}
		buf := new(bytes.Buffer)
		_, readErr := buf.ReadFrom(r)
		closeErr := r.Close()
		if readErr != nil {
			return "", errors.AddStack(readErr)
		}
		if closeErr != nil {
			return "", errors.AddStack(closeErr)
		}
		targetSQL := strings.TrimSpace(buf.String())
		if targetSQL == "" {
			return "", errors.New("plan replayer: target SQL is empty")
		}
		return targetSQL, nil
	}
	return "", errors.New("plan replayer: target SQL file sql/sql0.sql not found")
}

func loadSetTiFlashReplica(ctx sessionctx.Context, z *zip.Reader) error {
	for _, zipFile := range z.File {
		if strings.Compare(zipFile.Name, domain.PlanReplayerTiFlashReplicasFile) == 0 {
			v, err := zipFile.Open()
			if err != nil {
				return errors.AddStack(err)
			}
			//nolint: errcheck,all_revive,revive
			defer v.Close()
			buf := new(bytes.Buffer)
			_, err = buf.ReadFrom(v)
			if err != nil {
				return errors.AddStack(err)
			}
			rows := strings.Split(buf.String(), "\n")
			for _, row := range rows {
				if len(row) < 1 {
					continue
				}
				r := strings.Split(row, "\t")
				if len(r) < 3 {
					logutil.BgLogger().Debug("plan replayer: skip error",
						zap.Error(errors.New("setting tiflash replicas failed")))
					continue
				}
				dbName := r[0]
				tableName := r[1]
				replicaCount := strings.TrimSpace(r[2])
				c := context.Background()
				sql := fmt.Sprintf("alter table %s.%s set tiflash replica %s", dbName, tableName, replicaCount)
				_, err = ctx.GetSQLExecutor().Execute(c, sql)
				if err != nil && isNoTiFlashStoreErr(err) {
					// Without TiFlash stores, use one hypothetical replica so the
					// optimizer can still reproduce TiFlash access paths.
					sql = fmt.Sprintf("alter table %s.%s set hypo tiflash replica 1", dbName, tableName)
					_, err = ctx.GetSQLExecutor().Execute(c, sql)
				}
				logutil.BgLogger().Debug("plan replayer: skip error", zap.Error(err))
			}
		}
	}
	return nil
}

func isNoTiFlashStoreErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "total tiflash server count: 0")
}

func loadAllBindings(ctx sessionctx.Context, z *zip.Reader, databaseSets map[string]struct{}) error {
	for _, f := range z.File {
		if strings.Compare(f.Name, domain.PlanReplayerSessionBindingFile) == 0 {
			err := loadBindings(ctx, f, databaseSets, true)
			if err != nil {
				return err
			}
		} else if strings.Compare(f.Name, domain.PlanReplayerGlobalBindingFile) == 0 {
			err := loadBindings(ctx, f, databaseSets, false)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func loadBindings(ctx sessionctx.Context, f *zip.File, databaseSets map[string]struct{}, isSession bool) error {
	r, err := f.Open()
	if err != nil {
		return errors.AddStack(err)
	}
	//nolint: errcheck
	defer r.Close()
	buf := new(bytes.Buffer)
	_, err = buf.ReadFrom(r)
	if err != nil {
		return errors.AddStack(err)
	}
	if len(buf.String()) < 1 {
		return nil
	}
	bindings := strings.Split(buf.String(), "\n")
	// The original SQL in our bind info is actually normalized SQL, which cannot be executed directly. This is
	// especially true for function names that are not defined as keywords, such as count and ifnull. These will be
	// treated as strings and used to calculate the digest. Therefore, the original SQL cannot be directly used to
	// construct the create binding. As a result, we have to use `CREATE BINDING USING <bind sql>` to create the binding.
	for _, binding := range bindings {
		cols := strings.Split(binding, "\t")
		if len(cols) < 3 {
			continue
		}
		bindingSQL := cols[1]
		defaultDB := cols[2]
		enabled := cols[3]
		if _, ok := databaseSets[defaultDB]; defaultDB != "" && !ok {
			// defaultDB is empty means it's a universal binding, which doesn't need to check databaseSets
			continue
		}
		if strings.Compare(enabled, "enabled") == 0 {
			sql := fmt.Sprintf("CREATE %s BINDING USING %s", func() string {
				if isSession {
					return "SESSION"
				}
				return "GLOBAL"
			}(), bindingSQL)
			c := context.Background()
			_, err = ctx.GetSQLExecutor().Execute(c, sql)
			if err != nil {
				logutil.BgLogger().Warn("load bindings failed", zap.Error(err), zap.String("sql", sql))
			}
		}
	}
	return nil
}

func loadVariables(ctx sessionctx.Context, z *zip.Reader) (deniedVars []string, err error) {
	// Do not change a variable that SET rejects for this user.
	canSet := func(sysVar *variable.SysVar) bool {
		return !infoschema.SysVarHiddenForSem(ctx, sysVar.Name) &&
			checkSetSysVarPrivilege(ctx, sysVar.Name, sysVar, false) == nil
	}
	var unLoadVars []string
	for _, zipFile := range z.File {
		if strings.Compare(zipFile.Name, domain.PlanReplayerVariablesFile) == 0 {
			v, err := zipFile.Open()
			if err != nil {
				return nil, errors.AddStack(err)
			}
			//nolint: errcheck,all_revive,revive
			defer v.Close()
			unLoadVars, deniedVars, err = config.LoadConfigForPlanReplayerLoad(ctx, v, canSet)
			if err != nil {
				return nil, errors.AddStack(err)
			}
		}
	}
	if len(unLoadVars) > 0 {
		ctx.GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf("variables set failed:%s", strings.Join(unLoadVars, ",")))
	}
	return deniedVars, nil
}

// Plan replayer loads recorded statistics for troubleshooting/reproduction.
// Auto-analyze can run right after restore and overwrite those stats, which
// makes the restored environment drift from the captured one.
func disableAutoAnalyzeForPlanReplayerLoad(ctx sessionctx.Context) error {
	return errors.AddStack(ctx.GetSessionVars().GlobalVarsAccessor.SetGlobalSysVar(
		context.Background(),
		vardef.TiDBEnableAutoAnalyze,
		vardef.Off,
	))
}

// createSchemaAndItems creates schema and tables or views
func createSchemaAndItems(ctx sessionctx.Context, f *zip.File) error {
	r, err := f.Open()
	if err != nil {
		return errors.AddStack(err)
	}
	//nolint: errcheck
	defer r.Close()
	buf := new(bytes.Buffer)
	_, err = buf.ReadFrom(r)
	if err != nil {
		return errors.AddStack(err)
	}
	originText := buf.String()
	c := context.Background()
	p := parserutil.GetParser()
	defer parserutil.DestroyParser(p)
	vars := ctx.GetSessionVars()
	p.SetSQLMode(vars.SQLMode)
	p.SetParserConfig(vars.BuildParserConfig())
	stmts, _, err := p.ParseSQL(originText, vars.GetParseParams()...)
	if err != nil {
		return errors.AddStack(err)
	}
	if len(stmts) == 0 {
		return errors.New("plan replayer: empty schema file")
	}
	for i, stmt := range stmts {
		sqlText := stmt.Text()
		if len(strings.TrimSpace(sqlText)) == 0 {
			continue
		}
		if i == 0 {
			// create database if not exists
			_, err = ctx.GetSQLExecutor().Execute(c, sqlText)
			logutil.BgLogger().Debug("plan replayer: skip error", zap.Error(err))
			continue
		}
		_, err = ctx.GetSQLExecutor().Execute(c, sqlText)
		if err != nil {
			if infoschema.ErrTableExists.Equal(err) {
				logutil.BgLogger().Debug("plan replayer: skip existing schema item", zap.Error(err))
				continue
			}
			return err
		}
	}
	return nil
}

func loadStats(ctx sessionctx.Context, f *zip.File) error {
	jsonTbl := &util.JSONTable{}
	r, err := f.Open()
	if err != nil {
		return errors.AddStack(err)
	}
	//nolint: errcheck
	defer r.Close()
	buf := new(bytes.Buffer)
	_, err = buf.ReadFrom(r)
	if err != nil {
		if f == nil || f.Name == "" {
			ctx.GetSessionVars().StmtCtx.AppendWarning(errors.Join(errors.New("fail to read stats file"), err))
		} else {
			ctx.GetSessionVars().StmtCtx.AppendWarning(errors.Join(fmt.Errorf("fail to read stats file %s", f.Name), err))
		}
		return nil
	}
	if err := json.Unmarshal(buf.Bytes(), jsonTbl); err != nil {
		ctx.GetSessionVars().StmtCtx.AppendWarning(errors.Join(fmt.Errorf("fail to unmarshal stats JSON for file %s", f.Name), err))
		return nil
	}
<<<<<<< HEAD
	// Keep plan replayer consistent with LOAD STATS: a dumped stats file can be
	// null when the source table has no stats, and loading it should be a no-op.
	if jsonTbl.TableName == "" && jsonTbl.Version == 0 {
		return nil
	}
	do := domain.GetDomain(ctx)
	h := do.StatsHandle()
	if h == nil {
		return errors.New("plan replayer: handle is nil")
	}
	return h.LoadStatsFromJSON(context.Background(), ctx.GetInfoSchema().(infoschema.InfoSchema), jsonTbl, 0)
=======
	return loadStatsFromJSONTable(ctx, jsonTbl)
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
}

// Update updates the data of the corresponding table.
func (e *PlanReplayerLoadInfo) Update(data []byte) error {
	b := bytes.NewReader(data)
	z, err := zip.NewReader(b, int64(len(data)))
	if err != nil {
		return errors.AddStack(err)
	}

	// Check the privileges on all tables before the load changes anything.
	// Otherwise, a denied load leaves a partly restored environment.
	var statsFiles []*zip.File
	for _, zipFile := range z.File {
		path := strings.Split(zipFile.Name, "/")
		if len(path) == 2 && strings.Compare(path[0], "stats") == 0 && zipFile.Mode().IsRegular() {
			if err := checkStatsFilePrivilege(e.Ctx, zipFile); err != nil {
				return err
			}
			statsFiles = append(statsFiles, zipFile)
		}
	}

	var warnings []error
	defer func() {
		// Each SQL below resets the warnings, so append them at the end.
		for _, warning := range warnings {
			e.Ctx.GetSessionVars().StmtCtx.AppendWarning(warning)
		}
	}()

	// load variable
	deniedVars, err := loadVariables(e.Ctx, z)
	if err != nil {
		return err
	}
	if len(deniedVars) > 0 {
		warnings = append(warnings, errors.NewNoStackErrorf(
			"plan replayer: skipped the variables %s, which the user has no privilege to set",
			strings.Join(deniedVars, ", "),
		))
	}
	// The dump has no statistics if the user had no privilege to read them.
	if len(statsFiles) > 0 {
		// Explicitly disable auto-analyze after restore so imported stats stay stable.
		// Users can re-enable it manually when they no longer need a frozen replay env.
		err = disableAutoAnalyzeForPlanReplayerLoad(e.Ctx)
		if err != nil {
			return err
		}
		// Notify users that PLAN REPLAYER LOAD disables auto-analyze to keep restored stats stable, also after an error.
		warnings = append(warnings, errors.NewNoStackErrorf(
			"`PLAN REPLAYER LOAD` sets @@global.%s=OFF to keep restored statistics stable; re-enable it manually if needed",
			vardef.TiDBEnableAutoAnalyze,
		))
	}
	// build schema and table first
	var databaseSets map[string]struct{}
	databaseSets, err = e.createTable(z)
	if err != nil {
		return err
	}

	// set tiflash replica if exists
	err = loadSetTiFlashReplica(e.Ctx, z)
	if err != nil {
		return err
	}

	// build view next
	for _, zipFile := range z.File {
		path := strings.Split(zipFile.Name, "/")
		if len(path) == 2 && strings.Compare(path[0], "view") == 0 && zipFile.Mode().IsRegular() {
			err = createSchemaAndItems(e.Ctx, zipFile)
			if err != nil {
				return err
			}
		}
	}

	// load stats
	for _, zipFile := range statsFiles {
		err = loadStats(e.Ctx, zipFile)
		if err != nil {
			return err
		}
	}

	err = loadAllBindings(e.Ctx, z, databaseSets)
	if err != nil {
		e.Ctx.GetSessionVars().StmtCtx.AppendWarning(fmt.Errorf("load bindings failed, err:%v", err))
	}

	return nil
}

func (e *PlanReplayerLoadInfo) createTable(z *zip.Reader) (map[string]struct{}, error) {
	originForeignKeyChecks := e.Ctx.GetSessionVars().ForeignKeyChecks
	originPlacementMode := e.Ctx.GetSessionVars().PlacementMode
	// We need to disable foreign key check when we create schema and tables.
	// because the order of creating schema and tables is not guaranteed.
	e.Ctx.GetSessionVars().ForeignKeyChecks = false
	e.Ctx.GetSessionVars().PlacementMode = vardef.PlacementModeIgnore
	defer func() {
		e.Ctx.GetSessionVars().ForeignKeyChecks = originForeignKeyChecks
		e.Ctx.GetSessionVars().PlacementMode = originPlacementMode
	}()
	databaseSets := make(map[string]struct{}, 0)
	for _, zipFile := range z.File {
		if zipFile.Name == fmt.Sprintf("schema/%v", domain.PlanReplayerSchemaMetaFile) {
			v, err := zipFile.Open()
			if err != nil {
				return nil, errors.AddStack(err)
			}
			//nolint: errcheck,all_revive,revive
			defer v.Close()
			buf := new(bytes.Buffer)
			_, err = buf.ReadFrom(v)
			if err != nil {
				return nil, errors.AddStack(err)
			}
			rows := strings.Split(buf.String(), "\n")
			for _, row := range rows {
				metas := strings.Split(row, ";")
				for _, m := range metas {
					if m == "" {
						continue
					}
					s := strings.Split(m, ".")
					databaseSets[s[0]] = struct{}{}
				}
			}
			continue
		}
		path := strings.Split(zipFile.Name, "/")
		if len(path) == 2 && strings.Compare(path[0], "schema") == 0 && zipFile.Mode().IsRegular() {
			err := createSchemaAndItems(e.Ctx, zipFile)
			if err != nil {
				return nil, err
			}
		}
	}
	return databaseSets, nil
}

// checkStatsFilePrivilege checks the privileges on the table of a stats file, but does not load the file.
func checkStatsFilePrivilege(ctx sessionctx.Context, f *zip.File) error {
	r, err := f.Open()
	if err != nil {
		return errors.AddStack(err)
	}
	//nolint: errcheck
	defer r.Close()
	var tbl struct {
		DatabaseName string `json:"database_name"`
		TableName    string `json:"table_name"`
	}
	if err := json.NewDecoder(r).Decode(&tbl); err != nil || tbl.TableName == "" {
		// loadStats handles invalid and null files.
		return nil
	}
	return checkLoadStatsPrivilege(ctx, tbl.DatabaseName, tbl.TableName)
}
