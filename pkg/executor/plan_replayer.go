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
	"path/filepath"
	"strings"
	"syscall"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/extstore"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/statistics/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/config"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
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
	ExecStmts []ast.StmtNode
	Analyze   bool
	StartTS   uint64
	Path      string
	File      io.WriteCloser
	FileName  string
	ctx       sessionctx.Context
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
	_, _, err := exec.ExecRestrictedSQL(ctx1, nil, "delete from mysql.plan_replayer_task where sql_digest = %? and plan_digest = %?",
		e.CaptureInfo.SQLDigest, e.CaptureInfo.PlanDigest)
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
	_, _, err = exec.ExecRestrictedSQL(ctx1, nil, "insert into mysql.plan_replayer_task (sql_digest, plan_digest) values (%?,%?)",
		e.CaptureInfo.SQLDigest, e.CaptureInfo.PlanDigest)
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
	e.DumpInfo.File, e.DumpInfo.FileName, err = replayer.GeneratePlanReplayerFile(ctx, storage, false, false)
	if err != nil {
		return err
	}
	return nil
}

func (e *PlanReplayerDumpInfo) dump(ctx context.Context) (err error) {
	fileName := e.FileName
	zf := e.File
	task := &domain.PlanReplayerDumpTask{
		StartTS:     e.StartTS,
		FileName:    fileName,
		Zf:          zf,
		SessionVars: e.ctx.GetSessionVars(),
		TblStats:    nil,
		ExecStmts:   e.ExecStmts,
		Analyze:     e.Analyze,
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
	if err := checkPlanReplayerLoadPrivileges(planReplayerLoadInfo.Ctx); err != nil {
		return err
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
	if err := checkPlanReplayerLoadPrivileges(e.Ctx()); err != nil {
		return err
	}
	e.Ctx().SetValue(PlanReplayerLoadVarKey, e.info)
	return nil
}

const (
	// MaxReplayerFileSize limits both server archives and client uploads.
	MaxReplayerFileSize     = 256 << 20
	maxReplayerExpandedSize = 512 << 20
)

func loadPlanReplayerForExplainExplore(ctx sessionctx.Context, path string, checkTarget func(string) error) (string, error) {
	pm := privilege.GetPrivilegeManager(ctx)
	if pm == nil || !pm.RequestVerification(ctx.GetSessionVars().ActiveRoles, "", "", "", mysql.FilePriv) {
		return "", plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("FILE")
	}
	if err := checkPlanReplayerLoadPrivileges(ctx); err != nil {
		return "", err
	}
	storage, err := extstore.GetGlobalExtStorage(context.Background())
	if err != nil {
		return "", errors.Trace(err)
	}
	local, ok := storage.(*objstore.LocalStorage)
	if !ok {
		return "", errors.New("plan replayer: server archive requires local storage")
	}
	f, size, err := openServerReplayer(local.Base(), path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	// Bound reads to the checked size, even if the file grows after Stat.
	z, err := zip.NewReader(io.NewSectionReader(f, 0, size), size)
	if err != nil {
		return "", errInvalidServerArchive
	}
	if !validReplayerSize(z) {
		return "", errInvalidServerArchive
	}
	targetSQL, err := extractPlanReplayerTargetSQL(z)
	if err != nil {
		return "", err
	}
	if checkTarget == nil {
		return "", errors.New("missing replayer privilege check")
	}
	// Reject known denials before executing archive DDL. A fresh cluster may
	// need the archive to supply the database or tables. Always check again
	// against the restored schema before writing statistics.
	if err := checkTarget(targetSQL); err != nil && !infoschema.ErrTableNotExists.Equal(err) &&
		!infoschema.ErrDatabaseNotExists.Equal(err) && !plannererrors.ErrNoDB.Equal(err) {
		return "", err
	}
	// Verify local headers and checksums before restore can change any state.
	// Keep SQL, TOML and privilege errors distinct from ZIP read failures.
	for _, entry := range z.File {
		if !entry.Mode().IsRegular() {
			continue
		}
		r, err := entry.Open()
		if err != nil {
			return "", errInvalidServerArchive
		}
		_, readErr := io.Copy(io.Discard, r)
		closeErr := r.Close()
		if readErr != nil || closeErr != nil {
			return "", errInvalidServerArchive
		}
	}
	info := &PlanReplayerLoadInfo{Path: path, Ctx: ctx}
	if err := info.restore(z, func() error {
		return checkTarget(targetSQL)
	}); err != nil {
		return "", err
	}
	return targetSQL, nil
}

func validReplayerSize(z *zip.Reader) bool {
	remaining := uint64(maxReplayerExpandedSize)
	for _, entry := range z.File {
		if entry.UncompressedSize64 > remaining {
			return false
		}
		remaining -= entry.UncompressedSize64
	}
	return true
}

// Do not distinguish missing, inaccessible and malformed files in SQL errors.
var errInvalidServerArchive = errors.NewNoStackError("plan replayer: cannot load server archive")

// Only files directly under the local dump directory are valid. Keep the
// directory handles rooted while opening the file, even if a path is replaced.
func openServerReplayer(base, path string) (*os.File, int64, error) {
	dir := replayer.GetPlanReplayerDirName()
	base, err := filepath.Abs(base)
	if err != nil {
		return nil, 0, errInvalidServerArchive
	}
	// Bare dump tokens are relative to the dump directory, never the process cwd.
	name := filepath.Base(path)
	if name == "." || name == ".." || name == string(filepath.Separator) {
		return nil, 0, errInvalidServerArchive
	}
	if path != name {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return nil, 0, errInvalidServerArchive
		}
		if filepath.Dir(path) != filepath.Join(base, dir) {
			// Only resolve symlinks in the configured storage base, never in user input.
			realBase, err := filepath.EvalSymlinks(base)
			if err != nil || filepath.Dir(path) != filepath.Join(realBase, dir) {
				return nil, 0, errInvalidServerArchive
			}
		}
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, 0, errInvalidServerArchive
	}
	defer func() { _ = root.Close() }()
	d, err := root.Lstat(dir)
	if err != nil || !d.IsDir() {
		return nil, 0, errInvalidServerArchive
	}
	dumps, err := root.OpenRoot(dir)
	if err != nil {
		return nil, 0, errInvalidServerArchive
	}
	defer func() { _ = dumps.Close() }()
	openedDir, err := dumps.Stat(".")
	if err != nil || !os.SameFile(d, openedDir) {
		return nil, 0, errInvalidServerArchive
	}

	before, err := dumps.Lstat(name)
	if err != nil || !before.Mode().IsRegular() {
		return nil, 0, errInvalidServerArchive
	}
	// A FIFO swapped in after Lstat must not block before the identity check.
	f, err := dumps.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, 0, errInvalidServerArchive
	}
	stat, err := f.Stat()
	if err != nil || !os.SameFile(before, stat) || stat.Size() > MaxReplayerFileSize {
		_ = f.Close()
		return nil, 0, errInvalidServerArchive
	}
	return f, stat.Size(), nil
}

func extractPlanReplayerTargetSQL(z *zip.Reader) (string, error) {
	for _, zipFile := range z.File {
		if zipFile.Name != "sql/sql0.sql" || !zipFile.Mode().IsRegular() {
			continue
		}
		r, err := zipFile.Open()
		if err != nil {
			return "", errInvalidServerArchive
		}
		buf := new(bytes.Buffer)
		_, readErr := buf.ReadFrom(r)
		closeErr := r.Close()
		if readErr != nil {
			return "", errInvalidServerArchive
		}
		if closeErr != nil {
			return "", errInvalidServerArchive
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

func loadVariables(ctx sessionctx.Context, z *zip.Reader) ([]string, error) {
	var unLoadVars []string
	for _, zipFile := range z.File {
		if strings.Compare(zipFile.Name, domain.PlanReplayerVariablesFile) == 0 {
			v, err := zipFile.Open()
			if err != nil {
				return nil, errors.AddStack(err)
			}
			//nolint: errcheck,all_revive,revive
			defer v.Close()
			skipped, err := config.LoadConfigForPlanReplayerLoad(ctx, v)
			unLoadVars = append(unLoadVars, skipped...)
			if err != nil {
				return nil, errors.AddStack(err)
			}
		}
	}
	return unLoadVars, nil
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
			if err != nil && !infoschema.ErrDatabaseExists.Equal(err) {
				// Do not swallow the error: the following `use` statement would
				// otherwise fail with an "Unknown database" that hides the real cause.
				return errors.Annotatef(err, "plan replayer: failed to create database with %q", sqlText)
			}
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

// loadStats calls beforeWrite only for an authorized, non-empty import.
func loadStats(ctx sessionctx.Context, f *zip.File, beforeWrite func() error) error {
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
	// Keep plan replayer consistent with LOAD STATS: a dumped stats file can be
	// null when the source table has no stats, and loading it should be a no-op.
	if jsonTbl.TableName == "" && jsonTbl.Version == 0 {
		return nil
	}
	// The storage layer uses internal sessions. Authorize the table named in the JSON.
	pm := privilege.GetPrivilegeManager(ctx)
	vars := ctx.GetSessionVars()
	for _, priv := range []mysql.PrivilegeType{mysql.SelectPriv, mysql.InsertPriv} {
		if pm == nil || !pm.RequestVerification(vars.ActiveRoles, jsonTbl.DatabaseName, jsonTbl.TableName, "", priv) {
			if vars.User == nil {
				return plannererrors.ErrPrivilegeCheckFail.GenWithStackByArgs("PLAN REPLAYER LOAD")
			}
			return plannererrors.ErrTableaccessDenied.GenWithStackByArgs(strings.ToUpper(mysql.Priv2Str[priv]), vars.User.AuthUsername, vars.User.AuthHostname, jsonTbl.TableName)
		}
	}
	do := domain.GetDomain(ctx)
	h := do.StatsHandle()
	if h == nil {
		return errors.New("plan replayer: handle is nil")
	}
	is := ctx.GetInfoSchema().(infoschema.InfoSchema)
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr(jsonTbl.DatabaseName), ast.NewCIStr(jsonTbl.TableName))
	if err != nil {
		return err
	}
	// Match LoadStatsFromJSONNoUpdate: a nil partition map loads table stats,
	// while a non-nil map must contain at least one applicable task.
	if pi := tbl.Meta().GetPartitionInfo(); pi != nil && jsonTbl.Partitions != nil && jsonTbl.Partitions[util.TiDBGlobalStats] == nil {
		// Storage treats the presence of the global key as a task, even for null.
		delete(jsonTbl.Partitions, util.TiDBGlobalStats)
		matched := false
		for _, def := range pi.Definitions {
			if jsonTbl.Partitions[def.Name.L] != nil {
				matched = true
				break
			}
		}
		if !matched {
			return nil
		}
	}
	if err := beforeWrite(); err != nil {
		return err
	}
	return h.Storage().LoadStatsFromJSON(context.Background(), is, jsonTbl, 0)
}

// Both entry points must authorize the global write before restoring any state.
func checkPlanReplayerLoadPrivileges(ctx sessionctx.Context) error {
	pm := privilege.GetPrivilegeManager(ctx)
	if pm == nil || !pm.RequestDynamicVerification(ctx.GetSessionVars().ActiveRoles, "SYSTEM_VARIABLES_ADMIN", false) {
		return plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("SUPER or SYSTEM_VARIABLES_ADMIN")
	}
	return config.CheckReplayVariablePrivileges(ctx, variable.GetSysVar(vardef.TiDBEnableAutoAnalyze), true)
}

// Update restores a client-supplied plan replayer archive.
func (e *PlanReplayerLoadInfo) Update(data []byte) error {
	if err := checkPlanReplayerLoadPrivileges(e.Ctx); err != nil {
		return err
	}
	if len(data) > MaxReplayerFileSize {
		return errors.New("plan replayer: archive exceeds size limit")
	}
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return errors.AddStack(err)
	}
	if !validReplayerSize(z) {
		return errors.New("plan replayer: expanded archive exceeds size limit")
	}
	return e.restore(z, nil)
}

func (e *PlanReplayerLoadInfo) restore(z *zip.Reader, checkTarget func() error) error {
	unLoadVars, err := loadVariables(e.Ctx, z)
	if err != nil {
		return err
	}
	// build schema and table first
	databaseSets, err := e.createTable(z)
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

	// Resolve the target against the restored schema before changing statistics.
	if checkTarget != nil {
		if err := checkTarget(); err != nil {
			return err
		}
	}
	autoAnalyzeDisabled := false
	beforeWrite := func() error {
		if !autoAnalyzeDisabled {
			if err := disableAutoAnalyzeForPlanReplayerLoad(e.Ctx); err != nil {
				return err
			}
			autoAnalyzeDisabled = true
		}
		return nil
	}
	// Nested SQL resets StmtCtx. Also warn if a subsequent restore step fails.
	defer func() {
		if autoAnalyzeDisabled {
			e.Ctx.GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf(
				"`PLAN REPLAYER LOAD` sets @@global.%s=OFF to keep restored statistics stable; re-enable it manually if needed",
				vardef.TiDBEnableAutoAnalyze,
			))
		}
	}()
	for _, zipFile := range z.File {
		path := strings.Split(zipFile.Name, "/")
		if len(path) == 2 && strings.Compare(path[0], "stats") == 0 && zipFile.Mode().IsRegular() {
			if err := loadStats(e.Ctx, zipFile, beforeWrite); err != nil {
				return err
			}
		}
	}

	err = loadAllBindings(e.Ctx, z, databaseSets)
	if err != nil {
		e.Ctx.GetSessionVars().StmtCtx.AppendWarning(fmt.Errorf("load bindings failed, err:%v", err))
	}

	// Nested SQL resets StmtCtx. Report skipped variables after the last Execute.
	if len(unLoadVars) > 0 {
		e.Ctx.GetSessionVars().StmtCtx.AppendWarning(errors.NewNoStackErrorf("variables set failed:%s", strings.Join(unLoadVars, ",")))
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
