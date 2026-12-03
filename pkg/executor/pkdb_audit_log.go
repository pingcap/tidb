package executor

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/extension/enterprise/audit"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/logcrypt"
	"github.com/pingcap/tidb/pkg/util/logintegrity"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	smcrypto "github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/sem"
	"go.uber.org/zap"
	"golang.org/x/exp/slices"
)

// parseAuditLogBatchSize is the batch size of audit-log lines for a worker to parse, exported for testing.
var parseAuditLogBatchSize = 64

const (
	auditLogTimeFormat = "2006/01/02 15:04:05.000 -07:00"

	auditLogTime         = "TIME"
	auditLogID           = "ID"
	auditLogEvent        = "EVENT"
	auditLogUser         = "USER"
	auditLogRoles        = "ROLES"
	auditLogConnectionID = "CONNECTION_ID"
	auditLogTables       = "TABLES"
	auditLogStatusCode   = "STATUS_CODE"
	auditLogReason       = "REASON"

	auditLogCurrentDB     = "CURRENT_DB"
	auditLogSQLText       = "SQL_TEXT"
	auditLogExecuteParams = "EXECUTE_PARAMS"
	auditLogAffectRows    = "AFFECTED_ROWS"

	auditLogConnectionType = "CONNECTION_TYPE"
	auditLogPid            = "PID"
	auditLogServerVersion  = "SERVER_VERSION"
	auditLogSSLVersion     = "SSL_VERSION"
	auditLogHostIP         = "HOST_IP"
	auditLogHostPort       = "HOST_PORT"
	auditLogClientIP       = "CLIENT_IP"
	auditLogClientPort     = "CLIENT_PORT"
	auditLogAuthMethod     = "AUTH_METHOD"
	auditLogConnAttrs      = "CONN_ATTRS"

	auditLogAuditOPTarget = "AUDIT_OP_TARGET"
	auditLogAuditOPArgs   = "AUDIT_OP_ARGS"

	auditLogInfo = "INFO"

	// auditLogSealTimeFormat is used in integrity diagnostics.
	auditLogSealTimeFormat = time.RFC3339Nano
	// auditLogRotateTimeFormat matches lumberjack's backupTimeFormat, which is
	// inserted between the base name and the extension of a rotated file.
	auditLogRotateTimeFormat = "2006-01-02T15-04-05.000"
)

type auditLog struct {
	Time         string `json:"TIME"`
	ID           string `json:"ID"`
	Event        string `json:"EVENT"`
	User         string `json:"USER"`
	Roles        string `json:"ROLES"`
	ConnectionID string `json:"CONNECTION_ID"`
	Tables       string `json:"TABLES"`
	StatusCode   string `json:"STATUS_CODE"`
	Reason       string `json:"REASON"`

	CurrentDB     string `json:"CURRENT_DB"`
	SQLTest       string `json:"SQL_TEXT"`
	ExecuteParams string `json:"EXECUTE_PARAMS"`
	AffectedRows  string `json:"AFFECTED_ROWS"`

	ConnectionType string `json:"CONNECTION_TYPE"`
	Pid            string `json:"PID"`
	ServerVersion  string `json:"SERVER_VERSION"`
	SslVersion     string `json:"SSL_VERSION"`
	HostIP         string `json:"HOST_IP"`
	HostPort       string `json:"HOST_PORT"`
	ClientIP       string `json:"CLIENT_IP"`
	ClientPort     string `json:"CLIENT_PORT"`
	AuthMethod     string `json:"AUTH_METHOD"`
	ConnAttrs      string `json:"CONN_ATTRS"`

	AuditOPTarget string `json:"AUDIT_OP_TARGET"`
	AuditOPArgs   string `json:"AUDIT_OP_ARGS"`

	Info string `json:"INFO"`
}

// auditLogRetriever is used to read audit log data.
type auditLogRetriever struct {
	table                 *model.TableInfo
	outputCols            []*model.ColumnInfo
	initialized           bool
	extractor             *plannercore.AuditLogExtractor
	files                 []logFile
	fileIdx               int
	fileLine              int
	checker               *auditLogChecker
	columnValueFactoryMap map[string]auditLogColumnValueFactory
	instanceFactory       func([]types.Datum)

	taskList      chan auditLogTask
	stats         *auditLogRuntimeStats
	memTracker    *memory.Tracker
	lastFetchSize int64
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	auditLog      string
	logType       string
}

func (e *auditLogRetriever) retrieve(ctx context.Context, sctx sessionctx.Context) ([][]types.Datum, error) {
	if !e.initialized {
		err := e.initialize(ctx, sctx)
		if err != nil {
			return nil, err
		}
		ctx, e.cancel = context.WithCancel(ctx)
		e.initializeAsyncParsing(ctx, sctx)
	}
	m := privilege.GetPrivilegeManager(sctx)
	u := e.checker.user
	if u != nil && m != nil {
		priv := audit.PrivAuditAdmin
		if sem.IsEnabled() {
			priv = audit.PrivRestrictedAuditAdmin
		}
		if !m.RequestDynamicVerificationWithUser(priv, false, u) {
			return nil, plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs(priv)
		}
	}
	return e.dataForAuditLog(ctx)
}

func (e *auditLogRetriever) initialize(ctx context.Context, sctx sessionctx.Context) error {
	var err error
	// initialize column value factories.
	e.columnValueFactoryMap = make(map[string]auditLogColumnValueFactory, len(e.outputCols))
	for idx, col := range e.outputCols {
		if col.Name.O == util.ClusterTableInstanceColumnName {
			e.instanceFactory, err = getInstanceColumnValueFactory(sctx, idx)
			if err != nil {
				return err
			}
			continue
		}
		factory, err := e.getColumnValueFactoryByNameAuditLog(col.Name.O, idx)
		if err != nil {
			return err
		}
		if factory == nil {
			panic(fmt.Sprintf("should never happen, should register new column %v into getColumnValueFactoryByNameAuditLog function", col.Name.O))
		}
		e.columnValueFactoryMap[col.Name.O] = factory
	}
	// initialize checker.
	e.checker = &auditLogChecker{user: sctx.GetSessionVars().User}
	e.stats = &auditLogRuntimeStats{}
	if e.extractor != nil {
		e.checker.enableTimeCheck = e.extractor.Enable
		for _, tr := range e.extractor.TimeRanges {
			startTime := types.NewTime(types.FromGoTime(tr.StartTime.In(sctx.GetSessionVars().Location())), mysql.TypeDatetime, types.MaxFsp)
			endTime := types.NewTime(types.FromGoTime(tr.EndTime.In(sctx.GetSessionVars().Location())), mysql.TypeDatetime, types.MaxFsp)
			timeRange := &timeRange{
				startTime: startTime,
				endTime:   endTime,
			}
			e.checker.timeRanges = append(e.checker.timeRanges, timeRange)
		}
	} else {
		e.extractor = &plannercore.AuditLogExtractor{}
	}
	e.initialized = true
	// todo : change to global var.
	var auditLogFileName string
	if strings.ToUpper(e.logType) == "JSON" {
		auditLogFileName = e.auditLog + ".json"
	} else {
		auditLogFileName = e.auditLog
	}
	e.files, err = e.getAllFiles(ctx, sctx, auditLogFileName)
	if e.extractor.Desc {
		slices.Reverse(e.files)
	}
	return err
}

func (e *auditLogRetriever) close() error {
	for _, f := range e.files {
		err := f.file.Close()
		if err != nil {
			logutil.BgLogger().Error("close audit log file failed.", zap.Error(err))
		}
	}
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
	return nil
}

type parsedAuditLog struct {
	rows [][]types.Datum
	err  error
}

func (e *auditLogRetriever) getNextFile() *logFile {
	if e.fileIdx >= len(e.files) {
		return nil
	}
	ret := &e.files[e.fileIdx]
	file := e.files[e.fileIdx].file
	e.fileIdx++
	if e.stats != nil {
		stat, err := file.Stat()
		if err == nil {
			// ignore the err will be ok.
			e.stats.readFileSize += stat.Size()
			e.stats.readFileNum++
		}
	}
	return ret
}

func (e *auditLogRetriever) getPreviousReader() (*bufio.Reader, error) {
	fileIdx := e.fileIdx
	// fileIdx refer to the next file which should be read
	// so we need to set fileIdx to fileIdx - 2 to get the previous file.
	fileIdx = fileIdx - 2
	if fileIdx < 0 {
		return nil, nil
	}
	file := e.files[fileIdx]
	reader, err := e.newFileReader(file.path, file.file, file.compressed, file.encrypted)
	if err != nil {
		return nil, err
	}
	return bufio.NewReader(reader), nil
}

// reportReaderError hands err to the consumer of the task list, so a file that
// cannot be read fails the query instead of ending the scan silently.
func (e *auditLogRetriever) reportReaderError(ctx context.Context, err error) {
	t := auditLogTask{}
	t.resultCh = make(chan parsedAuditLog, 1)
	select {
	case <-ctx.Done():
	case e.taskList <- t:
		e.sendParsedAuditLogCh(t, parsedAuditLog{nil, err})
	}
}

func (e *auditLogRetriever) getNextReader() (*bufio.Reader, error) {
	file := e.getNextFile()
	if file == nil {
		return nil, nil
	}
	reader, err := e.newFileReader(file.path, file.file, file.compressed, file.encrypted)
	if err != nil {
		return nil, err
	}
	return bufio.NewReader(reader), nil
}

// newFileReader reads plaintext lines from the start of a log file.
func (*auditLogRetriever) newFileReader(path string, file *os.File, compressed, encrypted bool) (io.Reader, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var reader io.Reader = file
	if encrypted {
		decrypted, err := logcrypt.NewReader(reader, config.GetGlobalConfig().Security.SMCrypto.FisecCryptoCard.AuditLogKeyIndex)
		if err != nil {
			return nil, fmt.Errorf("decrypt audit log file %s: %w", path, err)
		}
		reader = decrypted
	}
	if compressed {
		gr, err := gzip.NewReader(reader)
		if err != nil {
			return nil, err
		}
		reader = gr
	}
	return reader, nil
}

func (e *auditLogRetriever) parseDataForAuditLog(ctx context.Context, sctx sessionctx.Context) {
	defer e.wg.Done()
	reader, err := e.getNextReader()
	if err != nil {
		// A file that cannot be opened, for example an encrypted one whose
		// header is damaged or whose crypto card key is unavailable, must fail
		// the query: returning no rows would look like an empty audit log.
		e.reportReaderError(ctx, err)
		close(e.taskList)
		return
	}
	if reader == nil {
		close(e.taskList)
		return
	}
	e.parseAuditLog(ctx, sctx, reader, parseAuditLogBatchSize)
}

func (e *auditLogRetriever) dataForAuditLog(ctx context.Context) ([][]types.Datum, error) {
	var (
		task auditLogTask
		ok   bool
	)
	e.memConsume(-e.lastFetchSize)
	e.lastFetchSize = 0
	for {
		select {
		case task, ok = <-e.taskList:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if !ok {
			return nil, nil
		}
		result := <-task.resultCh
		rows, err := result.rows, result.err
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			continue
		}
		if e.instanceFactory != nil {
			for i := range rows {
				e.instanceFactory(rows[i])
			}
		}
		e.lastFetchSize = calculateDatumsSize(rows)
		return rows, nil
	}
}

type auditLogChecker struct {
	// Below fields is used to check privileges
	user *auth.UserIdentity
	// Below fields is used to check audit log time valid.
	enableTimeCheck bool
	timeRanges      []*timeRange
}

func (sc *auditLogChecker) isTimeValid(t types.Time) bool {
	for _, tr := range sc.timeRanges {
		if sc.enableTimeCheck && (t.Compare(tr.startTime) >= 0 && t.Compare(tr.endTime) <= 0) {
			return true
		}
	}
	return !sc.enableTimeCheck
}

type auditLogTask struct {
	resultCh chan parsedAuditLog
}

type auditLogBlock []string

func (e *auditLogRetriever) getBatchLog(ctx context.Context, reader *bufio.Reader, offset *offset, num int) ([][]string, error) {
	var line string
	log := make([]string, 0, num)
	var err error
	for i := 0; i < num; i++ {
		for {
			if isCtxDone(ctx) {
				return nil, ctx.Err()
			}
			e.fileLine++
			lineByte, err := getOneLine(reader)
			if err != nil {
				if err == io.EOF {
					e.fileLine = 0
					newReader, err := e.getNextReader()
					if newReader == nil || err != nil {
						return [][]string{log}, err
					}
					offset.length = len(log)
					reader.Reset(newReader)
					continue
				}
				return [][]string{log}, err
			}
			line = string(hack.String(lineByte))
			log = append(log, line)
			break
		}
	}
	return [][]string{log}, err
}

func (e *auditLogRetriever) getBatchLogForReversedScan(ctx context.Context, reader *bufio.Reader, offset *offset, num int) (_ [][]string, retErr error) {
	// reader maybe change when read previous file.
	inputReader := reader
	defer func() {
		if retErr != nil {
			return
		}
		var next *bufio.Reader
		next, retErr = e.getNextReader()
		if next != nil {
			inputReader.Reset(next)
		}
	}()
	var line string
	var logs []auditLogBlock
	var log []string
	var err error
	scanPreviousFile := false
	for {
		if isCtxDone(ctx) {
			return nil, ctx.Err()
		}
		e.fileLine++
		lineByte, err := getOneLine(reader)
		if err != nil {
			if err == io.EOF {
				if len(log) == 0 {
					decomposedAuditLogTasks := decomposeToAuditLogTasks(logs, num)
					offset.length = len(decomposedAuditLogTasks)
					return decomposedAuditLogTasks, nil
				}
				e.fileLine = 0
				reader, err = e.getPreviousReader()
				if reader == nil || err != nil {
					return decomposeToAuditLogTasks(logs, num), err
				}
				scanPreviousFile = true
				continue
			}
			return nil, err
		}
		line = string(hack.String(lineByte))
		log = append(log, line)

		logs = append(logs, log)
		if scanPreviousFile {
			break
		}
		log = make([]string, 0, 8)
	}
	return decomposeToAuditLogTasks(logs, num), err
}

func decomposeToAuditLogTasks(logs []auditLogBlock, num int) [][]string {
	if len(logs) == 0 {
		return nil
	}

	//In reversed scan, We should reverse the blocks.
	last := len(logs) - 1
	for i := 0; i < len(logs)/2; i++ {
		logs[i], logs[last-i] = logs[last-i], logs[i]
	}

	decomposedAuditLogTasks := make([][]string, 0)
	log := make([]string, 0, num*len(logs[0]))
	for i := range logs {
		log = append(log, logs[i]...)
		if i > 0 && i%num == 0 {
			decomposedAuditLogTasks = append(decomposedAuditLogTasks, log)
			log = make([]string, 0, len(log))
		}
	}
	if len(log) > 0 {
		decomposedAuditLogTasks = append(decomposedAuditLogTasks, log)
	}
	return decomposedAuditLogTasks
}

func (e *auditLogRetriever) parseAuditLog(ctx context.Context, sctx sessionctx.Context, reader *bufio.Reader, logNum int) {
	defer close(e.taskList)
	offset := offset{offset: 0, length: 0}
	// To limit the num of go routine
	concurrent := sctx.GetSessionVars().Concurrency.DistSQLScanConcurrency()
	ch := make(chan int, concurrent)
	if e.stats != nil {
		e.stats.concurrent = concurrent
	}
	defer close(ch)
	for {
		startTime := time.Now()
		var logs [][]string
		var err error
		if !e.extractor.Desc {
			logs, err = e.getBatchLog(ctx, reader, &offset, logNum)
		} else {
			logs, err = e.getBatchLogForReversedScan(ctx, reader, &offset, logNum)
		}
		if err != nil {
			e.reportReaderError(ctx, err)
			return
		}
		if len(logs) == 0 || len(logs[0]) == 0 {
			break
		}
		if e.stats != nil {
			e.stats.readFile += time.Since(startTime)
		}
		failpoint.Inject("mockReadAuditLogAudit", func(val failpoint.Value) {
			if val.(bool) {
				signals := ctx.Value(signalsKey{}).([]chan int)
				signals[0] <- 1
				<-signals[1]
			}
		})
		for i := range logs {
			log := logs[i]
			t := auditLogTask{}
			t.resultCh = make(chan parsedAuditLog, 1)
			start := offset
			ch <- 1
			select {
			case <-ctx.Done():
				return
			case e.taskList <- t:
			}
			e.wg.Add(1)
			go func() {
				defer e.wg.Done()
				result, err := e.parseLog(ctx, sctx, log, start)
				e.sendParsedAuditLogCh(t, parsedAuditLog{result, err})
				<-ch
			}()
			offset.offset = e.fileLine
			offset.length = 0
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}
}

func (e *auditLogRetriever) sendParsedAuditLogCh(t auditLogTask, re parsedAuditLog) {
	select {
	case t.resultCh <- re:
	default:
		return
	}
}

func (*auditLogRetriever) getRowText(line string, al *auditLog) error {
	timestamp, rest, err := nextAuditLogTextField(line)
	if err != nil {
		return err
	}
	parsed := auditLog{Time: timestamp}
	for rest != "" {
		var field string
		field, rest, err = nextAuditLogTextField(rest)
		if err != nil {
			return err
		}
		key, value, ok := strings.Cut(field, "=")
		if !ok {
			if field == "INFO" {
				continue
			}
			return fmt.Errorf("audit log field has no value")
		}
		if strings.HasPrefix(value, "\"") {
			if err := json.Unmarshal([]byte(value), &value); err != nil {
				return fmt.Errorf("invalid audit log string in %s: %w", key, err)
			}
		}
		switch key {
		case auditLogEvent, auditLogRoles, auditLogTables, auditLogExecuteParams, auditLogAuditOPArgs:
			// The TEXT encoder wraps its array representation in a string. Keep
			// the existing comma-separated columns, including encoded elements.
			if strings.HasPrefix(value, "[") && strings.HasSuffix(value, "]") {
				value = value[1 : len(value)-1]
			}
		}
		switch key {
		case auditLogID:
			parsed.ID = value
		case auditLogEvent:
			parsed.Event = value
		case auditLogUser:
			parsed.User = value
		case auditLogRoles:
			parsed.Roles = value
		case auditLogConnectionID:
			parsed.ConnectionID = value
		case auditLogTables:
			parsed.Tables = value
		case auditLogStatusCode:
			parsed.StatusCode = value
		case auditLogReason:
			parsed.Reason = value
		case auditLogCurrentDB:
			parsed.CurrentDB = value
		case auditLogSQLText:
			parsed.SQLTest = value
		case auditLogExecuteParams:
			parsed.ExecuteParams = value
		case auditLogAffectRows:
			parsed.AffectedRows = value
		case auditLogConnectionType:
			parsed.ConnectionType = value
		case auditLogPid:
			parsed.Pid = value
		case auditLogServerVersion:
			parsed.ServerVersion = value
		case auditLogSSLVersion:
			parsed.SslVersion = value
		case auditLogHostIP:
			parsed.HostIP = value
		case auditLogHostPort:
			parsed.HostPort = value
		case auditLogClientIP:
			parsed.ClientIP = value
		case auditLogClientPort:
			parsed.ClientPort = value
		case auditLogAuthMethod:
			parsed.AuthMethod = value
		case auditLogConnAttrs:
			parsed.ConnAttrs = value
		case auditLogAuditOPTarget:
			parsed.AuditOPTarget = value
		case auditLogAuditOPArgs:
			parsed.AuditOPArgs = value
		case auditLogInfo:
			parsed.Info = value
		}
	}
	*al = parsed
	return nil
}

// nextAuditLogTextField reads an outer [field] without splitting inside the
// JSON-escaped strings produced by pingcap/log's TEXT encoder.
func nextAuditLogTextField(line string) (field, rest string, err error) {
	if !strings.HasPrefix(line, "[") {
		return "", "", fmt.Errorf("audit log field must start with '['")
	}
	quoted := false
	for i := 1; i < len(line); i++ {
		switch line[i] {
		case '\\':
			if quoted {
				i++ // An escaped quote cannot end the string.
			}
		case '"':
			quoted = !quoted
		case '[':
			if !quoted {
				return "", "", fmt.Errorf("unexpected '[' in audit log field")
			}
		case ']':
			if quoted {
				continue
			}
			rest = line[i+1:]
			if rest != "" {
				if !strings.HasPrefix(rest, " [") {
					return "", "", fmt.Errorf("invalid audit log field separator")
				}
				rest = rest[1:]
			}
			return line[1:i], rest, nil
		}
	}
	return "", "", fmt.Errorf("unterminated audit log field")
}

func (e *auditLogRetriever) getRowJSON(line string, al *auditLog) {
	err := json.Unmarshal([]byte(line), al)
	if err != nil {
		logutil.BgLogger().Warn("parse audit log panic", zap.Error(err), zap.String("stack", line))
	}
}

func (e *auditLogRetriever) setRowValues(sctx sessionctx.Context, al *auditLog, fileLine int) []types.Datum {
	row := make([]types.Datum, len(e.outputCols))
	tz := sctx.GetSessionVars().Location()

	fields := []struct {
		field string
		value string
	}{
		// General Information
		{field: auditLogTime, value: al.Time},
		{field: auditLogID, value: al.ID},
		{field: auditLogEvent, value: al.Event},
		{field: auditLogUser, value: al.User},
		{field: auditLogRoles, value: al.Roles},
		{field: auditLogConnectionID, value: al.ConnectionID},
		{field: auditLogTables, value: al.Tables},
		{field: auditLogStatusCode, value: al.StatusCode},
		{field: auditLogReason, value: al.Reason},

		// SQL Information
		{field: auditLogCurrentDB, value: al.CurrentDB},
		{field: auditLogSQLText, value: al.SQLTest},
		{field: auditLogExecuteParams, value: al.ExecuteParams},
		{field: auditLogAffectRows, value: al.AffectedRows},

		// Connection Information
		{field: auditLogConnectionType, value: al.ConnectionType},
		{field: auditLogPid, value: al.Pid},
		{field: auditLogServerVersion, value: al.ServerVersion},
		{field: auditLogSSLVersion, value: al.SslVersion},
		{field: auditLogHostIP, value: al.HostIP},
		{field: auditLogHostPort, value: al.HostPort},
		{field: auditLogClientIP, value: al.ClientIP},
		{field: auditLogClientPort, value: al.ClientPort},
		{field: auditLogAuthMethod, value: al.AuthMethod},
		{field: auditLogConnAttrs, value: al.ConnAttrs},

		// Audit Information
		{field: auditLogAuditOPTarget, value: al.AuditOPTarget},
		{field: auditLogAuditOPArgs, value: al.AuditOPArgs},

		// Security Information
		{field: auditLogInfo, value: al.Info},
	}

	for _, field := range fields {
		if valid := e.setColumnValue(sctx, row, tz, field.field, field.value, e.checker, fileLine); !valid {
			return nil
		}
	}
	return row
}

func (e *auditLogRetriever) parseLog(ctx context.Context, sctx sessionctx.Context, log []string, offset offset) (data [][]types.Datum, err error) {
	start := time.Now()
	logSize := calculateLogSize(log)
	defer e.memConsume(-logSize)
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%s", r)
			buf := make([]byte, 4096)
			stackSize := runtime.Stack(buf, false)
			buf = buf[:stackSize]
			logutil.BgLogger().Warn("parse audit log panic", zap.Error(err), zap.String("stack", string(buf)))
		}
		if e.stats != nil {
			atomic.AddInt64(&e.stats.parseLog, int64(time.Since(start)))
		}
	}()
	e.memConsume(logSize)
	failpoint.Inject("errorMockParseAuditLogPanic", func(val failpoint.Value) {
		if val.(bool) {
			panic("panic test")
		}
	})
	var row []types.Datum
	for index, line := range log {
		var al = &auditLog{}
		if isCtxDone(ctx) {
			return nil, ctx.Err()
		}
		fileLine := getLineIndex(offset, index)
		if strings.ToUpper(e.logType) == "JSON" {
			e.getRowJSON(line, al)
		} else if err := e.getRowText(line, al); err != nil {
			sctx.GetSessionVars().StmtCtx.AppendWarning(fmt.Errorf("parse audit log at line %v: %w", fileLine, err))
			continue
		}
		row = e.setRowValues(sctx, al, fileLine)
		if row != nil {
			data = append(data, row)
			e.setDefaultValue(row)
			e.memConsume(types.EstimatedMemUsage(row, 1))
		}
	}
	return data, nil
}

func (e *auditLogRetriever) setColumnValue(sctx sessionctx.Context, row []types.Datum, tz *time.Location, field, value string, checker *auditLogChecker, lineNum int) bool {
	factory := e.columnValueFactoryMap[field]
	if factory == nil {
		// Fix issue 34320, when aduit log time is not in the output columns, the time filter condition is mistakenly discard.
		if field == auditLogTime && checker != nil {
			t, err := time.Parse(auditLogTimeFormat, value)
			if err != nil {
				err = fmt.Errorf("Parse audit log at line %v, failed field is %v, failed value is %v, error is %v", lineNum, field, value, err)
				sctx.GetSessionVars().StmtCtx.AppendWarning(err)
				return false
			}
			timeValue := types.NewTime(types.FromGoTime(t), mysql.TypeTimestamp, types.MaxFsp)
			return checker.isTimeValid(timeValue)
		}
		return true
	}
	valid, err := factory(row, value, tz, checker)
	if err != nil {
		err = fmt.Errorf("Parse audit log at line %v, failed field is %v, failed value is %v, error is %v", lineNum, field, value, err)
		sctx.GetSessionVars().StmtCtx.AppendWarning(err)
		return true
	}
	return valid
}

func (e *auditLogRetriever) setDefaultValue(row []types.Datum) {
	for i := range row {
		if !row[i].IsNull() {
			continue
		}
		row[i] = table.GetZeroValue(e.outputCols[i])
	}
}

type auditLogColumnValueFactory func(row []types.Datum, value string, tz *time.Location, checker *auditLogChecker) (valid bool, err error)

func (e *auditLogRetriever) getColumnValueFactoryByNameAuditLog(colName string, columnIdx int) (auditLogColumnValueFactory, error) {
	switch colName {
	case auditLogTime:
		return func(row []types.Datum, value string, tz *time.Location, checker *auditLogChecker) (bool, error) {
			t, err := time.Parse(auditLogTimeFormat, value)
			if err != nil {
				return false, err
			}
			timeValue := types.NewTime(types.FromGoTime(t.In(tz)), mysql.TypeTimestamp, types.MaxFsp)
			if checker != nil {
				valid := checker.isTimeValid(timeValue)
				if !valid {
					return valid, nil
				}
			}
			row[columnIdx] = types.NewTimeDatum(timeValue)
			return true, nil
		}, nil
	case auditLogConnectionID, auditLogStatusCode, auditLogPid, auditLogHostPort, auditLogClientPort, auditLogAffectRows, auditLogID, auditLogConnectionType, auditLogServerVersion, auditLogSSLVersion, auditLogHostIP, auditLogInfo,
		auditLogAuthMethod, auditLogConnAttrs, auditLogClientIP, auditLogEvent, auditLogUser, auditLogRoles,
		auditLogCurrentDB, auditLogTables, auditLogSQLText, auditLogExecuteParams, auditLogReason, auditLogAuditOPArgs, auditLogAuditOPTarget:
		return func(row []types.Datum, value string, tz *time.Location, checker *auditLogChecker) (valid bool, err error) {
			row[columnIdx] = types.NewStringDatum(value)
			return true, nil
		}, nil
	default:
		return func(row []types.Datum, value string, tz *time.Location, checker *auditLogChecker) (valid bool, err error) {
			v, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return false, err
			}
			row[columnIdx] = types.NewUintDatum(v)
			return true, nil
		}, nil
	}
}

// loadIntegrityRecords loads and authenticates the audit log manifest. It
// returns nil when integrity protection is not configured or has no records.
func (e *auditLogRetriever) loadIntegrityRecords(ctx context.Context, logFilePath string) ([]logintegrity.Record, logintegrity.Signer, error) {
	if !config.GetGlobalConfig().Security.SMCrypto.IsEnabled() {
		return nil, nil, nil
	}
	manifestPath := filepath.Join(filepath.Dir(logFilePath), "log-integrity", filepath.Base(logFilePath)+".manifest")
	if _, err := os.Stat(manifestPath); err != nil {
		if os.IsNotExist(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	records, err := logintegrity.ReadManifest(manifestPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read audit log integrity manifest %s: %w", manifestPath, err)
	}
	if len(records) == 0 {
		return nil, nil, nil
	}
	signer := func(data []byte) ([]byte, uint32, error) {
		return smcrypto.HMACSM3Managed(ctx, data)
	}
	if err := logintegrity.VerifyManifest(records, signer); err != nil {
		return nil, nil, fmt.Errorf("audit log integrity manifest %s: %w", manifestPath, err)
	}
	return records, signer, nil
}

// verifyAuditLogFile checks one audit log file. A digest or MAC mismatch fails
// the query; a file without coverage only produces a warning.
//
// startTime is the timestamp of the file's first line and rotateTime is the
// timestamp of the first line of the next newer file. Seal timestamps fall
// strictly between the two: a seal is written before the file is rotated, and
// the next file cannot receive a line before that rotation. Therefore the seals
// belonging to this file are exactly the records in [startTime, rotateTime),
// and the last one covers all of its durable bytes. No filename parsing is
// needed.
func (e *auditLogRetriever) verifyAuditLogFile(sctx sessionctx.Context, logFilePath string, file *auditLogFile, rotateTime time.Time, records []logintegrity.Record, signer logintegrity.Signer) error {
	active := rotateTime.IsZero()
	path := file.path
	startTime := file.start
	if file.encrypted != audit.LogEncrypted() {
		// Integrity verification across encryption configuration changes is not
		// supported yet. Warn and read these historical files without verification.
		sctx.GetSessionVars().StmtCtx.AppendWarning(fmt.Errorf(
			"audit log file %s has the format of audit-log-encrypted=%v, but the instance is configured with audit-log-encrypted=%v; its seals were written with the other setting and are not checked",
			path, file.encrypted, audit.LogEncrypted()))
		return nil
	}
	res, err := logintegrity.VerifyFile(path, records, signer, logintegrity.FileVerifyOptions{
		StartTime:  startTime,
		RotateTime: rotateTime,
	})
	if err != nil {
		return fmt.Errorf("audit log file %s: %s: %w", path, auditLogSealWindow(logFilePath, startTime, rotateTime, res), err)
	}
	if !res.Verified && !active {
		sctx.GetSessionVars().StmtCtx.AppendWarning(fmt.Errorf(
			"audit log file %s is not covered by an integrity seal: %s; the file may have been written before integrity protection was enabled, or its seal may be missing",
			path, auditLogSealWindow(logFilePath, startTime, rotateTime, res)))
	}
	return nil
}

// auditLogSealWindow describes the seal search window and the selected seal of
// a file for warnings and errors, including a best-effort rotated file name.
func auditLogSealWindow(logFilePath string, startTime, rotateTime time.Time, res logintegrity.FileVerifyResult) string {
	windowEnd := "open"
	if !rotateTime.IsZero() {
		windowEnd = rotateTime.Format(auditLogSealTimeFormat)
	}
	parts := []string{fmt.Sprintf("size %d, seal window [first line %s, %s), %d seal(s)",
		res.FileSize, startTime.Format(auditLogSealTimeFormat), windowEnd, res.WindowRecords)}
	if res.Seq == 0 {
		return strings.Join(append(parts, "no seal selected"), ", ")
	}
	parts = append(parts, fmt.Sprintf("selected seal seq %d sealed at %s covers %d bytes",
		res.Seq, res.SealedAt, res.SealedSize))
	if !rotateTime.IsZero() {
		parts = append(parts, fmt.Sprintf("estimated rotated name %q", auditLogRotatedName(logFilePath, rotateTime)))
	}
	return strings.Join(parts, ", ")
}

// auditLogRotatedName guesses the name lumberjack gives a rotated audit log
// file. It is only used to help locate files in warnings.
func auditLogRotatedName(logFilePath string, rotateTime time.Time) string {
	ext := filepath.Ext(logFilePath)
	base := strings.TrimSuffix(filepath.Base(logFilePath), ext)
	return fmt.Sprintf("%s-%s%s", base, rotateTime.Local().Format(auditLogRotateTimeFormat), ext)
}

// auditLogFile is an audit log file found in the log directory.
type auditLogFile struct {
	path       string
	file       *os.File
	start      time.Time
	compressed bool
	encrypted  bool
}

// getAllFiles is used to get all audit-log needed to parse, it is exported for test.
func (e *auditLogRetriever) getAllFiles(ctx context.Context, sctx sessionctx.Context, logFilePath string) ([]logFile, error) {
	logFilePath = filepath.Clean(logFilePath)
	totalFileNum := 0
	if e.stats != nil {
		startTime := time.Now()
		defer func() {
			e.stats.initialize = time.Since(startTime)
			e.stats.totalFileNum = totalFileNum
		}()
	}
	logDir := filepath.Dir(logFilePath)
	ext := filepath.Ext(logFilePath)
	prefix := logFilePath[:len(logFilePath)-len(ext)]
	integrityRecords, integritySigner, err := e.loadIntegrityRecords(ctx, logFilePath)
	if err != nil {
		return nil, err
	}
	handleErr := func(err error) error {
		// Ignore the error and append warning for usability.
		if err != io.EOF {
			sctx.GetSessionVars().StmtCtx.AppendWarning(err)
		}
		return nil
	}
	files, err := os.ReadDir(logDir)
	if err != nil {
		return nil, err
	}
	closeFile := func(f *auditLogFile) {
		if f.file == nil {
			return
		}
		terror.Log(f.file.Close())
		f.file = nil
	}
	closeAll := func(files []auditLogFile) {
		for i := range files {
			closeFile(&files[i])
		}
	}
	var candidates []auditLogFile
	walkFn := func(path string, info os.DirEntry) error {
		if info.IsDir() {
			return nil
		}
		// All rotated log files have the same prefix with the original file.
		if !strings.HasPrefix(path, prefix) {
			return nil
		}
		compressed := strings.HasSuffix(path, ".gz")
		if isCtxDone(ctx) {
			return ctx.Err()
		}
		totalFileNum++
		file, err := os.OpenFile(path, os.O_RDONLY, os.ModePerm)
		if err != nil {
			return handleErr(err)
		}
		skip := false
		defer func() {
			if !skip {
				terror.Log(file.Close())
			}
		}()
		// Encryption is not recorded outside the file, so a file is read
		// according to the header it starts with. Files written before the
		// setting was enabled stay readable this way.
		encrypted, err := logcrypt.IsEncrypted(path)
		if err != nil {
			return handleErr(err)
		}
		// Get the file start time.
		fileStartTime, err := e.getFileStartTime(path, file, compressed, encrypted)
		if err != nil {
			if encrypted && err != io.EOF {
				return fmt.Errorf("read encrypted audit log file %s: %w", path, err)
			}
			return handleErr(err)
		}
		candidates = append(candidates, auditLogFile{
			path:       path,
			file:       file,
			start:      fileStartTime,
			compressed: compressed,
			encrypted:  encrypted,
		})
		skip = true
		return nil
	}
	for _, file := range files {
		if err := walkFn(filepath.Join(logDir, file.Name()), file); err != nil {
			closeAll(candidates)
			return nil, err
		}
	}
	// Sort by start time. This is also the rotation order, which is the order
	// the integrity seals were written in.
	slices.SortFunc(candidates, func(a, b auditLogFile) int {
		if c := a.start.Compare(b.start); c != 0 {
			return c
		}
		return strings.Compare(a.path, b.path)
	})
	// Integrity is checked only for the files this query reads: hashing every
	// file in the directory on each query is expensive. The search window still
	// uses the next file in the directory, not just the next returned file, so a
	// missing file widens the window and is not silently skipped.
	var kept []int
	for i := range candidates {
		file := &candidates[i]
		start := types.NewTime(types.FromGoTime(file.start), mysql.TypeDatetime, types.MaxFsp)
		if e.checker.enableTimeCheck {
			notInAllTimeRanges := true
			for _, tr := range e.checker.timeRanges {
				if start.Compare(tr.endTime) <= 0 {
					notInAllTimeRanges = false
					break
				}
			}
			if notInAllTimeRanges {
				closeFile(file)
				continue
			}
			// If we want to get the end time from a compressed file,
			// we need uncompress the whole file which is very slow and consume
			// a lot of memory, so it is checked with the next file below.
			// The end of an encrypted file is a block boundary, not a line
			// boundary, so only files that can be read backwards cheaply
			// provide it.
			if !file.compressed && !file.encrypted {
				fileEndTime, err := e.getFileEndTime(ctx, file.file)
				if err != nil {
					closeFile(file)
					_ = handleErr(err)
					continue
				}
				end := types.NewTime(types.FromGoTime(fileEndTime), mysql.TypeDatetime, types.MaxFsp)
				inTimeRanges := false
				for _, tr := range e.checker.timeRanges {
					if !(start.Compare(tr.endTime) > 0 || end.Compare(tr.startTime) < 0) {
						inTimeRanges = true
						break
					}
				}
				if !inTimeRanges {
					closeFile(file)
					continue
				}
			}
		}
		kept = append(kept, i)
	}
	// Assume no time range overlap in log files and remove unnecessary log files
	// for compressed files: the next file's start time is this file's end.
	// TODO: Apply this file pruning to encrypted logs too. Their rows are still
	// filtered by timestamp, but queries currently scan unnecessary old files.
	if e.checker.enableTimeCheck {
		var filtered []int
		for n, idx := range kept {
			file := &candidates[idx]
			if n == len(kept)-1 || !file.compressed {
				filtered = append(filtered, idx)
				continue
			}
			start := types.NewTime(types.FromGoTime(file.start), mysql.TypeDatetime, types.MaxFsp)
			end := types.NewTime(types.FromGoTime(candidates[kept[n+1]].start), mysql.TypeDatetime, types.MaxFsp)
			inTimeRanges := false
			for _, tr := range e.checker.timeRanges {
				if !(start.Compare(tr.endTime) > 0 || end.Compare(tr.startTime) < 0) {
					inTimeRanges = true
					break
				}
			}
			if inTimeRanges {
				filtered = append(filtered, idx)
			} else {
				closeFile(file)
			}
		}
		kept = filtered
	}
	if integritySigner != nil {
		for _, idx := range kept {
			var rotateTime time.Time
			if idx+1 < len(candidates) {
				rotateTime = candidates[idx+1].start
			}
			if err := e.verifyAuditLogFile(sctx, logFilePath, &candidates[idx], rotateTime, integrityRecords, integritySigner); err != nil {
				closeAll(candidates)
				return nil, err
			}
		}
	}
	ret := make([]logFile, 0, len(kept))
	for _, idx := range kept {
		file := &candidates[idx]
		if _, err := file.file.Seek(0, io.SeekStart); err != nil {
			closeFile(file)
			_ = handleErr(err)
			continue
		}
		ret = append(ret, logFile{
			file:       file.file,
			start:      types.NewTime(types.FromGoTime(file.start), mysql.TypeDatetime, types.MaxFsp),
			compressed: file.compressed,
			path:       file.path,
			encrypted:  file.encrypted,
		})
	}
	return ret, nil
}

func (e *auditLogRetriever) getFileStartTime(path string, file *os.File, compressed, encrypted bool) (time.Time, error) {
	var t time.Time
	reader, err := e.newFileReader(path, file, compressed, encrypted)
	if err != nil {
		return t, err
	}
	line, err := getOneLine(bufio.NewReader(reader))
	if err != nil {
		return t, err
	}

	fields := strings.Split(string(line), "] [")
	if len(fields) <= 0 || len(fields[0]) <= 10 {
		return t, errors.Errorf("malform audit query file %v", file.Name())
	}
	return parseTime(string([]byte(fields[0])[1:]))
}

func (e *auditLogRetriever) getRuntimeStats() execdetails.RuntimeStats {
	return e.stats
}

type auditLogRuntimeStats struct {
	totalFileNum int
	readFileNum  int
	readFile     time.Duration
	initialize   time.Duration
	readFileSize int64
	parseLog     int64
	concurrent   int
}

// String implements the RuntimeStats interface.
func (s *auditLogRuntimeStats) String() string {
	return fmt.Sprintf("initialize: %s, read_file: %s, parse_log: {time:%s, concurrency:%v}, total_file: %v, read_file: %v, read_size: %s",
		execdetails.FormatDuration(s.initialize), execdetails.FormatDuration(s.readFile),
		execdetails.FormatDuration(time.Duration(s.parseLog)), s.concurrent,
		s.totalFileNum, s.readFileNum, memory.FormatBytes(s.readFileSize))
}

// Merge implements the RuntimeStats interface.
func (s *auditLogRuntimeStats) Merge(rs execdetails.RuntimeStats) {
	tmp, ok := rs.(*auditLogRuntimeStats)
	if !ok {
		return
	}
	s.totalFileNum += tmp.totalFileNum
	s.readFileNum += tmp.readFileNum
	s.readFile += tmp.readFile
	s.initialize += tmp.initialize
	s.readFileSize += tmp.readFileSize
	s.parseLog += tmp.parseLog
}

// Clone implements the RuntimeStats interface.
func (s *auditLogRuntimeStats) Clone() execdetails.RuntimeStats {
	newRs := *s
	return &newRs
}

// Tp implements the RuntimeStats interface.
func (s *auditLogRuntimeStats) Tp() int {
	return execdetails.TpAuditLogRuntimeStat
}

func (e *auditLogRetriever) getFileEndTime(ctx context.Context, file *os.File) (time.Time, error) {
	var t time.Time

	stat, err := file.Stat()
	if err != nil {
		return t, err
	}
	endCursor := stat.Size()

	lines, readBytes, err := readLastLines(ctx, file, endCursor)
	if err != nil {
		return t, err
	}
	// read out the file
	if readBytes == 0 {
		return t, errors.Errorf("invalid audit log file %v", file.Name())
	}

	line := lines[len(lines)-1]
	if len(line) == 0 && len(lines) >= 2 {
		line = lines[len(lines)-2]
	}

	fields := strings.Split(line, "] [")
	if len(fields) <= 0 || len(fields[0]) <= 10 {
		return t, errors.Errorf("malform audit query file %v", file.Name())
	}
	return parseTime(string([]byte(fields[0])[1:]))
}

func (e *auditLogRetriever) initializeAsyncParsing(ctx context.Context, sctx sessionctx.Context) {
	e.taskList = make(chan auditLogTask, 1)
	e.wg.Add(1)
	go e.parseDataForAuditLog(ctx, sctx)
}

func (e *auditLogRetriever) memConsume(bytes int64) {
	if e.memTracker != nil {
		e.memTracker.Consume(bytes)
	}
}

func parseTime(s string) (time.Time, error) {
	t, err := time.Parse(auditLogTimeFormat, s)
	if err != nil {
		err = errors.Errorf("string \"%v\" doesn't has a prefix that matches format \"%v\", err: %v", s, logutil.SlowLogTimeFormat, err)
	}
	return t, err
}
