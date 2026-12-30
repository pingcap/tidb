// Copyright 2019 PingCAP, Inc.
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
	"bufio"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"go.uber.org/zap"
)

type signalsKey struct{}

// ParseSlowLogBatchSize is the batch size of slow-log lines for a worker to parse, exported for testing.
var ParseSlowLogBatchSize = 64

// slowLogTimeRangeInternalTolerance only widens internal file pruning and
// reverse-scan stop checks. Rows are still filtered by the original time ranges
// in slowLogChecker. In a real use cluster, the max time unorder drift is 50ms.
// The 1s tolerance should be enough.
const slowLogTimeRangeInternalTolerance = time.Second

// slowQueryRetriever is used to read slow log data.
type slowQueryRetriever struct {
	table                      *model.TableInfo
	outputCols                 []*model.ColumnInfo
	initialized                bool
	extractor                  *plannercore.SlowQueryExtractor
	limit                      uint64
	files                      []logFile
	fileIdx                    int
	fileLine                   int
	checker                    *slowLogChecker
	columnValueFactoryMap      map[string]slowQueryColumnValueFactory
	instanceFactory            func([]types.Datum)
	inMemoryOriginalQueryIndex int

	taskList      chan slowLogTask
	stats         *slowQueryRuntimeStats
	memTracker    *memory.Tracker
	lastFetchSize int64
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

func (e *slowQueryRetriever) retrieve(ctx context.Context, sctx sessionctx.Context) ([][]types.Datum, error) {
	if !e.initialized {
		err := e.initialize(ctx, sctx)
		if err != nil {
			return nil, err
		}
		ctx, e.cancel = context.WithCancel(ctx)
		e.initializeAsyncParsing(ctx, sctx)
	}
	return e.dataForSlowLog(ctx)
}

func (e *slowQueryRetriever) initialize(ctx context.Context, sctx sessionctx.Context) error {
	var err error
	var hasProcessPriv bool
	if pm := privilege.GetPrivilegeManager(sctx); pm != nil {
		hasProcessPriv = pm.RequestVerification(sctx.GetSessionVars().ActiveRoles, "", "", "", mysql.ProcessPriv)
	}
	// initialize column value factories.
	e.columnValueFactoryMap = make(map[string]slowQueryColumnValueFactory, len(e.outputCols))
	e.inMemoryOriginalQueryIndex = -1
	for idx, col := range e.outputCols {
		if strings.EqualFold(col.Name.O, variable.SlowLogInMemoryOriginalQueryStr) {
			e.inMemoryOriginalQueryIndex = idx
			continue
		}
		if col.Name.O == metadef.ClusterTableInstanceColumnName {
			e.instanceFactory, err = getInstanceColumnValueFactory(sctx, idx)
			if err != nil {
				return err
			}
			continue
		}
		factory, err := getColumnValueFactoryByName(col.Name.O, idx)
		if err != nil {
			return err
		}
		if factory == nil {
			panic(fmt.Sprintf("should never happen, should register new column %v into getColumnValueFactoryByName function", col.Name.O))
		}
		e.columnValueFactoryMap[col.Name.O] = factory
	}
	// initialize checker.
	e.checker = &slowLogChecker{
		hasProcessPriv: hasProcessPriv,
		user:           sctx.GetSessionVars().User,
	}
	e.stats = &slowQueryRuntimeStats{}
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
		e.extractor = &plannercore.SlowQueryExtractor{}
	}
	e.initialized = true
	e.files, err = e.getAllFiles(ctx, sctx, sctx.GetSessionVars().SlowQueryFile)
	if e.extractor.Desc {
		slices.Reverse(e.files)
	}
	return err
}

func (e *slowQueryRetriever) close() error {
	for _, f := range e.files {
		err := f.file.Close()
		if err != nil {
			logutil.BgLogger().Error("close slow log file failed.", zap.Error(err))
		}
	}
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
	return nil
}

type parsedSlowLog struct {
	rows [][]types.Datum
	// keys is the slow-query cache lookup for rows. keys[i] identifies rows[i]
	// by Txn_start_ts, Query_time, and the digest prefix. parseLog appends them
	// together, and a limit truncates both slices to the same length.
	keys []slowQueryKey
	err  error
}

func (e *slowQueryRetriever) getNextFile() *logFile {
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

func (e *slowQueryRetriever) getPreviousReader() (*bufio.Reader, error) {
	fileIdx := e.fileIdx
	// fileIdx refer to the next file which should be read
	// so we need to set fileIdx to fileIdx - 2 to get the previous file.
	fileIdx = fileIdx - 2
	if fileIdx < 0 {
		return nil, nil
	}
	file := e.files[fileIdx]
	_, err := file.file.Seek(0, io.SeekStart)
	if err != nil {
		return nil, err
	}
	var reader *bufio.Reader
	if !file.compressed {
		reader = bufio.NewReader(file.file)
	} else {
		gr, err := gzip.NewReader(file.file)
		if err != nil {
			return nil, err
		}
		reader = bufio.NewReader(gr)
	}
	return reader, nil
}

func (e *slowQueryRetriever) getNextReader() (*bufio.Reader, error) {
	file := e.getNextFile()
	if file == nil {
		return nil, nil
	}
	var reader *bufio.Reader
	if !file.compressed {
		reader = bufio.NewReader(file.file)
	} else {
		gr, err := gzip.NewReader(file.file)
		if err != nil {
			return nil, err
		}
		reader = bufio.NewReader(gr)
	}
	return reader, nil
}

func (e *slowQueryRetriever) parseDataForSlowLog(ctx context.Context, sctx sessionctx.Context) {
	defer e.wg.Done()
	batchSize := uint64(ParseSlowLogBatchSize)
	if e.limit > 0 && e.limit < batchSize {
		batchSize = e.limit
	}
	if e.extractor.Desc {
		e.parseSlowLogReversed(ctx, sctx, batchSize)
		return
	}
	reader, _ := e.getNextReader()
	if reader == nil {
		close(e.taskList)
		return
	}
	e.parseSlowLog(ctx, sctx, reader, batchSize)
}

func (e *slowQueryRetriever) dataForSlowLog(ctx context.Context) ([][]types.Datum, error) {
	var (
		task slowLogTask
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

		// parseLog already charged the pre-fill row size. Measure again after the
		// plaintext and instance columns are filled so the next fetch releases
		// the same number of bytes.
		accounted := calculateDatumsSize(rows)

		// Diagnostic mode does not read the cache; in_memory_original_query stays at the
		// zero value set while parsing. Lookups do not consult tidb_redact_log.
		// A nil result also leaves that zero value in place. A successful lookup
		// returns one string per key, and parseLog keeps keys aligned with rows.
		if !diagnosticmode.Enabled() && e.inMemoryOriginalQueryIndex >= 0 {
			unredactedQueries, err := globalSlowQueryCache.getUnredactedQueries(ctx, result.keys)
			if err != nil {
				return nil, err
			}

			if unredactedQueries != nil {
				for i := range rows {
					rows[i][e.inMemoryOriginalQueryIndex] = types.NewStringDatum(unredactedQueries[i])
				}
			}
		}

		if e.instanceFactory != nil {
			for i := range rows {
				e.instanceFactory(rows[i])
			}
		}
		updated := calculateDatumsSize(rows)
		if delta := updated - accounted; delta != 0 {
			e.memConsume(delta)
		}
		e.lastFetchSize = updated
		return rows, nil
	}
}

type slowLogChecker struct {
	// Below fields is used to check privilege.
	hasProcessPriv bool
	user           *auth.UserIdentity
	// Below fields is used to check slow log time valid.
	enableTimeCheck bool
	timeRanges      []*timeRange
}

type timeRange struct {
	startTime types.Time
	endTime   types.Time
}

func (sc *slowLogChecker) hasPrivilege(userName string) bool {
	return sc.hasProcessPriv || sc.user == nil || userName == sc.user.Username
}

func (sc *slowLogChecker) isTimeValid(t types.Time) bool {
	for _, tr := range sc.timeRanges {
		if sc.enableTimeCheck && (t.Compare(tr.startTime) >= 0 && t.Compare(tr.endTime) <= 0) {
			return true
		}
	}
	return !sc.enableTimeCheck
}

func getOneLine(reader *bufio.Reader) ([]byte, error) {
	line, err := util.ReadLine(reader, int(vardef.MaxOfMaxAllowedPacket))
	if err == io.EOF && len(line) > 0 {
		return line, nil
	}
	return line, err
}

type offset struct {
	offset int
	length int
}

type slowLogTask struct {
	resultCh chan parsedSlowLog
}

type slowLogBlock []string

func (e *slowQueryRetriever) getBatchLog(ctx context.Context, reader *bufio.Reader, offset *offset, batchSize uint64) ([]string, error) {
	var line string
	log := make([]string, 0, batchSize)
	for range batchSize {
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			e.fileLine++
			lineByte, err := getOneLine(reader)
			if err != nil {
				if err == io.EOF {
					e.fileLine = 0
					newReader, err2 := e.getNextReader()
					if newReader == nil || err2 != nil {
						return log, err2
					}
					offset.length = len(log)
					reader.Reset(newReader)
					continue
				}
				return log, err
			}
			line = string(hack.String(lineByte))
			log = append(log, line)
			if strings.HasSuffix(line, variable.SlowLogSQLSuffixStr) {
				if strings.HasPrefix(line, "use") || strings.HasPrefix(line, variable.SlowLogRowPrefixStr) {
					continue
				}
				break
			}
		}
	}
	return log, nil
}

type slowLogReverseScanner struct {
	e  *slowQueryRetriever
	tz *time.Location

	file      *logFile
	endCursor int64

	// For compressed files we can only scan forward. We read all blocks and then
	// return them in reverse order.
	compressedBlocks []slowLogBlock
	compressedIdx    int

	// pendingBlock stores a log block in reverse order while scanning backwards.
	pendingBlock        []string
	pendingHasSQLSuffix bool

	cachedLines []string
	cachedIdx   int

	minStartTime types.Time
	hasMinStart  bool
	finished     bool
}

func newSlowLogReverseScanner(e *slowQueryRetriever, sctx sessionctx.Context) *slowLogReverseScanner {
	tz := sctx.GetSessionVars().Location()
	scanner := &slowLogReverseScanner{
		e:            e,
		tz:           tz,
		pendingBlock: make([]string, 0, 8),
		cachedIdx:    -1,
	}
	if e.checker != nil && e.checker.enableTimeCheck && len(e.checker.timeRanges) > 0 {
		minStart := e.checker.timeRanges[0].startTime
		for _, tr := range e.checker.timeRanges[1:] {
			if tr.startTime.Compare(minStart) < 0 {
				minStart = tr.startTime
			}
		}
		scanner.minStartTime = slowLogTimeWithTolerance(minStart, tz, -slowLogTimeRangeInternalTolerance)
		scanner.hasMinStart = true
	}
	return scanner
}

// DashboardSlowLogReadBlockCnt4Test is only used in tests
var DashboardSlowLogReadBlockCnt4Test int

func (s *slowLogReverseScanner) nextBatch(ctx context.Context, batchSize uint64) ([]string, error) {
	if s.finished {
		return nil, nil
	}

	blocks := make([]slowLogBlock, 0, batchSize)
	for uint64(len(blocks)) < batchSize {
		block, err := s.nextBlock(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if intest.InTest {
			DashboardSlowLogReadBlockCnt4Test++
		}
		if s.hasMinStart && len(block) > 0 && strings.HasPrefix(block[0], variable.SlowLogStartPrefixStr) {
			t, err := ParseTime(block[0][len(variable.SlowLogStartPrefixStr):])
			if err == nil {
				timeValue := types.NewTime(types.FromGoTime(t.In(s.tz)), mysql.TypeDatetime, types.MaxFsp)
				if timeValue.Compare(s.minStartTime) < 0 {
					s.finished = true
					break
				}
			}
		}
		blocks = append(blocks, block)
	}

	if len(blocks) == 0 {
		return nil, nil
	}

	lines := make([]string, 0, len(blocks)*len(blocks[0]))
	for _, block := range blocks {
		lines = append(lines, block...) // nozero
	}
	return lines, nil
}

func (s *slowLogReverseScanner) nextBlock(ctx context.Context) (slowLogBlock, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		if s.compressedBlocks != nil {
			if s.compressedIdx < 0 {
				s.compressedBlocks = nil
				s.compressedIdx = 0
				s.file = nil
				continue
			}
			block := s.compressedBlocks[s.compressedIdx]
			s.compressedIdx--
			hasSQLSuffix := false
			for _, line := range block {
				if strings.HasSuffix(line, variable.SlowLogSQLSuffixStr) {
					if strings.HasPrefix(line, "use") || strings.HasPrefix(line, variable.SlowLogRowPrefixStr) {
						continue
					}
					hasSQLSuffix = true
					break
				}
			}
			if !hasSQLSuffix {
				if !s.pendingHasSQLSuffix {
					continue
				}
				merged := make(slowLogBlock, 0, len(block)+len(s.pendingBlock))
				merged = append(merged, block...)
				for j := len(s.pendingBlock) - 1; j >= 0; j-- {
					merged = append(merged, s.pendingBlock[j])
				}
				s.pendingBlock = s.pendingBlock[:0]
				s.pendingHasSQLSuffix = false
				return merged, nil
			}
			return block, nil
		}

		if s.file == nil {
			file := s.e.getNextFile()
			if file == nil {
				return nil, io.EOF
			}
			s.file = file
			s.cachedLines = nil
			s.cachedIdx = -1
			if file.compressed {
				if err := s.loadCompressedBlocks(ctx, file.file); err != nil {
					return nil, err
				}
				s.compressedIdx = len(s.compressedBlocks) - 1
				continue
			}
			stat, err := file.file.Stat()
			if err != nil {
				return nil, err
			}
			s.endCursor = stat.Size()
		}

		if s.cachedIdx < 0 {
			lines, readBytes, err := readLastLines(ctx, s.file.file, s.endCursor)
			if err != nil {
				return nil, err
			}
			if readBytes == 0 {
				// Reach the beginning of the current file.
				s.file = nil
				s.endCursor = 0
				s.cachedLines = nil
				s.cachedIdx = -1
				continue
			}
			s.endCursor -= int64(readBytes)
			s.cachedLines = lines
			s.cachedIdx = len(lines) - 1
			continue
		}

		line := s.cachedLines[s.cachedIdx]
		s.cachedIdx--
		if len(s.pendingBlock) == 0 && len(line) == 0 {
			continue
		}
		s.pendingBlock = append(s.pendingBlock, line)
		if strings.HasSuffix(line, variable.SlowLogSQLSuffixStr) {
			if strings.HasPrefix(line, "use") || strings.HasPrefix(line, variable.SlowLogRowPrefixStr) {
				continue
			}
			s.pendingHasSQLSuffix = true
		}
		// revert the block when we meet the start prefix. In reverse scanning, start
		// prefix means the end of a block.
		if strings.HasPrefix(line, variable.SlowLogStartPrefixStr) {
			if !s.pendingHasSQLSuffix {
				s.pendingBlock = s.pendingBlock[:0]
				s.pendingHasSQLSuffix = false
				continue
			}
			block := make(slowLogBlock, len(s.pendingBlock))
			for j := range s.pendingBlock {
				block[j] = s.pendingBlock[len(s.pendingBlock)-1-j]
			}
			s.pendingBlock = s.pendingBlock[:0]
			s.pendingHasSQLSuffix = false
			return block, nil
		}
	}
}

func (s *slowLogReverseScanner) loadCompressedBlocks(ctx context.Context, file *os.File) error {
	_, err := file.Seek(0, io.SeekStart)
	if err != nil {
		return err
	}
	gr, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer func() { _ = gr.Close() }()

	reader := bufio.NewReader(gr)
	blocks := make([]slowLogBlock, 0)
	var (
		block        slowLogBlock
		hasStartFlag bool
	)
	for {
		if err2 := ctx.Err(); err2 != nil {
			return err2
		}
		lineByte, err := getOneLine(reader)
		if err != nil {
			// TODO(lance6716): only load one needed blocks to reduce memory usage.
			if err == io.EOF {
				if len(block) > 0 {
					blocks = append(blocks, block)
				}
				s.compressedBlocks = blocks
				return nil
			}
			return err
		}
		line := string(hack.String(lineByte))
		if strings.HasPrefix(line, variable.SlowLogStartPrefixStr) {
			if hasStartFlag {
				block = block[:0]
			} else {
				hasStartFlag = true
			}
		}
		if hasStartFlag {
			block = append(block, line)
			if strings.HasSuffix(line, variable.SlowLogSQLSuffixStr) {
				if strings.HasPrefix(line, "use") || strings.HasPrefix(line, variable.SlowLogRowPrefixStr) {
					continue
				}
				blocks = append(blocks, block)
				block = make(slowLogBlock, 0, 8)
				hasStartFlag = false
			}
		}
	}
}

type slowLogBatchGetter func(ctx context.Context, batchSize uint64) ([]string, error)

func (e *slowQueryRetriever) parseSlowLog(
	ctx context.Context,
	sctx sessionctx.Context,
	reader *bufio.Reader,
	batchSize uint64,
) {
	offset := offset{offset: 0, length: 0}
	nextBatch := func(ctx context.Context, batchSize uint64) ([]string, error) {
		return e.getBatchLog(ctx, reader, &offset, batchSize)
	}
	afterBatch := func() {
		offset.offset = e.fileLine
		offset.length = 0
	}
	e.parseSlowLogByBatchGetter(ctx, sctx, batchSize, &offset, nextBatch, afterBatch)
}

func (e *slowQueryRetriever) parseSlowLogReversed(ctx context.Context, sctx sessionctx.Context, batchSize uint64) {
	scanner := newSlowLogReverseScanner(e, sctx)
	offset := offset{offset: 0, length: 0}
	e.parseSlowLogByBatchGetter(ctx, sctx, batchSize, &offset, scanner.nextBatch, nil)
}

func (e *slowQueryRetriever) parseSlowLogByBatchGetter(
	ctx context.Context,
	sctx sessionctx.Context,
	batchSize uint64,
	off *offset,
	nextBatch slowLogBatchGetter,
	afterBatch func(),
) {
	defer close(e.taskList)

	if e.limit > 0 {
		e.parseSlowLogByBatchGetterWithLimit(ctx, sctx, batchSize, off, nextBatch, afterBatch)
		return
	}

	concurrent := sctx.GetSessionVars().Concurrency.DistSQLScanConcurrency()
	ch := make(chan struct{}, concurrent)
	if e.stats != nil {
		e.stats.concurrent = concurrent
	}
	defer close(ch)

	for {
		startTime := time.Now()
		log, err := nextBatch(ctx, batchSize)
		if e.stats != nil {
			e.stats.readFile += time.Since(startTime)
		}
		if err != nil {
			t := slowLogTask{resultCh: make(chan parsedSlowLog, 1)}
			select {
			case <-ctx.Done():
				return
			case e.taskList <- t:
			}
			e.sendParsedSlowLogCh(t, parsedSlowLog{err: err})
			return
		}
		if len(log) == 0 {
			return
		}
		failpoint.Inject("mockReadSlowLogSlow", func(val failpoint.Value) {
			if val.(bool) {
				signals := ctx.Value(signalsKey{}).([]chan int)
				signals[0] <- 1
				<-signals[1]
			}
		})
		t := slowLogTask{resultCh: make(chan parsedSlowLog, 1)}
		start := *off
		ch <- struct{}{}
		select {
		case <-ctx.Done():
			return
		case e.taskList <- t:
		}
		e.wg.Add(1)
		go func(log []string, start offset, t slowLogTask) {
			defer e.wg.Done()
			result, keys, err := e.parseLog(ctx, sctx, log, start)
			e.sendParsedSlowLogCh(t, parsedSlowLog{rows: result, keys: keys, err: err})
			<-ch
		}(log, start, t)
		if afterBatch != nil {
			afterBatch()
		}
		if ctx.Err() != nil {
			return
		}
	}
}

// parseSlowLogByBatchGetterWithLimit has some differences with parseSlowLogByBatchGetter:
// 1. It guarantees that the number of parsed slow logs will not exceed e.limit.
// 2. It parses slow logs serially instead of concurrently.
func (e *slowQueryRetriever) parseSlowLogByBatchGetterWithLimit(
	ctx context.Context,
	sctx sessionctx.Context,
	batchSizeFromCaller uint64,
	off *offset,
	nextBatch slowLogBatchGetter,
	afterBatch func(),
) {
	target := e.limit
	var produced uint64
	for produced < target {
		remaining := target - produced
		batchSize := min(batchSizeFromCaller, remaining)
		startTime := time.Now()
		log, err := nextBatch(ctx, batchSize)
		if e.stats != nil {
			e.stats.readFile += time.Since(startTime)
		}
		if err != nil {
			t := slowLogTask{resultCh: make(chan parsedSlowLog, 1)}
			select {
			case <-ctx.Done():
				return
			case e.taskList <- t:
			}
			e.sendParsedSlowLogCh(t, parsedSlowLog{err: err})
			return
		}
		if len(log) == 0 {
			return
		}
		failpoint.Inject("mockReadSlowLogSlow", func(val failpoint.Value) {
			if val.(bool) {
				signals := ctx.Value(signalsKey{}).([]chan int)
				signals[0] <- 1
				<-signals[1]
			}
		})
		t := slowLogTask{resultCh: make(chan parsedSlowLog, 1)}
		start := *off
		select {
		case <-ctx.Done():
			return
		case e.taskList <- t:
		}
		resultData, keys, err := e.parseLog(ctx, sctx, log, start)
		if err != nil {
			e.sendParsedSlowLogCh(t, parsedSlowLog{err: err})
			return
		}
		if remaining < uint64(len(resultData)) {
			resultData = resultData[:remaining]
			keys = keys[:remaining]
		}
		produced += uint64(len(resultData))
		e.sendParsedSlowLogCh(t, parsedSlowLog{rows: resultData, keys: keys, err: nil})
		if afterBatch != nil {
			afterBatch()
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func (*slowQueryRetriever) sendParsedSlowLogCh(t slowLogTask, re parsedSlowLog) {
	select {
	case t.resultCh <- re:
	default:
		return
	}
}

func getLineIndex(offset offset, index int) int {
	var fileLine int
	if offset.length <= index {
		fileLine = index - offset.length + 1
	} else {
		fileLine = offset.offset + index + 1
	}
	return fileLine
}

// findMatchedRightBracket returns the rightBracket index which matchs line[leftBracketIdx]
// leftBracketIdx should be valid string index for line
// Returns -1 if invalid inputs are given
func findMatchedRightBracket(line string, leftBracketIdx int) int {
	leftBracket := line[leftBracketIdx]
	rightBracket := byte('}')
	if leftBracket == '[' {
		rightBracket = ']'
	} else if leftBracket != '{' {
		return -1
	}
	lineLength := len(line)
	current := leftBracketIdx
	leftBracketCnt := 0
	for current < lineLength {
		b := line[current]
		if b == leftBracket {
			leftBracketCnt++
			current++
		} else if b == rightBracket {
			leftBracketCnt--
			if leftBracketCnt > 0 {
				current++
			} else if leftBracketCnt == 0 {
				if current+1 < lineLength && line[current+1] != ' ' {
					return -1
				}
				return current
			} else {
				return -1
			}
		} else {
			current++
		}
	}
	return -1
}

func isLetterOrNumeric(b byte) bool {
	return ('A' <= b && b <= 'Z') || ('a' <= b && b <= 'z') || ('0' <= b && b <= '9')
}

// splitByColon split a line like "field: value field: value..."
// Note:
// 1. field string's first character can only be ASCII letters or digits, and can't contain ':'
// 2. value string may be surrounded by brackets, allowed brackets includes "[]" and "{}",  like {key: value,{key: value}}
// "[]" can only be nested inside "[]"; "{}" can only be nested inside "{}"
// 3. value string can't contain ' ' character unless it is inside brackets
func splitByColon(line string) (fields []string, values []string) {
	fields = make([]string, 0, 1)
	values = make([]string, 0, 1)

	lineLength := len(line)
	parseKey := true
	start := 0
	errMsg := ""
	for current := 0; current < lineLength; {
		if parseKey {
			// Find key start
			for current < lineLength && !isLetterOrNumeric(line[current]) {
				current++
			}
			start = current
			if current >= lineLength {
				break
			}
			for current < lineLength && line[current] != ':' {
				current++
			}
			fields = append(fields, line[start:current])
			parseKey = false
			current += 2 // bypass ": "
			if current >= lineLength {
				// last empty value
				values = append(values, "")
			}
		} else {
			start = current
			if current < lineLength && (line[current] == '{' || line[current] == '[') {
				rBraceIdx := findMatchedRightBracket(line, current)
				if rBraceIdx == -1 {
					errMsg = "Braces matched error"
					break
				}
				current = rBraceIdx + 1
			} else {
				for current < lineLength && line[current] != ' ' {
					current++
				}
				// Meet empty value cases: "Key: Key:"
				if current > 0 && line[current-1] == ':' {
					values = append(values, "")
					current = start
					parseKey = true
					continue
				}
			}
			values = append(values, line[start:min(current, len(line))])
			parseKey = true
		}
	}
	if len(errMsg) > 0 {
		logutil.BgLogger().Warn("slow query parse slow log error", zap.String("Error", errMsg), zap.String("Log", line))
		return nil, nil
	}
	if len(fields) != len(values) {
		logutil.BgLogger().Warn("slow query parse slow log error", zap.Int("field_count", len(fields)), zap.Int("value_count", len(values)), zap.String("Log", line))
		return nil, nil
	}
	return fields, values
}

func (e *slowQueryRetriever) parseLog(ctx context.Context, sctx sessionctx.Context, log []string, offset offset) (data [][]types.Datum, keys []slowQueryKey, err error) {
	start := time.Now()
	logSize := calculateLogSize(log)
	defer e.memConsume(-logSize)
	defer func() {
		if r := recover(); r != nil {
			err = util.GetRecoverError(r)
			buf := make([]byte, 4096)
			stackSize := runtime.Stack(buf, false)
			buf = buf[:stackSize]
			logutil.BgLogger().Warn("slow query parse slow log panic", zap.Error(err), zap.String("stack", string(buf)))
		}
		if e.stats != nil {
			atomic.AddInt64(&e.stats.parseLog, int64(time.Since(start)))
		}
	}()
	e.memConsume(logSize)
	failpoint.Inject("errorMockParseSlowLogPanic", func(val failpoint.Value) {
		if val.(bool) {
			panic("panic test")
		}
	})
	var row []types.Datum
	var key slowQueryKey
	user := ""
	tz := sctx.GetSessionVars().Location()
	startFlag := false
	for index, line := range log {
		if err2 := ctx.Err(); err2 != nil {
			return nil, nil, err2
		}
		fileLine := getLineIndex(offset, index)
		if !startFlag && strings.HasPrefix(line, variable.SlowLogStartPrefixStr) {
			row = make([]types.Datum, len(e.outputCols))
			key = slowQueryKey{}
			user = ""
			valid := e.setColumnValue(sctx, row, tz, variable.SlowLogTimeStr, line[len(variable.SlowLogStartPrefixStr):], e.checker, fileLine)
			if valid {
				startFlag = true
			}
			continue
		}
		if startFlag {
			if strings.HasPrefix(line, variable.SlowLogRowPrefixStr) {
				line = line[len(variable.SlowLogRowPrefixStr):]
				valid := true
				if strings.HasPrefix(line, variable.SlowLogPrevStmtPrefix) {
					valid = e.setColumnValue(sctx, row, tz, variable.SlowLogPrevStmt, line[len(variable.SlowLogPrevStmtPrefix):], e.checker, fileLine)
				} else if strings.HasPrefix(line, variable.SlowLogUserAndHostStr+variable.SlowLogSpaceMarkStr) {
					value := line[len(variable.SlowLogUserAndHostStr+variable.SlowLogSpaceMarkStr):]
					fields := strings.SplitN(value, "@", 2)
					if len(fields) < 2 {
						continue
					}
					user = parseUserOrHostValue(fields[0])
					if e.checker != nil && !e.checker.hasPrivilege(user) {
						startFlag = false
						continue
					}
					valid = e.setColumnValue(sctx, row, tz, variable.SlowLogUserStr, user, e.checker, fileLine)
					if !valid {
						startFlag = false
						continue
					}
					host := parseUserOrHostValue(fields[1])
					valid = e.setColumnValue(sctx, row, tz, variable.SlowLogHostStr, host, e.checker, fileLine)
				} else if strings.HasPrefix(line, variable.SlowLogCopBackoffPrefix) {
					valid = e.setColumnValue(sctx, row, tz, variable.SlowLogBackoffDetail, line, e.checker, fileLine)
				} else if strings.HasPrefix(line, variable.SlowLogWarnings+variable.SlowLogSpaceMarkStr) {
					line = line[len(variable.SlowLogWarnings+variable.SlowLogSpaceMarkStr):]
					valid = e.setColumnValue(sctx, row, tz, variable.SlowLogWarnings, line, e.checker, fileLine)
				} else if strings.HasPrefix(line, variable.SlowLogSessionConnectAttrs+variable.SlowLogSpaceMarkStr) {
					line = line[len(variable.SlowLogSessionConnectAttrs+variable.SlowLogSpaceMarkStr):]
					valid = e.setColumnValue(sctx, row, tz, variable.SlowLogSessionConnectAttrs, line, e.checker, fileLine)
				} else if strings.HasPrefix(line, variable.SlowLogDBStr+variable.SlowLogSpaceMarkStr) {
					line = line[len(variable.SlowLogDBStr+variable.SlowLogSpaceMarkStr):]
					valid = e.setColumnValue(sctx, row, tz, variable.SlowLogDBStr, line, e.checker, fileLine)
				} else {
					fields, values := splitByColon(line)
					for i := range fields {
						updateSlowQueryKey(&key, fields[i], values[i])
						valid := e.setColumnValue(sctx, row, tz, fields[i], values[i], e.checker, fileLine)
						if !valid {
							startFlag = false
							break
						}
					}
				}
				if !valid {
					startFlag = false
				}
			} else if strings.HasSuffix(line, variable.SlowLogSQLSuffixStr) {
				if strings.HasPrefix(line, "use") {
					// `use DB` statements in the slow log is used to keep it be compatible with MySQL,
					// since we already get the current DB from the `# DB` field, we can ignore it here,
					// please see https://github.com/pingcap/tidb/issues/17846 for more details.
					continue
				}
				if e.checker != nil && !e.checker.hasPrivilege(user) {
					startFlag = false
					continue
				}
				// Get the sql string, and mark the start flag to false.
				_ = e.setColumnValue(sctx, row, tz, variable.SlowLogQuerySQLStr, string(hack.Slice(line)), e.checker, fileLine)
				e.setDefaultValue(row)
				e.memConsume(types.EstimatedMemUsage(row, 1))
				data = append(data, row)
				keys = append(keys, key)
				startFlag = false
			} else {
				startFlag = false
			}
		}
	}
	return data, keys, nil
}

func updateSlowQueryKey(key *slowQueryKey, field, value string) {
	switch field {
	case variable.SlowLogTxnStartTSStr:
		if txnStartTS, err := strconv.ParseUint(value, 10, 64); err == nil {
			key.txnStartTS = txnStartTS
		}
	case variable.SlowLogQueryTimeStr:
		if queryTime, err := strconv.ParseFloat(value, 64); err == nil {
			key.queryTime = queryTime
		}
	case variable.SlowLogDigestStr:
		key.digest = value
		if len(key.digest) > 10 {
			key.digest = key.digest[:10]
		}
	}
}

func (e *slowQueryRetriever) setColumnValue(sctx sessionctx.Context, row []types.Datum, tz *time.Location, field, value string, checker *slowLogChecker, lineNum int) bool {
	factory := e.columnValueFactoryMap[field]
	if factory == nil {
		// Fix issue 34320, when slow log time is not in the output columns, the time filter condition is mistakenly discard.
		if field == variable.SlowLogTimeStr && checker != nil {
			t, err := ParseTime(value)
			if err != nil {
				err = fmt.Errorf("Parse slow log at line %v, failed field is %v, failed value is %v, error is %v", lineNum, field, value, err)
				sctx.GetSessionVars().StmtCtx.AppendWarning(err)
				return false
			}
			timeValue := types.NewTime(types.FromGoTime(t.In(tz)), mysql.TypeTimestamp, types.MaxFsp)
			return checker.isTimeValid(timeValue)
		}
		return true
	}
	valid, err := factory(row, value, tz, checker)
	if err != nil {
		err = fmt.Errorf("Parse slow log at line %v, failed field is %v, failed value is %v, error is %v", lineNum, field, value, err)
		sctx.GetSessionVars().StmtCtx.AppendWarning(err)
		return true
	}
	return valid
}

func (e *slowQueryRetriever) setDefaultValue(row []types.Datum) {
	for i := range row {
		if !row[i].IsNull() {
			continue
		}
		row[i] = table.GetZeroValue(e.outputCols[i])
	}
}

type slowQueryColumnValueFactory func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (valid bool, err error)

func parseUserOrHostValue(value string) string {
	// the new User&Host format: root[root] @ localhost [127.0.0.1]
	tmp := strings.Split(value, "[")
	return strings.TrimSpace(tmp[0])
}

func getColumnValueFactoryByName(colName string, columnIdx int) (slowQueryColumnValueFactory, error) {
	switch colName {
	case variable.SlowLogTimeStr:
		return func(row []types.Datum, value string, tz *time.Location, checker *slowLogChecker) (bool, error) {
			t, err := ParseTime(value)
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
	case variable.SlowLogBackoffDetail:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (bool, error) {
			backoffDetail := row[columnIdx].GetString()
			if len(backoffDetail) > 0 {
				backoffDetail += " "
			}
			backoffDetail += value
			row[columnIdx] = types.NewStringDatum(backoffDetail)
			return true, nil
		}, nil
	case variable.SlowLogPlan:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (bool, error) {
			plan := parsePlan(value)
			row[columnIdx] = types.NewStringDatum(plan)
			return true, nil
		}, nil
	case variable.SlowLogBinaryPlan:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (bool, error) {
			if strings.HasPrefix(value, variable.SlowLogBinaryPlanPrefix) {
				value = value[len(variable.SlowLogBinaryPlanPrefix) : len(value)-len(variable.SlowLogPlanSuffix)]
			}
			row[columnIdx] = types.NewStringDatum(value)
			return true, nil
		}, nil
	case variable.SlowLogConnIDStr, variable.SlowLogExecRetryCount, variable.SlowLogPreprocSubQueriesStr,
		execdetails.WriteKeysStr, execdetails.WriteSizeStr, execdetails.PrewriteRegionStr, execdetails.TxnRetryStr,
		execdetails.RequestCountStr, execdetails.TotalKeysStr, execdetails.ProcessKeysStr,
		execdetails.RocksdbDeleteSkippedCountStr, execdetails.RocksdbKeySkippedCountStr,
		execdetails.RocksdbBlockCacheHitCountStr, execdetails.RocksdbBlockReadCountStr,
		variable.SlowLogTxnStartTSStr, execdetails.RocksdbBlockReadByteStr,
		execdetails.IARemoteReadSegmentCountStr, execdetails.IARemoteReadSegmentSizeStr:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (valid bool, err error) {
			v, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				return false, err
			}
			row[columnIdx] = types.NewUintDatum(v)
			return true, nil
		}, nil
	case variable.SlowLogExecRetryTime, variable.SlowLogQueryTimeStr, variable.SlowLogParseTimeStr,
		variable.SlowLogCompileTimeStr, variable.SlowLogRewriteTimeStr, variable.SlowLogPreProcSubQueryTimeStr,
		variable.SlowLogOptimizeTimeStr, variable.SlowLogWaitTSTimeStr, execdetails.PreWriteTimeStr,
		execdetails.WaitPrewriteBinlogTimeStr, execdetails.CommitTimeStr, execdetails.GetCommitTSTimeStr,
		execdetails.CommitBackoffTimeStr, execdetails.ResolveLockTimeStr, execdetails.LocalLatchWaitTimeStr,
		execdetails.CopTimeStr, execdetails.ProcessTimeStr, execdetails.WaitTimeStr, execdetails.BackoffTimeStr,
		execdetails.LockKeysTimeStr, variable.SlowLogCopProcAvg, variable.SlowLogCopProcP90, variable.SlowLogCopProcMax,
		variable.SlowLogCopWaitAvg, variable.SlowLogCopWaitP90, variable.SlowLogCopWaitMax, variable.SlowLogKVTotal,
		variable.SlowLogPDTotal, variable.SlowLogBackoffTotal, variable.SlowLogWriteSQLRespTotal, variable.SlowLogRRU,
		variable.SlowLogWRU, variable.SlowLogWaitRUDuration, variable.SlowLogTidbCPUUsageDuration, variable.SlowLogTikvCPUUsageDuration,
		variable.SlowLogMemArbitration, execdetails.IARemoteReadSegmentWaitTimeStr:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (valid bool, err error) {
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return false, err
			}
			row[columnIdx] = types.NewFloat64Datum(v)
			return true, nil
		}, nil
	case variable.SlowLogUserStr, variable.SlowLogHostStr, execdetails.BackoffTypesStr, variable.SlowLogDBStr, variable.SlowLogIndexNamesStr, variable.SlowLogDigestStr,
		variable.SlowLogStatsInfoStr, variable.SlowLogCopProcAddr, variable.SlowLogCopWaitAddr, variable.SlowLogPlanDigest,
		variable.SlowLogPrevStmt, variable.SlowLogQuerySQLStr, variable.SlowLogWarnings, variable.SlowLogSessAliasStr,
		variable.SlowLogResourceGroup, execdetails.ReadPoolTaskDetailsStr:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (valid bool, err error) {
			row[columnIdx] = types.NewStringDatum(value)
			return true, nil
		}, nil
	case variable.SlowLogMemMax, variable.SlowLogDiskMax, variable.SlowLogResultRows, variable.SlowLogUnpackedBytesSentTiKVTotal,
		variable.SlowLogUnpackedBytesReceivedTiKVTotal, variable.SlowLogUnpackedBytesSentTiKVCrossZone, variable.SlowLogUnpackedBytesReceivedTiKVCrossZone,
		variable.SlowLogUnpackedBytesSentTiFlashTotal, variable.SlowLogUnpackedBytesReceivedTiFlashTotal, variable.SlowLogUnpackedBytesSentTiFlashCrossZone,
		variable.SlowLogUnpackedBytesReceivedTiFlashCrossZone:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (valid bool, err error) {
			v, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return false, err
			}
			row[columnIdx] = types.NewIntDatum(v)
			return true, nil
		}, nil
	case variable.SlowLogPrepared, variable.SlowLogSucc, variable.SlowLogPlanFromCache, variable.SlowLogPlanFromBinding,
		variable.SlowLogIsInternalStr, variable.SlowLogIsExplicitTxn, variable.SlowLogIsWriteCacheTable, variable.SlowLogHasMoreResults,
		variable.SlowLogStorageFromKV, variable.SlowLogStorageFromMPP:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (valid bool, err error) {
			v, err := strconv.ParseBool(value)
			if err != nil {
				return false, err
			}
			row[columnIdx] = types.NewDatum(v)
			return true, nil
		}, nil
	case variable.SlowLogSessionConnectAttrs:
		return func(row []types.Datum, value string, _ *time.Location, _ *slowLogChecker) (valid bool, err error) {
			if len(value) == 0 {
				return true, nil
			}
			bj, err := types.ParseBinaryJSONFromString(value)
			if err != nil {
				return false, err
			}
			row[columnIdx] = types.NewDatum(bj)
			return true, nil
		}, nil
	}
	return nil, nil
}

func getInstanceColumnValueFactory(sctx sessionctx.Context, columnIdx int) (func(row []types.Datum), error) {
	instanceAddr, err := infoschema.GetInstanceAddr(sctx)
	if err != nil {
		return nil, err
	}
	return func(row []types.Datum) {
		row[columnIdx] = types.NewStringDatum(instanceAddr)
	}, nil
}

func parsePlan(planString string) string {
	if len(planString) <= len(variable.SlowLogPlanPrefix)+len(variable.SlowLogPlanSuffix) {
		return planString
	}
	planString = planString[len(variable.SlowLogPlanPrefix) : len(planString)-len(variable.SlowLogPlanSuffix)]
	decodePlanString, err := plancodec.DecodePlan(planString)
	if err == nil {
		planString = decodePlanString
	} else {
		logutil.BgLogger().Error("decode plan in slow log failed", zap.String("plan", planString), zap.Error(err))
	}
	return planString
}

// ParseTime exports for testing.
func ParseTime(s string) (time.Time, error) {
	t, err := time.Parse(logutil.SlowLogTimeFormat, s)
	if err != nil {
		// This is for compatibility.
		t, err = time.Parse(logutil.OldSlowLogTimeFormat, s)
		if err != nil {
			err = errors.Errorf("string \"%v\" doesn't has a prefix that matches format \"%v\", err: %v", s, logutil.SlowLogTimeFormat, err)
		}
	}
	return t, err
}

type logFile struct {
	file       *os.File   // The opened file handle
	start      types.Time // The start time of the log file
	compressed bool       // The file is compressed or not
}

// getAllFiles is used to get all slow-log needed to parse, it is exported for test.
func (e *slowQueryRetriever) getAllFiles(ctx context.Context, sctx sessionctx.Context, logFilePath string) ([]logFile, error) {
	totalFileNum := 0
	if e.stats != nil {
		startTime := time.Now()
		defer func() {
			e.stats.initialize = time.Since(startTime)
			e.stats.totalFileNum = totalFileNum
		}()
	}
	var logFiles []logFile
	logDir := filepath.Dir(logFilePath)
	ext := filepath.Ext(logFilePath)
	prefix := logFilePath[:len(logFilePath)-len(ext)]
	handleErr := func(err error) error {
		// Ignore the error and append warning for usability.
		if err != io.EOF {
			sctx.GetSessionVars().StmtCtx.AppendWarning(err)
		}
		return nil
	}
	// Open the current file before listing the directory. If it's rotated after that, the opened file still has the
	// rows logged so far, while the listing may miss its new name.
	currentPath := filepath.Join(logDir, filepath.Base(logFilePath))
	currentFile, currentInfo := openCurrentSlowLog(currentPath)
	failpoint.InjectCall("beforeReadSlowLogDir")
	files, err := os.ReadDir(logDir)
	if err != nil {
		if currentFile != nil {
			terror.Log(currentFile.Close())
		}
		return nil, err
	}
	failpoint.InjectCall("afterReadSlowLogDir")
	tz := sctx.GetSessionVars().Location()
	addFile := func(file *os.File, compressed bool) error {
		totalFileNum++
		skip := false
		defer func() {
			if !skip {
				terror.Log(file.Close())
			}
		}()
		// Get the file start time.
		fileStartTime, err := e.getFileStartTime(ctx, file, compressed)
		if err != nil {
			return handleErr(err)
		}
		start := types.NewTime(types.FromGoTime(fileStartTime.In(tz)), mysql.TypeDatetime, types.MaxFsp)
		if e.checker.enableTimeCheck {
			notInAllTimeRanges := true
			for _, tr := range e.checker.timeRanges {
				if start.Compare(slowLogTimeWithTolerance(tr.endTime, tz, slowLogTimeRangeInternalTolerance)) <= 0 {
					notInAllTimeRanges = false
					break
				}
			}
			if notInAllTimeRanges {
				return nil
			}
		}

		// If we want to get the end time from a compressed file,
		// we need uncompress the whole file which is very slow and consume a lot of memory.
		if !compressed {
			// Get the file end time.
			fileEndTime, err := e.getFileEndTime(ctx, file)
			if err != nil {
				return handleErr(err)
			}
			if e.checker.enableTimeCheck {
				end := types.NewTime(types.FromGoTime(fileEndTime.In(tz)), mysql.TypeDatetime, types.MaxFsp)
				inTimeRanges := false
				for _, tr := range e.checker.timeRanges {
					if slowLogMayOverlapTimeRangeWithTolerance(start, end, tr, tz) {
						inTimeRanges = true
						break
					}
				}
				if !inTimeRanges {
					return nil
				}
			}
		}
		_, err = file.Seek(0, io.SeekStart)
		if err != nil {
			return handleErr(err)
		}
		logFiles = append(logFiles, logFile{
			file:       file,
			start:      start,
			compressed: compressed,
		})
		skip = true
		return nil
	}
	walkFn := func(path string, info os.DirEntry) error {
		if info.IsDir() {
			return nil
		}
		// All rotated log files have the same prefix with the original file.
		if !strings.HasPrefix(path, prefix) {
			return nil
		}
		if err2 := ctx.Err(); err2 != nil {
			return err2
		}
		if currentFile != nil && path == currentPath {
			return nil
		}
		file, err := os.OpenFile(path, os.O_RDONLY, os.ModePerm)
		if err != nil {
			totalFileNum++
			return handleErr(err)
		}
		if currentFile != nil {
			// The current file may be listed with its rotated name.
			if fileInfo, err := file.Stat(); err == nil && os.SameFile(currentInfo, fileInfo) {
				terror.Log(file.Close())
				return nil
			}
		}
		return addFile(file, strings.HasSuffix(path, ".gz"))
	}
	if currentFile != nil {
		if err := addFile(currentFile, strings.HasSuffix(currentPath, ".gz")); err != nil {
			return nil, err
		}
	}
	for _, file := range files {
		err := walkFn(filepath.Join(logDir, file.Name()), file)
		if err != nil {
			// The caller doesn't get the opened files, so close them here.
			for _, f := range logFiles {
				terror.Log(f.file.Close())
			}
			return nil, err
		}
	}
	// Sort by start time
	slices.SortFunc(logFiles, func(i, j logFile) int {
		return i.start.Compare(j.start)
	})
	// Assume no time range overlap in log files and remove unnecessary log files for compressed files.
	var ret []logFile
	for i, file := range logFiles {
		if i == len(logFiles)-1 || !file.compressed || !e.checker.enableTimeCheck {
			ret = append(ret, file)
			continue
		}
		start := logFiles[i].start
		// use next file.start as endTime
		end := logFiles[i+1].start
		inTimeRanges := false
		for _, tr := range e.checker.timeRanges {
			if slowLogMayOverlapTimeRangeWithTolerance(start, end, tr, tz) {
				inTimeRanges = true
				break
			}
		}
		if inTimeRanges {
			ret = append(ret, file)
		}
	}
	return ret, err
}

// openCurrentSlowLog returns nil if the file can't be opened or is not a regular log file.
func openCurrentSlowLog(path string) (*os.File, os.FileInfo) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil
	}
	info, err := file.Stat()
	if err != nil || info.IsDir() {
		terror.Log(file.Close())
		return nil, nil
	}
	return file, info
}

func slowLogMayOverlapTimeRangeWithTolerance(start, end types.Time, tr *timeRange, tz *time.Location) bool {
	rangeStart := slowLogTimeWithTolerance(tr.startTime, tz, -slowLogTimeRangeInternalTolerance)
	rangeEnd := slowLogTimeWithTolerance(tr.endTime, tz, slowLogTimeRangeInternalTolerance)
	return !(start.Compare(rangeEnd) > 0 || end.Compare(rangeStart) < 0)
}

func slowLogTimeWithTolerance(t types.Time, tz *time.Location, tolerance time.Duration) types.Time {
	goTime, err := t.CoreTime().GoTime(tz)
	if err != nil {
		return t
	}
	return types.NewTime(types.FromGoTime(goTime.Add(tolerance)), t.Type(), t.Fsp())
}

func (*slowQueryRetriever) getFileStartTime(ctx context.Context, file *os.File, compressed bool) (time.Time, error) {
	var t time.Time
	_, err := file.Seek(0, io.SeekStart)
	if err != nil {
		return t, err
	}
	var reader *bufio.Reader
	if !compressed {
		reader = bufio.NewReader(file)
	} else {
		gr, err := gzip.NewReader(file)
		if err != nil {
			return t, err
		}
		reader = bufio.NewReader(gr)
	}
	maxNum := 128
	for {
		lineByte, err := getOneLine(reader)
		if err != nil {
			return t, err
		}
		line := string(lineByte)
		if strings.HasPrefix(line, variable.SlowLogStartPrefixStr) {
			return ParseTime(line[len(variable.SlowLogStartPrefixStr):])
		}
		maxNum--
		if maxNum <= 0 {
			break
		}
		if err2 := ctx.Err(); err2 != nil {
			return t, err2
		}
	}
	return t, errors.Errorf("malform slow query file %v", file.Name())
}

func (e *slowQueryRetriever) getRuntimeStats() execdetails.RuntimeStats {
	return e.stats
}

type slowQueryRuntimeStats struct {
	totalFileNum int
	readFileNum  int
	readFile     time.Duration
	initialize   time.Duration
	readFileSize int64
	parseLog     int64
	concurrent   int
}

// String implements the RuntimeStats interface.
func (s *slowQueryRuntimeStats) String() string {
	return fmt.Sprintf("initialize: %s, read_file: %s, parse_log: {time:%s, concurrency:%v}, total_file: %v, read_file: %v, read_size: %s",
		execdetails.FormatDuration(s.initialize), execdetails.FormatDuration(s.readFile),
		execdetails.FormatDuration(time.Duration(s.parseLog)), s.concurrent,
		s.totalFileNum, s.readFileNum, memory.FormatBytes(s.readFileSize))
}

// Merge implements the RuntimeStats interface.
func (s *slowQueryRuntimeStats) Merge(rs execdetails.RuntimeStats) {
	tmp, ok := rs.(*slowQueryRuntimeStats)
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
func (s *slowQueryRuntimeStats) Clone() execdetails.RuntimeStats {
	newRs := *s
	return &newRs
}

// Tp implements the RuntimeStats interface.
func (*slowQueryRuntimeStats) Tp() int {
	return execdetails.TpSlowQueryRuntimeStat
}

func (*slowQueryRetriever) getFileEndTime(ctx context.Context, file *os.File) (time.Time, error) {
	var t time.Time
	var tried int
	stat, err := file.Stat()
	if err != nil {
		return t, err
	}
	endCursor := stat.Size()
	maxLineNum := 128
	for {
		lines, readBytes, err := readLastLines(ctx, file, endCursor)
		if err != nil {
			return t, err
		}
		// read out the file
		if readBytes == 0 {
			break
		}
		endCursor -= int64(readBytes)
		for i := len(lines) - 1; i >= 0; i-- {
			if strings.HasPrefix(lines[i], variable.SlowLogStartPrefixStr) {
				return ParseTime(lines[i][len(variable.SlowLogStartPrefixStr):])
			}
		}
		tried += len(lines)
		if tried >= maxLineNum {
			break
		}
		if err2 := ctx.Err(); err2 != nil {
			return t, err2
		}
	}
	return t, errors.Errorf("invalid slow query file %v", file.Name())
}

const maxReadCacheSize = 1024 * 1024 * 64

// Read lines from the end of a file
// endCursor initial value should be the filesize
func readLastLines(ctx context.Context, file *os.File, endCursor int64) ([]string, int, error) {
	var lines []byte
	var firstNonNewlinePos int
	var cursor = endCursor
	var size int64 = 2048
	for {
		// stop if we are at the beginning
		// check it in the start to avoid read beyond the size
		if cursor <= 0 {
			break
		}
		if size < maxReadCacheSize {
			size = size * 2
		}
		if cursor < size {
			size = cursor
		}
		cursor -= size

		_, err := file.Seek(cursor, io.SeekStart)
		if err != nil {
			return nil, 0, err
		}
		chars := make([]byte, size)
		_, err = file.Read(chars)
		if err != nil {
			return nil, 0, err
		}
		lines = append(chars, lines...) // nozero

		// find first '\n' or '\r'
		for i := range len(chars) - 1 {
			if (chars[i] == '\n' || chars[i] == '\r') && chars[i+1] != '\n' && chars[i+1] != '\r' {
				firstNonNewlinePos = i + 1
				break
			}
		}
		if firstNonNewlinePos > 0 {
			break
		}
		if err2 := ctx.Err(); err2 != nil {
			return nil, 0, err2
		}
	}
	finalStr := string(lines[firstNonNewlinePos:])
	return splitSlowLogLines(finalStr), len(finalStr), nil
}

func splitSlowLogLines(s string) []string {
	lines := strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n")
	// strip the last empty string if the ending is new line symbol.
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}

func (e *slowQueryRetriever) initializeAsyncParsing(ctx context.Context, sctx sessionctx.Context) {
	e.taskList = make(chan slowLogTask, 1)
	e.wg.Add(1)
	go e.parseDataForSlowLog(ctx, sctx)
}

func calculateLogSize(log []string) int64 {
	size := 0
	for _, line := range log {
		size += len(line)
	}
	return int64(size)
}

func calculateDatumsSize(rows [][]types.Datum) int64 {
	size := int64(0)
	for _, row := range rows {
		size += types.EstimatedMemUsage(row, 1)
	}
	return size
}

func (e *slowQueryRetriever) memConsume(bytes int64) {
	if e.memTracker != nil {
		e.memTracker.Consume(bytes)
	}
}
