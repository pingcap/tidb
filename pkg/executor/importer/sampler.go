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

package importer

import (
	"context"
	goerrors "errors"
	"math/rand"
	"time"

	"github.com/docker/go-units"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/checkpoints"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	verify "github.com/pingcap/tidb/pkg/lightning/verification"
	"github.com/pingcap/tidb/pkg/table/tables"
	"go.uber.org/zap"
)

const (
	// maxSampleFileCount is the maximum number of files to sample.
	maxSampleFileCount = 3
	// totalSampleRowCount is the total number of rows to sample.
	// we want to sample about 30 rows in total, if we have 3 files, we sample
	// 10 rows per file. if we have less files, we sample more rows per file.
	totalSampleRowCount = maxSampleFileCount * 10
)

var (
	// maxSampleFileSize is the maximum file size to sample.
	// if we sample maxSampleFileCount files, we only read 10 rows at most, if
	// each row >= 1MiB, the index KV size ratio is quite small even with large
	//number of indices. such as each index KV is 3K, we have 100 indices, it
	// means 300K index KV size per row, the ratio is about 0.3.
	// so even if we sample less rows due to very long rows, it's still ok for
	// our resource params calculation.
	// if total files < maxSampleFileCount, the total file size is small, the
	// accuracy of the ratio is not that important.
	maxSampleFileSize int64 = 10 * units.MiB
	stopIterErr             = goerrors.New("stop iteration")
)

func (e *LoadDataController) sampleIndexSizeRatio(
	ctx context.Context,
	ksCodec []byte,
) (float64, error) {
	if len(e.dataFiles) == 0 {
		return 0, nil
	}
<<<<<<< HEAD
	perm := rand.Perm(len(e.dataFiles))
	files := make([]*mydump.SourceFileMeta, min(len(e.dataFiles), maxSampleFileCount))
=======
	return float64(result.IndexKVSize) / float64(result.DataKVSize), nil
}

func (e *LoadDataController) sampleKVSize(
	ctx context.Context,
	ksCodec []byte,
) (*SampledKVSizeResult, error) {
	sampler, err := newKVSizeSampler(e.buildKVSizeSampleConfig(), e.Table, e.dataStore, e.dataFiles, e.logger)
	if err != nil {
		return nil, err
	}
	return sampler.sample(ctx, ksCodec)
}

func (e *LoadDataController) buildKVSizeSampleConfig() *KVSizeSampleConfig {
	return &KVSizeSampleConfig{
		Format:             e.Format,
		SQLMode:            e.SQLMode,
		Charset:            e.Charset,
		ImportantSysVars:   e.ImportantSysVars,
		FieldNullDef:       append([]string(nil), e.FieldNullDef...),
		LineFieldsInfo:     e.LineFieldsInfo,
		IgnoreLines:        e.IgnoreLines,
		ColumnsAndUserVars: e.ColumnsAndUserVars,
		ColumnAssignments:  e.ColumnAssignments,
	}
}

func newKVSizeSampler(
	cfg *KVSizeSampleConfig,
	tbl table.Table,
	dataStore storeapi.Storage,
	dataFiles []*mydump.SourceFileMeta,
	logger *zap.Logger,
) (*kvSizeSampler, error) {
	if cfg == nil {
		return nil, errors.New("kv size sample config is nil")
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	if err := validateKVSizeSampleConfig(cfg); err != nil {
		return nil, err
	}
	fieldMappings, columnNames := buildFieldMappings(tbl, cfg.ColumnsAndUserVars)
	insertColumns, err := buildInsertColumns(tbl, columnNames, cfg.ColumnAssignments)
	if err != nil {
		return nil, err
	}
	return &kvSizeSampler{
		cfg:           cfg,
		table:         tbl,
		dataStore:     dataStore,
		dataFiles:     dataFiles,
		logger:        logger,
		fieldMappings: fieldMappings,
		insertColumns: insertColumns,
	}, nil
}

func validateKVSizeSampleConfig(cfg *KVSizeSampleConfig) error {
	switch cfg.Format {
	case DataFormatCSV, DataFormatSQL, DataFormatParquet:
	default:
		return exeerrors.ErrLoadDataUnsupportedFormat.GenWithStackByArgs(cfg.Format)
	}
	if len(cfg.LineFieldsInfo.FieldsEnclosedBy) > 0 &&
		(strings.HasPrefix(cfg.LineFieldsInfo.FieldsEnclosedBy, cfg.LineFieldsInfo.FieldsTerminatedBy) ||
			strings.HasPrefix(cfg.LineFieldsInfo.FieldsTerminatedBy, cfg.LineFieldsInfo.FieldsEnclosedBy)) {
		return exeerrors.ErrLoadDataWrongFormatConfig.GenWithStackByArgs("FIELDS ENCLOSED BY and TERMINATED BY must not be prefix of each other")
	}
	return nil
}

func (s *kvSizeSampler) CreateColAssignSimpleExprs(
	ctx expression.BuildContext,
) (_ []expression.Expression, _ []contextutil.SQLWarn, retErr error) {
	return createColAssignSimpleExprs(
		s.cfg.ColumnAssignments,
		ctx,
		&s.colAssignMu,
	)
}

func (s *kvSizeSampler) generateCSVConfig() *config.CSVConfig {
	return generateCSVConfig(s.cfg.FieldNullDef, s.cfg.LineFieldsInfo, true, false)
}

func (s *kvSizeSampler) getParser(
	ctx context.Context,
	chunk *Chunk,
) (mydump.Parser, error) {
	fileMeta := chunk.toSourceFileMeta()
	info := LoadDataReaderInfo{
		Opener: func(ctx context.Context) (io.ReadSeekCloser, error) {
			reader, err := mydump.OpenReader(ctx, &fileMeta, s.dataStore, compressedio.DecompressConfig{
				ZStdDecodeConcurrency: 1,
			})
			if err != nil {
				return nil, errors.Trace(err)
			}
			return reader, nil
		},
		Remote: &fileMeta,
	}
	parser, err := newLoadDataParser(
		ctx,
		s.logger,
		s.cfg.Format,
		s.cfg.SQLMode,
		s.cfg.Charset,
		s.generateCSVConfig(),
		s.fieldMappings,
		s.dataStore,
		info,
	)
	if err != nil {
		return nil, err
	}
	parserReady := false
	defer func() {
		if parserReady {
			return
		}
		if err2 := parser.Close(); err2 != nil {
			s.logger.Warn("close parser failed", zap.Error(err2))
		}
	}()
	if chunk.Offset == 0 {
		if err = HandleSkipNRows(parser, s.cfg.IgnoreLines); err != nil {
			return nil, err
		}
		parser.SetRowID(chunk.PrevRowIDMax)
	} else {
		if err = parser.SetPos(chunk.Offset, chunk.PrevRowIDMax); err != nil {
			return nil, err
		}
	}
	parserReady = true
	return parser, nil
}

func (s *kvSizeSampler) getKVEncoder(
	logger *zap.Logger,
	chunk *Chunk,
	encTable table.Table,
) (*TableKVEncoder, error) {
	cfg := &encode.EncodingConfig{
		SessionOptions: encode.SessionOptions{
			SQLMode:        s.cfg.SQLMode,
			Timestamp:      chunk.Timestamp,
			SysVars:        s.cfg.ImportantSysVars,
			AutoRandomSeed: chunk.PrevRowIDMax,
		},
		Path:   chunk.Path,
		Table:  encTable,
		Logger: log.Logger{Logger: logger.With(zap.String("path", chunk.Path))},
	}
	return newTableKVEncoderInner(cfg, s, s.fieldMappings, s.insertColumns)
}

func (s *kvSizeSampler) sample(
	ctx context.Context,
	ksCodec []byte,
) (*SampledKVSizeResult, error) {
	if len(s.dataFiles) == 0 {
		return &SampledKVSizeResult{}, nil
	}
	perm := rand.Perm(len(s.dataFiles))
	files := make([]*mydump.SourceFileMeta, min(len(s.dataFiles), maxSampleFileCount))
>>>>>>> 22427786d41 (executor, lightning: preserve binary bytes during CSV import (#75242))
	for i := range files {
		files[i] = e.dataFiles[perm[i]]
	}
	rowsPerFile := totalSampleRowCount / len(files)
	var (
		totalDataKVSize, totalIndexKVSize uint64
		firstErr                          error
	)
	for _, file := range files {
		dataKVSize, indexKVSize, err := e.sampleIndexRatioForOneFile(ctx, file, ksCodec, rowsPerFile)
		if firstErr == nil {
			firstErr = err
		}
		totalDataKVSize += dataKVSize
		totalIndexKVSize += indexKVSize
	}
	if totalDataKVSize == 0 {
		return 0, firstErr
	}
	return float64(totalIndexKVSize) / float64(totalDataKVSize), firstErr
}

func (e *LoadDataController) sampleIndexRatioForOneFile(
	ctx context.Context,
	file *mydump.SourceFileMeta,
	ksCodec []byte,
	maxRowCount int,
) (dataKVSize, indexKVSize uint64, err error) {
	chunk := &checkpoints.ChunkCheckpoint{
		Key:       checkpoints.ChunkCheckpointKey{Path: file.Path},
		FileMeta:  *file,
		Chunk:     mydump.Chunk{EndOffset: maxSampleFileSize},
		Timestamp: time.Now().Unix(),
	}
	idAlloc := kv.NewPanickingAllocators(e.Table.Meta().SepAutoInc())
	tbl, err := tables.TableFromMeta(idAlloc, e.Table.Meta())
	if err != nil {
		return 0, 0, errors.Annotatef(err, "failed to tables.TableFromMeta %s", e.Table.Meta().Name)
	}
	encoder, err := e.getKVEncoder(e.logger, chunk, tbl)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		if err2 := encoder.Close(); err2 != nil {
			e.logger.Warn("close encoder failed", zap.Error(err2))
		}
	}()
	parser, err := e.getParser(ctx, chunk)
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		if err2 := parser.Close(); err2 != nil {
			e.logger.Warn("close parser failed", zap.Error(err2))
		}
	}()

	var count int
	sendFn := func(context.Context, *encodedKVGroupBatch) error {
		count++
		if count >= maxRowCount {
			return stopIterErr
		}
		return nil
	}
	chunkEnc := &chunkEncoder{
		chunkName:     chunk.GetKey(),
		readFn:        parserEncodeReader(parser, chunk.Chunk.EndOffset, chunk.GetKey()),
		sendFn:        sendFn,
		encoder:       encoder,
		keyspace:      ksCodec,
		groupChecksum: verify.NewKVGroupChecksumWithKeyspace(ksCodec),
	}
	err = chunkEnc.encodeLoop(ctx)
	if goerrors.Is(err, stopIterErr) {
		err = nil
	}
	dataKVSize, indexKVSize = chunkEnc.groupChecksum.DataAndIndexSumSize()
	return dataKVSize, indexKVSize, err
}
