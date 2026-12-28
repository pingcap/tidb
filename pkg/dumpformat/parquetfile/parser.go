// Copyright 2023 PingCAP, Inc.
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

package parquetfile

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/pingcap/errors"
	tidbconfig "github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/dumpformat/parsedef"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/pingcap/tidb/pkg/util/zeropool"
	"go.uber.org/zap"
)

const (
	// defaultBufSize specifies the default size of skip buffer.
	// Skip buffer is used when reading data from the cloud. If there is a gap
	// between the current read position and the last read position, these
	// data is stored in this buffer to avoid potentially reopening the
	// underlying file when the gap size is less than the buffer size.
	defaultBufSize = 64 * 1024
)

var (
	// readBatchSize is the number of rows to read in a single batch
	// from parquet column reader. Modified in test.
	readBatchSize = 128
	// maxRowSize is the max byte size of a single row that the parser accepts.
	// A row larger than this is rejected to avoid OOM and to respect the txn
	// entry size limit, mirroring the CSV and SQL parsers' row length check.
	// Modified in test.
	maxRowSize = tidbconfig.MaxTxnEntrySizeLimit
)

func validateParquetLogicalType(logicalType schema.LogicalType, physicalType parquet.Type, typeLength int) error {
	switch logicalType.(type) {
	case schema.ListLogicalType, schema.MapLogicalType, schema.IntervalLogicalType,
		schema.UnknownLogicalType, schema.Float16LogicalType, schema.VariantLogicalType:
		// These types are not used by Aurora or Snowflake exports, so they remain
		// outside the row-oriented import parser's supported scalar scope.
		return errors.Errorf("unsupported parquet logical type %s", logicalType.String())
	}
	// Keep the physical encoding limits enforced by Parquet logical types. For
	// example, INT32 DECIMAL values cannot represent precision greater than 9.
	if !logicalType.IsApplicable(physicalType, int32(typeLength)) {
		return errors.Errorf("logical type %s is not applicable to physical type %s", logicalType.String(), physicalType)
	}
	return nil
}

// FileMeta contains some analyzed metadata for a parquet file.
type FileMeta struct {
	allocator memory.Allocator
	Loc       *time.Location
}

func estimateRowSize(row []types.Datum) int {
	length := 0
	for _, v := range row {
		if v.IsNull() {
			continue
		}
		if v.Kind() == types.KindString {
			length += len(v.GetBytes())
		} else {
			length += 8
		}
	}
	return length
}

// innerReader defines the interface for reading value with given type T from parquet column reader.
type innerReader[T parquet.ColumnTypes] interface {
	ReadBatchInPage(batchSize int64, values []T, defLvls, repLvls []int16) (int64, int, error)
}

type iterator interface {
	SetReader(colReader file.ColumnChunkReader)

	Next(*types.Datum) error

	Close() error
}

type columnIterator[T parquet.ColumnTypes, R innerReader[T]] struct {
	baseReader file.ColumnChunkReader
	reader     R

	batchSize      int64
	valueOffset    int
	valuesBuffered int

	levelOffset    int64
	levelsBuffered int64
	defLevels      []int16
	repLevels      []int16
	values         []T

	setter setter[T]
}

// newColumnIterator creates a new generic column iterator
// The iterator should not be used in parallel.
func newColumnIterator[T parquet.ColumnTypes, R innerReader[T]](
	batchSize int, getter setter[T],
) *columnIterator[T, R] {
	return &columnIterator[T, R]{
		batchSize: int64(batchSize),
		defLevels: make([]int16, batchSize),
		repLevels: make([]int16, batchSize),
		values:    make([]T, batchSize),
		setter:    getter,
	}
}

func newColumnIteratorForLogicalType[T parquet.ColumnTypes, R innerReader[T]](
	batchSize int,
	colType *parquetColumnType,
	valueSetter setter[T],
) *columnIterator[T, R] {
	switch colType.logicalType.(type) {
	case schema.NullLogicalType, schema.UnknownLogicalType:
		valueSetter = unsupportedParquetValueSetter[T](colType.logicalType)
	}
	return newColumnIterator[T, R](batchSize, valueSetter)
}

// SetReader sets the column reader for the iterator.
// Remember to call Close() before setting a new reader.
func (it *columnIterator[T, R]) SetReader(colReader file.ColumnChunkReader) {
	it.baseReader = colReader
	it.reader, _ = colReader.(R)
}

func (it *columnIterator[T, R]) Close() error {
	if it.baseReader == nil {
		return nil
	}

	err := it.baseReader.Close()
	it.baseReader = nil
	return err
}

func (it *columnIterator[T, R]) readNextBatch() error {
	// ReadBatchInPage reads a batch of values from the current page.
	// And the values returned may be shallow copies from the internal page buffer.
	var err error
	it.levelsBuffered, it.valuesBuffered, err = it.reader.ReadBatchInPage(
		it.batchSize,
		it.values,
		it.defLevels,
		it.repLevels,
	)

	it.valueOffset = 0
	it.levelOffset = 0
	return err
}

// Next reads the next value with proper level handling.
func (it *columnIterator[T, R]) Next(d *types.Datum) error {
	if it.levelOffset == it.levelsBuffered {
		err := it.readNextBatch()
		if err != nil {
			return errors.Trace(err)
		}
		if it.levelsBuffered == 0 {
			return io.EOF
		}
	}

	// Check definition level for NULL handling
	defLevel := it.defLevels[it.levelOffset]
	it.levelOffset++

	if defLevel < it.baseReader.Descriptor().MaxDefinitionLevel() {
		d.SetNull()
		return nil
	}

	value := it.values[it.valueOffset]
	it.valueOffset++
	return it.setter(value, d)
}

func createColumnIterator(tp parquet.Type, colType *parquetColumnType, loc *time.Location, batchSize int) iterator {
	switch tp {
	case parquet.Types.Boolean:
		return newColumnIteratorForLogicalType[bool, *file.BooleanColumnChunkReader](
			batchSize, colType, getBoolDataSetter)
	case parquet.Types.Int32:
		return newColumnIteratorForLogicalType[int32, *file.Int32ColumnChunkReader](
			batchSize, colType, getInt32Setter(colType, loc))
	case parquet.Types.Int64:
		return newColumnIteratorForLogicalType[int64, *file.Int64ColumnChunkReader](
			batchSize, colType, getInt64Setter(colType, loc))
	case parquet.Types.Float:
		return newColumnIteratorForLogicalType[float32, *file.Float32ColumnChunkReader](
			batchSize, colType, setFloat32Data)
	case parquet.Types.Double:
		return newColumnIteratorForLogicalType[float64, *file.Float64ColumnChunkReader](
			batchSize, colType, setFloat64Data)
	case parquet.Types.Int96:
		return newColumnIteratorForLogicalType[parquet.Int96, *file.Int96ColumnChunkReader](
			batchSize, colType, getInt96Setter(colType, loc))
	case parquet.Types.ByteArray:
		return newColumnIteratorForLogicalType[parquet.ByteArray, *file.ByteArrayColumnChunkReader](
			batchSize, colType, getByteArraySetter(colType))
	case parquet.Types.FixedLenByteArray:
		return newColumnIteratorForLogicalType[parquet.FixedLenByteArray, *file.FixedLenByteArrayColumnChunkReader](
			batchSize, colType, getFixedLenByteArraySetter(colType))
	default:
		return nil
	}
}

// parquetColumnType contains the normalized logical type and reader-only conversion context.
// ref: https://github.com/apache/parquet-format/blob/master/LogicalTypes.md
type parquetColumnType struct {
	logicalType schema.LogicalType

	// sparkRebaseMicros is non-empty when the file footer says the column was
	// written by a Spark release that used the legacy hybrid Julian/Gregorian
	// calendar for ancient DATE/TIMESTAMP values. It also caches the generated
	// Spark timezone rebase table for TIMESTAMP and INT96 value conversion.
	sparkRebaseMicros sparkRebaseMicrosLookup
}

// rowGroupParser parses rows from one parquet row group.
type rowGroupParser struct {
	rowGroup  int
	readRows  int64
	totalRows int64

	readers   []*file.Reader
	iterators []iterator
}

// init creates column iterators for each column.
func (rgp *rowGroupParser) init(colTypes []parquetColumnType, loc *time.Location) (err error) {
	meta := rgp.readers[0].MetaData()
	numCols := meta.Schema.NumColumns()
	rgp.iterators = make([]iterator, numCols)

	defer func() {
		if err != nil {
			for _, iter := range rgp.iterators {
				if iter != nil {
					_ = iter.Close()
				}
			}
		}
	}()

	for idx := range numCols {
		tp := meta.Schema.Column(idx).PhysicalType()
		iter := createColumnIterator(tp, &colTypes[idx], loc, readBatchSize)
		if iter == nil {
			return errors.Errorf("unsupported parquet type %s", tp.String())
		}

		rowGroup := rgp.readers[idx].RowGroup(rgp.rowGroup)
		colReader, err := rowGroup.Column(idx)
		if err != nil {
			return errors.Trace(err)
		}
		iter.SetReader(colReader)
		rgp.iterators[idx] = iter
	}
	rgp.totalRows = meta.RowGroups[rgp.rowGroup].NumRows
	return nil
}

func (rgp *rowGroupParser) isDone() bool {
	return rgp == nil || rgp.readRows == rgp.totalRows
}

func (rgp *rowGroupParser) readRow(row []types.Datum) error {
	if rgp.isDone() {
		return io.EOF
	}

	for col, iter := range rgp.iterators {
		if err := iter.Next(&row[col]); err != nil {
			return errors.Annotate(err, "parquet read column failed")
		}
	}
	rgp.readRows++
	return nil
}

func (rgp *rowGroupParser) Close() error {
	var onceErr common.OnceError
	for _, iter := range rgp.iterators {
		err := iter.Close()
		onceErr.Set(err)
	}
	for _, r := range rgp.readers {
		err := r.Close()
		onceErr.Set(err)
	}
	return onceErr.Get()
}

// Parser parses a parquet file for import
type Parser struct {
	fileMeta *metadata.FileMetaData
	colTypes []parquetColumnType
	colNames []string

	ctx   context.Context
	store storeapi.Storage
	path  string
	prop  *parquet.ReaderProperties
	loc   *time.Location

	alloc memory.Allocator

	rowGroup *rowGroupParser

	// preloadBase holds the whole-file preload buffer.
	preloadBase *inMemoryReaderBase

	rowPool *zeropool.Pool[[]types.Datum]

	curRowGroup   int
	totalRowGroup int

	totalRows     int64 // total rows in this file
	totalReadRows int64 // total rows read

	lastRow parsedef.Row
	logger  log.Logger
}

// Init initializes the Parquet parser and allocate necessary buffers
func (pp *Parser) Init(loc *time.Location) error {
	meta := pp.fileMeta
	pp.totalRowGroup = meta.NumRowGroups()
	if pp.totalRowGroup == 0 {
		return nil
	}

	pp.totalRows = meta.NumRows

	if loc == nil {
		loc = timeutil.SystemLocation()
	}
	pp.loc = loc

	return pp.buildRowGroupParser()
}

func (pp *Parser) buildRowGroupParser() (err error) {
	builder, err := pp.getBuilder()
	if err != nil {
		return errors.Trace(err)
	}

	eg, egCtx := util.NewErrorGroupWithRecoverWithCtx(pp.ctx)
	eg.SetLimit(8)

	readers := make([]*file.Reader, pp.fileMeta.NumColumns())
	defer func() {
		if err != nil {
			for _, r := range readers {
				if r != nil {
					_ = r.Close()
				}
			}
		}
	}()

	for i := range pp.fileMeta.NumColumns() {
		eg.Go(func() error {
			select {
			case <-egCtx.Done():
				return egCtx.Err()
			default:
			}

			wrapper, err := builder(i)
			if err != nil {
				return errors.Trace(err)
			}

			reader, err := file.NewParquetReader(
				wrapper,
				file.WithReadProps(pp.prop),
				file.WithMetadata(pp.fileMeta),
			)
			if err != nil {
				_ = wrapper.Close()
				return errors.Trace(err)
			}
			readers[i] = reader
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return errors.Trace(err)
	}

	rgp := &rowGroupParser{
		rowGroup: pp.curRowGroup,
		readers:  readers,
	}
	if err := rgp.init(pp.colTypes, pp.loc); err != nil {
		return errors.Trace(err)
	}
	pp.rowGroup = rgp
	return nil
}

// getBuilder picks a column-reader strategy for the current row group:
//   - whole-file preload, when prepareReader has already loaded the file;
//   - per-row-group preload, when the row group fits rowGroupInMemoryThreshold;
//   - per-column streaming, otherwise.
func (pp *Parser) getBuilder() (func(int) (readerAtSeekerCloser, error), error) {
	ranges, err := rowGroupRangeFromMeta(pp.fileMeta, pp.curRowGroup)
	if err != nil {
		return nil, errors.Trace(err)
	}

	base := pp.preloadBase
	if base == nil && ranges.end-ranges.start <= int64(rowGroupInMemoryThreshold) {
		base, err = newInMemoryReaderBase(pp.ctx, pp.store, pp.path, ranges)
		if err != nil {
			return nil, errors.Trace(err)
		}
		pp.logger.Debug("preload parquet row group into memory",
			zap.String("path", pp.path),
			zap.Int("rowGroup", pp.curRowGroup),
			zap.Int64("size", ranges.end-ranges.start))
	}
	if base != nil {
		return func(c int) (readerAtSeekerCloser, error) {
			return &inMemoryReaderWrapper{
				base:     base,
				pos:      ranges.columnStarts[c],
				fileSize: pp.fileMeta.GetSourceFileSize(),
			}, nil
		}, nil
	}

	return func(c int) (readerAtSeekerCloser, error) {
		return newReaderWrapper(pp.ctx, pp.store, pp.path,
			&storeapi.ReaderOption{
				StartOffset: &ranges.columnStarts[c],
				EndOffset:   &ranges.columnEnds[c],
			})
	}, nil
}

func (pp *Parser) moveToNextRowGroup() error {
	if pp.rowGroup != nil {
		err := pp.rowGroup.Close()
		pp.rowGroup = nil
		if err != nil {
			return err
		}
	}

	pp.curRowGroup++
	if pp.curRowGroup >= pp.totalRowGroup {
		return io.EOF
	}

	return pp.buildRowGroupParser()
}

// readSingleRow read one row internally and store them in the row buffer.
// The data read is shallow copied from the internal buffer of parquet reader,
// so copy it if you need to keep the data before the next read.
func (pp *Parser) readSingleRow(row []types.Datum) error {
	// Move to next row group
	if pp.rowGroup.isDone() {
		if err := pp.moveToNextRowGroup(); err != nil {
			return err
		}
	}

	if err := pp.rowGroup.readRow(row); err != nil {
		return err
	}

	pp.totalReadRows++
	return nil
}

// Pos returns the currently row number of the parquet file
func (pp *Parser) Pos() (pos int64, rowID int64) {
	return pp.totalReadRows, pp.lastRow.RowID
}

// SetPos implements the Parser interface.
// For parquet file, this interface will read and discard the first `pos` rows,
// and set the current row ID to `rowID`
func (pp *Parser) SetPos(pos int64, rowID int64) error {
	row := pp.rowPool.Get()
	defer pp.rowPool.Put(row)

	// TODO(joechenrh): skip rows use underlying SkipRow interface
	// For now it's ok, since only UTs use this interface
	toRead := pos - pp.lastRow.RowID
	for range toRead {
		if err := pp.readSingleRow(row); err != nil {
			return err
		}
	}

	pp.lastRow.RowID = rowID
	return nil
}

// ScannedPos implements the Parser interface.
// Parquet readers may preload or read ahead, so estimate source-byte progress
// from the proportion of rows consumed by the parser.
func (pp *Parser) ScannedPos() (int64, error) {
	fileSize := pp.fileMeta.GetSourceFileSize()
	if pp.totalRows <= 0 {
		return fileSize, nil
	}

	if pp.totalReadRows == pp.totalRows {
		return fileSize, nil
	}

	progress := float64(pp.totalReadRows) / float64(pp.totalRows)
	return int64(progress * float64(fileSize)), nil
}

// Close closes the parquet file of the parser.
// It implements the Parser interface.
func (pp *Parser) Close() error {
	defer func() {
		if a, ok := pp.alloc.(interface{ Close() }); ok {
			a.Close()
		}
	}()

	var onceErr common.OnceError
	if pp.rowGroup != nil {
		if err := pp.rowGroup.Close(); err != nil {
			onceErr.Set(err)
			pp.logger.Warn("Close parquet parser get error", zap.Error(err))
		}
		pp.rowGroup = nil
	}
	return onceErr.Get()
}

// ReadRow reads a row in the parquet file by the parser.
// The read data is shallow copied from the internal buffer of parquet reader,
// so it's only valid before the next ReadRow call.
func (pp *Parser) ReadRow() error {
	pp.lastRow.RowID++
	pp.lastRow.Length = 0

	row := pp.rowPool.Get()
	if err := pp.readSingleRow(row); err != nil {
		pp.rowPool.Put(row)
		return err
	}

	rowSize := estimateRowSize(row)
	if rowSize > maxRowSize {
		pp.rowPool.Put(row)
		return parsedef.ErrRowTooLarge
	}

	pp.lastRow.Row = row
	pp.lastRow.Length = rowSize
	return nil
}

// LastRow gets the last row parsed by the parser.
// It implements the Parser interface.
func (pp *Parser) LastRow() parsedef.Row {
	return pp.lastRow
}

// RecycleRow implements the Parser interface.
func (pp *Parser) RecycleRow(row parsedef.Row) {
	pp.rowPool.Put(row.Row)
}

// Columns returns the _lower-case_ column names corresponding to values in
// the LastRow.
func (pp *Parser) Columns() []string {
	return pp.colNames
}

// SetColumns set restored column names to parser
func (*Parser) SetColumns(_ []string) {
	// just do nothing
}

// SetLogger sets the logger used in the parser.
// It implements the Parser interface.
func (pp *Parser) SetLogger(l log.Logger) {
	pp.logger = l
}

// SetRowID sets the rowID in a parquet file when we start a compressed file.
// It implements the Parser interface.
func (pp *Parser) SetRowID(rowID int64) {
	pp.lastRow.RowID = rowID
}

// ReadRowCount reads the parquet file row count.
func ReadRowCount(
	ctx context.Context,
	store storeapi.Storage,
	path string,
) (int64, error) {
	r, err := store.Open(ctx, path, nil)
	if err != nil {
		return 0, errors.Trace(err)
	}
	defer func() {
		_ = r.Close()
	}()

	reader, err := file.NewParquetReader(&readerWrapper{ReadSeekCloser: r})
	if err != nil {
		return 0, errors.Trace(err)
	}

	return reader.MetaData().NumRows, nil
}

// skipEmptyRowGroups returns the file metadata without the row groups that have
// no rows, such as the ones pyarrow writes for empty batches. The parser would
// take an empty row group for the end of the file, and opening one is not safe
// because its column offsets may be unset.
func skipEmptyRowGroups(fileMeta *metadata.FileMetaData) (*metadata.FileMetaData, error) {
	nonEmpty := make([]int, 0, fileMeta.NumRowGroups())
	for i, rowGroup := range fileMeta.RowGroups {
		if rowGroup.NumRows != 0 {
			nonEmpty = append(nonEmpty, i)
		}
	}
	if len(nonEmpty) == fileMeta.NumRowGroups() {
		return fileMeta, nil
	}
	return fileMeta.Subset(nonEmpty)
}

// NewParser creates a Parquet parser. A positive fileSize must be exact and may
// enable whole-file preloading without calling openReader; pass 0 to disable it.
func NewParser(
	ctx context.Context,
	store storeapi.Storage,
	openReader func(context.Context) (io.ReadSeekCloser, error),
	path string,
	fileSize int64,
	meta FileMeta,
) (*Parser, error) {
	logger := log.Wrap(logutil.Logger(ctx))
	wrapper, preloadBase, r, err := prepareReader(ctx, store, openReader, path, fileSize)
	if err != nil {
		return nil, errors.Trace(err)
	}

	defer func() {
		if r != nil {
			_ = r.Close()
		}
	}()

	allocator := meta.allocator
	if allocator == nil {
		allocator = memory.NewGoAllocator()
	}
	prop := parquet.NewReaderProperties(allocator)
	prop.BufferedStreamEnabled = true
	// Newer arrow-go rejects pages larger than MaxUncompressedPageSize
	// (default 256 MiB) even though streaming keeps memory bounded; raise
	// the limit when bumping.
	prop.PageStreamingEnabled = true
	prop.BufferSize = 1024

	reader, err := file.NewParquetReader(wrapper, file.WithReadProps(prop))
	if err != nil {
		return nil, errors.Trace(err)
	}

	fileMeta, err := skipEmptyRowGroups(reader.MetaData())
	if err != nil {
		return nil, errors.Trace(err)
	}
	fileSchema := fileMeta.Schema
	if fileSchema.HasRepeatedFields() {
		return nil, errors.New("nested or repeated Parquet fields are unsupported")
	}
	colTypes := make([]parquetColumnType, fileSchema.NumColumns())
	colNames := make([]string, 0, fileSchema.NumColumns())
	effectiveLoc := meta.Loc
	if effectiveLoc == nil {
		effectiveLoc = timeutil.SystemLocation()
	}

	for i := range colTypes {
		desc := fileSchema.Column(i)
		colNames = append(colNames, strings.ToLower(desc.Name()))

		logicalType := desc.LogicalType()
		if logicalType == nil || !logicalType.IsValid() || logicalType.IsNone() {
			var decimalMeta schema.DecimalMetadata
			if pnode, _ := desc.SchemaNode().(*schema.PrimitiveNode); pnode != nil {
				decimalMeta = pnode.DecimalMetadata()
			}
			logicalType = desc.ConvertedType().ToLogicalType(decimalMeta)
		}
		colTypes[i].logicalType = logicalType
		if err := validateParquetLogicalType(logicalType, desc.PhysicalType(), desc.TypeLength()); err != nil {
			return nil, errors.Annotatef(err, "column %q", desc.Name())
		}
		switch desc.PhysicalType() {
		case parquet.Types.Int32:
			if _, ok := logicalType.(schema.DateLogicalType); ok {
				colTypes[i].sparkRebaseMicros, err = sparkRebaseMicrosFromMetadata(
					fileMeta, sparkDatetimeRebaseCutoff, sparkLegacyDateTimeMetadataKey, effectiveLoc)
				if err != nil {
					return nil, errors.Trace(err)
				}
			}
		case parquet.Types.Int64:
			if timestamp, ok := logicalType.(schema.TimestampLogicalType); ok &&
				timestamp.TimeUnit() != schema.TimeUnitNanos {
				colTypes[i].sparkRebaseMicros, err = sparkRebaseMicrosFromMetadata(
					fileMeta, sparkDatetimeRebaseCutoff, sparkLegacyDateTimeMetadataKey, effectiveLoc)
				if err != nil {
					return nil, errors.Trace(err)
				}
			}
		case parquet.Types.Int96:
			colTypes[i].sparkRebaseMicros, err = sparkRebaseMicrosFromMetadata(
				fileMeta, sparkINT96RebaseCutoff, sparkLegacyINT96MetadataKey, effectiveLoc)
			if err != nil {
				return nil, errors.Trace(err)
			}
		}
	}

	numColumns := len(colTypes)
	pool := zeropool.New(func() []types.Datum {
		return make([]types.Datum, numColumns)
	})

	parser := &Parser{
		fileMeta:    fileMeta,
		colTypes:    colTypes,
		colNames:    colNames,
		ctx:         ctx,
		store:       store,
		path:        path,
		prop:        prop,
		alloc:       allocator,
		logger:      logger,
		rowPool:     &pool,
		preloadBase: preloadBase,
	}
	if err := parser.Init(effectiveLoc); err != nil {
		return nil, errors.Trace(err)
	}

	return parser, nil
}

// SampleStatisticsFromParquet samples row size of the parquet file.
func SampleStatisticsFromParquet(
	ctx context.Context,
	path string,
	store storeapi.Storage,
) (
	rowCount int64,
	avgRowSize float64,
	err error,
) {
	parser, err := NewParser(ctx, store, func(ctx context.Context) (io.ReadSeekCloser, error) {
		return store.Open(ctx, path, nil)
	}, path, 0, FileMeta{})
	if err != nil {
		return 0, 0, err
	}

	//nolint: errcheck
	defer parser.Close()

	var rowSize int64

	meta := parser.fileMeta
	if meta.NumRowGroups() == 0 {
		return 0, 0, nil
	}

	totalReadRows := meta.NumRows
	readRows := min(totalReadRows, int64(1024))
	for range readRows {
		err = parser.ReadRow()
		if err != nil {
			if errors.Cause(err) == io.EOF {
				break
			}
			return 0, 0, err
		}
		lastRow := parser.LastRow()
		rowSize += int64(lastRow.Length)
		parser.RecycleRow(lastRow)
		rowCount++
	}

	avgRowSize = float64(rowSize) / float64(rowCount)
	return totalReadRows, avgRowSize, err
}

// addressOf returns the address of a buffer, return 0 if the buffer is nil or
// empty. It's used to create unique identifiers for tracking buffer allocations.
func addressOf(buf []byte) uintptr {
	if buf == nil || cap(buf) == 0 {
		return 0
	}
	buf = buf[:1]
	return uintptr(unsafe.Pointer(&buf[0]))
}

// trackingAllocator is a simple memory allocator that tracks current and peak
// memory allocation. It's used to estimate the memory consumption of parquet
// parser.
type trackingAllocator struct {
	currentAllocation atomic.Int64
	peakAllocation    atomic.Int64
	allocMap          sync.Map // uintptr -> allocated bytes
}

const allocatorAlignment = 64

func roundUpToAlignment(addr uintptr) uintptr {
	return (addr + allocatorAlignment - 1) &^ (allocatorAlignment - 1)
}

func (a *trackingAllocator) allocateAligned(size int) []byte {
	if size <= 0 {
		return make([]byte, 0)
	}

	// Allocate extra bytes to align returned slice to 64 bytes.
	buf := make([]byte, size+allocatorAlignment)
	addr := addressOf(buf)
	next := roundUpToAlignment(addr)
	shift := int(next - addr)

	allocBytes := size + allocatorAlignment
	a.updateAllocation(int64(allocBytes))
	a.allocMap.Store(next, allocBytes)
	return buf[shift : shift+size : shift+size]
}

func (a *trackingAllocator) updateAllocation(delta int64) {
	current := a.currentAllocation.Add(delta)
	if delta <= 0 {
		return
	}

	for {
		oldPeak := a.peakAllocation.Load()
		if current <= oldPeak {
			return
		}
		if a.peakAllocation.CompareAndSwap(oldPeak, current) {
			return
		}
	}
}

func (a *trackingAllocator) Allocate(n int) []byte {
	return a.allocateAligned(n)
}

func (a *trackingAllocator) Free(b []byte) {
	addr := addressOf(b)
	if v, ok := a.allocMap.LoadAndDelete(addr); ok {
		bytes, _ := v.(int)
		a.currentAllocation.Add(-int64(bytes))
	}
}

func (a *trackingAllocator) Reallocate(size int, b []byte) []byte {
	if cap(b) >= size {
		return b[:size]
	}

	nb := a.allocateAligned(size)
	copy(nb, b)
	a.Free(b)
	return nb
}

// preloadBufferBytes returns buffer size allocated outside the allocator.
func (pp *Parser) preloadBufferBytes() (int64, error) {
	if pp.preloadBase != nil {
		return int64(len(pp.preloadBase.buffer)), nil
	}
	if pp.fileMeta == nil || pp.fileMeta.NumRowGroups() == 0 {
		return 0, nil
	}

	rgRange, err := rowGroupRangeFromMeta(pp.fileMeta, 0)
	if err != nil {
		return 0, err
	}
	preloadBytes := rgRange.end - rgRange.start
	if preloadBytes <= 0 || preloadBytes > int64(rowGroupInMemoryThreshold) {
		return 0, nil
	}
	return preloadBytes, nil
}

// EstimateParquetReaderMemory estimates the peak memory usage for parsing a
// single parquet file by reading through the first non-empty row group with a
// tracking allocator. Returns the peak memory in bytes.
func EstimateParquetReaderMemory(
	ctx context.Context,
	store storeapi.Storage,
	path string,
	fileSize int64,
) (int64, error) {
	allocator := &trackingAllocator{}
	parser, err := NewParser(ctx, store, func(ctx context.Context) (io.ReadSeekCloser, error) {
		return store.Open(ctx, path, nil)
	}, path, fileSize, FileMeta{allocator: allocator})
	if err != nil {
		return 0, err
	}

	//nolint: errcheck
	defer parser.Close()

	meta := parser.fileMeta
	if meta.NumRowGroups() == 0 {
		return 0, nil
	}

	preloadBufferBytes, err := parser.preloadBufferBytes()
	if err != nil {
		return 0, err
	}

	for range meta.RowGroups[0].NumRows {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		if err = parser.ReadRow(); err != nil {
			if errors.Cause(err) == io.EOF {
				break
			}
			return 0, err
		}
		parser.RecycleRow(parser.LastRow())
	}

	peak := allocator.peakAllocation.Load() + preloadBufferBytes
	logutil.Logger(ctx).Info("estimated parquet reader memory",
		zap.String("path", path),
		zap.Int64("in-memory-preload-bytes", preloadBufferBytes),
		zap.Int64("peak-memory-bytes", peak),
	)
	return peak, nil
}
