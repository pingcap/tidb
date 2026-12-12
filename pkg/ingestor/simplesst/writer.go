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

package simplesst

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/docker/go-units"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	tidbkv "github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/size"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

var (
	// MultiFileStatNum is the number of files for each MultipleFilesStat.
	MultiFileStatNum = 500
	// DefaultPropSizeDist is the default distance of range size for each property, which is 1MB.
	DefaultPropSizeDist = 1 * size.MB
	// DefaultPropKeysDist is the default distance of range keys for each property, which is 8K keys.
	DefaultPropKeysDist uint64 = 8 * 1024
	// Tested on GCP 16c/32c node, 32~64 workers used up all network bandwidth for
	// part-size in range 5~20M, but not all thread will upload at same time.
	// this value might not be optimal.
	// TODO need data on AWS and other machine types
	maxUploadWorkersPerThread = 4
	// we use hex of 0-256 as partition prefix, it might duplicate with task ID,
	// so we add a header to it.
	partitionHeader     = "p"
	partitionHeaderChar = partitionHeader[0]

	// maxMergeSortOverlapThreshold is the maximum threshold of overlap between sorted kv files.
	// if the overlap ratio is greater than this threshold, we will merge the files. Note: Use GetAdjustedMergeSortOverlapThreshold() instead.
	maxMergeSortOverlapThreshold int64 = 4000
	// MaxMergeSortFileCountStep is the maximum step of file count when we split the sorted kv files. Note: Use GetAdjustedMergeSortFileCountStep() instead.
	MaxMergeSortFileCountStep = 4000
	// MergeSortMaxSubtaskTargetFiles assumes each merge sort subtask generates 16 files.
	MergeSortMaxSubtaskTargetFiles = 16
	// MinUploadPartSize is the minimum size of each part when uploading files to
	// external storage, which is 5MiB for both S3 and GCS.
	MinUploadPartSize int64 = 5 * units.MiB
)

const (
	// DefaultMemSizeLimit is the default memory size limit for writer.
	DefaultMemSizeLimit = 256 * size.MB
	// DefaultBlockSize is the default block size for writer.
	DefaultBlockSize = 16 * units.MiB
)

func commonGetAdjustCount(isOverlapThreshold bool, concurrency int) int64 {
	intest.Assert(concurrency > 0, "concurrency must be greater than 0, got %d", concurrency)
	if concurrency <= 0 {
		// Even though we check it use intest.Assert, it may still goto here in the prod environment with bug.
		logutil.BgLogger().Error("concurrency is less than 0 or equal to 0, set to 1", zap.Int("concurrency", concurrency))
		concurrency = 1
	}
	const maxOpenedConnPerCore = 250
	cnt := maxOpenedConnPerCore * int64(concurrency)
	if isOverlapThreshold {
		cnt = min(cnt, maxMergeSortOverlapThreshold)
	} else {
		cnt = min(cnt, int64(MaxMergeSortFileCountStep))
	}
	return cnt
}

// GetAdjustedMergeSortOverlapThreshold adjusts the merge sort overlap threshold based on concurrency.
// The bigger the threshold, the bigger the statistical bias. In CPU:Memory = 1:2 machine, if the concurrency
// is less than 8, the memory can be used to load data is small, and may get blocked by the memory limiter.
// So we lower the threshold here if concurrency too low.
func GetAdjustedMergeSortOverlapThreshold(concurrency int) int64 {
	return commonGetAdjustCount(true, concurrency)
}

// GetAdjustedMergeSortFileCountStep adjusts the merge sort file count step based on concurrency.
func GetAdjustedMergeSortFileCountStep(concurrency int) int {
	return int(commonGetAdjustCount(false, concurrency))
}

// GetAdjustedBlockSize gets the block size after alignment.
func GetAdjustedBlockSize(totalBufSize uint64, defBlockSize int) int {
	// In the case of table with many indexes, the buffer size may be much
	// smaller than the block size, so aligning size to block size will make
	// the memory size of each writer too large and cause OOM.
	// So we adjust the block size when the aligned size is 1.1 times larger
	// than memSizePerWriter to prevent OOM.
	alignedSize := membuf.GetAlignedSize(totalBufSize, uint64(defBlockSize))
	if float64(alignedSize)/float64(totalBufSize) > 1.1 {
		return int(totalBufSize)
	}
	return defBlockSize
}

// RangePropertiesCollector collects range properties for each range. The zero
// value of RangePropertiesCollector is not ready to use, should call reset()
// first.
type RangePropertiesCollector struct {
	props        []*RangeProperty
	currProp     *RangeProperty
	propSizeDist uint64
	propKeysDist uint64
}

// NewRangePropertiesCollector creates a new RangePropertiesCollector.
func NewRangePropertiesCollector(propSizeDist uint64, propKeysDist uint64) *RangePropertiesCollector {
	return &RangePropertiesCollector{
		props:        make([]*RangeProperty, 0, 1024),
		currProp:     &RangeProperty{},
		propSizeDist: propSizeDist,
		propKeysDist: propKeysDist,
	}
}

// CurrProp returns the current range property.
func (rc *RangePropertiesCollector) CurrProp() *RangeProperty {
	return rc.currProp
}

// size: the file size after adding 'data'
func (rc *RangePropertiesCollector) onNextEncodedData(data []byte, size uint64) {
	keyLen := binary.BigEndian.Uint64(data)
	key := data[2*LengthBytes : 2*LengthBytes+keyLen]

	if len(rc.currProp.FirstKey) == 0 {
		rc.currProp.FirstKey = key
	}
	rc.currProp.LastKey = key

	rc.currProp.Size += uint64(len(data) - 2*LengthBytes)
	rc.currProp.Keys++

	if rc.currProp.Size >= rc.propSizeDist ||
		rc.currProp.Keys >= rc.propKeysDist {
		newProp := *rc.currProp
		rc.props = append(rc.props, &newProp)
		// reset currProp, and start to update this prop.
		rc.currProp.FirstKey = nil
		rc.currProp.Offset = size
		rc.currProp.Keys = 0
		rc.currProp.Size = 0
	}
}

func (rc *RangePropertiesCollector) onFileEnd() {
	if rc.currProp.Keys > 0 {
		newProp := *rc.currProp
		rc.props = append(rc.props, &newProp)
	}
}

// Reset the collector.
func (rc *RangePropertiesCollector) Reset() {
	rc.props = rc.props[:0]
	rc.currProp = &RangeProperty{}
}

// Encode encodes rc.props to a byte slice.
func (rc *RangePropertiesCollector) Encode() []byte {
	b := make([]byte, 0, 1024)
	return encodeMultiProps(b, rc.props)
}

// WriterSummary is the summary of a writer.
type WriterSummary struct {
	WriterID    string
	GroupOffset int
	Seq         int
	// Min and Max are the min and max key written by this writer, both are
	// inclusive, i.e. [Min, Max].
	// will be empty if no key is written.
	Min tidbkv.Key
	Max tidbkv.Key
	// TotalSize is the total size of the KV written by this writer.
	// depends on onDup setting, duplicates might not be included.
	TotalSize uint64
	// TotalCnt is the total count of the KV written by this writer.
	// depends on onDup setting, duplicates might not be included.
	TotalCnt uint64
	// KVFileCount is the total count of the KV files written by this writer.
	KVFileCount        int
	MultipleFilesStats []MultipleFilesStat
	ConflictInfo       engineapi.ConflictInfo
}

// OnWriterCloseFunc is the callback function when a writer is closed.
type OnWriterCloseFunc func(summary *WriterSummary)

// dummyOnWriterCloseFunc is a dummy OnWriterCloseFunc.
func dummyOnWriterCloseFunc(*WriterSummary) {}

// WriterBuilder builds a new Writer.
type WriterBuilder struct {
	groupOffset    int
	memSizeLimit   uint64
	blockSize      int
	propSizeDist   uint64
	propKeysDist   uint64
	onClose        OnWriterCloseFunc
	tikvCodec      tikv.Codec
	onDup          engineapi.OnDuplicateKey
	directIngest       DirectIngestFunc
	directIngestTS     func(context.Context) (uint64, error)
	streamDirectIngest bool
	directSplitSize    int64
	directSplitKeys    int64
}

// NewWriterBuilder creates a WriterBuilder.
func NewWriterBuilder() *WriterBuilder {
	return &WriterBuilder{
		memSizeLimit: DefaultMemSizeLimit,
		blockSize:    DefaultBlockSize,
		propSizeDist: DefaultPropSizeDist,
		propKeysDist: DefaultPropKeysDist,
		onClose:      dummyOnWriterCloseFunc,
	}
}

// SetMemorySizeLimit sets the memory size limit of the writer. When accumulated
// data size exceeds this limit, the writer will flush data as a file to external
// storage.
// When the writer is OneFileWriter SetMemorySizeLimit sets the preAllocated memory buffer size.
func (b *WriterBuilder) SetMemorySizeLimit(size uint64) *WriterBuilder {
	b.memSizeLimit = size
	return b
}

// SetPropSizeDistance sets the distance of range size for each property.
func (b *WriterBuilder) SetPropSizeDistance(dist uint64) *WriterBuilder {
	b.propSizeDist = dist
	return b
}

// SetPropKeysDistance sets the distance of range keys for each property.
func (b *WriterBuilder) SetPropKeysDistance(dist uint64) *WriterBuilder {
	b.propKeysDist = dist
	return b
}

// SetOnCloseFunc sets the callback function when a writer is closed.
func (b *WriterBuilder) SetOnCloseFunc(onClose OnWriterCloseFunc) *WriterBuilder {
	if onClose == nil {
		onClose = dummyOnWriterCloseFunc
	}
	b.onClose = onClose
	return b
}

// SetBlockSize sets the block size of pre-allocated buf in the writer.
func (b *WriterBuilder) SetBlockSize(blockSize int) *WriterBuilder {
	b.blockSize = blockSize
	return b
}

// SetGroupOffset set the group offset of a writer.
// This can be used to group the summaries from different writers.
// For example, for adding multiple indexes with multi-schema-change,
// we use to distinguish the summaries from different indexes.
func (b *WriterBuilder) SetGroupOffset(offset int) *WriterBuilder {
	b.groupOffset = offset
	return b
}

// SetTiKVCodec sets the tikv codec of the writer.
func (b *WriterBuilder) SetTiKVCodec(codec tikv.Codec) *WriterBuilder {
	b.tikvCodec = codec
	return b
}

// SetOnDup sets the action when checkDup enabled and a duplicate key is found.
func (b *WriterBuilder) SetOnDup(onDup engineapi.OnDuplicateKey) *WriterBuilder {
	b.onDup = onDup
	return b
}

// SetDirectIngest configures an optional in-memory direct ingest fast-path
// used when all KVs for this writer fit in memory without spilling to external storage.
func (b *WriterBuilder) SetDirectIngest(fn DirectIngestFunc, getTS func(context.Context) (uint64, error)) *WriterBuilder {
	b.directIngest = fn
	b.directIngestTS = getTS
	return b
}

// SetStreamingDirectIngest configures direct in-memory ingest on every flush
// (both mid-stream spills and final close), completely bypassing external storage
// for writers whose key ranges are guaranteed globally disjoint (e.g., implicit _tidb_rowid DATA).
func (b *WriterBuilder) SetStreamingDirectIngest(
	fn DirectIngestFunc,
	getTS func(context.Context) (uint64, error),
	splitSize, splitKeys int64,
) *WriterBuilder {
	b.directIngest = fn
	b.directIngestTS = getTS
	b.streamDirectIngest = true
	b.directSplitSize = splitSize
	b.directSplitKeys = splitKeys
	return b
}

// Build builds a new Writer. The files writer will create are under the prefix
// of "{prefix}/{writerID}".
func (b *WriterBuilder) Build(
	store storeapi.Storage,
	prefix string,
	writerID string,
) *Writer {
	filenamePrefix := filepath.Join(prefix, writerID)
	p := membuf.NewPool(
		membuf.WithBlockNum(0),
		membuf.WithBlockSize(b.blockSize),
	)
	rnd := rand.New(rand.NewSource(getHash(filenamePrefix)))
	var keyPrefix []byte
	if b.tikvCodec != nil {
		keyPrefix = b.tikvCodec.GetKeyspace()
	}
	ret := &Writer{
		rc:             NewRangePropertiesCollector(b.propSizeDist, b.propKeysDist),
		store:          store,
		kvBuffer:       p.NewBuffer(membuf.WithBufferMemoryLimit(b.memSizeLimit)),
		currentSeq:     0,
		filenamePrefix: filenamePrefix,
		rnd:            rnd,
		writerID:       writerID,
		groupOffset:    b.groupOffset,
		onClose:        b.onClose,
		onDup:          b.onDup,
		closed:         false,
		multiFileStats: make([]MultipleFilesStat, 0),
		fileMinKeys:    make([]tidbkv.Key, 0, MultiFileStatNum),
		fileMaxKeys:    make([]tidbkv.Key, 0, MultiFileStatNum),
		tikvCodec:      b.tikvCodec,
		keyPrefix:      keyPrefix,
		directIngest:       b.directIngest,
		directIngestTS:     b.directIngestTS,
		streamDirectIngest: b.streamDirectIngest,
		directSplitSize:    b.directSplitSize,
		directSplitKeys:    b.directSplitKeys,
	}

	return ret
}

// BuildOneFile builds a new one file Writer. The writer will create only one
// file under the prefix of "{prefix}/{writerID}".
func (b *WriterBuilder) BuildOneFile(
	store storeapi.Storage,
	prefix string,
	writerID string,
) *OneFileWriter {
	filenamePrefix := filepath.Join(prefix, writerID)
	p := membuf.NewPool(membuf.WithBlockNum(0), membuf.WithBlockSize(b.blockSize))

	rnd := rand.New(rand.NewSource(getHash(filenamePrefix)))

	ret := &OneFileWriter{
		rc:             NewRangePropertiesCollector(b.propSizeDist, b.propKeysDist),
		kvBuffer:       p.NewBuffer(membuf.WithBufferMemoryLimit(b.memSizeLimit)),
		store:          store,
		filenamePrefix: filenamePrefix,
		writerID:       writerID,
		rnd:            rnd,
		kvStore:        nil,
		onClose:        b.onClose,
		closed:         false,
		onDup:          b.onDup,
	}
	return ret
}

// MultipleFilesStat is the statistic information of multiple files (currently
// every 500 files). It is used to estimate the data overlapping, and per-file
// statistic information maybe too big to loaded into memory.
type MultipleFilesStat struct {
	MinKey tidbkv.Key `json:"min-key"`
	MaxKey tidbkv.Key `json:"max-key"`
	// Filenames is a list of [dataFile, statFile] paris, and it's sorted by the
	// first key of the data file.
	Filenames         [][2]string `json:"filenames"`
	MaxOverlappingNum int64       `json:"max-overlapping-num"`
}

type startKeysAndFiles struct {
	startKeys []tidbkv.Key
	files     [][2]string
}

func (s *startKeysAndFiles) Len() int {
	return len(s.startKeys)
}

func (s *startKeysAndFiles) Less(i, j int) bool {
	return s.startKeys[i].Cmp(s.startKeys[j]) < 0
}

func (s *startKeysAndFiles) Swap(i, j int) {
	s.startKeys[i], s.startKeys[j] = s.startKeys[j], s.startKeys[i]
	s.files[i], s.files[j] = s.files[j], s.files[i]
}

// Build the multiple file stat.
func (m *MultipleFilesStat) Build(startKeys, endKeys []tidbkv.Key) {
	if len(startKeys) == 0 {
		return
	}
	m.MinKey = startKeys[0]
	m.MaxKey = endKeys[0]
	for i := 1; i < len(startKeys); i++ {
		if m.MinKey.Cmp(startKeys[i]) > 0 {
			m.MinKey = startKeys[i]
		}
		if m.MaxKey.Cmp(endKeys[i]) < 0 {
			m.MaxKey = endKeys[i]
		}
	}
	// make Filenames sorted by startKeys
	s := &startKeysAndFiles{startKeys, m.Filenames}
	sort.Sort(s)

	points := make([]Endpoint, 0, len(startKeys)*2)
	for _, k := range startKeys {
		points = append(points, Endpoint{Key: k, Tp: InclusiveStart, Weight: 1})
	}
	for _, k := range endKeys {
		points = append(points, Endpoint{Key: k, Tp: InclusiveEnd, Weight: 1})
	}
	m.MaxOverlappingNum = GetMaxOverlapping(points)
}

// GetMaxOverlappingTotal assume the most overlapping case from given stats and
// returns the overlapping level.
func GetMaxOverlappingTotal(stats []MultipleFilesStat) int64 {
	points := make([]Endpoint, 0, len(stats)*2)
	for _, stat := range stats {
		points = append(points, Endpoint{Key: stat.MinKey, Tp: InclusiveStart, Weight: stat.MaxOverlappingNum})
	}
	for _, stat := range stats {
		points = append(points, Endpoint{Key: stat.MaxKey, Tp: InclusiveEnd, Weight: stat.MaxOverlappingNum})
	}

	return GetMaxOverlapping(points)
}

const keyHintBytes = 8

// condenseLocation replaces the slice length with an eight-byte sort hint so
// full 64-bit integer handles (including AUTO_RANDOM and SHARD_ROW_ID_BITS keys
// where high shard bits and low row IDs are separated by zero bytes) can be
// compared in registers without dereferencing kvBuffer.
type condenseLocation struct {
	keyHint  uint64
	bufIndex int32
	offset   int32
}

// Writer is used to write data into external storage.
type Writer struct {
	store          storeapi.Storage
	writerID       string
	groupOffset    int
	currentSeq     int
	filenamePrefix string
	rnd            *rand.Rand

	rc *RangePropertiesCollector

	kvBuffer    *membuf.Buffer
	kvLocations []condenseLocation
	kvSize      int64

	// commonPrefix is a shallow copy of the common prefix of all keys written.
	commonPrefix []byte

	onClose OnWriterCloseFunc
	onDup   engineapi.OnDuplicateKey
	closed  bool

	// Statistic information per batch.
	batchSize uint64

	// Statistic information per 500 batches.
	multiFileStats []MultipleFilesStat
	fileMinKeys    []tidbkv.Key
	fileMaxKeys    []tidbkv.Key

	// Statistic information per writer.
	minKey    tidbkv.Key
	maxKey    tidbkv.Key
	totalSize uint64
	totalCnt  uint64
	// since we have 1 stat file per kv file, so no need to count it separately.
	kvFileCount int

	tikvCodec       tikv.Codec
	keyPrefix       []byte
	directIngest         DirectIngestFunc
	directIngestTS       func(context.Context) (uint64, error)
	streamDirectIngest   bool
	streamDirectIngested bool
	directSplitSize      int64
	directSplitKeys      int64
	sortedForDirect      bool
	sortScratch          []condenseLocation
	// duplicate key's statistics.
	conflictInfo engineapi.ConflictInfo
}

func (w *Writer) updateCommonPrefix(key []byte) {
	// An empty prefix is valid once keys with different leading bytes arrive.
	if len(w.kvLocations) == 0 {
		w.commonPrefix = key
		return
	}
	if len(w.commonPrefix) == 0 {
		return
	}

	commonLen := min(len(w.commonPrefix), len(key))
	for i := range commonLen {
		if w.commonPrefix[i] != key[i] {
			w.commonPrefix = w.commonPrefix[:i]
			return
		}
	}
	w.commonPrefix = w.commonPrefix[:commonLen]
}

// updateKeyHints populates keyHint for every buffered KV and reports whether
// keyHint comparisons completely determine key order and equality.
//
// exactHints is true iff all buffered keys have the exact same byte length and
// their suffix beyond w.commonPrefix is at most keyHintBytes (for example, all
// IntHandle / BIGINT / AUTO_RANDOM table record keys). When variable-length
// suffixes are zero-padded (such as "x" vs "x\x00"), exactHints is false so
// equal hints still fall back to full suffix comparison.
func (w *Writer) updateKeyHints() (exactHints bool) {
	exactHints, _, _, _ = w.updateKeyHintsAndCheckSorted()
	return exactHints
}

func (w *Writer) updateKeyHintsAndCheckSorted() (exactHints bool, alreadySorted bool, dupFound bool, dupLoc condenseLocation) {
	if len(w.kvLocations) == 0 {
		return true, true, false, condenseLocation{}
	}
	prefixLen := len(w.commonPrefix)
	firstKeyLen := -1
	exactHints = true
	alreadySorted = true
	var prevHint uint64
	var prevKey []byte
	for i := range w.kvLocations {
		key := w.getKeyByLoc(&w.kvLocations[i])
		if firstKeyLen == -1 {
			firstKeyLen = len(key)
			if firstKeyLen-prefixLen > keyHintBytes {
				exactHints = false
			}
		} else if len(key) != firstKeyLen {
			exactHints = false
		}
		suffix := key[prefixLen:]
		var hint uint64
		if len(suffix) >= keyHintBytes {
			hint = binary.BigEndian.Uint64(suffix)
		} else {
			var tempBuf [keyHintBytes]byte
			copy(tempBuf[:], suffix)
			hint = binary.BigEndian.Uint64(tempBuf[:])
		}
		w.kvLocations[i].keyHint = hint
		if i > 0 && alreadySorted {
			if prevHint > hint {
				alreadySorted = false
			} else if prevHint == hint {
				if exactHints {
					dupFound = true
					dupLoc = w.kvLocations[i]
				} else {
					c := bytes.Compare(prevKey[prefixLen:], suffix)
					if c > 0 {
						alreadySorted = false
					} else if c == 0 && !dupFound {
						dupFound = true
						dupLoc = w.kvLocations[i]
					}
				}
			}
		}
		prevHint = hint
		prevKey = key
	}
	return exactHints, alreadySorted, dupFound, dupLoc
}

// WriteRow implements ingest.Writer.
func (w *Writer) WriteRow(ctx context.Context, key, val []byte, handle tidbkv.Handle) error {
	prefixLen := len(w.keyPrefix)
	if w.tikvCodec != nil && prefixLen == 0 {
		key = w.tikvCodec.EncodeKey(key)
	}

	keyLen := prefixLen + len(key)
	length := keyLen + len(val) + LengthBytes*2
	dataBuf, loc := w.kvBuffer.AllocBytesWithSliceLocation(length)
	if dataBuf == nil {
		if err := w.flushKVs(ctx, false); err != nil {
			return err
		}
		dataBuf, loc = w.kvBuffer.AllocBytesWithSliceLocation(length)
		// we now don't support KV larger than blockSize
		if dataBuf == nil {
			return errors.Errorf("failed to allocate kv buffer: %d", length)
		}
	}
	binary.BigEndian.PutUint64(dataBuf[:LengthBytes], uint64(keyLen))
	binary.BigEndian.PutUint64(dataBuf[LengthBytes:2*LengthBytes], uint64(len(val)))
	if prefixLen > 0 {
		copy(dataBuf[2*LengthBytes:], w.keyPrefix)
	}
	copy(dataBuf[2*LengthBytes+prefixLen:], key)
	copy(dataBuf[2*LengthBytes+keyLen:], val)

	w.updateCommonPrefix(dataBuf[2*LengthBytes : 2*LengthBytes+keyLen])
	w.kvLocations = append(w.kvLocations, condenseLocation{
		bufIndex: loc.BufIdx, offset: loc.Offset})
	w.kvSize += int64(keyLen + len(val))
	w.batchSize += uint64(length)
	return nil
}

// LockForWrite implements ingest.Writer.
// Since flushKVs is thread-safe in external storage writer,
// this is implemented as noop.
func (w *Writer) LockForWrite() func() {
	return func() {}
}

// WrittenBytes returns the number of bytes written by this writer.
func (w *Writer) WrittenBytes() int64 {
	return int64(w.totalSize)
}

// CanDirectIngest reports whether this writer has not spilled any files to
// external storage and can participate in in-memory direct ingest.
func (w *Writer) CanDirectIngest() bool {
	return w.currentSeq == 0
}

// HasPendingKVs reports whether this writer currently holds buffered KVs.
func (w *Writer) HasPendingKVs() bool {
	return len(w.kvLocations) > 0
}

// PrepareForDirectIngest sorts buffered KVs in place and enforces duplicate-key
// checks without flushing to storage or destroying the buffer. Used to sort
// multiple workers in parallel before deciding whether to merge-ingest directly
// or fall back to Close().
func (w *Writer) PrepareForDirectIngest() error {
	if w.closed || len(w.kvLocations) == 0 || w.sortedForDirect {
		return nil
	}
	sortStart := time.Now()
	dupFound, dupLoc := w.sortKVs()
	sortDuration := time.Since(sortStart)
	metrics.GlobalSortWriteToCloudStorageDuration.WithLabelValues("sort").Observe(sortDuration.Seconds())
	metrics.GlobalSortWriteToCloudStorageRate.WithLabelValues("sort").Observe(float64(w.batchSize) / 1024.0 / 1024.0 / sortDuration.Seconds())
	if dupFound && w.onDup == engineapi.OnDuplicateKeyError {
		dupKey := slices.Clone(w.getKeyByLoc(&dupLoc))
		dupValue := slices.Clone(w.getValueByLoc(&dupLoc))
		return common.ErrFoundDuplicateKeys.FastGenByArgs(dupKey, dupValue)
	}
	w.sortedForDirect = true
	return nil
}

// MarkDirectIngested finalizes a writer whose buffered KVs were directly ingested
// via a merged in-memory engine, releasing its memory buffer and reporting its summary.
func (w *Writer) MarkDirectIngested(ctx context.Context) {
	if w.closed {
		return
	}
	w.closed = true
	if len(w.kvLocations) > 0 {
		w.totalCnt += uint64(len(w.kvLocations))
		w.totalSize += uint64(w.kvSize)
		minKey, maxKey := w.getKeyByLoc(&w.kvLocations[0]), w.getKeyByLoc(&w.kvLocations[len(w.kvLocations)-1])
		w.recordMinMax(minKey, maxKey)
		w.currentSeq++
	}
	logutil.Logger(ctx).Info("close writer (direct ingested)",
		zap.String("writerID", w.writerID),
		zap.Int("kv-cnt-cap", cap(w.kvLocations)),
		zap.String("minKey", hex.EncodeToString(w.minKey)),
		zap.String("maxKey", hex.EncodeToString(w.maxKey)),
		zap.Int("kv-file-count", w.kvFileCount),
		zap.String("total-size", units.BytesSize(float64(w.totalSize))),
		zap.Uint64("total-kv-cnt", w.totalCnt),
	)
	w.kvLocations = nil
	w.kvSize = 0
	w.commonPrefix = nil
	w.batchSize = 0
	w.kvBuffer.Destroy()
	w.onClose(&WriterSummary{
		WriterID:           w.writerID,
		GroupOffset:        w.groupOffset,
		Seq:                w.currentSeq,
		Min:                w.minKey,
		Max:                w.maxKey,
		TotalSize:          w.totalSize,
		TotalCnt:           w.totalCnt,
		KVFileCount:        w.kvFileCount,
		MultipleFilesStats: w.multiFileStats,
		ConflictInfo:       w.conflictInfo,
	})
}

// Abort releases the writer's memory buffer without flushing if Close/MarkDirectIngested
// was not already called. Safe to call multiple times.
func (w *Writer) Abort() {
	if w.closed {
		return
	}
	w.closed = true
	w.kvLocations = nil
	w.kvBuffer.Destroy()
}

// Close closes the writer.
func (w *Writer) Close(ctx context.Context) error {
	if w.closed {
		return errors.Errorf("writer %s has been closed", w.writerID)
	}
	w.closed = true
	defer w.kvBuffer.Destroy()
	err := w.flushKVs(ctx, true)
	if err != nil {
		return err
	}

	logutil.Logger(ctx).Info("close writer",
		zap.String("writerID", w.writerID),
		zap.Int("kv-cnt-cap", cap(w.kvLocations)),
		zap.String("minKey", hex.EncodeToString(w.minKey)),
		zap.String("maxKey", hex.EncodeToString(w.maxKey)),
		zap.Int("kv-file-count", w.kvFileCount),
		zap.Int("dup-file-count", len(w.conflictInfo.Files)),
		zap.String("total-size", units.BytesSize(float64(w.totalSize))),
		zap.Uint64("total-kv-cnt", w.totalCnt),
	)

	w.kvLocations = nil
	w.onClose(&WriterSummary{
		WriterID:           w.writerID,
		GroupOffset:        w.groupOffset,
		Seq:                w.currentSeq,
		Min:                w.minKey,
		Max:                w.maxKey,
		TotalSize:          w.totalSize,
		TotalCnt:           w.totalCnt,
		KVFileCount:        w.kvFileCount,
		MultipleFilesStats: w.multiFileStats,
		ConflictInfo:       w.conflictInfo,
	})
	return nil
}

func (w *Writer) recordMinMax(newMin, newMax tidbkv.Key) {
	if len(w.minKey) == 0 || newMin.Cmp(w.minKey) < 0 {
		w.minKey = newMin.Clone()
	}
	if len(w.maxKey) == 0 || newMax.Cmp(w.maxKey) > 0 {
		w.maxKey = newMax.Clone()
	}
}

const flushKVsRetryTimes = 3

func (w *Writer) radixSortByKeyHint() {
	n := len(w.kvLocations)
	if cap(w.sortScratch) < n {
		w.sortScratch = make([]condenseLocation, n)
	}
	src := w.kvLocations
	dst := w.sortScratch[:n]
	var counts [8][256]int
	for i := range src {
		h := src[i].keyHint
		counts[0][h&0xff]++
		counts[1][(h>>8)&0xff]++
		counts[2][(h>>16)&0xff]++
		counts[3][(h>>24)&0xff]++
		counts[4][(h>>32)&0xff]++
		counts[5][(h>>40)&0xff]++
		counts[6][(h>>48)&0xff]++
		counts[7][(h>>56)&0xff]++
	}
	swapped := false
	for pass := range 8 {
		c := &counts[pass]
		// Skip pass if all keys share the exact same byte at this position.
		firstByte := (src[0].keyHint >> (pass * 8)) & 0xff
		if c[firstByte] == n {
			continue
		}
		var offsets [256]int
		sum := 0
		for b := range 256 {
			offsets[b] = sum
			sum += c[b]
		}
		shift := uint(pass * 8)
		for i := range src {
			b := (src[i].keyHint >> shift) & 0xff
			dst[offsets[b]] = src[i]
			offsets[b]++
		}
		src, dst = dst, src
		swapped = !swapped
	}
	if swapped {
		copy(w.kvLocations, src)
	}
}

func (w *Writer) sortKVs() (dupFound bool, dupLoc condenseLocation) {
	prefixLen := len(w.commonPrefix)
	exactHints, alreadySorted, fastDupFound, fastDupLoc := w.updateKeyHintsAndCheckSorted()
	if alreadySorted {
		return fastDupFound, fastDupLoc
	}
	if len(w.kvLocations) >= 256 {
		w.radixSortByKeyHint()
		locs := w.kvLocations
		if exactHints {
			for i := 1; i < len(locs); i++ {
				if locs[i-1].keyHint == locs[i].keyHint {
					return true, locs[i]
				}
			}
			return false, condenseLocation{}
		}
		for i := 0; i < len(locs); {
			j := i + 1
			h := locs[i].keyHint
			for j < len(locs) && locs[j].keyHint == h {
				j++
			}
			if j-i > 1 {
				sub := locs[i:j]
				slices.SortFunc(sub, func(a, b condenseLocation) int {
					res := bytes.Compare(
						w.getKeyByLoc(&a)[prefixLen:],
						w.getKeyByLoc(&b)[prefixLen:])
					if res == 0 && !dupFound {
						dupFound = true
						dupLoc = a
					}
					return res
				})
			}
			i = j
		}
		return dupFound, dupLoc
	}
	if exactHints {
		slices.SortFunc(w.kvLocations, func(i, j condenseLocation) int {
			if i.keyHint != j.keyHint {
				return cmp.Compare(i.keyHint, j.keyHint)
			}
			if !dupFound {
				dupFound = true
				dupLoc = i
			}
			return 0
		})
		return dupFound, dupLoc
	}
	slices.SortFunc(w.kvLocations, func(i, j condenseLocation) int {
		if i.keyHint != j.keyHint {
			return cmp.Compare(i.keyHint, j.keyHint)
		}
		res := bytes.Compare(
			w.getKeyByLoc(&i)[prefixLen:],
			w.getKeyByLoc(&j)[prefixLen:])
		if res == 0 && !dupFound {
			dupFound = true
			dupLoc = i
		}
		return res
	})
	return dupFound, dupLoc
}

func (w *Writer) flushKVs(ctx context.Context, fromClose bool) (err error) {
	if len(w.kvLocations) == 0 {
		return nil
	}

	logger := logutil.Logger(ctx).With(
		zap.String("writer-id", w.writerID),
		zap.Int("sequence-number", w.currentSeq),
	)
	sortStart := time.Now()
	var (
		dupFound     bool
		dupLoc       condenseLocation
		sortDuration time.Duration
	)
	if w.sortedForDirect {
		w.sortedForDirect = false
	} else {
		dupFound, dupLoc = w.sortKVs()
		sortDuration = time.Since(sortStart)
		metrics.GlobalSortWriteToCloudStorageDuration.WithLabelValues("sort").Observe(sortDuration.Seconds())
		metrics.GlobalSortWriteToCloudStorageRate.WithLabelValues("sort").Observe(float64(w.batchSize) / 1024.0 / 1024.0 / sortDuration.Seconds())
	}

	batchKVCnt := len(w.kvLocations)
	var (
		dupLocs []condenseLocation
		dupCnt  int
	)
	if dupFound {
		switch w.onDup {
		case engineapi.OnDuplicateKeyIgnore:
		case engineapi.OnDuplicateKeyRecord:
			// we don't have a global view, so need to keep duplicates with duplicate
			// count <= 2, so later we can find them.
			w.kvLocations, dupLocs, dupCnt = removeDuplicatesMoreThanTwo(w.kvLocations, w.getKeyByLoc)
			w.kvSize = w.reCalculateKVSize()
		case engineapi.OnDuplicateKeyRemove:
			w.kvLocations, _, dupCnt = RemoveDuplicates(w.kvLocations, w.getKeyByLoc, false)
			w.kvSize = w.reCalculateKVSize()
		case engineapi.OnDuplicateKeyError:
			dupKey := slices.Clone(w.getKeyByLoc(&dupLoc))
			dupValue := slices.Clone(w.getValueByLoc(&dupLoc))
			return common.ErrFoundDuplicateKeys.FastGenByArgs(dupKey, dupValue)
		}
	}

	writeStartTime := time.Now()
	useDirect := w.directIngest != nil && w.directIngestTS != nil && len(w.kvLocations) > 0 && len(dupLocs) == 0 &&
		((fromClose && w.currentSeq == 0) || (w.streamDirectIngest && (!fromClose || w.streamDirectIngested || w.currentSeq == 0)))
	if useDirect {
		ts, tsErr := w.directIngestTS(ctx)
		if tsErr != nil {
			return tsErr
		}
		memEng := newInMemEngine(w, ts, w.directSplitSize, w.directSplitKeys)
		if err = w.directIngest(ctx, memEng); err != nil {
			return err
		}
		if w.streamDirectIngest {
			w.streamDirectIngested = true
		}
		writeDuration := time.Since(writeStartTime)
		logger.Info("direct ingest sorted kv from memory",
			zap.Uint64("bytes", w.batchSize),
			zap.Int("kv-cnt", batchKVCnt),
			zap.Duration("sort-time", sortDuration),
			zap.Duration("ingest-time", writeDuration),
			zap.String("writer-id", w.writerID),
		)
		w.totalCnt += uint64(len(w.kvLocations))
		w.totalSize += uint64(w.kvSize)
		minKey, maxKey := w.getKeyByLoc(&w.kvLocations[0]), w.getKeyByLoc(&w.kvLocations[len(w.kvLocations)-1])
		w.recordMinMax(minKey, maxKey)
		w.kvLocations = w.kvLocations[:0]
		w.kvSize = 0
		w.commonPrefix = nil
		w.kvBuffer.Reset()
		w.batchSize = 0
		w.currentSeq++
		return nil
	}

	var dataFile, statFile, dupFile string
	// due to current semantic of OnDuplicateKeyRecord, if len(w.kvLocations) = 0,
	// len(dupLocs) is also 0
	if len(w.kvLocations) > 0 {
		for i := range flushKVsRetryTimes {
			dataFile, statFile, dupFile, err = w.flushSortedKVs(ctx, dupLocs)
			if err == nil || ctx.Err() != nil {
				break
			}
			logger.Warn("flush sorted kv failed",
				zap.Error(err),
				zap.Int("retry-count", i),
			)
		}
		if err != nil {
			return err
		}
	}
	writeDuration := time.Since(writeStartTime)
	logger.Info("flush kv",
		zap.Uint64("bytes", w.batchSize),
		zap.Int("kv-cnt", batchKVCnt),
		zap.Duration("sort-time", sortDuration),
		zap.Duration("write-time", writeDuration),
		zap.String("sort-speed(kv/s)", getSpeed(uint64(batchKVCnt), sortDuration.Seconds(), false)),
		zap.String("writer-id", w.writerID),
		zap.Stringer("on-dup", w.onDup),
		zap.Int("dup-cnt", dupCnt),
		zap.Int("recorded-dup-cnt", len(dupLocs)),
	)
	totalDuration := time.Since(sortStart)
	metrics.GlobalSortWriteToCloudStorageDuration.WithLabelValues("sort_and_write").Observe(totalDuration.Seconds())
	metrics.GlobalSortWriteToCloudStorageRate.WithLabelValues("sort_and_write").Observe(float64(w.batchSize) / 1024.0 / 1024.0 / totalDuration.Seconds())

	// maintain 500-batch statistics
	if len(w.kvLocations) > 0 {
		w.totalCnt += uint64(len(w.kvLocations))
		w.totalSize += uint64(w.kvSize)
		w.kvFileCount++

		minKey, maxKey := w.getKeyByLoc(&w.kvLocations[0]), w.getKeyByLoc(&w.kvLocations[len(w.kvLocations)-1])
		w.recordMinMax(minKey, maxKey)

		w.addNewKVFile2MultiFileStats(dataFile, statFile, minKey, maxKey)
	}
	if fromClose && len(w.multiFileStats) > 0 {
		w.multiFileStats[len(w.multiFileStats)-1].Build(w.fileMinKeys, w.fileMaxKeys)
	}

	// maintain dup statistics
	if len(dupLocs) > 0 {
		w.conflictInfo.Merge(&engineapi.ConflictInfo{
			Count: uint64(len(dupLocs)),
			Files: []string{dupFile},
		})
	}

	w.kvLocations = w.kvLocations[:0]
	w.kvSize = 0
	w.commonPrefix = nil
	w.kvBuffer.Reset()
	w.batchSize = 0
	w.currentSeq++
	return nil
}

func (w *Writer) addNewKVFile2MultiFileStats(dataFile, statFile string, minKey, maxKey []byte) {
	l := len(w.multiFileStats)
	if l == 0 || len(w.multiFileStats[l-1].Filenames) == MultiFileStatNum {
		if l > 0 {
			w.multiFileStats[l-1].Build(w.fileMinKeys, w.fileMaxKeys)
		}
		w.multiFileStats = append(w.multiFileStats, MultipleFilesStat{
			Filenames: make([][2]string, 0, MultiFileStatNum),
		})
		w.fileMinKeys = w.fileMinKeys[:0]
		w.fileMaxKeys = w.fileMaxKeys[:0]

		l = len(w.multiFileStats)
	}

	w.multiFileStats[l-1].Filenames = append(w.multiFileStats[l-1].Filenames,
		[2]string{dataFile, statFile},
	)
	w.fileMinKeys = append(w.fileMinKeys, tidbkv.Key(minKey).Clone())
	w.fileMaxKeys = append(w.fileMaxKeys, tidbkv.Key(maxKey).Clone())
}

func (w *Writer) flushSortedKVs(ctx context.Context, dupLocs []condenseLocation) (string, string, string, error) {
	logger := logutil.Logger(ctx).With(
		zap.String("writer-id", w.writerID),
		zap.Int("sequence-number", w.currentSeq),
	)
	writeStartTime := time.Now()
	dataFile, statFile, dataWriter, statWriter, err := w.createStorageWriter(ctx)
	if err != nil {
		return "", "", "", err
	}
	defer func() {
		// close the writers when meet error. If no error happens, writers will
		// be closed outside and assigned to nil.
		if dataWriter != nil {
			_ = dataWriter.Close(ctx)
		}
		if statWriter != nil {
			_ = statWriter.Close(ctx)
		}
	}()
	w.rc.Reset()
	bw := newS2BlockWriter(dataWriter, w.rc)
	for _, pair := range w.kvLocations {
		s := w.getSlice(pair)
		if err = bw.writeEncodedKV(ctx, s); err != nil {
			return "", "", "", err
		}
	}
	if err = bw.finish(ctx); err != nil {
		return "", "", "", err
	}
	encodedStat := w.rc.Encode()
	statSize := len(encodedStat)
	eg, gCtx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return dataWriter.Close(gCtx)
	})
	eg.Go(func() error {
		if _, wErr := statWriter.Write(gCtx, encodedStat); wErr != nil {
			return wErr
		}
		return statWriter.Close(gCtx)
	})
	err = eg.Wait()
	dataWriter = nil
	statWriter = nil
	if err != nil {
		return "", "", "", err
	}

	var dupPath string
	if len(dupLocs) > 0 {
		dupPath, err = w.writeDupKVs(ctx, dupLocs)
		if err != nil {
			return "", "", "", err
		}
	}

	writeDuration := time.Since(writeStartTime)
	logger.Info("flush sorted kv",
		zap.Uint64("bytes", w.batchSize),
		zap.Int("stat-size", statSize),
		zap.Duration("write-time", writeDuration),
		zap.String("write-speed(bytes/s)", getSpeed(w.batchSize, writeDuration.Seconds(), true)),
	)
	metrics.GlobalSortWriteToCloudStorageDuration.WithLabelValues("write").Observe(writeDuration.Seconds())
	metrics.GlobalSortWriteToCloudStorageRate.WithLabelValues("write").Observe(float64(w.batchSize) / 1024.0 / 1024.0 / writeDuration.Seconds())

	return dataFile, statFile, dupPath, nil
}

func (w *Writer) writeDupKVs(ctx context.Context, kvLocs []condenseLocation) (string, error) {
	dupPath, dupWriter, err := w.createDupWriter(ctx)
	if err != nil {
		return "", err
	}
	defer func() {
		// close the writers when meet error. If no error happens, writers will
		// be closed outside and assigned to nil.
		if dupWriter != nil {
			_ = dupWriter.Close(ctx)
		}
	}()
	dupStore := NewKeyValueStore(ctx, dupWriter, nil)
	for _, pair := range kvLocs {
		err = dupStore.addEncodedData(w.getSlice(pair))
		if err != nil {
			return "", err
		}
	}
	dupStore.Finish()
	err = dupWriter.Close(ctx)
	dupWriter = nil
	if err != nil {
		return "", err
	}
	return dupPath, nil
}

func (w *Writer) getKeyByLoc(loc *condenseLocation) []byte {
	block := w.kvBuffer.GetUnboundedSlice(loc.bufIndex, loc.offset)
	keyLen := int(binary.BigEndian.Uint64(block[:LengthBytes]))
	return block[2*LengthBytes : 2*LengthBytes+keyLen]
}

func (w *Writer) getValueByLoc(loc *condenseLocation) []byte {
	block := w.kvBuffer.GetUnboundedSlice(loc.bufIndex, loc.offset)
	keyLen := int(binary.BigEndian.Uint64(block[:LengthBytes]))
	valLen := int(binary.BigEndian.Uint64(block[LengthBytes : 2*LengthBytes]))
	return block[2*LengthBytes+keyLen : 2*LengthBytes+keyLen+valLen]
}

func (w *Writer) getKVByLoc(loc *condenseLocation) (key, val []byte) {
	block := w.kvBuffer.GetUnboundedSlice(loc.bufIndex, loc.offset)
	keyLen := int(binary.BigEndian.Uint64(block[:LengthBytes]))
	valLen := int(binary.BigEndian.Uint64(block[LengthBytes : 2*LengthBytes]))
	return block[2*LengthBytes : 2*LengthBytes+keyLen], block[2*LengthBytes+keyLen : 2*LengthBytes+keyLen+valLen]
}

func (w *Writer) getSlice(loc condenseLocation) []byte {
	block := w.kvBuffer.GetUnboundedSlice(loc.bufIndex, loc.offset)
	keyLen := int(binary.BigEndian.Uint64(block[:LengthBytes]))
	valLen := int(binary.BigEndian.Uint64(block[LengthBytes : 2*LengthBytes]))
	return block[:2*LengthBytes+keyLen+valLen]
}

func (w *Writer) reCalculateKVSize() int64 {
	var size int64
	for _, loc := range w.kvLocations {
		size += int64(len(w.getSlice(loc))) - 2*LengthBytes
	}
	return size
}

func (w *Writer) createStorageWriter(ctx context.Context) (
	dataFile, statFile string,
	data, stats objectio.Writer,
	err error,
) {
	dataPath := filepath.Join(w.getPartitionedPrefix(), strconv.Itoa(w.currentSeq))
	dataWriter, err := w.store.Create(ctx, dataPath, &storeapi.WriterOption{
		Concurrency: 20,
		PartSize:    MinUploadPartSize,
	})
	if err != nil {
		return "", "", nil, nil, err
	}
	statPath := filepath.Join(w.getPartitionedPrefix()+statSuffix, strconv.Itoa(w.currentSeq))
	statsWriter, err := w.store.Create(ctx, statPath, &storeapi.WriterOption{
		Concurrency: 20,
		PartSize:    MinUploadPartSize,
	})
	if err != nil {
		_ = dataWriter.Close(ctx)
		return "", "", nil, nil, err
	}
	return dataPath, statPath, dataWriter, statsWriter, nil
}

func (w *Writer) createDupWriter(ctx context.Context) (string, objectio.Writer, error) {
	path := filepath.Join(w.getPartitionedPrefix()+dupSuffix, strconv.Itoa(w.currentSeq))
	writer, err := w.store.Create(ctx, path, &storeapi.WriterOption{
		Concurrency: 20,
		PartSize:    MinUploadPartSize})
	return path, writer, err
}

func (w *Writer) getPartitionedPrefix() string {
	return randPartitionedPrefix(w.filenamePrefix, w.rnd)
}

// when importing large mount of data, during merge-sort and ingest, it's possible
// we need to read many files in parallel, but for Object Storage like S3, it will
// partition all object keys by prefix and each partition have its own request
// quota. Initially, each bucket only have one partition, and the auto-partition
// of object storage is mostly slow, so we might be throttled for some time to wait
// S3 server do auto-partition.
// to mitigate this issue, we design the file prefix in a way which is easy to
// be partitioned, and let the user file a ticket to let cloud provider partition
// by prefix manually before import large dataset.
//
// the rule is: generate a random byte in range [0, 256) and encode to binary
// string, and use it as the partitioned prefix.
func randPartitionedPrefix(prefix string, rnd *rand.Rand) string {
	partitionPrefix := fmt.Sprintf("%s%08b", partitionHeader, rnd.Intn(math.MaxUint8+1))
	return filepath.Join(partitionPrefix, prefix)
}

// IsValidPartition check if the partition prefix is valid.
func IsValidPartition(in []byte) bool {
	if len(in) != 9 || in[0] != partitionHeaderChar {
		return false
	}
	for _, c := range in[1:] {
		if c != '0' && c != '1' {
			return false
		}
	}
	return true
}

// EngineWriter implements backend.EngineWriter interface.
type EngineWriter struct {
	w *Writer
}

// NewEngineWriter creates a new EngineWriter.
func NewEngineWriter(w *Writer) *EngineWriter {
	return &EngineWriter{w: w}
}

// Writer returns the underlying simplesst.Writer.
func (e *EngineWriter) Writer() *Writer {
	return e.w
}

// AppendRows implements backend.EngineWriter interface.
func (e *EngineWriter) AppendRows(ctx context.Context, _ []string, rows encode.Rows) error {
	kvs := kv.Rows2KvPairs(rows)
	if len(kvs) == 0 {
		return nil
	}
	for _, item := range kvs {
		err := e.w.WriteRow(ctx, item.Key, item.Val, nil)
		if err != nil {
			return err
		}
	}
	return nil
}

// IsSynced implements backend.EngineWriter interface.
func (e *EngineWriter) IsSynced() bool {
	// only used when saving checkpoint
	return true
}

// Close implements backend.EngineWriter interface.
func (e *EngineWriter) Close(ctx context.Context) (common.ChunkFlushStatus, error) {
	return nil, e.w.Close(ctx)
}

func getSpeed(n uint64, dur float64, isBytes bool) string {
	if dur == 0 {
		return "-"
	}
	if isBytes {
		return units.BytesSize(float64(n) / dur)
	}
	return strconv.FormatFloat(float64(n)/dur, 'f', 4, 64)
}

func getHash(s string) int64 {
	h := fnv.New64a()
	// this hash function never return error
	_, _ = h.Write([]byte(s))
	return int64(h.Sum64())
}
