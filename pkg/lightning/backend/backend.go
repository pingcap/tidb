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

package backend

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/lightning/checkpoints"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/metric"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/pingcap/tidb/pkg/meta/model"
	"go.uber.org/zap"
)

const (
	importMaxRetryTimes = 3 // tikv-importer has done retry internally. so we don't retry many times.
)

func makeTag(tableName string, engineID int64) string {
	return fmt.Sprintf("%s:%d", tableName, engineID)
}

func makeLogger(logger log.Logger, tag string, engineUUID uuid.UUID) log.Logger {
	return logger.With(
		zap.String("engineTag", tag),
		zap.Stringer("engineUUID", engineUUID),
	)
}

// MakeUUID generates a UUID for the engine and a tag for the engine.
func MakeUUID(tableName string, engineID int64) (string, uuid.UUID) {
	tag := makeTag(tableName, engineID)
	engineUUID := uuid.NewSHA1(engineNamespace, []byte(tag))
	return tag, engineUUID
}

var engineNamespace = uuid.MustParse("d68d6abe-c59e-45d6-ade8-e2b0ceb7bedf")

// EngineFileSize represents the size of an engine on disk and in memory.
type EngineFileSize struct {
	// UUID is the engine's UUID.
	UUID uuid.UUID
	// DiskSize is the estimated total file size on disk right now.
	DiskSize int64
	// MemSize is the total memory size used by the engine. This is the
	// estimated additional size saved onto disk after calling Flush().
	MemSize int64
	// IsImporting indicates whether the engine performing Import().
	IsImporting bool
}

// LocalWriterConfig defines the configuration to open a LocalWriter
type LocalWriterConfig struct {
	// Local backend specified configuration
	Local struct {
		// is the chunk KV written to this LocalWriter sent in order
		IsKVSorted bool
		// MemCacheSize specifies the estimated memory cache limit used by this local
		// writer. It has higher priority than BackendConfig.LocalWriterMemCacheSize if
		// set.
		MemCacheSize int64
	}
	// TiDB backend specified configuration
	TiDB struct {
		TableName string
	}
	// SPFreshWriterSlot is the 1-based TiDB ingest writer slot used for
	// SPFresh build routing.
	SPFreshWriterSlot int
}

// EngineConfig defines configuration used for open engine
type EngineConfig struct {
	// EngineID is the ID of the engine
	EngineID int32
	// TableInfo is the corresponding tidb table info
	TableInfo *checkpoints.TidbTableInfo
	// local backend specified configuration
	Local LocalEngineConfig
	// TaskID is the ID of the current import job, it shounld not change when retrying
	TaskID int64
	// local backend external engine specified configuration
	External *ExternalEngineConfig
	// KeepSortDir indicates whether to keep the temporary sort directory
	// when opening the engine, instead of removing it.
	KeepSortDir bool
	// TS is the preset timestamp of data in the engine. When it's 0, the used TS
	// will be set lazily. This is used by local backend. This field will be written
	// to engineMeta.TS and take effect in below cases:
	// - engineManager.openEngine
	// - engineManager.closeEngine only for an external engine
	TS uint64
	// EstimatedDataSize is the estimated data size for this engine
	EstimatedDataSize int64
	// ValidCheckpoint indicates whether the checkpoint is valid
	ValidCheckpoint bool
	// VectorIndex indicates this engine is used to backfill a vector index.
	// When set (currently only for SPFresh), the remote backend uses the
	// /spfresh/build API and the written KVs are encoded as handle+vector records.
	VectorIndex *model.VectorIndexInfo

	// VectorColumnID is the base table vector column ID for this vector index.
	//
	// When VectorIndex is set (currently only for SPFresh), the remote backend
	// passes this field to the /spfresh/build init request so the server can fetch
	// original vectors from table rows for exact distance computations.
	VectorColumnID int64

	// BaseSnapshotTS is the DDL backfill snapshot TS for SPFresh vector index
	// bulk build. The remote backend passes it to /spfresh/build init so the
	// worker can continue incremental CDC from the same snapshot.
	BaseSnapshotTS uint64

	// RemoteTaskOwner is the persisted concrete TiKV API service endpoint for
	// owner-bound remote tasks such as /load_data and /spfresh/build.
	RemoteTaskOwner string

	// SPFreshBuildRouting carries read-index PUT routing state for SPFresh
	// build engines. When set, the remote backend initializes and writes
	// shard-local /spfresh/build tasks instead of writing to RemoteTaskID.
	SPFreshBuildRouting *SPFreshBuildRoutingConfig
}

// RemoteTaskID returns the stable remote task identifier used by TiKV API
// service owner binding and worker requests.
func RemoteTaskID(keyspaceID uint32, cfg *EngineConfig) string {
	return fmt.Sprintf("%d-%d-%d-%d", keyspaceID, cfg.TaskID, cfg.TableInfo.ID, cfg.EngineID)
}

// SPFreshIndexBuildID returns the stable SPFresh index build identifier.
func SPFreshIndexBuildID(keyspaceID uint32, jobID, physicalTableID, indexID int64) string {
	return fmt.Sprintf("%d-%d-%d-%d", keyspaceID, jobID, physicalTableID, indexID)
}

// SPFreshBuildRouteAlgorithmRoundRobinV1 assigns 1-based writer slots to
// persisted endpoint ordinals in round-robin order.
const SPFreshBuildRouteAlgorithmRoundRobinV1 = "round_robin_v1"

// SPFreshBuildRoutePlan is the durable build-level route plan for SPFresh
// read-index PUT chunks.
type SPFreshBuildRoutePlan struct {
	IndexBuildID    string   `json:"index_build_id"`
	KeyspaceID      uint32   `json:"keyspace_id"`
	JobID           int64    `json:"job_id"`
	PhysicalTableID int64    `json:"physical_table_id"`
	IndexID         int64    `json:"index_id"`
	BaseSnapshotTS  uint64   `json:"base_snapshot_ts"`
	OwnerEndpoints  []string `json:"owner_endpoints"`
	Algorithm       string   `json:"algorithm"`
}

// Clone returns an independent copy of the route plan.
func (p *SPFreshBuildRoutePlan) Clone() *SPFreshBuildRoutePlan {
	if p == nil {
		return nil
	}
	clone := *p
	clone.OwnerEndpoints = append([]string(nil), p.OwnerEndpoints...)
	return &clone
}

// Validate checks that the route plan contains the complete build identity and
// endpoint set needed for deterministic routing.
func (p *SPFreshBuildRoutePlan) Validate() error {
	if p == nil {
		return errors.New("SPFresh build route plan is not set")
	}
	if p.IndexBuildID == "" {
		return errors.New("SPFresh build route plan index build ID is not set")
	}
	if p.JobID == 0 {
		return errors.New("SPFresh build route plan job ID is not set")
	}
	if p.PhysicalTableID == 0 {
		return errors.New("SPFresh build route plan physical table ID is not set")
	}
	if p.IndexID == 0 {
		return errors.New("SPFresh build route plan index ID is not set")
	}
	if p.BaseSnapshotTS == 0 {
		return errors.New("SPFresh build route plan base snapshot ts is not set")
	}
	if len(p.OwnerEndpoints) == 0 {
		return errors.New("SPFresh build route plan owner endpoints are not set")
	}
	if p.Algorithm != SPFreshBuildRouteAlgorithmRoundRobinV1 {
		return errors.Errorf("unsupported SPFresh build route algorithm %q", p.Algorithm)
	}
	return nil
}

// AllBuildShardOwners returns every shard owner described by the route plan.
func (p *SPFreshBuildRoutePlan) AllBuildShardOwners() ([]SPFreshBuildShardOwner, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return spfreshBuildShardOwners(p.IndexBuildID, p.OwnerEndpoints), nil
}

// AllShardIDs returns every route-plan shard ID sorted by byte order.
func (p *SPFreshBuildRoutePlan) AllShardIDs() ([]string, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return spfreshBuildShardIDs(p.IndexBuildID, p.OwnerEndpoints), nil
}

// SPFreshBuildShardOwner describes an SPFresh build shard owner binding.
type SPFreshBuildShardOwner struct {
	BuildShardID    string `json:"build_shard_id"`
	Owner           string `json:"owner"`
	EndpointOrdinal int64  `json:"endpoint_ordinal"`
}

// SPFreshBuildShardID returns the deterministic SPFresh build shard ID.
func SPFreshBuildShardID(indexBuildID string, endpointOrdinal int64) string {
	return fmt.Sprintf("%s-endpoint-%d", indexBuildID, endpointOrdinal)
}

// SPFreshBuildRoutingConfig configures routed SPFresh build PUT chunks.
type SPFreshBuildRoutingConfig struct {
	IndexBuildID       string
	ReadSubtaskOrdinal int64
	PutStats           *SPFreshBuildPutStats

	ownerEndpoints []string
	usedMu         sync.Mutex
	usedShards     map[string]SPFreshBuildShardOwner
}

// NewSPFreshBuildRoutingConfig builds deterministic SPFresh build shard routes.
func NewSPFreshBuildRoutingConfig(
	routePlan *SPFreshBuildRoutePlan,
	readSubtaskOrdinal int64,
	putStats *SPFreshBuildPutStats,
) (*SPFreshBuildRoutingConfig, error) {
	if err := routePlan.Validate(); err != nil {
		return nil, err
	}
	return &SPFreshBuildRoutingConfig{
		IndexBuildID:       routePlan.IndexBuildID,
		ReadSubtaskOrdinal: readSubtaskOrdinal,
		PutStats:           putStats,
		ownerEndpoints:     append([]string(nil), routePlan.OwnerEndpoints...),
	}, nil
}

// RouteForWriterSlot returns the deterministic build shard route for a 1-based
// TiDB ingest writer slot.
func (c *SPFreshBuildRoutingConfig) RouteForWriterSlot(writerSlot int) (SPFreshBuildShardOwner, error) {
	if c == nil {
		return SPFreshBuildShardOwner{}, errors.New("SPFresh build routing is not set")
	}
	if writerSlot <= 0 {
		return SPFreshBuildShardOwner{}, errors.Errorf("SPFresh build writer slot must be positive, got %d", writerSlot)
	}
	endpoints := c.ownerEndpoints
	if len(endpoints) == 0 {
		return SPFreshBuildShardOwner{}, errors.New("SPFresh build route plan owner endpoints are not set")
	}
	idx := (writerSlot - 1) % len(endpoints)
	endpointOrdinal := int64(idx + 1)
	return SPFreshBuildShardOwner{
		BuildShardID:    SPFreshBuildShardID(c.IndexBuildID, endpointOrdinal),
		Owner:           endpoints[idx],
		EndpointOrdinal: endpointOrdinal,
	}, nil
}

// AllBuildShardOwners returns all shard owners in the route plan.
func (c *SPFreshBuildRoutingConfig) AllBuildShardOwners() []SPFreshBuildShardOwner {
	if c == nil || len(c.ownerEndpoints) == 0 {
		return nil
	}
	return spfreshBuildShardOwners(c.IndexBuildID, c.ownerEndpoints)
}

// AllShardIDs returns all build shard IDs sorted by byte order.
func (c *SPFreshBuildRoutingConfig) AllShardIDs() []string {
	if c == nil || len(c.ownerEndpoints) == 0 {
		return nil
	}
	return spfreshBuildShardIDs(c.IndexBuildID, c.ownerEndpoints)
}

// RecordUsedShard records that a build shard accepted at least one PUT chunk.
func (c *SPFreshBuildRoutingConfig) RecordUsedShard(shard SPFreshBuildShardOwner) {
	if c == nil {
		return
	}
	c.usedMu.Lock()
	defer c.usedMu.Unlock()
	if c.usedShards == nil {
		c.usedShards = make(map[string]SPFreshBuildShardOwner, 1)
	}
	c.usedShards[shard.BuildShardID] = shard
}

// UsedBuildShards returns a deterministic snapshot of used build shards.
func (c *SPFreshBuildRoutingConfig) UsedBuildShards() []SPFreshBuildShardOwner {
	if c == nil {
		return nil
	}
	c.usedMu.Lock()
	defer c.usedMu.Unlock()
	if len(c.usedShards) == 0 {
		return nil
	}
	shards := make([]SPFreshBuildShardOwner, 0, len(c.usedShards))
	for _, shard := range c.usedShards {
		shards = append(shards, shard)
	}
	SortSPFreshBuildShardOwners(shards)
	return shards
}

// SortSPFreshBuildShardOwners orders shard owner bindings deterministically.
func SortSPFreshBuildShardOwners(shards []SPFreshBuildShardOwner) {
	sort.Slice(shards, func(i, j int) bool {
		if shards[i].EndpointOrdinal != shards[j].EndpointOrdinal {
			return shards[i].EndpointOrdinal < shards[j].EndpointOrdinal
		}
		if shards[i].BuildShardID != shards[j].BuildShardID {
			return shards[i].BuildShardID < shards[j].BuildShardID
		}
		return shards[i].Owner < shards[j].Owner
	})
}

func spfreshBuildShardOwners(indexBuildID string, ownerEndpoints []string) []SPFreshBuildShardOwner {
	shards := make([]SPFreshBuildShardOwner, 0, len(ownerEndpoints))
	for i, endpoint := range ownerEndpoints {
		endpointOrdinal := int64(i + 1)
		shards = append(shards, SPFreshBuildShardOwner{
			BuildShardID:    SPFreshBuildShardID(indexBuildID, endpointOrdinal),
			Owner:           endpoint,
			EndpointOrdinal: endpointOrdinal,
		})
	}
	return shards
}

func spfreshBuildShardIDs(indexBuildID string, ownerEndpoints []string) []string {
	shardIDs := make([]string, 0, len(ownerEndpoints))
	for i := range ownerEndpoints {
		shardIDs = append(shardIDs, SPFreshBuildShardID(indexBuildID, int64(i+1)))
	}
	sort.Strings(shardIDs)
	return shardIDs
}

// SPFreshBuildPutStats records flushed SPFresh build PUT chunk counts.
type SPFreshBuildPutStats struct {
	putChunks atomic.Int64
	putBytes  atomic.Int64
}

// Add records one successfully accepted SPFresh build PUT chunk.
func (s *SPFreshBuildPutStats) Add(bytes int64) {
	if s == nil {
		return
	}
	s.putChunks.Add(1)
	s.putBytes.Add(bytes)
}

// Snapshot returns the current chunk and byte counters.
func (s *SPFreshBuildPutStats) Snapshot() (putChunks int64, putBytes int64) {
	if s == nil {
		return 0, 0
	}
	return s.putChunks.Load(), s.putBytes.Load()
}

// LocalEngineConfig is the configuration used for local backend in OpenEngine.
type LocalEngineConfig struct {
	// compact small SSTs before ingest into pebble
	Compact bool
	// raw kvs size threshold to trigger compact
	CompactThreshold int64
	// compact routine concurrency
	CompactConcurrency int

	// blocksize
	BlockSize int
}

// ExternalEngineConfig is the configuration used for local backend external engine.
type ExternalEngineConfig struct {
	StorageURI string
	DataFiles  []string
	StatFiles  []string
	StartKey   []byte
	EndKey     []byte
	JobKeys    [][]byte
	SplitKeys  [][]byte
	// TotalFileSize can be an estimated value.
	TotalFileSize int64
	// TotalKVCount can be an estimated value.
	TotalKVCount int64
	CheckHotspot bool
	// MemCapacity is the memory capacity for the whole subtask.
	MemCapacity int64
	// OnDup is the action when a duplicate key is found during global sort.
	OnDup      common.OnDuplicateKey
	FilePrefix string
}

// CheckCtx contains all parameters used in CheckRequirements
type CheckCtx struct {
	DBMetas []*mydump.MDDatabaseMeta
}

// TargetInfoGetter defines the interfaces to get target information.
type TargetInfoGetter interface {
	// FetchRemoteDBModels obtains the models of all databases. Currently, only
	// the database name is filled.
	FetchRemoteDBModels(ctx context.Context) ([]*model.DBInfo, error)

	// FetchRemoteTableModels obtains the models of all tables given the schema
	// name. The returned table info does not need to be precise if the encoder,
	// is not requiring them, but must at least fill in the following fields for
	// TablesFromMeta to succeed:
	//  - Name
	//  - State (must be model.StatePublic)
	//  - ID
	//  - Columns
	//     * Name
	//     * State (must be model.StatePublic)
	//     * Offset (must be 0, 1, 2, ...)
	//  - PKIsHandle (true = do not generate _tidb_rowid)
	FetchRemoteTableModels(ctx context.Context, schemaName string) ([]*model.TableInfo, error)

	// CheckRequirements performs the check whether the backend satisfies the version requirements
	CheckRequirements(ctx context.Context, checkCtx *CheckCtx) error
}

// Backend defines the interface for a backend.
// Implementations of this interface must be goroutine safe: you can share an
// instance and execute any method anywhere.
// Usual workflow:
//  1. Create a `Backend` for the whole process.
//  2. For each table,
//     i. Split into multiple "batches" consisting of data files with roughly equal total size.
//     ii. For each batch,
//     a. Create an `OpenedEngine` via `backend.OpenEngine()`
//     b. For each chunk, deliver data into the engine via `engine.WriteRows()`
//     c. When all chunks are written, obtain a `ClosedEngine` via `engine.Close()`
//     d. Import data via `engine.Import()`
//     e. Cleanup via `engine.Cleanup()`
//  3. Close the connection via `backend.Close()`
type Backend interface {
	// Close the connection to the backend.
	Close()

	// RetryImportDelay returns the duration to sleep when retrying an import
	RetryImportDelay() time.Duration

	// ShouldPostProcess returns whether KV-specific post-processing should be
	// performed for this backend. Post-processing includes checksum and analyze.
	ShouldPostProcess() bool

	OpenEngine(ctx context.Context, config *EngineConfig, engineUUID uuid.UUID) error

	CloseEngine(ctx context.Context, config *EngineConfig, engineUUID uuid.UUID) error

	// ImportEngine imports engine data to the backend. If it returns ErrDuplicateDetected,
	// it means there is duplicate detected. For this situation, all data in the engine must be imported.
	// It's safe to reset or cleanup this engine.
	ImportEngine(ctx context.Context, engineUUID uuid.UUID, regionSplitSize, regionSplitKeys int64) error

	CleanupEngine(ctx context.Context, engineUUID uuid.UUID) error

	// FlushEngine ensures all KV pairs written to an open engine has been
	// synchronized, such that kill-9'ing Lightning afterwards and resuming from
	// checkpoint can recover the exact same content.
	//
	// This method is only relevant for local backend, and is no-op for all
	// other backends.
	FlushEngine(ctx context.Context, engineUUID uuid.UUID) error

	// FlushAllEngines performs FlushEngine on all opened engines. This is a
	// very expensive operation and should only be used in some rare situation
	// (e.g. preparing to resolve a disk quota violation).
	FlushAllEngines(ctx context.Context) error

	// ResetEngine clears all written KV pairs in this opened engine.
	ResetEngine(ctx context.Context, engineUUID uuid.UUID) error

	// LocalWriter obtains a thread-local EngineWriter for writing rows into the given engine.
	LocalWriter(ctx context.Context, cfg *LocalWriterConfig, engineUUID uuid.UUID) (EngineWriter, error)
}

// EngineManager is the manager of engines.
// this is a wrapper of Backend, which provides some common methods for managing engines.
// and it has no states, can be created on demand
type EngineManager struct {
	backend Backend
}

type engine struct {
	backend Backend
	logger  log.Logger
	uuid    uuid.UUID
	// id of the engine, used to generate uuid and stored in checkpoint
	// for index engine it's -1
	id int32
}

// OpenedEngine is an opened engine, allowing data to be written via WriteRows.
// This type is goroutine safe: you can share an instance and execute any method
// anywhere.
type OpenedEngine struct {
	engine
	tableName string
	config    *EngineConfig
}

// MakeEngineManager creates a new Backend from an Backend.
func MakeEngineManager(ab Backend) EngineManager {
	return EngineManager{backend: ab}
}

// OpenEngine opens an engine with the given table name and engine ID.
func (be EngineManager) OpenEngine(
	ctx context.Context,
	config *EngineConfig,
	tableName string,
	engineID int32,
) (*OpenedEngine, error) {
	tag, engineUUID := MakeUUID(tableName, int64(engineID))
	logger := makeLogger(log.FromContext(ctx), tag, engineUUID)

	if err := be.backend.OpenEngine(ctx, config, engineUUID); err != nil {
		return nil, err
	}

	if m, ok := metric.FromContext(ctx); ok {
		openCounter := m.ImporterEngineCounter.WithLabelValues("open")
		openCounter.Inc()
	}

	logger.Info("open engine")

	failpoint.Inject("FailIfEngineCountExceeds", func(val failpoint.Value) {
		if m, ok := metric.FromContext(ctx); ok {
			closedCounter := m.ImporterEngineCounter.WithLabelValues("closed")
			openCounter := m.ImporterEngineCounter.WithLabelValues("open")
			openCount := metric.ReadCounter(openCounter)

			closedCount := metric.ReadCounter(closedCounter)
			if injectValue := val.(int); openCount-closedCount > float64(injectValue) {
				panic(fmt.Sprintf(
					"forcing failure due to FailIfEngineCountExceeds: %v - %v >= %d",
					openCount, closedCount, injectValue))
			}
		}
	})

	return &OpenedEngine{
		engine: engine{
			backend: be.backend,
			logger:  logger,
			uuid:    engineUUID,
			id:      engineID,
		},
		tableName: tableName,
		config:    config,
	}, nil
}

// Close the opened engine to prepare it for importing.
func (engine *OpenedEngine) Close(ctx context.Context) (*ClosedEngine, error) {
	closedEngine, err := engine.unsafeClose(ctx, engine.config)
	if err == nil {
		if m, ok := metric.FromContext(ctx); ok {
			m.ImporterEngineCounter.WithLabelValues("closed").Inc()
		}
	}
	return closedEngine, err
}

// Flush current written data for local backend
func (engine *OpenedEngine) Flush(ctx context.Context) error {
	return engine.backend.FlushEngine(ctx, engine.uuid)
}

// LocalWriter returns a writer that writes to the local backend.
func (engine *OpenedEngine) LocalWriter(ctx context.Context, cfg *LocalWriterConfig) (EngineWriter, error) {
	return engine.backend.LocalWriter(ctx, cfg, engine.uuid)
}

// UnsafeCloseEngine closes the engine without first opening it.
// This method is "unsafe" as it does not follow the normal operation sequence
// (Open -> Write -> Close -> Import). This method should only be used when one
// knows via other ways that the engine has already been opened, e.g. when
// resuming from a checkpoint.
func (be EngineManager) UnsafeCloseEngine(ctx context.Context, cfg *EngineConfig,
	tableName string, engineID int32) (*ClosedEngine, error) {
	tag, engineUUID := MakeUUID(tableName, int64(engineID))
	return be.UnsafeCloseEngineWithUUID(ctx, cfg, tag, engineUUID, engineID)
}

// UnsafeCloseEngineWithUUID closes the engine without first opening it.
// This method is "unsafe" as it does not follow the normal operation sequence
// (Open -> Write -> Close -> Import). This method should only be used when one
// knows via other ways that the engine has already been opened, e.g. when
// resuming from a checkpoint.
func (be EngineManager) UnsafeCloseEngineWithUUID(ctx context.Context, cfg *EngineConfig, tag string,
	engineUUID uuid.UUID, id int32) (*ClosedEngine, error) {
	return engine{
		backend: be.backend,
		logger:  makeLogger(log.FromContext(ctx), tag, engineUUID),
		uuid:    engineUUID,
		id:      id,
	}.unsafeClose(ctx, cfg)
}

func (en engine) unsafeClose(ctx context.Context, cfg *EngineConfig) (*ClosedEngine, error) {
	task := en.logger.Begin(zap.InfoLevel, "engine close")
	err := en.backend.CloseEngine(ctx, cfg, en.uuid)
	task.End(zap.ErrorLevel, err)
	if err != nil {
		return nil, err
	}
	return &ClosedEngine{engine: en}, nil
}

// GetID get engine id.
func (en engine) GetID() int32 {
	return en.id
}

func (en engine) GetUUID() uuid.UUID {
	return en.uuid
}

// ClosedEngine represents a closed engine, allowing ingestion into the target.
// This type is goroutine safe: you can share an instance and execute any method
// anywhere.
type ClosedEngine struct {
	engine
}

// NewClosedEngine creates a new ClosedEngine.
func NewClosedEngine(backend Backend, logger log.Logger, uuid uuid.UUID, id int32) *ClosedEngine {
	return &ClosedEngine{
		engine: engine{
			backend: backend,
			logger:  logger,
			uuid:    uuid,
			id:      id,
		},
	}
}

// Import the data written to the engine into the target.
func (engine *ClosedEngine) Import(ctx context.Context, regionSplitSize, regionSplitKeys int64) error {
	var err error

	for i := 0; i < importMaxRetryTimes; i++ {
		task := engine.logger.With(zap.Int("retryCnt", i)).Begin(zap.InfoLevel, "import")
		err = engine.backend.ImportEngine(ctx, engine.uuid, regionSplitSize, regionSplitKeys)
		if !common.IsRetryableError(err) {
			if common.ErrFoundDuplicateKeys.Equal(err) {
				task.End(zap.WarnLevel, err)
			} else {
				task.End(zap.ErrorLevel, err)
			}
			return err
		}
		task.Warn("import spuriously failed, going to retry again", log.ShortError(err))
		time.Sleep(engine.backend.RetryImportDelay())
	}

	return errors.Annotatef(err, "[%s] import reach max retry %d and still failed", engine.uuid, importMaxRetryTimes)
}

// Cleanup deletes the intermediate data from target.
func (engine *ClosedEngine) Cleanup(ctx context.Context) error {
	task := engine.logger.Begin(zap.InfoLevel, "cleanup")
	err := engine.backend.CleanupEngine(ctx, engine.uuid)
	task.End(zap.WarnLevel, err)
	return err
}

// Logger returns the logger for the engine.
func (engine *ClosedEngine) Logger() log.Logger {
	return engine.logger
}

// ChunkFlushStatus is the status of a chunk flush.
type ChunkFlushStatus interface {
	Flushed() bool
}

// EngineWriter is the interface for writing data to an engine.
type EngineWriter interface {
	AppendRows(ctx context.Context, columnNames []string, rows encode.Rows) error
	IsSynced() bool
	Close(ctx context.Context) (ChunkFlushStatus, error)
}

// GetEngineUUID returns the engine UUID.
func (engine *OpenedEngine) GetEngineUUID() uuid.UUID {
	return engine.uuid
}
