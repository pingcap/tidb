// Copyright 2017 PingCAP, Inc.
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

package stmtctx

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/failpoint"
	distsqlctx "github.com/pingcap/tidb/pkg/distsql/context"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/statistics/handle/usage/indexusage"
	"github.com/pingcap/tidb/pkg/types"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/disk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/intset"
	"github.com/pingcap/tidb/pkg/util/linter/constructor"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/nocopy"
	"github.com/pingcap/tidb/pkg/util/topsql/stmtstats"
	"github.com/pingcap/tidb/pkg/util/tracing"
	atomic2 "go.uber.org/atomic"
	"golang.org/x/sync/singleflight"
)

// PlanIDFunc is used to get the plan ID from stmt.plan.
// This function is used to avoid import cycle between planner and sessionctx.
var PlanIDFunc func(plan any) (planID int, ok bool)

var taskIDAlloc uint64

// AllocateTaskID allocates a new unique ID for a statement execution
func AllocateTaskID() uint64 {
	return atomic.AddUint64(&taskIDAlloc, 1)
}

// SQLWarn relates a sql warning and it's level.
type SQLWarn = contextutil.SQLWarn

// MaskingPolicyCheck records a source column whose restricted operation must be
// authorized again when a physical plan is reused. A check without an
// operation records a column that the statement reads: reusing the plan only
// decides again whether the diagnostics of the statement are redacted.
type MaskingPolicyCheck struct {
	PolicyID, TableID, ColumnID int64
	Operation                   ast.MaskingPolicyRestrictOps
}

// LogicalPlanBuildState stores the statement-scoped planner state that is mutated while
// building a logical plan from AST.
type LogicalPlanBuildState struct {
	maskingPolicyChecks  []MaskingPolicyCheck
	warnings             []SQLWarn
	extraWarnings        []SQLWarn
	disableSkipScan      bool
	tables               []TableEntry
	tableStats           map[int64]any
	lockTableIDs         map[int64]struct{}
	tblInfo2UnionScan    map[*model.TableInfo]bool
	useDynamicPruneMode  bool
	viewDepth            int32
	ignoreCalcFoundRows  bool
	colRefFromUpdatePlan intset.FastIntSet
	// plan cache related stuff
	planCacheUseCache    bool
	planCacheType        contextutil.PlanCacheType
	planCacheUnqualified string
	planCacheForce       bool
	planCacheAlwaysWarn  bool
}

// ReferenceCount indicates the reference count of StmtCtx.
type ReferenceCount int32

const (
	// ReferenceCountIsFrozen indicates the current StmtCtx is resetting, it'll refuse all the access from other sessions.
	ReferenceCountIsFrozen int32 = -1
	// ReferenceCountNoReference indicates the current StmtCtx is not accessed by other sessions.
	ReferenceCountNoReference int32 = 0
)

// TryIncrease tries to increase the reference count.
// There is a small chance that TryIncrease returns true while TryFreeze and
// UnFreeze are invoked successfully during the execution of TryIncrease.
func (rf *ReferenceCount) TryIncrease() bool {
	refCnt := atomic.LoadInt32((*int32)(rf))
	for ; refCnt != ReferenceCountIsFrozen && !atomic.CompareAndSwapInt32((*int32)(rf), refCnt, refCnt+1); refCnt = atomic.LoadInt32((*int32)(rf)) {
	}
	return refCnt != ReferenceCountIsFrozen
}

// Decrease decreases the reference count.
func (rf *ReferenceCount) Decrease() {
	for refCnt := atomic.LoadInt32((*int32)(rf)); !atomic.CompareAndSwapInt32((*int32)(rf), refCnt, refCnt-1); refCnt = atomic.LoadInt32((*int32)(rf)) {
	}
}

// TryFreeze tries to freeze the StmtCtx to frozen before resetting the old StmtCtx.
func (rf *ReferenceCount) TryFreeze() bool {
	return atomic.LoadInt32((*int32)(rf)) == ReferenceCountNoReference && atomic.CompareAndSwapInt32((*int32)(rf), ReferenceCountNoReference, ReferenceCountIsFrozen)
}

// UnFreeze unfreeze the frozen StmtCtx thus the other session can access this StmtCtx.
func (rf *ReferenceCount) UnFreeze() {
	atomic.StoreInt32((*int32)(rf), ReferenceCountNoReference)
}

// ReservedRowIDAlloc is used to reserve autoID for the auto_increment column.
type ReservedRowIDAlloc struct {
	base int64
	max  int64
}

// Reset resets the base and max of reserved rowIDs.
func (r *ReservedRowIDAlloc) Reset(base int64, maxv int64) {
	r.base = base
	r.max = maxv
}

// Current returns the current base and max of reserved rowIDs.
func (r *ReservedRowIDAlloc) Current() (base int64, maxv int64) {
	return r.base, r.max
}

// Consume consumes a reserved rowID.
// If the second return value is false, it means the reserved rowID is exhausted.
func (r *ReservedRowIDAlloc) Consume() (int64, bool) {
	if r.base < r.max {
		r.base++
		return r.base, true
	}
	return 0, false
}

// Exhausted returns whether the reserved rowID is exhausted.
func (r *ReservedRowIDAlloc) Exhausted() bool {
	return r.base >= r.max
}

type stmtCtxMu struct {
	sync.Mutex

	foundRows uint64

	/*
		These variables serve a similar purpose to those in MySQL's `COPY_INFO`,
		they are used to count rows for INSERT/REPLACE/UPDATE queries:
		  If a row is inserted then the copied variable is incremented.
		  If a row is updated by the INSERT ... ON DUPLICATE KEY UPDATE and the
		     new data differs from the old one then the copied and the updated
		     variables are incremented.
		  The touched variable is incremented if a row was touched by the update part
		     of the INSERT ... ON DUPLICATE KEY UPDATE no matter whether the row
		     was actually changed or not.

		see https://github.com/mysql/mysql-server/blob/d2029238d6d9f648077664e4cdd611e231a6dc14/sql/sql_data_change.h#L60 for more details
	*/
	records uint64
	deleted uint64
	updated uint64
	copied  uint64
	touched uint64

	message string
}

func (mu *stmtCtxMu) reset() *stmtCtxMu {
	if mu == nil {
		return &stmtCtxMu{}
	}
	mu.copied = 0
	mu.deleted = 0
	mu.foundRows = 0
	mu.message = ""
	mu.records = 0
	mu.touched = 0
	mu.updated = 0
	return mu
}

type staleTSOProvider struct {
	sync.Mutex
	value *uint64
	eval  func() (uint64, error)
}

func (s *staleTSOProvider) reset() *staleTSOProvider {
	if s == nil {
		return &staleTSOProvider{}
	}
	s.value = nil
	s.eval = nil
	return s
}

type stmtCache struct {
	mu   sync.Mutex
	data map[StmtCacheKey]any
}

func (s *stmtCache) reset() *stmtCache {
	if s == nil {
		return &stmtCache{}
	}
	s.data = nil
	return s
}

// StatementContext contains variables for a statement.
// It should be reset before executing a statement.
type StatementContext struct {
	// DisableSkipScan prevents StreamAgg from producing strict Skip Scan requests.
	DisableSkipScan bool
	// NoCopy indicates that this struct cannot be copied because
	// copying this object will make the copied TypeCtx field to refer a wrong `AppendWarnings` func.
	_ nocopy.NoCopy

	_ constructor.Constructor `ctor:"NewStmtCtxWithTimeZone,Reset"`

	ctxID uint64

	// 	typeCtx is used to indicate how to make the type conversation.
	typeCtx types.Context

	// errCtx is used to indicate how to handle the errors
	errCtx errctx.Context

	// KeysRead counts the keys read by the coprocessor responses this statement
	// consumed, cache hits included. It enforces tidb_max_keys_read and feeds
	// tidb_keys_examined.
	KeysRead atomic2.Uint64

	// distSQLCtxCache is used to persist all variables and tools needed by the `distsql`
	// this cache is set on `StatementContext` because it has to be updated after each statement.
	distSQLCtxCache struct {
		init sync.Once
		dctx atomic.Pointer[distsqlctx.DistSQLContext]
	}

	// rangerCtxCache is used to persist all variables and tools needed by the `ranger`
	// this cache is set on `StatementContext` because it has to be updated after each statement.
	// `rctx` uses `any` type to avoid cyclic dependency
	rangerCtxCache struct {
		init sync.Once
		rctx any
	}

	// buildPBCtxCache is used to persist all variables and tools needed by the `ToPB`
	// this cache is set on `StatementContext` because it has to be updated after each statement.
	buildPBCtxCache struct {
		init sync.Once
		bctx any
	}

	// Set the following variables before execution
	hint.StmtHints

	// IsDDLJobInQueue is used to mark whether the DDL job is put into the queue.
	// If IsDDLJobInQueue is true, it means the DDL job is in the queue of storage,
	// and it can be handled by the DDL worker.
	// we will use this field to skip connections which are doing DDL when reporting
	// the min start TS to PD.
	IsDDLJobInQueue        atomic.Bool
	DDLJobID               int64
	MaskingPolicyChecks    []MaskingPolicyCheck
	InInsertStmt           bool
	InUpdateStmt           bool
	InDeleteStmt           bool
	InSelectStmt           bool
	InLoadDataStmt         bool
	InExplainStmt          bool
	InExplainAnalyzeStmt   bool
	ExplainFormat          string
	InCreateOrAlterStmt    bool
	InSetSessionStatesStmt bool
	InShowWarning          bool
	// PreserveFoundRows prevents result consumption from replacing the preceding FOUND_ROWS() value.
	PreserveFoundRows bool
	RedactDiagnostics bool
	ReadsMaskedColumn bool

	contextutil.PlanCacheTracker
	contextutil.RangeFallbackHandler

	IgnoreExplainIDSuffix bool
	// If the select statement was like 'select * from t as of timestamp ...' or in a stale read transaction
	// or is affected by the tidb_read_staleness session variable, then the statement will be makred as isStaleness
	// in stmtCtx
	IsStaleness     bool
	InRestrictedSQL bool
	ViewDepth       int32
	// HasStaleReadReplicaRead indicates that StaleReadReplicaRead was decided for this stale read statement by the
	// `tidb_stale_read_*_safe_ts_replica_read` variables. It is only honoured when `tidb_replica_read` is the
	// default `leader` and there is no replica read hint.
	HasStaleReadReplicaRead bool
	// StaleReadReplicaRead is the kv.ReplicaReadType decided for this stale read statement.
	StaleReadReplicaRead byte
	// StaleReadAsNonStale indicates that the stale read ts of this statement is above the min safe ts of the TiKV
	// stores, so no follower could serve it as a stale read. The requests are sent as ordinary (non stale) reads at
	// the same ts and client-go routes them by the replica read type as it does for any other read.
	StaleReadAsNonStale bool
	// mu struct holds variables that change during execution.
	mu *stmtCtxMu
	// affectedRows is lifted from mu for performance reason.
	affectedRows atomic.Uint64

	WarnHandler contextutil.WarnHandlerExt
	// ExtraWarnHandler record the extra warnings and are only used by the slow log only now.
	// If a warning is expected to be output only under some conditions (like in EXPLAIN or EXPLAIN VERBOSE) but it's
	// not under such conditions now, it is considered as an extra warning.
	// extraWarnings would not be printed through SHOW WARNINGS, but we want to always output them through the slow
	// log to help diagnostics, so we store them here separately.
	ExtraWarnHandler contextutil.WarnHandlerExt

	execdetails.SyncExecDetails

	// PrevAffectedRows is the affected-rows value(DDL is 0, DML is the number of affected rows).
	PrevAffectedRows int64
	// PrevLastInsertID is the last insert ID of previous statement.
	PrevLastInsertID uint64
	// LastInsertID is the auto-generated ID in the current statement.
	LastInsertID uint64
	// LastInsertIDSet is true if the LastInsertId was set
	LastInsertIDSet bool
	// InsertID is the given insert ID of an auto_increment column.
	InsertID uint64

	// ReservedRowIDAlloc is used to alloc auto ID from the reserved IDs.
	ReservedRowIDAlloc ReservedRowIDAlloc

	// Copied from SessionVars.TimeZone.
	Priority     mysql.PriorityEnum
	NotFillCache bool
	MemTracker   *memory.Tracker
	MemSensitive bool // whether this statement is memory sensitive
	DiskTracker  *disk.Tracker
	// per statement resource group name
	// hint /* +ResourceGroup(name) */ can change the statement group name
	ResourceGroupName   string
	RunawayChecker      resourcegroup.RunawayChecker
	IsTiKV              atomic2.Bool
	IsTiFlash           atomic2.Bool
	RuntimeStatsColl    *execdetails.RuntimeStatsColl
	IndexUsageCollector *indexusage.StmtIndexUsageCollector
	TableIDs            []int64
	IndexNames          []string
	StmtType            string
	OriginalSQL         string
	digestMemo          struct {
		sync.Once
		normalized string
		digest     *parser.Digest
	}
	// BindSQL used to construct the key for plan cache. It records the binding used by the stmt.
	// If the binding is not used by the stmt, the value is empty
	BindSQL string

	// MatchSQLBindingCacheKey is the AST node used to match the sql binding. It is the key of the MatchSQLBindingCache.
	MatchSQLBindingCacheKey ast.StmtNode
	// MatchSQLBindingCache is to cache the bindinfo to avoid getting bindinfo from bind cache again.
	MatchSQLBindingCache any

	// ExecRetryCount records the number of retries for executing the statement.
	// It is set after ExecStmt execution and currently only used in the Slow Log phase
	// after LogSlowQuery is called.
	ExecRetryCount uint64
	// ExecSuccess indicates whether the statement execution succeeded.
	// It is set after ExecStmt execution and currently only used in the Slow Log phase
	// after LogSlowQuery is called.
	ExecSuccess bool

	// The several fields below are mainly for some diagnostic features, like stmt summary and slow query.
	// We cache the values here to avoid calculating them multiple times.
	// Note:
	//   Avoid accessing these fields directly, use their Setter/Getter methods instead.
	//   Other fields should be the zero value or be consistent with the plan field.
	// TODO: more clearly distinguish between the value is empty and the value has not been set
	planNormalized string
	planDigest     *parser.Digest
	encodedPlan    string
	planHint       string
	planHintSet    bool
	binaryPlan     string
	// indexForce is set if any table in the query has a force or use index applied
	indexForce bool
	// To avoid cycle import, we use interface{} for the following two fields.
	// flatPlan should be a *plannercore.FlatPhysicalPlan if it's not nil
	flatPlan any
	// plan should be a plannercore.Plan if it's not nil
	plan any

	Tables            []TableEntry
	lockWaitStartTime int64              // LockWaitStartTime stores the pessimistic lock wait start time
	LockTableIDs      map[int64]struct{} // table IDs need to be locked, empty for lock all tables
	TblInfo2UnionScan map[*model.TableInfo]bool
	TaskID            uint64 // unique ID for an execution of a statement
	TaskMapBakTS      uint64 // counter for

	// stmtCache is used to store some statement-related values.
	// add mutex to protect stmtCache concurrent access
	// https://github.com/pingcap/tidb/issues/36159
	stmtCache *stmtCache

	// Map to store all CTE storages of current SQL.
	// Will clean up at the end of the execution.
	CTEStorageMap any

	SetVarHintRestore map[string]string

	// If the statement read from table cache, this flag is set.
	ReadFromTableCache bool

	// cache is used to reduce object allocation.
	cache struct {
		execdetails.RuntimeStatsColl
		MemTracker  memory.Tracker
		DiskTracker disk.Tracker
		LogOnExceed [2]memory.LogOnExceed
	}

	// InVerboseExplain indicates the statement is "explain format='verbose' ...".
	InVerboseExplain bool

	// EnableOptimizeTrace indicates whether enable optimizer trace by 'trace plan statement'
	EnableOptimizeTrace bool
	// OptimizeTracer indicates the tracer for optimize
	OptimizeTracer *tracing.OptimizeTracer

	// EnableOptimizerCETrace indicate if cardinality estimation internal process needs to be traced.
	// CE Trace is currently a submodule of the optimizer trace and is controlled by a separated option.
	EnableOptimizerCETrace bool
	OptimizerCETrace       []*tracing.CETraceRecord

	EnableOptimizerDebugTrace bool
	OptimizerDebugTrace       any

	// WaitLockLeaseTime is the duration of cached table read lease expiration time.
	WaitLockLeaseTime time.Duration

	// KvExecCounter is created from SessionVars.StmtStats to count the number of SQL
	// executions of the kv layer during the current execution of the statement.
	// Its life cycle is limited to this execution, and a new KvExecCounter is
	// always created during each statement execution.
	KvExecCounter *stmtstats.KvExecCounter

	// WeakConsistency is true when read consistency is weak and in a read statement and not in a transaction.
	WeakConsistency bool

	StatsLoad struct {
		// Timeout to wait for sync-load
		Timeout time.Duration
		// NeededItems stores the columns/indices whose stats are needed for planner.
		NeededItems []model.StatsLoadItem
		// ResultCh to receive stats loading results
		ResultCh []<-chan singleflight.Result
		// LoadStartTime is to record the load start time to calculate latency
		LoadStartTime time.Time
	}

	// SysdateIsNow indicates whether sysdate() is an alias of now() in this statement
	SysdateIsNow bool
	// EnableTiKVShortCircuitExpression indicates whether short-circuit expression evaluation is enabled in TiKV.
	EnableTiKVShortCircuitExpression bool

	// RCCheckTS indicates the current read-consistency read select statement will use `RCCheckTS` path.
	RCCheckTS bool

	// IsSQLRegistered uses to indicate whether the SQL has been registered for TopSQL.
	IsSQLRegistered atomic2.Bool
	// IsSQLAndPlanRegistered uses to indicate whether the SQL and plan has been registered for TopSQL.
	IsSQLAndPlanRegistered atomic2.Bool
	// IsReadOnly uses to indicate whether the SQL is read-only.
	IsReadOnly bool
	// usedStatsInfo records version of stats of each table used in the query.
	// It's a map of table physical id -> *UsedStatsInfoForTable
	usedStatsInfo atomic.Pointer[UsedStatsInfo]
	// IsSyncStatsFailed indicates whether any failure happened during sync stats
	IsSyncStatsFailed bool
	// UseDynamicPruneMode indicates whether use UseDynamicPruneMode in query stmt
	UseDynamicPruneMode bool
	// ColRefFromPlan mark the column ref used by assignment in update statement.
	ColRefFromUpdatePlan intset.FastIntSet
	// SkipAlternativeLogicalPlans prevents re-evaluating unsafe expressions during plan rebuilds.
	SkipAlternativeLogicalPlans bool
	// AlternativeLogicalPlanDecorrelatedApply indicates whether the current logical
	// optimization round decorrelated at least one Apply into Join.
	AlternativeLogicalPlanDecorrelatedApply bool
	// AlternativeLogicalPlanSameOrderIndexJoin indicates whether the current first
	// round already produced a same-order index join candidate for a decorrelated Apply.
	AlternativeLogicalPlanSameOrderIndexJoin bool
	// AlternativeLogicalPlanOrderAwareJoinReorder indicates whether at least one
	// logical build round produced an order-aware join reorder candidate that is
	// worth exploring in a dedicated alternative round.
	AlternativeLogicalPlanOrderAwareJoinReorder bool
	// AlternativeLogicalPlanPreferCorrelate indicates whether an IN or NOT IN
	// subquery can benefit from the correlate round.
	AlternativeLogicalPlanPreferCorrelate bool
	// AlternativeLogicalPlanSemiJoinRewrite indicates whether the current logical
	// build found a semi join that can try an additional SEMI_JOIN_REWRITE round.
	AlternativeLogicalPlanSemiJoinRewrite bool
	// AlternativeLogicalPlanGreedyOutputRows is the state of the
	// "greedy-output-rows" alternative round. The first round makes it eligible
	// when it finds a greedy join group of at least three inputs with an input
	// costed above its output rows. The round makes it active while it builds
	// its plan, and greedy join reorder then costs each join group input by its
	// estimated output rows only.
	AlternativeLogicalPlanGreedyOutputRows AlternativeRoundState
	// AlternativeLogicalPlanFTSLikeFallback is a mode flag controlling how the
	// expression rewriter handles MATCH...AGAINST in predicate contexts. When
	// false (the default, matching Alt-disabled behavior) the rewriter emits
	// the native FTSMysqlMatchAgainst builtin. When true, the rewriter emits
	// ILIKE-based predicates instead.
	//
	// Round 1 always runs with this flag false. The "fts-like-fallback"
	// alternative round flips it to true (via its setup/cleanup) while it
	// builds a competing ILIKE-based plan; the cost-cheapest plan wins via the
	// normal alt-rounds cost comparison. If round 1's build records a
	// predicate-context MATCH that cannot be served natively (no FTS index on a
	// matched column / no TiFlash replica / modifier not pushdown-supported),
	// optimize.go additionally invalidates round 1's plan and forces this flag
	// true outside the round so any intervening rounds (correlate, etc.) also
	// produce executable LIKE-based plans.
	AlternativeLogicalPlanFTSLikeFallback bool
	// AlternativeLogicalPlanHasPredicateContextMatch indicates that round 1
	// encountered a direct-boolean-context MATCH...AGAINST. The round driver
	// uses this to enable the fts-like-fallback round for cost competition even
	// when round 1's native plan is executable.
	AlternativeLogicalPlanHasPredicateContextMatch bool
	// AlternativeLogicalPlanMixedStorageEngines indicates that round 1's chosen
	// physical plan reads from both TiKV and TiFlash, and holds no single-scan
	// index join that an engine-restricted rebuild could trade for a full scan.
	// The round driver uses this to enable the tikv-only / tiflash-only rounds,
	// which rebuild the plan with a single storage engine so a fully homogeneous
	// plan competes on cost.
	AlternativeLogicalPlanMixedStorageEngines bool
	// AlternativeLogicalPlanMissingTiFlashPath indicates that some DataSource in
	// round 1's build ended up without any TiFlash access path (no replica, a
	// system table, or a FOR UPDATE read). A fully-TiFlash plan is impossible,
	// so the tiflash-only round is skipped.
	AlternativeLogicalPlanMissingTiFlashPath bool
	// AlternativeLogicalPlanHasStoreTypeHint indicates that some DataSource in
	// round 1's build carries an explicit engine preference from a
	// READ_FROM_STORAGE hint. The engine-restricted rounds are skipped so the
	// cost comparison cannot override the user's explicit engine choice.
	AlternativeLogicalPlanHasStoreTypeHint bool
	// FTSFunctionIsUsed indicates that FTS_MATCH_WORD() appears in the current
	// statement, allowing the optimizer to run FTS-specific validation and
	// rewrite rules only when needed.
	FTSFunctionIsUsed bool

	// IsExplainAnalyzeDML is true if the statement is "explain analyze DML executors", before responding the explain
	// results to the client, the transaction should be committed first. See issue #37373 for more details.
	IsExplainAnalyzeDML bool
	// InHandleForeignKeyTrigger indicates currently are handling foreign key trigger.
	InHandleForeignKeyTrigger bool

	// ForeignKeyTriggerCtx is the contain information for foreign key cascade execution.
	ForeignKeyTriggerCtx struct {
		// The SavepointName is use to do rollback when handle foreign key cascade failed.
		SavepointName string
		HasFKCascades bool
	}

	// MPPQueryInfo stores some id and timestamp of current MPP query statement.
	MPPQueryInfo struct {
		QueryID              atomic2.Uint64
		QueryTS              atomic2.Uint64
		AllocatedMPPTaskID   atomic2.Int64
		AllocatedMPPGatherID atomic2.Uint64
	}

	// TableStats stores the visited runtime table stats by table id during query
	TableStats map[int64]any
	// useChunkAlloc indicates whether statement use chunk alloc
	useChunkAlloc bool
	// Check if TiFlash read engine is removed due to strict sql mode.
	TiFlashEngineRemovedDueToStrictSQLMode bool
	// StaleTSOProvider is used to provide stale timestamp oracle for read-only transactions.
	StaleTSOProvider *staleTSOProvider

	// RelatedTableIDs stores the IDs of tables used in statement.
	RelatedTableIDs map[int64]struct{}

	// ForShareLockEnabledByNoop indicates whether the current statement contains `for share` clause
	// and the `for share` execution is enabled by `tidb_enable_noop_functions`, no locks should be
	// acquired in this case.
	ForShareLockEnabledByNoop bool

	// IgnoreCalcFoundRows indicates that SQL_CALC_FOUND_ROWS is ignored for this
	// statement because its shape has no native count plan and
	// tidb_enable_noop_functions is ON or WARN.
	IgnoreCalcFoundRows bool

	// HasNativeSelectForShare indicates whether the current statement contains a `for share`
	// clause executing under native `tidb_enable_select_for_share` mode.
	HasNativeSelectForShare bool

	// OperatorNum is used to record the number of operators in the current logical plan.
	OperatorNum uint64
}

// DefaultStmtErrLevels is the default error levels for statement
var DefaultStmtErrLevels = func() (l errctx.LevelMap) {
	l[errctx.ErrGroupDividedByZero] = errctx.LevelWarn
	return
}()

// NewStmtCtx creates a new statement context
func NewStmtCtx() *StatementContext {
	return NewStmtCtxWithTimeZone(time.UTC)
}

// NewStmtCtxWithTimeZone creates a new StatementContext with the given timezone
func NewStmtCtxWithTimeZone(tz *time.Location) *StatementContext {
	intest.AssertNotNil(tz)
	sc := &StatementContext{
		ctxID:                contextutil.GenContextID(),
		mu:                   &stmtCtxMu{},
		stmtCache:            &stmtCache{},
		StaleTSOProvider:     &staleTSOProvider{},
		MatchSQLBindingCache: nil,
	}
	sc.typeCtx = types.NewContext(types.DefaultStmtFlags, tz, sc.EvalWarnAppender())
	sc.errCtx = newErrCtx(sc.typeCtx, DefaultStmtErrLevels, sc.EvalWarnAppender())
	sc.PlanCacheTracker = contextutil.NewPlanCacheTracker(sc)
	sc.RangeFallbackHandler = contextutil.NewRangeFallbackHandler(&sc.PlanCacheTracker, sc)
	sc.WarnHandler = contextutil.NewStaticWarnHandler(0)
	sc.ExtraWarnHandler = contextutil.NewStaticWarnHandler(0)
	return sc
}

// Reset resets a statement context
func (sc *StatementContext) Reset() bool {
	// make sure no other goroutines still get locks.
	if sc.mu != nil {
		if !sc.mu.TryLock() {
			return false
		}
		defer sc.mu.Unlock()
	}
	if sc.stmtCache != nil {
		if !sc.stmtCache.mu.TryLock() {
			return false
		}
		defer sc.stmtCache.mu.Unlock()
	}
	if sc.StaleTSOProvider != nil {
		if !sc.StaleTSOProvider.TryLock() {
			return false
		}
		defer sc.StaleTSOProvider.Unlock()
	}
	// Save reused fields in locals, assign a pure zero StatementContext{}, and
	// write them back instead of `*sc = StatementContext{Field: sc.Field, ...}`.
	// Because *sc is a pointer dereference and a non-zero literal aliases sc.*,
	// Go cannot lower the literal in place and instead allocates a ~2.2 KB
	// stack temporary, zeroes it, populates the fields, and wbMove/copies it
	// back (bloating Reset's frame to ~2.5 KB). Pure `*sc = StatementContext{}`
	// hits the compiler's zero-assignment path (runtime.wbZero + REP STOSQ
	// directly on *sc), shrinking Reset's frame to ~344 B and avoiding the copy.
	cteStorageMap := sc.CTEStorageMap
	lockTableIDs := sc.LockTableIDs
	tableStats := sc.TableStats
	relatedTableIDs := sc.RelatedTableIDs
	tblInfo2UnionScan := sc.TblInfo2UnionScan
	warnHandler := sc.WarnHandler
	extraWarnHandler := sc.ExtraWarnHandler
	indexUsageCollector := sc.IndexUsageCollector
	mu := sc.mu
	stmtCache := sc.stmtCache
	staleTSOProvider := sc.StaleTSOProvider
	*sc = StatementContext{}
	sc.ctxID = contextutil.GenContextID()
	sc.CTEStorageMap = cteStorageMap
	sc.LockTableIDs = lockTableIDs
	sc.TableStats = tableStats
	sc.RelatedTableIDs = relatedTableIDs
	sc.TblInfo2UnionScan = tblInfo2UnionScan
	sc.WarnHandler = warnHandler
	sc.ExtraWarnHandler = extraWarnHandler
	sc.IndexUsageCollector = indexUsageCollector
	sc.mu = mu.reset()
	sc.affectedRows.Store(0)
	sc.stmtCache = stmtCache.reset()
	sc.StaleTSOProvider = staleTSOProvider.reset()
	sc.typeCtx = types.NewContext(types.DefaultStmtFlags, time.UTC, sc.EvalWarnAppender())
	sc.errCtx = newErrCtx(sc.typeCtx, DefaultStmtErrLevels, sc.EvalWarnAppender())
	sc.PlanCacheTracker = contextutil.NewPlanCacheTracker(sc)
	sc.RangeFallbackHandler = contextutil.NewRangeFallbackHandler(&sc.PlanCacheTracker, sc)
	if h, ok := sc.WarnHandler.(interface{ Reset() }); ok && sc.WarnHandler != nil {
		h.Reset()
	} else {
		sc.WarnHandler = contextutil.NewStaticWarnHandler(0)
	}
	if h, ok := sc.ExtraWarnHandler.(interface{ Reset() }); ok && sc.ExtraWarnHandler != nil {
		h.Reset()
	} else {
		sc.ExtraWarnHandler = contextutil.NewStaticWarnHandler(0)
	}
	return true
}

// SaveLogicalPlanBuildState captures the statement-scoped planner state before building
// another logical plan candidate from the same AST.
func (sc *StatementContext) SaveLogicalPlanBuildState() LogicalPlanBuildState {
	planCacheUseCache, planCacheType, planCacheUnqualified, planCacheForce, planCacheAlwaysWarn := sc.PlanCacheTracker.Save()
	return LogicalPlanBuildState{
		maskingPolicyChecks:  slices.Clone(sc.MaskingPolicyChecks),
		warnings:             slices.Clone(sc.GetWarnings()),
		extraWarnings:        slices.Clone(sc.GetExtraWarnings()),
		disableSkipScan:      sc.DisableSkipScan,
		tables:               slices.Clone(sc.Tables),
		tableStats:           maps.Clone(sc.TableStats),
		lockTableIDs:         maps.Clone(sc.LockTableIDs),
		tblInfo2UnionScan:    maps.Clone(sc.TblInfo2UnionScan),
		useDynamicPruneMode:  sc.UseDynamicPruneMode,
		viewDepth:            sc.ViewDepth,
		ignoreCalcFoundRows:  sc.IgnoreCalcFoundRows,
		colRefFromUpdatePlan: sc.ColRefFromUpdatePlan.Copy(),
		planCacheUseCache:    planCacheUseCache,
		planCacheType:        planCacheType,
		planCacheUnqualified: planCacheUnqualified,
		planCacheForce:       planCacheForce,
		planCacheAlwaysWarn:  planCacheAlwaysWarn,
	}
}

// RestoreLogicalPlanBuildState restores the statement-scoped planner state after a
// discarded logical plan build attempt.
func (sc *StatementContext) RestoreLogicalPlanBuildState(state LogicalPlanBuildState) {
	sc.MaskingPolicyChecks = slices.Clone(state.maskingPolicyChecks)
	sc.DisableSkipScan = state.disableSkipScan
	sc.SetWarnings(slices.Clone(state.warnings))
	sc.SetExtraWarnings(slices.Clone(state.extraWarnings))
	sc.Tables = slices.Clone(state.tables)
	sc.TableStats = maps.Clone(state.tableStats)
	sc.LockTableIDs = maps.Clone(state.lockTableIDs)
	sc.TblInfo2UnionScan = maps.Clone(state.tblInfo2UnionScan)
	sc.UseDynamicPruneMode = state.useDynamicPruneMode
	sc.ViewDepth = state.viewDepth
	sc.IgnoreCalcFoundRows = state.ignoreCalcFoundRows
	sc.ColRefFromUpdatePlan.CopyFrom(state.colRefFromUpdatePlan)
	sc.PlanCacheTracker.Restore(state.planCacheUseCache, state.planCacheType, state.planCacheUnqualified, state.planCacheForce, state.planCacheAlwaysWarn)
	sc.RangeFallbackHandler = contextutil.NewRangeFallbackHandler(&sc.PlanCacheTracker, sc)
}

// AlternativeRoundState is the state of an alternative logical plan round that
// the first round arms and that changes how the plan is built while it runs.
type AlternativeRoundState uint8

const (
	// AlternativeRoundNone means the first round did not arm the round.
	AlternativeRoundNone AlternativeRoundState = iota
	// AlternativeRoundEligible means the first round armed the round, so it runs
	// after the first round.
	AlternativeRoundEligible
	// AlternativeRoundActive means the round is building its plan.
	AlternativeRoundActive
)

// ResetAlternativeLogicalPlanSignals clears the statement-local signals used by the
// alternative logical plan feature.
func (sc *StatementContext) ResetAlternativeLogicalPlanSignals() {
	sc.SkipAlternativeLogicalPlans = false
	sc.AlternativeLogicalPlanDecorrelatedApply = false
	sc.AlternativeLogicalPlanSameOrderIndexJoin = false
	sc.AlternativeLogicalPlanOrderAwareJoinReorder = false
	sc.AlternativeLogicalPlanFTSLikeFallback = false
	sc.AlternativeLogicalPlanHasPredicateContextMatch = false
	sc.AlternativeLogicalPlanPreferCorrelate = false
	sc.AlternativeLogicalPlanSemiJoinRewrite = false
	sc.AlternativeLogicalPlanGreedyOutputRows = AlternativeRoundNone
	sc.AlternativeLogicalPlanMixedStorageEngines = false
	sc.AlternativeLogicalPlanMissingTiFlashPath = false
	sc.AlternativeLogicalPlanHasStoreTypeHint = false
	sc.FTSFunctionIsUsed = false
}

// MarkAlternativeLogicalPlanDecorrelatedApply records that at least one Apply has
// been decorrelated into a Join in the current round.
func (sc *StatementContext) MarkAlternativeLogicalPlanDecorrelatedApply() {
	sc.AlternativeLogicalPlanDecorrelatedApply = true
}

// MarkAlternativeLogicalPlanSameOrderIndexJoin records that the current first round
// has already produced a same-order index join candidate for a decorrelated Apply.
func (sc *StatementContext) MarkAlternativeLogicalPlanSameOrderIndexJoin() {
	sc.AlternativeLogicalPlanSameOrderIndexJoin = true
}

// MarkAlternativeLogicalPlanOrderAwareJoinReorder records that the current
// logical build round produced an order-aware join reorder candidate.
func (sc *StatementContext) MarkAlternativeLogicalPlanOrderAwareJoinReorder() {
	sc.AlternativeLogicalPlanOrderAwareJoinReorder = true
}

// MarkAlternativeLogicalPlanPreferCorrelate requests the correlate round for this statement.
func (sc *StatementContext) MarkAlternativeLogicalPlanPreferCorrelate() {
	sc.AlternativeLogicalPlanPreferCorrelate = true
}

// MarkAlternativeLogicalPlanSemiJoinRewrite records that the current first round
// found a semi join that can try an extra SEMI_JOIN_REWRITE-based logical round.
func (sc *StatementContext) MarkAlternativeLogicalPlanSemiJoinRewrite() {
	sc.AlternativeLogicalPlanSemiJoinRewrite = true
}

// MarkAlternativeLogicalPlanGreedyOutputRows records that the current build
// found a greedy join group for the greedy-output-rows round. An active round
// stays active.
func (sc *StatementContext) MarkAlternativeLogicalPlanGreedyOutputRows() {
	if sc.AlternativeLogicalPlanGreedyOutputRows == AlternativeRoundNone {
		sc.AlternativeLogicalPlanGreedyOutputRows = AlternativeRoundEligible
	}
}

// MarkAlternativeLogicalPlanMixedStorageEngines records that round 1's chosen
// physical plan reads from both TiKV and TiFlash and is eligible for the
// engine-restricted rounds.
func (sc *StatementContext) MarkAlternativeLogicalPlanMixedStorageEngines() {
	sc.AlternativeLogicalPlanMixedStorageEngines = true
}

// MarkAlternativeLogicalPlanMissingTiFlashPath records that a DataSource in the
// current build has no TiFlash access path, making a fully-TiFlash plan impossible.
func (sc *StatementContext) MarkAlternativeLogicalPlanMissingTiFlashPath() {
	sc.AlternativeLogicalPlanMissingTiFlashPath = true
}

// MarkAlternativeLogicalPlanHasStoreTypeHint records that a DataSource in the
// current build carries an explicit READ_FROM_STORAGE engine preference.
func (sc *StatementContext) MarkAlternativeLogicalPlanHasStoreTypeHint() {
	sc.AlternativeLogicalPlanHasStoreTypeHint = true
}

// CtxID returns the context id of the statement
func (sc *StatementContext) CtxID() uint64 {
	return sc.ctxID
}

// TimeZone returns the timezone of the type context
func (sc *StatementContext) TimeZone() *time.Location {
	intest.AssertNotNil(sc)
	if sc == nil {
		return time.UTC
	}

	return sc.typeCtx.Location()
}

// SetTimeZone sets the timezone
func (sc *StatementContext) SetTimeZone(tz *time.Location) {
	intest.AssertNotNil(tz)
	sc.typeCtx = sc.typeCtx.WithLocation(tz)
}

// TypeCtx returns the type context
func (sc *StatementContext) TypeCtx() types.Context {
	return sc.typeCtx
}

// ErrCtx returns the error context
func (sc *StatementContext) ErrCtx() errctx.Context {
	return sc.errCtx
}

// SetErrLevels sets the error levels for statement
// The argument otherLevels is used to set the error levels except truncate
func (sc *StatementContext) SetErrLevels(otherLevels errctx.LevelMap) {
	sc.errCtx = newErrCtx(sc.typeCtx, otherLevels, sc.EvalWarnAppender())
}

// ErrLevels returns the current `errctx.LevelMap`
func (sc *StatementContext) ErrLevels() errctx.LevelMap {
	return sc.errCtx.LevelMap()
}

// ErrGroupLevel returns the error level for the given error group
func (sc *StatementContext) ErrGroupLevel(group errctx.ErrGroup) errctx.Level {
	return sc.errCtx.LevelForGroup(group)
}

// TypeFlags returns the type flags
func (sc *StatementContext) TypeFlags() types.Flags {
	return sc.typeCtx.Flags()
}

// SetTypeFlags sets the type flags
func (sc *StatementContext) SetTypeFlags(flags types.Flags) {
	sc.typeCtx = sc.typeCtx.WithFlags(flags)
	sc.errCtx = newErrCtx(sc.typeCtx, sc.errCtx.LevelMap(), sc.EvalWarnAppender())
}

// HandleTruncate ignores or returns the error based on the TypeContext inside.
// TODO: replace this function with `HandleError`, for `TruncatedError` they should have the same effect.
func (sc *StatementContext) HandleTruncate(err error) error {
	return sc.typeCtx.HandleTruncate(err)
}

// HandleError handles the error based on `ErrCtx()`
func (sc *StatementContext) HandleError(err error) error {
	intest.AssertNotNil(sc)
	if sc == nil {
		return err
	}
	errCtx := sc.ErrCtx()
	return errCtx.HandleError(err)
}

// HandleErrorWithAlias handles the error based on `ErrCtx()`
func (sc *StatementContext) HandleErrorWithAlias(internalErr, err, warnErr error) error {
	intest.AssertNotNil(sc)
	if sc == nil {
		return err
	}
	errCtx := sc.ErrCtx()
	return errCtx.HandleErrorWithAlias(internalErr, err, warnErr)
}

// StmtCacheKey represents the key type in the StmtCache.
type StmtCacheKey int

const (
	// StmtNowTsCacheKey is a variable for now/current_timestamp calculation/cache of one stmt.
	StmtNowTsCacheKey StmtCacheKey = iota
	// StmtSafeTSCacheKey is a variable for safeTS calculation/cache of one stmt.
	StmtSafeTSCacheKey
	// StmtExternalTSCacheKey is a variable for externalTS calculation/cache of one stmt.
	StmtExternalTSCacheKey
)

// GetOrStoreStmtCache gets the cached value of the given key if it exists, otherwise stores the value.
func (sc *StatementContext) GetOrStoreStmtCache(key StmtCacheKey, value any) any {
	sc.stmtCache.mu.Lock()
	defer sc.stmtCache.mu.Unlock()
	if sc.stmtCache.data == nil {
		sc.stmtCache.data = make(map[StmtCacheKey]any)
	}
	if _, ok := sc.stmtCache.data[key]; !ok {
		sc.stmtCache.data[key] = value
	}
	return sc.stmtCache.data[key]
}

// GetOrEvaluateStmtCache gets the cached value of the given key if it exists, otherwise calculate the value.
func (sc *StatementContext) GetOrEvaluateStmtCache(key StmtCacheKey, valueEvaluator func() (any, error)) (any, error) {
	sc.stmtCache.mu.Lock()
	defer sc.stmtCache.mu.Unlock()
	if sc.stmtCache.data == nil {
		sc.stmtCache.data = make(map[StmtCacheKey]any)
	}
	if _, ok := sc.stmtCache.data[key]; !ok {
		value, err := valueEvaluator()
		if err != nil {
			return nil, err
		}
		sc.stmtCache.data[key] = value
	}
	return sc.stmtCache.data[key], nil
}

// ResetInStmtCache resets the cache of given key.
func (sc *StatementContext) ResetInStmtCache(key StmtCacheKey) {
	sc.stmtCache.mu.Lock()
	defer sc.stmtCache.mu.Unlock()
	delete(sc.stmtCache.data, key)
}

// ResetStmtCache resets all cached values.
func (sc *StatementContext) ResetStmtCache() {
	sc.stmtCache.mu.Lock()
	defer sc.stmtCache.mu.Unlock()
	sc.stmtCache.data = make(map[StmtCacheKey]any)
}

// SQLDigest gets normalized and digest for provided sql.
// it will cache result after first calling.
func (sc *StatementContext) SQLDigest() (normalized string, sqlDigest *parser.Digest) {
	sc.digestMemo.Do(func() {
		sc.digestMemo.normalized, sc.digestMemo.digest = parser.NormalizeDigest(sc.OriginalSQL)
	})
	return sc.digestMemo.normalized, sc.digestMemo.digest
}

// InitSQLDigest sets the normalized and digest for sql.
func (sc *StatementContext) InitSQLDigest(normalized string, digest *parser.Digest) {
	sc.digestMemo.Do(func() {
		sc.digestMemo.normalized, sc.digestMemo.digest = normalized, digest
	})
}

// ResetSQLDigest sets the normalized and digest for sql anyway, **DO NOT USE THIS UNLESS YOU KNOW WHAT YOU ARE DOING NOW**.
func (sc *StatementContext) ResetSQLDigest(s string) {
	sc.digestMemo.normalized, sc.digestMemo.digest = parser.NormalizeDigest(s)
}

// GetPlanDigest gets the normalized plan and plan digest.
func (sc *StatementContext) GetPlanDigest() (normalized string, planDigest *parser.Digest) {
	return sc.planNormalized, sc.planDigest
}

// GetPlan gets the plan field of stmtctx
func (sc *StatementContext) GetPlan() any {
	return sc.plan
}

// SetPlan sets the plan field of stmtctx
func (sc *StatementContext) SetPlan(plan any) {
	sc.plan = plan
}

// GetFlatPlan gets the flatPlan field of stmtctx
func (sc *StatementContext) GetFlatPlan() any {
	return sc.flatPlan
}

// SetFlatPlan sets the flatPlan field of stmtctx
func (sc *StatementContext) SetFlatPlan(flat any) {
	sc.flatPlan = flat
}

// GetBinaryPlan gets the binaryPlan field of stmtctx
func (sc *StatementContext) GetBinaryPlan() string {
	return sc.binaryPlan
}

// SetBinaryPlan sets the binaryPlan field of stmtctx
func (sc *StatementContext) SetBinaryPlan(binaryPlan string) {
	sc.binaryPlan = binaryPlan
}

// GetResourceGroupTagger returns the implementation of kv.ResourceGroupTagBuilder related to self.
func (sc *StatementContext) GetResourceGroupTagger() *kv.ResourceGroupTagBuilder {
	tagger := kv.NewResourceGroupTagBuilder(keyspace.GetKeyspaceNameBytesBySettings()).SetPlanDigest(sc.planDigest)
	normalized, digest := sc.SQLDigest()
	if len(normalized) > 0 {
		tagger.SetSQLDigest(digest)
	}
	return tagger
}

// SetUseChunkAlloc set use chunk alloc status
func (sc *StatementContext) SetUseChunkAlloc() {
	sc.useChunkAlloc = true
}

// ClearUseChunkAlloc clear useChunkAlloc status
func (sc *StatementContext) ClearUseChunkAlloc() {
	sc.useChunkAlloc = false
}

// GetUseChunkAllocStatus returns useChunkAlloc status
func (sc *StatementContext) GetUseChunkAllocStatus() bool {
	return sc.useChunkAlloc
}

// SetPlanDigest sets the normalized plan and plan digest.
func (sc *StatementContext) SetPlanDigest(normalized string, planDigest *parser.Digest) {
	if planDigest != nil {
		sc.planNormalized, sc.planDigest = normalized, planDigest
	}
}

// GetEncodedPlan gets the encoded plan, it is used to avoid repeated encode.
func (sc *StatementContext) GetEncodedPlan() string {
	return sc.encodedPlan
}

// SetEncodedPlan sets the encoded plan, it is used to avoid repeated encode.
func (sc *StatementContext) SetEncodedPlan(encodedPlan string) {
	sc.encodedPlan = encodedPlan
}

// GetPlanHint gets the hint string generated from the plan.
func (sc *StatementContext) GetPlanHint() (string, bool) {
	return sc.planHint, sc.planHintSet
}

// GetIndexForce gets the IndexForce boolean generated from the plan.
func (sc *StatementContext) GetIndexForce() bool {
	return sc.indexForce
}

// InitDiskTracker initializes the sc.DiskTracker, use cache to avoid allocation.
func (sc *StatementContext) InitDiskTracker(label int, bytesLimit int64) {
	memory.InitTracker(&sc.cache.DiskTracker, label, bytesLimit, &sc.cache.LogOnExceed[0])
	sc.DiskTracker = &sc.cache.DiskTracker
}

// InitMemTracker initializes the sc.MemTracker, use cache to avoid allocation.
func (sc *StatementContext) InitMemTracker(label int, bytesLimit int64) {
	memory.InitTracker(&sc.cache.MemTracker, label, bytesLimit, &sc.cache.LogOnExceed[1])
	sc.MemTracker = &sc.cache.MemTracker
}

// SetPlanHint sets the hint for the plan.
func (sc *StatementContext) SetPlanHint(hint string) {
	sc.planHintSet = true
	sc.planHint = hint
}

// SetIndexForce sets the hint for the plan.
func (sc *StatementContext) SetIndexForce() {
	sc.indexForce = true
}

// PlanCacheType is the flag of plan cache
type PlanCacheType int

// SetHintWarning sets the hint warning and records the reason.
func (sc *StatementContext) SetHintWarning(reason string) {
	sc.AppendWarning(plannererrors.ErrInternal.FastGen(reason))
}

// SetHintWarningFromError sets the hint warning and records the reason.
func (sc *StatementContext) SetHintWarningFromError(reason error) {
	sc.AppendWarning(reason)
}

// TableEntry presents table in db.
type TableEntry struct {
	DB    string
	Table string
}

// AddAffectedRows adds affected rows.
func (sc *StatementContext) AddAffectedRows(rows uint64) {
	if sc.InHandleForeignKeyTrigger {
		// For compatibility with MySQL, not add the affected row cause by the foreign key trigger.
		return
	}
	sc.affectedRows.Add(rows)
}

// SetAffectedRows sets affected rows.
func (sc *StatementContext) SetAffectedRows(rows uint64) {
	sc.affectedRows.Store(rows)
}

// AffectedRows gets affected rows.
func (sc *StatementContext) AffectedRows() uint64 {
	return sc.affectedRows.Load()
}

// FoundRows gets found rows.
func (sc *StatementContext) FoundRows() uint64 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	failpoint.InjectCall("afterFoundRowsLocked", sc)
	return sc.mu.foundRows
}

// SetFoundRows sets the final row count after successful result consumption.
func (sc *StatementContext) SetFoundRows(rows uint64) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.mu.foundRows = rows
}

// RecordRows is used to generate info message
func (sc *StatementContext) RecordRows() uint64 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.mu.records
}

// AddRecordRows adds record rows.
func (sc *StatementContext) AddRecordRows(rows uint64) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.mu.records += rows
}

// DeletedRows is used to generate info message
func (sc *StatementContext) DeletedRows() uint64 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.mu.deleted
}

// AddDeletedRows adds record rows.
func (sc *StatementContext) AddDeletedRows(rows uint64) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.mu.deleted += rows
}

// UpdatedRows is used to generate info message
func (sc *StatementContext) UpdatedRows() uint64 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.mu.updated
}

// AddUpdatedRows adds updated rows.
func (sc *StatementContext) AddUpdatedRows(rows uint64) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.mu.updated += rows
}

// CopiedRows is used to generate info message
func (sc *StatementContext) CopiedRows() uint64 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.mu.copied
}

// AddCopiedRows adds copied rows.
func (sc *StatementContext) AddCopiedRows(rows uint64) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.mu.copied += rows
}

// TouchedRows is used to generate info message
func (sc *StatementContext) TouchedRows() uint64 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.mu.touched
}

// AddTouchedRows adds touched rows.
func (sc *StatementContext) AddTouchedRows(rows uint64) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.mu.touched += rows
}

// GetMessage returns the extra message of the last executed command, if there is no message, it returns empty string
func (sc *StatementContext) GetMessage() string {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.mu.message
}

// SetMessage sets the info message generated by some commands
func (sc *StatementContext) SetMessage(msg string) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.mu.message = msg
}

// GetWarnings gets warnings.
func (sc *StatementContext) GetWarnings() []SQLWarn {
	return sc.WarnHandler.GetWarnings()
}

// CopyWarnings copies the warnings to the dst.
func (sc *StatementContext) CopyWarnings(dst []SQLWarn) []SQLWarn {
	return sc.WarnHandler.CopyWarnings(dst)
}

// TruncateWarnings truncates warnings begin from start and returns the truncated warnings.
func (sc *StatementContext) TruncateWarnings(start int) []SQLWarn {
	return sc.WarnHandler.TruncateWarnings(start)
}

// WarningCount gets warning count.
func (sc *StatementContext) WarningCount() uint16 {
	if sc.InShowWarning {
		return 0
	}
	return uint16(sc.WarnHandler.WarningCount())
}

// NumErrorWarnings gets warning and error count.
func (sc *StatementContext) NumErrorWarnings() (ec uint16, wc int) {
	return sc.WarnHandler.NumErrorWarnings()
}

// SetWarnings sets warnings.
func (sc *StatementContext) SetWarnings(warns []SQLWarn) {
	sc.WarnHandler.SetWarnings(warns)
}

// AppendWarning appends a warning with level 'Warning'.
func (sc *StatementContext) AppendWarning(warn error) {
	sc.WarnHandler.AppendWarning(warn)
}

// AppendWarnings appends some warnings.
func (sc *StatementContext) AppendWarnings(warns []SQLWarn) {
	sc.WarnHandler.AppendWarnings(warns)
}

// AppendNote appends a warning with level 'Note'.
func (sc *StatementContext) AppendNote(warn error) {
	sc.WarnHandler.AppendNote(warn)
}

// AppendError appends a warning with level 'Error'.
func (sc *StatementContext) AppendError(warn error) {
	sc.WarnHandler.AppendError(warn)
}

// GetExtraWarnings gets extra warnings.
func (sc *StatementContext) GetExtraWarnings() []SQLWarn {
	return sc.ExtraWarnHandler.GetWarnings()
}

// SetExtraWarnings sets extra warnings.
func (sc *StatementContext) SetExtraWarnings(warns []SQLWarn) {
	sc.ExtraWarnHandler.SetWarnings(warns)
}

// AppendExtraWarning appends an extra warning with level 'Warning'.
func (sc *StatementContext) AppendExtraWarning(warn error) {
	sc.ExtraWarnHandler.AppendWarning(warn)
}

// AppendExtraNote appends an extra warning with level 'Note'.
func (sc *StatementContext) AppendExtraNote(warn error) {
	sc.ExtraWarnHandler.AppendNote(warn)
}

// AppendExtraError appends an extra warning with level 'Error'.
func (sc *StatementContext) AppendExtraError(warn error) {
	sc.ExtraWarnHandler.AppendError(warn)
}

// resetMuForRetry resets the changed states of sc.mu during execution.
func (sc *StatementContext) resetMuForRetry() {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.affectedRows.Store(0)
	sc.mu.foundRows = 0
	sc.mu.records = 0
	sc.mu.deleted = 0
	sc.mu.updated = 0
	sc.mu.copied = 0
	sc.mu.touched = 0
	sc.mu.message = ""
}

// ResetForRetry resets the changed states during execution.
func (sc *StatementContext) ResetForRetry() {
	sc.resetMuForRetry()
	sc.ReservedRowIDAlloc.Reset(0, 0)
	sc.TableIDs = sc.TableIDs[:0]
	sc.IndexNames = sc.IndexNames[:0]
	sc.TaskID = AllocateTaskID()
	sc.KeysRead.Store(0)
	sc.WarnHandler.TruncateWarnings(0)
	sc.ExtraWarnHandler.TruncateWarnings(0)

	// `TaskID` is reset, we'll need to reset distSQLCtx
	sc.distSQLCtxCache.init = sync.Once{}
	sc.distSQLCtxCache.dctx.Store(nil)
}

// GetExecDetails gets the execution details for the statement.
func (sc *StatementContext) GetExecDetails() execdetails.ExecDetails {
	var details execdetails.ExecDetails
	sc.mu.Lock()
	defer sc.mu.Unlock()
	details = sc.SyncExecDetails.GetExecDetails()
	return details
}

// PushDownFlags converts StatementContext to tipb.SelectRequest.Flags.
func (sc *StatementContext) PushDownFlags() uint64 {
	ec := sc.ErrCtx()
	flags := PushDownFlagsWithTypeFlagsAndErrLevels(sc.TypeFlags(), ec.LevelMap())
	if sc.EnableTiKVShortCircuitExpression {
		flags |= model.FlagEnableTiKVShortCircuitExpression
	}
	if sc.InInsertStmt {
		flags |= model.FlagInInsertStmt
	} else if sc.InUpdateStmt || sc.InDeleteStmt {
		flags |= model.FlagInUpdateOrDeleteStmt
	} else if sc.InSelectStmt {
		flags |= model.FlagInSelectStmt
	}
	if sc.InLoadDataStmt {
		flags |= model.FlagInLoadDataStmt
	}
	if sc.InRestrictedSQL {
		flags |= model.FlagInRestrictedSQL
	}
	return flags
}

// PushDownFlagsWithTypeFlagsAndErrLevels applies gets the related bits to push down flags
// with `type.Flags` and `errctx.LevelMap`
func PushDownFlagsWithTypeFlagsAndErrLevels(tcFlags types.Flags, errLevels errctx.LevelMap) uint64 {
	var flags uint64
	if tcFlags.IgnoreTruncateErr() {
		flags |= model.FlagIgnoreTruncate
	} else if tcFlags.TruncateAsWarning() {
		flags |= model.FlagTruncateAsWarning
		// TODO: remove this flag from TiKV.
		flags |= model.FlagOverflowAsWarning
	}
	if tcFlags.IgnoreZeroInDate() {
		flags |= model.FlagIgnoreZeroInDate
	}
	if errLevels[errctx.ErrGroupDividedByZero] != errctx.LevelError {
		flags |= model.FlagDividedByZeroAsWarning
	}
	return flags
}

// InitFromPBFlagAndTz set the flag and timezone of StatementContext from a `tipb.SelectRequest.Flags` and `*time.Location`.
func (sc *StatementContext) InitFromPBFlagAndTz(flags uint64, tz *time.Location) {
	sc.InInsertStmt = (flags & model.FlagInInsertStmt) > 0
	sc.InSelectStmt = (flags & model.FlagInSelectStmt) > 0
	sc.InDeleteStmt = (flags & model.FlagInUpdateOrDeleteStmt) > 0
	sc.EnableTiKVShortCircuitExpression = (flags & model.FlagEnableTiKVShortCircuitExpression) > 0
	levels := sc.ErrLevels()
	levels[errctx.ErrGroupDividedByZero] = errctx.ResolveErrLevel(false,
		(flags&model.FlagDividedByZeroAsWarning) > 0,
	)
	sc.SetErrLevels(levels)
	sc.SetTimeZone(tz)
	sc.SetTypeFlags(types.DefaultStmtFlags.
		WithIgnoreTruncateErr((flags & model.FlagIgnoreTruncate) > 0).
		WithTruncateAsWarning((flags & model.FlagTruncateAsWarning) > 0).
		WithIgnoreZeroInDate((flags & model.FlagIgnoreZeroInDate) > 0).
		WithAllowNegativeToUnsigned(!sc.InInsertStmt))
}

// PessimisticLockStarted returns if the statement pessimistic lock wait start time is set
func (sc *StatementContext) PessimisticLockStarted() bool {
	return atomic.LoadInt64(&sc.lockWaitStartTime) > 0
}

// GetLockWaitStartTime returns the statement pessimistic lock wait start time
func (sc *StatementContext) GetLockWaitStartTime() time.Time {
	startTime := atomic.LoadInt64(&sc.lockWaitStartTime)
	if startTime == 0 {
		startTime = time.Now().UnixNano()
		atomic.StoreInt64(&sc.lockWaitStartTime, startTime)
	}
	return time.Unix(0, startTime)
}

// UseDynamicPartitionPrune indicates whether dynamic partition is used during the query
func (sc *StatementContext) UseDynamicPartitionPrune() bool {
	return sc.UseDynamicPruneMode
}

// DetachMemDiskTracker detaches the memory and disk tracker from the sessionTracker.
func (sc *StatementContext) DetachMemDiskTracker() {
	if sc == nil {
		return
	}
	if sc.MemTracker != nil {
		sc.MemTracker.Detach()
	}
	if sc.DiskTracker != nil {
		sc.DiskTracker.Detach()
	}
}

// SetStaleTSOProviderIfNotExist sets the stale TSO provider.
func (sc *StatementContext) SetStaleTSOProviderIfNotExist(eval func() (uint64, error)) {
	sc.StaleTSOProvider.Lock()
	defer sc.StaleTSOProvider.Unlock()
	if sc.StaleTSOProvider.eval != nil {
		return
	}
	sc.StaleTSOProvider.value = nil
	sc.StaleTSOProvider.eval = eval
}

// IsStaleTSOEvaluated reports whether the stale TSO provider has been evaluated for this statement, i.e. the
// statement's NOW() was derived from the stale TSO provider.
func (sc *StatementContext) IsStaleTSOEvaluated() bool {
	sc.StaleTSOProvider.Lock()
	defer sc.StaleTSOProvider.Unlock()
	return sc.StaleTSOProvider.value != nil
}

// OverrideStaleTSO replaces the evaluated stale TSO so that subsequent NOW() evaluations in this statement
// use the given TSO instead of the previously estimated one.
func (sc *StatementContext) OverrideStaleTSO(tso uint64) {
	sc.StaleTSOProvider.Lock()
	defer sc.StaleTSOProvider.Unlock()
	sc.StaleTSOProvider.value = &tso
}

// GetStaleTSO returns the TSO for stale-read usage which calculate from PD's last response.
func (sc *StatementContext) GetStaleTSO() (uint64, error) {
	sc.StaleTSOProvider.Lock()
	defer sc.StaleTSOProvider.Unlock()
	if sc.StaleTSOProvider.value != nil {
		return *sc.StaleTSOProvider.value, nil
	}
	if sc.StaleTSOProvider.eval == nil {
		return 0, nil
	}
	tso, err := sc.StaleTSOProvider.eval()
	if err != nil {
		return 0, err
	}
	sc.StaleTSOProvider.value = &tso
	return tso, nil
}

// AddSetVarHintRestore records the variables which are affected by SET_VAR hint. And restore them to the old value later.
func (sc *StatementContext) AddSetVarHintRestore(name, val string) {
	if sc.SetVarHintRestore == nil {
		sc.SetVarHintRestore = make(map[string]string)
	}

	if _, found := sc.SetVarHintRestore[name]; !found {
		sc.SetVarHintRestore[name] = val
	}
}

// GetUsedStatsInfo returns the map for recording the used stats during query.
// If initIfNil is true, it will initialize it when this map is nil.
func (sc *StatementContext) GetUsedStatsInfo(initIfNil bool) *UsedStatsInfo {
	if sc.usedStatsInfo.Load() == nil && initIfNil {
		sc.usedStatsInfo.CompareAndSwap(nil, &UsedStatsInfo{})
	}
	return sc.usedStatsInfo.Load()
}

// RecordedStatsLoadStatusCnt returns the total number of recorded column/index stats status, which is not full loaded.
func (sc *StatementContext) RecordedStatsLoadStatusCnt() (cnt int) {
	allStatus := sc.GetUsedStatsInfo(false)
	for _, status := range allStatus.Values() {
		if status == nil {
			continue
		}
		cnt += status.recordedColIdxCount()
	}
	return
}

// TypeCtxOrDefault returns the reference to the `TypeCtx` inside the statement context.
// If the statement context is nil, it'll return a newly created default type context.
// **don't** use this function if you can make sure the `sc` is not nil. We should limit the usage of this function as
// little as possible.
func (sc *StatementContext) TypeCtxOrDefault() types.Context {
	if sc != nil {
		return sc.typeCtx
	}

	return types.DefaultStmtNoWarningContext
}

// GetOrInitDistSQLFromCache returns the `DistSQLContext` inside cache. If it didn't exist, return a new one created by
// the `create` function.
func (sc *StatementContext) GetOrInitDistSQLFromCache(create func() *distsqlctx.DistSQLContext) *distsqlctx.DistSQLContext {
	sc.distSQLCtxCache.init.Do(func() {
		sc.distSQLCtxCache.dctx.Store(create())
	})

	return sc.distSQLCtxCache.dctx.Load()
}

// HasCachedDistSQLCtx reports whether this attempt has initialized DistSQL
// without triggering initialization itself.
func (sc *StatementContext) HasCachedDistSQLCtx() bool {
	return sc.distSQLCtxCache.dctx.Load() != nil
}

// GetOrInitRangerCtxFromCache returns the `RangerContext` inside cache. If it didn't exist, return a new one created by
// the `create` function.
func (sc *StatementContext) GetOrInitRangerCtxFromCache(create func() any) any {
	sc.rangerCtxCache.init.Do(func() {
		sc.rangerCtxCache.rctx = create()
	})

	return sc.rangerCtxCache.rctx
}

// GetOrInitBuildPBCtxFromCache returns the `BuildPBContext` inside cache. If it didn't exist, return a new one created by
// the `create` function. It uses the `any` to avoid cycle dependency.
func (sc *StatementContext) GetOrInitBuildPBCtxFromCache(create func() any) any {
	sc.buildPBCtxCache.init.Do(func() {
		sc.buildPBCtxCache.bctx = create()
	})

	return sc.buildPBCtxCache.bctx
}

// GetResultRowsCount returns the number of result rows from the runtime stats collection.
func (sc *StatementContext) GetResultRowsCount() (resultRows int64) {
	if sc == nil || sc.RuntimeStatsColl == nil {
		return 0
	}
	planID, ok := PlanIDFunc(sc.GetPlan())
	if !ok {
		return 0
	}
	return sc.RuntimeStatsColl.GetPlanActRows(planID)
}

func newErrCtx(tc types.Context, otherLevels errctx.LevelMap, handler contextutil.WarnAppender) errctx.Context {
	l := errctx.LevelError
	if flags := tc.Flags(); flags.IgnoreTruncateErr() {
		l = errctx.LevelIgnore
	} else if flags.TruncateAsWarning() {
		l = errctx.LevelWarn
	}

	otherLevels[errctx.ErrGroupTruncate] = l
	return errctx.NewContextWithLevels(otherLevels, handler)
}

// UsedStatsInfoForTable records stats that are used during query and their information.
type UsedStatsInfoForTable struct {
	Name                  string
	TblInfo               *model.TableInfo
	Version               uint64
	RealtimeCount         int64
	ModifyCount           int64
	ColumnStatsLoadStatus map[int64]string
	IndexStatsLoadStatus  map[int64]string
	ColAndIdxStatus       any
}

// FormatForExplain format the content in the format expected to be printed in the execution plan.
// case 1: if stats version is 0, print stats:pseudo.
// case 2: if stats version is not 0, and there are column/index stats that are not full loaded,
// print stats:partial, then print status of 3 column/index status at most. For the rest, only
// the count will be printed, in the format like (more: 1 onlyCmsEvicted, 2 onlyHistRemained).
func (s *UsedStatsInfoForTable) FormatForExplain() string {
	// statistics.PseudoVersion == 0
	if s.Version == 0 {
		return "stats:pseudo"
	}
	var b strings.Builder
	if len(s.ColumnStatsLoadStatus)+len(s.IndexStatsLoadStatus) == 0 {
		return ""
	}
	b.WriteString("stats:partial")
	outputNumsLeft := 3
	statusCnt := make(map[string]uint64, 1)
	var strs []string
	strs = append(strs, s.collectFromColOrIdxStatus(false, &outputNumsLeft, statusCnt)...)
	strs = append(strs, s.collectFromColOrIdxStatus(true, &outputNumsLeft, statusCnt)...)
	b.WriteString("[")
	b.WriteString(strings.Join(strs, ", "))
	if len(statusCnt) > 0 {
		b.WriteString("...(more: ")
		keys := slices.Collect(maps.Keys(statusCnt))
		slices.Sort(keys)
		var cntStrs []string
		for _, key := range keys {
			cntStrs = append(cntStrs, strconv.FormatUint(statusCnt[key], 10)+" "+key)
		}
		b.WriteString(strings.Join(cntStrs, ", "))
		b.WriteString(")")
	}
	b.WriteString("]")
	return b.String()
}

// WriteToSlowLog format the content in the format expected to be printed to the slow log, then write to w.
// The format is table name partition name:stats_meta_version=<ver>[realtime_count=<n>;modify_count=<m>][index load status][column load status].
func (s *UsedStatsInfoForTable) WriteToSlowLog(w io.Writer) {
	ver := "pseudo"
	// statistics.PseudoVersion == 0
	if s.Version != 0 {
		ver = strconv.FormatUint(s.Version, 10)
	}
	fmt.Fprintf(w, "%s:stats_meta_version=%s[realtime_count=%d;modify_count=%d]", s.Name, ver, s.RealtimeCount, s.ModifyCount)
	if ver == "pseudo" {
		return
	}
	if len(s.ColumnStatsLoadStatus)+len(s.IndexStatsLoadStatus) > 0 {
		fmt.Fprintf(w,
			"[%s][%s]",
			strings.Join(s.collectFromColOrIdxStatus(false, nil, nil), ","),
			strings.Join(s.collectFromColOrIdxStatus(true, nil, nil), ","),
		)
	}
}

// collectFromColOrIdxStatus prints the status of column or index stats to a slice
// of the string in the format of "col/idx name:status".
// If outputNumsLeft is not nil, this function will output outputNumsLeft column/index
// status at most, the rest will be counted in statusCnt, which is a map of status->count.
func (s *UsedStatsInfoForTable) collectFromColOrIdxStatus(
	forColumn bool,
	outputNumsLeft *int,
	statusCnt map[string]uint64,
) []string {
	var status map[int64]string
	if forColumn {
		status = s.ColumnStatsLoadStatus
	} else {
		status = s.IndexStatsLoadStatus
	}
	keys := slices.Collect(maps.Keys(status))
	slices.Sort(keys)
	strs := make([]string, 0, len(status))
	for _, id := range keys {
		if outputNumsLeft == nil || *outputNumsLeft > 0 {
			var name string
			if s.TblInfo != nil {
				if forColumn {
					name = s.TblInfo.FindColumnNameByID(id)
				} else {
					name = s.TblInfo.FindIndexNameByID(id)
				}
			}
			if len(name) == 0 {
				name = "ID " + strconv.FormatInt(id, 10)
			}
			strs = append(strs, name+":"+status[id])
			if outputNumsLeft != nil {
				*outputNumsLeft--
			}
		} else if statusCnt != nil {
			statusCnt[status[id]] = statusCnt[status[id]] + 1
		}
	}
	return strs
}

func (s *UsedStatsInfoForTable) recordedColIdxCount() int {
	return len(s.IndexStatsLoadStatus) + len(s.ColumnStatsLoadStatus)
}

// UsedStatsInfo is a map for recording the used stats during query.
// The key is the table ID, and the value is the used stats info for the table.
type UsedStatsInfo struct {
	store sync.Map
}

// GetUsedInfo gets the used stats info for the table.
func (u *UsedStatsInfo) GetUsedInfo(tableID int64) *UsedStatsInfoForTable {
	v, ok := u.store.Load(tableID)
	if !ok {
		return nil
	}
	return v.(*UsedStatsInfoForTable)
}

// RecordUsedInfo records the used stats info for the table.
func (u *UsedStatsInfo) RecordUsedInfo(tableID int64, info *UsedStatsInfoForTable) {
	u.store.Store(tableID, info)
}

// Keys returns all the table IDs for the used stats info.
func (u *UsedStatsInfo) Keys() []int64 {
	var ret []int64
	if u == nil {
		return ret
	}
	u.store.Range(func(k, v any) bool {
		ret = append(ret, k.(int64))
		return true
	})
	return ret
}

// Values returns all the used stats info for the table.
func (u *UsedStatsInfo) Values() []*UsedStatsInfoForTable {
	var ret []*UsedStatsInfoForTable
	if u == nil {
		return ret
	}
	u.store.Range(func(k, v any) bool {
		ret = append(ret, v.(*UsedStatsInfoForTable))
		return true
	})
	return ret
}

// StatsLoadResult indicates result for StatsLoad
type StatsLoadResult struct {
	Item  model.TableItemID
	Error error
}

// HasError returns whether result has error
func (r StatsLoadResult) HasError() bool {
	return r.Error != nil
}

// ErrorMsg returns StatsLoadResult err msg
func (r StatsLoadResult) ErrorMsg() string {
	if r.Error == nil {
		return ""
	}
	b := bytes.NewBufferString("tableID:")
	b.WriteString(strconv.FormatInt(r.Item.TableID, 10))
	b.WriteString(", id:")
	b.WriteString(strconv.FormatInt(r.Item.ID, 10))
	b.WriteString(", isIndex:")
	b.WriteString(strconv.FormatBool(r.Item.IsIndex))
	b.WriteString(", err:")
	b.WriteString(r.Error.Error())
	return b.String()
}

type stmtLabelKeyType struct{}

var stmtLabelKey stmtLabelKeyType

// WithStmtLabel sets the label for the statement node.
func WithStmtLabel(ctx context.Context, label string) context.Context {
	return context.WithValue(ctx, stmtLabelKey, label)
}

// GetStmtLabel returns the label for the statement node.
// context with stmtLabelKey will return the label if it exists.
func GetStmtLabel(ctx context.Context, node ast.StmtNode) string {
	if val := ctx.Value(stmtLabelKey); val != nil {
		return val.(string)
	}
	return ast.GetStmtLabel(node)
}
