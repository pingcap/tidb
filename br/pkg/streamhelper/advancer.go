// Copyright 2022 PingCAP, Inc. Licensed under Apache-2.0.

package streamhelper

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/br/pkg/streamhelper/config"
	"github.com/pingcap/tidb/br/pkg/streamhelper/spans"
	"github.com/pingcap/tidb/br/pkg/utils"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/redact"
	tikvstore "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv/rangetask"
	"go.uber.org/multierr"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	streamBackupGlobalCheckpointPrefix = "v1/global_checkpoint"
	globalCheckpointFileName           = checkpointTypeGlobal + ".ts"
)

var createGlobalCheckpointStorage = storage.New

// CheckpointAdvancer is the central node for advancing the checkpoint of log backup.
// It's a part of "checkpoint v3".
// Generally, it scan the regions in the task range, collect checkpoints from tikvs.
/*
                                         ┌──────┐
                                   ┌────►│ TiKV │
                                   │     └──────┘
                                   │
                                   │
 ┌──────────┐GetLastFlushTSOfRegion│     ┌──────┐
 │ Advancer ├──────────────────────┼────►│ TiKV │
 └────┬─────┘                      │     └──────┘
      │                            │
      │                            │
      │                            │     ┌──────┐
      │                            └────►│ TiKV │
      │                                  └──────┘
      │
      │ UploadCheckpointV3   ┌──────────────────┐
      └─────────────────────►│  PD              │
                             └──────────────────┘
*/
type CheckpointAdvancer struct {
	env Env

	// Wait for the previous owner's cleanup before starting a new owner term.
	ownerWG sync.WaitGroup

	// The concurrency accessed task:
	// both by the task listener and ticking.
	task                          *backuppb.StreamBackupTaskInfo
	taskRange                     []kv.KeyRange
	checkpointStorage             storage.ExternalStorage
	lastExternalStorageCheckpoint uint64
	taskMu                        sync.Mutex

	// the read-only config.
	// once tick begin, this should not be changed for now.
	cfg config.Config

	resolveLockInterval atomic.Int64
	tryAdvanceThreshold atomic.Int64

	// the cached last checkpoint.
	// if no progress, this cache can help us don't to send useless requests.
	lastCheckpoint   *checkpoint
	lastCheckpointMu sync.Mutex
	inResolvingLock  atomic.Bool
	isPaused         atomic.Bool

	checkpoints   *spans.ValuedFull
	checkpointsMu sync.Mutex

	subscriber   *FlushSubscriber
	subscriberMu sync.Mutex
}

const (
	// If ScanLock still meets a newer in-memory lock, retry with a lower
	// maxVersion. Keep the retry bounded so an active workload cannot make the
	// advancer scan locks repeatedly in one tick.
	resolveLockMaxVersionMaxRetry = 2

	// On ScanLock locked errors, lower maxVersion inside
	// [checkpoint+resolveLockRetryLowerBoundLag, initial maxVersion].
	resolveLockRetryLowerBoundLag = 10 * time.Second

	logBackupConfigRefreshInterval = time.Minute
	logBackupConfigFetchTimeout    = 10 * time.Second
)

// HasTask returns whether the advancer has been bound to a task.
func (c *CheckpointAdvancer) HasTask() bool {
	c.taskMu.Lock()
	defer c.taskMu.Unlock()

	return c.task != nil
}

// HasSubscriber returns whether the advancer is associated with a subscriber.
func (c *CheckpointAdvancer) HasSubscribion() bool {
	c.subscriberMu.Lock()
	defer c.subscriberMu.Unlock()

	return c.subscriber != nil && len(c.subscriber.subscriptions) > 0
}

// checkpoint represents the TS with specific range.
// it's only used in advancer.go.
type checkpoint struct {
	StartKey []byte
	EndKey   []byte
	TS       uint64

	// It's better to use PD timestamp in future, for now
	// use local time to decide the time to resolve lock is ok.
	// It is refreshed when this checkpoint is created and after a successful
	// resolve-lock round for the same checkpoint, so ScanLock is throttled by
	// the configured flush interval.
	resolveLockTime time.Time
}

func newCheckpointWithTS(ts uint64) *checkpoint {
	return &checkpoint{
		TS:              ts,
		resolveLockTime: time.Now(),
	}
}

func NewCheckpointWithSpan(s spans.Valued) *checkpoint {
	return &checkpoint{
		StartKey:        s.Key.StartKey,
		EndKey:          s.Key.EndKey,
		TS:              s.Value,
		resolveLockTime: time.Now(),
	}
}

func (c *checkpoint) safeTS() uint64 {
	if c.TS == 0 {
		return 0
	}
	return c.TS - 1
}

func (c *checkpoint) equal(o *checkpoint) bool {
	return bytes.Equal(c.StartKey, o.StartKey) &&
		bytes.Equal(c.EndKey, o.EndKey) && c.TS == o.TS
}

// if a checkpoint stays unchanged for too long, try to resolve locks for the range.
func (c *checkpoint) needResolveLocks(interval time.Duration) bool {
	failpoint.Inject("NeedResolveLocks", func(val failpoint.Value) {
		failpoint.Return(val.(bool))
	})
	return time.Since(c.resolveLockTime) > interval
}

// NewCheckpointAdvancer creates a checkpoint advancer with the env.
func NewCheckpointAdvancer(env Env) *CheckpointAdvancer {
	return &CheckpointAdvancer{
		env: env,
		cfg: config.Default(),
	}
}

// UpdateConfig updates the config for the advancer.
// Note this should be called before starting the loop, because there isn't locks,
// TODO: support updating config when advancer starts working.
// (Maybe by applying changes at begin of ticking, and add locks.)
func (c *CheckpointAdvancer) UpdateConfig(newConf config.Config) {
	c.cfg = newConf
}

// UpdateConfigWith updates the config by modifying the current config.
func (c *CheckpointAdvancer) UpdateConfigWith(f func(*config.Config)) {
	cfg := c.cfg
	f(&cfg)
	c.UpdateConfig(cfg)
}

func (c *CheckpointAdvancer) getResolveLockInterval() time.Duration {
	if interval := time.Duration(c.resolveLockInterval.Load()); interval > 0 {
		return interval
	}
	return c.Config().GetResolveLockInterval()
}

func (c *CheckpointAdvancer) getDefaultStartPollThreshold() time.Duration {
	if threshold := time.Duration(c.tryAdvanceThreshold.Load()); threshold > 0 {
		return threshold
	}
	return c.Config().GetDefaultStartPollThreshold()
}

func (c *CheckpointAdvancer) getSubscriberErrorStartPollThreshold() time.Duration {
	if threshold := time.Duration(c.tryAdvanceThreshold.Load()); threshold > 0 {
		return threshold * 9 / 20
	}
	return c.Config().GetSubscriberErrorStartPollThreshold()
}

// UpdateLastCheckpoint modify the checkpoint in ticking.
func (c *CheckpointAdvancer) UpdateLastCheckpoint(p *checkpoint) {
	c.lastCheckpointMu.Lock()
	c.lastCheckpoint = p
	c.lastCheckpointMu.Unlock()
}

// Config returns the current config.
func (c *CheckpointAdvancer) Config() config.Config {
	return c.cfg
}

// GetInResolvingLock only used for test.
func (c *CheckpointAdvancer) GetInResolvingLock() bool {
	return c.inResolvingLock.Load()
}

func (c *CheckpointAdvancer) spawnLogBackupConfigUpdater(ctx context.Context) {
	go c.runLogBackupConfigUpdater(ctx)
}

func (c *CheckpointAdvancer) runLogBackupConfigUpdater(ctx context.Context) {
	c.refreshLogBackupFlushInterval(ctx)
	ticker := time.NewTicker(logBackupConfigRefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.refreshLogBackupFlushInterval(ctx)
		}
	}
}

func (c *CheckpointAdvancer) refreshLogBackupFlushInterval(ctx context.Context) {
	timeout := c.Config().TickTimeout()
	if timeout < logBackupConfigFetchTimeout {
		timeout = logBackupConfigFetchTimeout
	}
	fetchCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	flushInterval, err := c.env.GetLogBackupFlushInterval(fetchCtx)
	if err != nil {
		log.Warn("failed to refresh TiKV log-backup.max-flush-interval; keep previous advancer intervals",
			zap.Duration("current-resolve-lock-interval", c.getResolveLockInterval()),
			zap.Duration("current-try-advance-threshold", c.getDefaultStartPollThreshold()),
			logutil.ShortError(err))
		return
	}
	if flushInterval <= 0 {
		log.Warn("ignore invalid TiKV log-backup.max-flush-interval; keep previous advancer intervals",
			zap.Duration("flush-interval", flushInterval),
			zap.Duration("current-resolve-lock-interval", c.getResolveLockInterval()),
			zap.Duration("current-try-advance-threshold", c.getDefaultStartPollThreshold()))
		return
	}
	previous := c.getResolveLockInterval()
	previousTryAdvanceThreshold := c.getDefaultStartPollThreshold()
	c.resolveLockInterval.Store(int64(flushInterval))
	// Let subscriptions deliver the next flush before falling back to polling.
	tryAdvanceThreshold := flushInterval * 2
	c.tryAdvanceThreshold.Store(int64(tryAdvanceThreshold))
	if previous != flushInterval || previousTryAdvanceThreshold != tryAdvanceThreshold {
		log.Info("refreshed TiKV log-backup.max-flush-interval for advancer intervals",
			zap.Duration("previous-resolve-lock-interval", previous),
			zap.Duration("resolve-lock-interval", flushInterval),
			zap.Duration("previous-try-advance-threshold", previousTryAdvanceThreshold),
			zap.Duration("try-advance-threshold", tryAdvanceThreshold))
	}
}

// GetCheckpointInRange scans the regions in the range,
// collect them to the collector.
func (c *CheckpointAdvancer) GetCheckpointInRange(ctx context.Context, start, end []byte,
	collector *clusterCollector) error {
	log.Debug("scanning range", logutil.Key("start", start), logutil.Key("end", end))
	iter := IterateRegion(c.env, start, end)
	for !iter.Done() {
		rs, err := iter.Next(ctx)
		if err != nil {
			return err
		}
		log.Debug("scan region", zap.Int("len", len(rs)))
		for _, r := range rs {
			err := collector.CollectRegion(r)
			if err != nil {
				if ctx.Err() == nil {
					log.Warn("meet error during getting checkpoint", logutil.ShortError(err))
				}
				return err
			}
		}
	}
	return nil
}

func (c *CheckpointAdvancer) recordTimeCost(message string, fields ...zap.Field) func() {
	now := time.Now()
	label := strings.ReplaceAll(message, " ", "-")
	return func() {
		cost := time.Since(now)
		fields = append(fields, zap.Stringer("take", cost))
		metrics.AdvancerTickDuration.WithLabelValues(label).Observe(cost.Seconds())
		log.Debug(message, fields...)
	}
}

// tryAdvance tries to advance the checkpoint ts of a set of ranges which shares the same checkpoint.
func (c *CheckpointAdvancer) tryAdvance(ctx context.Context, length int,
	getRange func(int) kv.KeyRange) (err error) {
	defer c.recordTimeCost("try advance", zap.Int("len", length))()
	defer utils.PanicToErr(&err)

	if err := ctx.Err(); err != nil {
		return err
	}
	ranges := spans.Collapse(length, getRange)
	if err := ctx.Err(); err != nil {
		return err
	}
	workers := util.NewWorkerPool(uint(config.DefaultMaxConcurrencyAdvance)*4, "sub ranges")
	eg, cx := errgroup.WithContext(ctx)
	collector := NewClusterCollector(ctx, c.env)
	collector.SetOnSuccessHook(func(u uint64, kr kv.KeyRange) {
		c.checkpointsMu.Lock()
		defer c.checkpointsMu.Unlock()
		c.checkpoints.Merge(spans.Valued{Key: kr, Value: u})
	})
	clampedRanges := utils.IntersectAll(ranges, utils.CloneSlice(c.taskRange))
	for _, r := range clampedRanges {
		if cx.Err() != nil {
			break
		}
		workers.ApplyOnErrorGroup(eg, func() (e error) {
			defer c.recordTimeCost("get regions in range")()
			defer utils.PanicToErr(&e)
			return c.GetCheckpointInRange(cx, r.StartKey, r.EndKey, collector)
		})
	}
	err = eg.Wait()
	if err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	_, err = collector.Finish(ctx)
	if err != nil {
		return err
	}
	return nil
}

func tsoBefore(n time.Duration) uint64 {
	return tsoBeforeFrom(time.Now(), n)
}

func tsoBeforeFrom(now time.Time, n time.Duration) uint64 {
	return oracle.GoTimeToTS(now.Add(-n))
}

func tsoBeforeFromTS(ts uint64, n time.Duration) uint64 {
	physical := oracle.ExtractPhysical(ts)
	beforePhysical := physical - n.Milliseconds()
	if beforePhysical <= 0 {
		return 0
	}
	return oracle.ComposeTS(beforePhysical, 0)
}

func tsoAfter(ts uint64, n time.Duration) uint64 {
	return oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(n))
}

func (c *CheckpointAdvancer) WithCheckpoints(f func(*spans.ValuedFull)) {
	c.checkpointsMu.Lock()
	defer c.checkpointsMu.Unlock()

	f(c.checkpoints)
}

// only used for test
func (c *CheckpointAdvancer) NewCheckpoints(cps *spans.ValuedFull) {
	c.checkpoints = cps
}

func (c *CheckpointAdvancer) fetchRegionHint(ctx context.Context, startKey []byte) string {
	region, err := locateKeyOfRegion(ctx, c.env, startKey)
	if err != nil {
		return errors.Annotate(err, "failed to fetch region").Error()
	}
	r := region.Region
	l := region.Leader
	prs := []int{}
	for _, p := range r.GetPeers() {
		prs = append(prs, int(p.StoreId))
	}
	metrics.LogBackupCurrentLastRegionID.Set(float64(r.Id))
	metrics.LogBackupCurrentLastRegionLeaderStoreID.Set(float64(l.StoreId))
	return fmt.Sprintf("ID=%d,Leader=%d,ConfVer=%d,Version=%d,Peers=%v,RealRange=%s",
		r.GetId(), l.GetStoreId(), r.GetRegionEpoch().GetConfVer(), r.GetRegionEpoch().GetVersion(),
		prs, logutil.StringifyRangeOf(r.GetStartKey(), r.GetEndKey()))
}

// checkpointSelection belongs to a single tick. It combines minimum and polling
// selection in the same traversal; it is not an index or a cross-tick cache.
type checkpointSelection struct {
	threshold uint64
	minimum   spans.Valued
	targets   []spans.Valued
	valid     bool
}

// scan must run under checkpointsMu. Only selected ranges and the final
// minimum are copied; borrowed record pointers never leave the locked scan.
func (s *checkpointSelection) scan(tree *spans.ValuedFull, resolveThreshold uint64) []spans.Valued {
	s.minimum, s.targets, s.valid = spans.Valued{}, nil, false
	var minimum *spans.Valued
	var resolveTargets []spans.Valued
	tree.TraverseRef(func(v *spans.Valued) bool {
		if minimum == nil || v.Value < minimum.Value {
			minimum = v
		}
		if v.Value < s.threshold {
			s.targets = append(s.targets, *v)
		}
		// Poll a new range for its first checkpoint before scanning it for locks.
		if v.Value != 0 && v.Value < resolveThreshold {
			resolveTargets = append(resolveTargets, *v)
		}
		return true
	})
	if minimum != nil {
		s.minimum, s.valid = *minimum, true
	}
	return resolveTargets
}

func (c *CheckpointAdvancer) CalculateGlobalCheckpointLight(ctx context.Context,
	threshold time.Duration) (spans.Valued, error) {
	return c.calculateGlobalCheckpointLight(ctx, &checkpointSelection{threshold: tsoBefore(threshold)})
}

func (c *CheckpointAdvancer) calculateGlobalCheckpointLight(ctx context.Context,
	selection *checkpointSelection) (spans.Valued, error) {
	if !selection.valid {
		c.WithCheckpoints(func(vsf *spans.ValuedFull) {
			selection.scan(vsf, 0)
		})
	}
	minValue, targets, thresholdTso := selection.minimum, selection.targets, selection.threshold
	sctx, cancel := context.WithTimeout(ctx, time.Second)
	// Always fetch the hint and update the metrics.
	hint := c.fetchRegionHint(sctx, minValue.Key.StartKey)
	logger := log.Debug
	if minValue.Value < thresholdTso {
		logger = log.Info
	}
	logger("current last region", zap.String("category", "log backup advancer hint"),
		zap.Stringer("min", minValue), zap.Int("for-polling", len(targets)),
		zap.String("min-ts", oracle.GetTimeFromTS(minValue.Value).Format(time.RFC3339)),
		zap.String("region-hint", hint),
	)
	cancel()
	if len(targets) == 0 {
		return minValue, nil
	}
	err := c.tryAdvance(ctx, len(targets), func(i int) kv.KeyRange { return targets[i].Key })
	if err != nil {
		return minValue, err
	}
	return minValue, nil
}

func (c *CheckpointAdvancer) consumeAllTask(ctx context.Context, ch <-chan TaskEvent) error {
	for {
		select {
		case e, ok := <-ch:
			if !ok {
				return nil
			}
			log.Info("meet task event", zap.Stringer("event", &e))
			if err := c.onTaskEvent(ctx, e); err != nil {
				if errors.Cause(e.Err) != context.Canceled {
					log.Warn("listen task meet error, would reopen.", logutil.ShortError(err))
					return err
				}
				return nil
			}
		default:
			return nil
		}
	}
}

// beginListenTaskChange bootstraps the initial task set,
// and returns a channel respecting the change of tasks.
func (c *CheckpointAdvancer) beginListenTaskChange(ctx context.Context) (<-chan TaskEvent, error) {
	ch := make(chan TaskEvent, 1024)
	if err := c.env.Begin(ctx, ch); err != nil {
		return nil, err
	}
	err := c.consumeAllTask(ctx, ch)
	if err != nil {
		return nil, err
	}
	return ch, nil
}

// StartTaskListener starts the task listener for the advancer.
// When no task detected, advancer would do nothing, please call this before begin the tick loop.
func (c *CheckpointAdvancer) StartTaskListener(ctx context.Context) {
	cx, cancel := context.WithCancel(ctx)
	var ch <-chan TaskEvent
	for {
		if cx.Err() != nil {
			cancel()
			return
		}
		var err error
		ch, err = c.beginListenTaskChange(cx)
		if err == nil {
			break
		}
		// Begin may have started both watches before an initial event failed.
		cancel()
		log.Warn("failed to begin listening, retrying...", logutil.ShortError(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(c.cfg.BackoffTime):
			cx, cancel = context.WithCancel(ctx)
		}
	}

	go func() {
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-ch:
				if !ok {
					log.Info("Task watcher exits due to stream ends.", zap.String("category", "log backup advancer"))
					return
				}
				log.Info("Meet task event", zap.String("category", "log backup advancer"), zap.Stringer("event", &e))
				if err := c.onTaskEvent(ctx, e); err != nil {
					if errors.Cause(e.Err) != context.Canceled {
						log.Warn("listen task meet error, would reopen.", logutil.ShortError(err))
						time.AfterFunc(c.cfg.BackoffTime, func() { c.StartTaskListener(ctx) })
					}
					log.Info("Task watcher exits due to some error.", zap.String("category", "log backup advancer"),
						logutil.ShortError(err))
					return
				}
			}
		}
	}()
}

func (c *CheckpointAdvancer) setCheckpoints(cps *spans.ValuedFull) {
	c.checkpointsMu.Lock()
	c.checkpoints = cps
	c.checkpointsMu.Unlock()
}

func (c *CheckpointAdvancer) onTaskEvent(ctx context.Context, e TaskEvent) error {
	c.taskMu.Lock()
	defer c.taskMu.Unlock()
	switch e.Type {
	case EventAdd:
		if c.task == nil {
			utils.LogBackupTaskCountInc()
		}
		c.closeGlobalCheckpointStorage()
		c.task = e.Info
		c.taskRange = spans.Collapse(len(e.Ranges), func(i int) kv.KeyRange { return e.Ranges[i] })
		c.setCheckpoints(spans.NewFullWith(e.Ranges, 0))
		globalCheckpointTs, err := c.env.GetGlobalCheckpointForTask(ctx, e.Name)
		if err != nil {
			// ignore the error, just log it
			log.Warn("failed to get global checkpoint, skipping.", logutil.ShortError(err))
		}
		if globalCheckpointTs < c.task.StartTs {
			globalCheckpointTs = c.task.StartTs
		}
		log.Info("get global checkpoint", zap.Uint64("checkpoint", globalCheckpointTs))
		c.UpdateLastCheckpoint(newCheckpointWithTS(globalCheckpointTs))
		p, err := c.env.BlockGCUntil(ctx, c.lastCheckpoint.safeTS())
		if err != nil {
			log.Warn("failed to upload service GC safepoint, skipping.", logutil.ShortError(err))
		}
		log.Info("added event", zap.Stringer("task", redact.TaskInfoRedacted{Info: e.Info}),
			zap.Stringer("ranges", logutil.StringifyKeys(c.taskRange)), zap.Uint64("current-checkpoint", p))
	case EventDel, EventEmptySnapshot:
		if c.task == nil {
			return nil
		}
		name := c.task.Name
		utils.LogBackupTaskCountDec()
		c.closeGlobalCheckpointStorage()
		c.task = nil
		c.isPaused.Store(false)
		c.taskRange = nil
		c.subscriberMu.Lock()
		if c.subscriber != nil {
			c.subscriber.Clear()
		}
		c.subscriberMu.Unlock()
		c.setCheckpoints(nil)
		metrics.LastCheckpoint.DeleteLabelValues(name)
		metrics.ExternalStorageCheckpoint.DeleteLabelValues(name)
		// An empty snapshot only invalidates local state. A newer task may
		// already have been created after the snapshot revision.
		if e.Type == EventEmptySnapshot {
			return nil
		}
		if err := c.env.ClearV3GlobalCheckpointForTask(ctx, e.Name); err != nil {
			log.Warn("failed to clear global checkpoint", logutil.ShortError(err))
		}
		if err := c.env.UnblockGC(ctx); err != nil {
			log.Warn("failed to remove service GC safepoint", logutil.ShortError(err))
		}
	case EventPause:
		if c.task.GetName() == e.Name {
			c.isPaused.Store(true)
		}
	case EventResume:
		if c.task.GetName() == e.Name {
			c.isPaused.Store(false)
		}
	case EventErr:
		return e.Err
	}
	return nil
}

func (c *CheckpointAdvancer) setCheckpoint(s spans.Valued) bool {
	cp := NewCheckpointWithSpan(s)
	if cp.TS < c.lastCheckpoint.TS {
		log.Warn("failed to update global checkpoint: stale",
			zap.Uint64("old", c.lastCheckpoint.TS), zap.Uint64("new", cp.TS))
		return false
	}
	// Need resolve lock for different range and same TS
	// so check the range and TS here.
	if cp.equal(c.lastCheckpoint) {
		return false
	}
	c.UpdateLastCheckpoint(cp)
	return true
}

// advanceCheckpointBy advances the checkpoint by a checkpoint getter function.
func (c *CheckpointAdvancer) advanceCheckpointBy(ctx context.Context,
	getCheckpoint func(context.Context) (spans.Valued, error)) error {
	start := time.Now()
	cp, err := getCheckpoint(ctx)
	if err != nil {
		return err
	}

	if c.setCheckpoint(cp) {
		log.Info("uploading checkpoint for task",
			zap.Stringer("checkpoint", oracle.GetTimeFromTS(cp.Value)),
			zap.Uint64("checkpoint", cp.Value),
			zap.String("task", c.task.Name),
			zap.Stringer("take", time.Since(start)))
	}
	return nil
}

func (c *CheckpointAdvancer) stopSubscriber() {
	c.subscriberMu.Lock()
	defer c.subscriberMu.Unlock()
	if c.subscriber != nil {
		c.subscriber.Drop()
		c.subscriber = nil
	}
}

func (c *CheckpointAdvancer) SpawnSubscriptionHandler(ctx context.Context) {
	c.subscriberMu.Lock()
	defer c.subscriberMu.Unlock()
	if c.subscriber != nil {
		c.subscriber.Drop()
	}
	c.subscriber = NewSubscriber(c.env, c.env, WithMasterContext(ctx))
	es := c.subscriber.Events()
	log.Info("Subscription handler spawned.", zap.String("category", "log backup subscription manager"))

	go func() {
		defer utils.CatchAndLogPanic()
		for {
			select {
			case <-ctx.Done():
				return
			case batch, ok := <-es:
				if !ok {
					return
				}
				// Keep one checkpoint lock per event so ticks can run between updates.
				for _, event := range batch {
					if ctx.Err() != nil {
						return
					}
					failpoint.Inject("subscription-handler-loop", func() {})
					c.WithCheckpoints(func(vsf *spans.ValuedFull) {
						if vsf == nil {
							log.Warn("Span tree not found, perhaps stale event of removed tasks.",
								zap.String("category", "log backup subscription manager"))
							return
						}
						vsf.Merge(event)
					})
				}
			}
		}
	}()
}

func (c *CheckpointAdvancer) subscribeTick(ctx context.Context) error {
	c.subscriberMu.Lock()
	defer c.subscriberMu.Unlock()
	if c.subscriber == nil {
		return nil
	}
	failpoint.Inject("get_subscriber", nil)
	if err := c.subscriber.UpdateStoreTopology(ctx); err != nil {
		log.Warn("Error when updating store topology.",
			zap.String("category", "log backup advancer"), logutil.ShortError(err))
	}
	c.subscriber.HandleErrors(ctx)
	return c.subscriber.PendingErrors()
}

func (c *CheckpointAdvancer) isCheckpointLagged(ctx context.Context) (bool, error) {
	if c.cfg.CheckPointLagLimit <= 0 {
		return false, nil
	}
	globalTs, err := c.env.GetGlobalCheckpointForTask(ctx, c.task.Name)
	if err != nil {
		return false, err
	}
	if globalTs < c.task.StartTs {
		// unreachable.
		return false, nil
	}

	now, err := c.env.FetchCurrentTS(ctx)
	if err != nil {
		return false, err
	}

	lagDuration := oracle.GetTimeFromTS(now).Sub(oracle.GetTimeFromTS(globalTs))
	if lagDuration > c.cfg.CheckPointLagLimit {
		log.Warn("checkpoint lag is too large", zap.String("category", "log backup advancer"),
			zap.Stringer("lag", lagDuration))
		return true, nil
	}
	return false, nil
}

func (c *CheckpointAdvancer) closeGlobalCheckpointStorage() {
	if c.checkpointStorage != nil {
		c.checkpointStorage.Close()
		c.checkpointStorage = nil
	}
	c.lastExternalStorageCheckpoint = 0
}

func (c *CheckpointAdvancer) getGlobalCheckpointStorage(ctx context.Context) (storage.ExternalStorage, error) {
	if c.task == nil || c.task.GetStorage() == nil {
		return nil, nil
	}
	if c.checkpointStorage != nil {
		return c.checkpointStorage, nil
	}

	storage, err := createGlobalCheckpointStorage(ctx, c.task.GetStorage(), nil)
	if err != nil {
		return nil, errors.Annotate(err, "failed to create external storage for global checkpoint")
	}
	c.checkpointStorage = storage
	return storage, nil
}

func (c *CheckpointAdvancer) writeGlobalCheckpointToStorage(ctx context.Context, checkpoint uint64) error {
	storage, err := c.getGlobalCheckpointStorage(ctx)
	if err != nil {
		return err
	}
	if storage == nil {
		return nil
	}
	data := make([]byte, 8)
	binary.LittleEndian.PutUint64(data, checkpoint)
	fileName := path.Join(streamBackupGlobalCheckpointPrefix, globalCheckpointFileName)
	if err := storage.WriteFile(ctx, fileName, data); err != nil {
		return errors.Annotate(err, "failed to write global checkpoint to external storage")
	}
	c.lastExternalStorageCheckpoint = checkpoint
	metrics.ExternalStorageCheckpoint.WithLabelValues(c.task.Name).Set(float64(checkpoint))
	log.Info("uploaded global checkpoint to external storage",
		zap.String("category", "log backup advancer"),
		zap.Uint64("checkpoint", checkpoint),
		zap.String("file", fileName))
	return nil
}

func (c *CheckpointAdvancer) tryWriteGlobalCheckpointToStorage(ctx context.Context) {
	if c.task == nil || c.task.GetStorage() == nil {
		return
	}
	writeCtx, cancel := context.WithTimeout(ctx, c.Config().TickTimeout())
	defer cancel()
	globalCheckpoint, err := c.env.GetGlobalCheckpointForTask(writeCtx, c.task.Name)
	if err != nil {
		log.Warn("failed to get uploaded global checkpoint, skip uploading to external storage",
			zap.String("category", "log backup advancer"), logutil.ShortError(err))
		return
	}
	if globalCheckpoint <= c.lastExternalStorageCheckpoint {
		return
	}
	if err := c.writeGlobalCheckpointToStorage(writeCtx, globalCheckpoint); err != nil {
		log.Warn("failed to upload global checkpoint to external storage, skip it",
			zap.String("category", "log backup advancer"), logutil.ShortError(err))
	}
}

func (c *CheckpointAdvancer) importantTick(ctx context.Context) error {
	c.checkpointsMu.Lock()
	var minimum *spans.Valued
	c.checkpoints.TraverseRef(func(v *spans.Valued) bool {
		if minimum == nil || v.Value < minimum.Value {
			minimum = v
		}
		return true
	})
	if minimum != nil {
		c.setCheckpoint(*minimum)
	}
	c.checkpointsMu.Unlock()
	if err := c.env.UploadV3GlobalCheckpointForTask(ctx, c.task.Name, c.lastCheckpoint.TS); err != nil {
		return errors.Annotate(err, "failed to upload global checkpoint")
	}
	defer func() { c.tryWriteGlobalCheckpointToStorage(ctx) }()
	isLagged, err := c.isCheckpointLagged(ctx)
	if err != nil {
		// ignore the error, just log it
		log.Warn("failed to check timestamp", logutil.ShortError(err))
	}
	if isLagged {
		err := c.env.PauseTask(ctx, c.task.Name)
		if err != nil {
			return errors.Annotate(err, "failed to pause task")
		}
		return errors.Annotate(errors.Errorf("check point lagged too large"), "check point lagged too large")
	}
	p, err := c.env.BlockGCUntil(ctx, c.lastCheckpoint.safeTS())
	if err != nil {
		return errors.Annotatef(err,
			"failed to update service GC safe point, current checkpoint is %d, target checkpoint is %d",
			c.lastCheckpoint.safeTS(), p)
	}
	if p <= c.lastCheckpoint.safeTS() {
		log.Info("updated log backup GC safe point.",
			zap.Uint64("checkpoint", p), zap.Uint64("target", c.lastCheckpoint.safeTS()))
	}
	if p > c.lastCheckpoint.safeTS() {
		log.Warn("update log backup GC safe point failed: stale.",
			zap.Uint64("checkpoint", p), zap.Uint64("target", c.lastCheckpoint.safeTS()))
	}
	return nil
}

func (c *CheckpointAdvancer) optionalTick(cx context.Context) error {
	selection := checkpointSelection{threshold: tsoBefore(c.getDefaultStartPollThreshold())}
	c.tryResolveLocksForCheckpoint(cx, &selection)

	if err := c.subscribeTick(cx); err != nil {
		log.Warn("Subscriber meet error, would polling the checkpoint.", zap.String("category", "log backup advancer"),
			logutil.ShortError(err))
		// A shorter polling threshold needs a new selection. The resolver's
		// earlier snapshot did not collect these additional ranges.
		selection = checkpointSelection{threshold: tsoBefore(c.getSubscriberErrorStartPollThreshold())}
	}

	return c.advanceCheckpointBy(cx, func(cx context.Context) (spans.Valued, error) {
		return c.calculateGlobalCheckpointLight(cx, &selection)
	})
}

func (c *CheckpointAdvancer) tryResolveLocksForCheckpoint(ctx context.Context, selection *checkpointSelection) {
	// lastCheckpoint is not increased for long enough.
	// assume the cluster has expired locks for whatever reasons.
	resolveLockInterval := c.getResolveLockInterval()
	checkpointToResolve := c.checkpointToResolve(resolveLockInterval)
	if checkpointToResolve == nil ||
		!c.inResolvingLock.CompareAndSwap(false, true) {
		return
	}
	currentTS, err := c.env.FetchCurrentTS(ctx)
	if err != nil {
		log.Warn("failed to fetch current timestamp for resolving locks",
			zap.Duration("resolve-lock-interval", resolveLockInterval),
			logutil.ShortError(err))
		c.inResolvingLock.Store(false)
		return
	}
	maxVersion := resolveLockTargetUpperBound(checkpointToResolve.TS, resolveLockInterval, currentTS)
	if maxVersion <= checkpointToResolve.TS {
		log.Info("skip resolving locks because maxVersion is not greater than checkpoint",
			zap.Uint64("checkpoint", checkpointToResolve.TS),
			zap.Uint64("current-ts", currentTS),
			zap.Duration("resolve-lock-interval", resolveLockInterval),
			zap.Uint64("max-version", maxVersion))
		c.inResolvingLock.Store(false)
		return
	}
	retryLowerBound, retryLowerBoundValid := resolveLockRetryLowerBound(checkpointToResolve.TS, maxVersion)
	targets := c.resolveLockTargetsForCheckpoint(checkpointToResolve, maxVersion, selection)
	if len(targets) != 0 {
		// use new context here to avoid timeout
		ctx := logutil.ContextWithField(context.Background(),
			zap.String("category", "advancer"),
			logutil.Key("StartKey", checkpointToResolve.StartKey),
			logutil.Key("EndKey", checkpointToResolve.EndKey),
			zap.Uint64("checkpoint", checkpointToResolve.TS),
			zap.Uint64("current-ts", currentTS),
			zap.Duration("resolve-lock-interval", resolveLockInterval),
			zap.Uint64("max-version", maxVersion),
			zap.Uint64("retry-lower-bound", retryLowerBound),
			zap.Bool("retry-lower-bound-valid", retryLowerBoundValid),
			zap.Int("targets", len(targets)),
		)
		logutil.CL(ctx).Info("Advancer starts to resolve locks")
		c.asyncResolveLocksForRanges(ctx, targets, checkpointToResolve,
			maxVersion, retryLowerBound, retryLowerBoundValid)
	} else {
		// don't forget set state back
		c.inResolvingLock.Store(false)
	}
}

func (c *CheckpointAdvancer) checkpointToResolve(resolveLockInterval time.Duration) *checkpoint {
	c.lastCheckpointMu.Lock()
	defer c.lastCheckpointMu.Unlock()
	if c.lastCheckpoint == nil || !c.lastCheckpoint.needResolveLocks(resolveLockInterval) {
		return nil
	}
	return c.lastCheckpoint
}

func (c *CheckpointAdvancer) resolveLockTargetsForCheckpoint(
	checkpointToResolve *checkpoint,
	upperBound uint64,
	selection *checkpointSelection,
) []spans.Valued {
	if selection == nil {
		selection = &checkpointSelection{}
	}
	var targets []spans.Valued
	c.WithCheckpoints(func(vsf *spans.ValuedFull) {
		if vsf == nil {
			return
		}
		targets = selection.scan(vsf, upperBound)
	})
	// A lagging range may still need its locks resolved to catch up to the persisted checkpoint.
	if !selection.valid || selection.minimum.Value > checkpointToResolve.TS {
		return nil
	}
	return targets
}

func (c *CheckpointAdvancer) tick(ctx context.Context) error {
	c.taskMu.Lock()
	defer c.taskMu.Unlock()
	if c.task == nil || c.isPaused.Load() {
		log.Info("No tasks yet, skipping advancing.")
		return nil
	}

	var errs error

	cx, cancel := context.WithTimeout(ctx, c.Config().TickTimeout())
	defer cancel()
	err := c.optionalTick(cx)
	if err != nil {
		log.Warn("option tick failed.", zap.String("category", "log backup advancer"), logutil.ShortError(err))
		errs = multierr.Append(errs, err)
	}

	err = c.importantTick(ctx)
	if err != nil {
		log.Warn("important tick failed.", zap.String("category", "log backup advancer"), logutil.ShortError(err))
		errs = multierr.Append(errs, err)
	}

	return errs
}

func resolveLockTargetUpperBound(checkpointTS uint64, resolveLockInterval time.Duration, currentTS uint64) uint64 {
	if resolveLockInterval <= 0 {
		return tsoAfter(checkpointTS, resolveLockRetryLowerBoundLag)
	}
	return tsoBeforeFromTS(currentTS, 2*resolveLockInterval)
}

func resolveLockRetryLowerBound(checkpointTS uint64, maxVersion uint64) (uint64, bool) {
	lowerBound := tsoAfter(checkpointTS, resolveLockRetryLowerBoundLag)
	return lowerBound, lowerBound > checkpointTS && lowerBound < maxVersion
}

func isScanLockLockedError(err error) bool {
	if err == nil {
		return false
	}
	errMsg := err.Error()
	return strings.Contains(errMsg, "unexpected scanlock error") &&
		strings.Contains(errMsg, "locked")
}

func lowerResolveLockMaxVersion(maxVersion uint64, lowerBound uint64) (uint64, bool) {
	if maxVersion <= lowerBound || maxVersion-lowerBound <= 1 {
		return 0, false
	}
	// Lower inside the retry window instead of subtracting a fixed duration, so
	// a large lag can move away from newer memory locks quickly.
	return lowerBound + (maxVersion-lowerBound)/2, true
}

func resolveLocksForRangeWithMaxVersionRetry(
	ctx context.Context,
	resolver tikv.RegionLockResolver,
	maxVersion uint64,
	retryLowerBound uint64,
	retryLowerBoundValid bool,
	startKey []byte,
	endKey []byte,
) (rangetask.TaskStat, error) {
	currentMaxVersion := maxVersion
	for retry := 0; ; retry++ {
		stat, err := tikv.ResolveLocksForRange(
			ctx, resolver, currentMaxVersion, startKey, endKey, tikv.NewGcResolveLockMaxBackoffer, tikv.GCScanLockLimit)
		if err == nil || !isScanLockLockedError(err) || retry >= resolveLockMaxVersionMaxRetry {
			return stat, err
		}
		if !retryLowerBoundValid {
			return stat, err
		}
		nextMaxVersion, ok := lowerResolveLockMaxVersion(currentMaxVersion, retryLowerBound)
		if !ok {
			return stat, err
		}
		logutil.CL(ctx).Warn("retry resolving locks with lower maxVersion due to ScanLock locked error",
			zap.Uint64("current-max-version", currentMaxVersion),
			zap.Uint64("next-max-version", nextMaxVersion),
			logutil.ShortError(err))
		currentMaxVersion = nextMaxVersion
	}
}

func (c *CheckpointAdvancer) asyncResolveLocksForRanges(
	ctx context.Context,
	targets []spans.Valued,
	checkpointToResolve *checkpoint,
	maxVersion uint64,
	retryLowerBound uint64,
	retryLowerBoundValid bool,
) {
	// run in another goroutine
	// do not block main tick here
	go func() {
		failpoint.Inject("AsyncResolveLocks", func() {})
		handler := func(ctx context.Context, r tikvstore.KeyRange) (rangetask.TaskStat, error) {
			// we will scan all locks and try to resolve them by check txn status.
			return resolveLocksForRangeWithMaxVersionRetry(
				ctx, c.env, maxVersion, retryLowerBound, retryLowerBoundValid, r.StartKey, r.EndKey)
		}
		workerPool := util.NewWorkerPool(uint(config.DefaultMaxConcurrencyAdvance), "advancer resolve locks")
		var wg sync.WaitGroup
		var meetError atomic.Bool
		for _, r := range targets {
			targetRange := r
			wg.Add(1)
			workerPool.Apply(func() {
				defer wg.Done()
				// Run resolve lock on the whole TiKV cluster.
				// it will use startKey/endKey to scan region in PD.
				// but regionCache already has a codecPDClient. so just use decode key here.
				// and it almost only include one region here. so set concurrency to 1.
				runner := rangetask.NewRangeTaskRunner("advancer-resolve-locks-runner",
					c.env.GetStore(), 1, handler)
				err := runner.RunOnRange(ctx, targetRange.Key.StartKey, targetRange.Key.EndKey)
				if err != nil {
					// wait for next tick
					meetError.Store(true)
					logutil.CL(ctx).Warn("resolve locks failed, wait for next tick", zap.Error(err))
				}
			})
		}
		wg.Wait()
		logutil.CL(ctx).Info("finish resolve locks for checkpoint")
		c.updateResolveLockTimeAfterResolving(checkpointToResolve, meetError.Load())
		c.inResolvingLock.Store(false)
	}()
}

func (c *CheckpointAdvancer) updateResolveLockTimeAfterResolving(checkpointToResolve *checkpoint, meetError bool) {
	if meetError {
		return
	}
	c.lastCheckpointMu.Lock()
	defer c.lastCheckpointMu.Unlock()
	if c.lastCheckpoint != nil && c.lastCheckpoint.equal(checkpointToResolve) {
		c.lastCheckpoint.resolveLockTime = time.Now()
	}
}

func (c *CheckpointAdvancer) TEST_registerCallbackForSubscriptions(f func()) int {
	cnt := 0
	for _, sub := range c.subscriber.subscriptions {
		sub.onDaemonExit = f
		cnt += 1
	}
	return cnt
}
