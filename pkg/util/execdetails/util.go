// Copyright 2025 PingCAP, Inc.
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

package execdetails

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/influxdata/tdigest"
	"github.com/opentracing/opentracing-go"
	"github.com/tikv/client-go/v2/util"
)

// execDetailsBundle groups ExecDetails and StmtExecDetails in a single allocation
// decoupled from execDetailsCtx so retaining *StmtExecDetails / *RUV2Metrics never
// pins the parent context.Context chain.
type execDetailsBundle struct {
	execDetails util.ExecDetails
	stmtDetails StmtExecDetails
}

type execDetailsCtx struct {
	context.Context
	bundle    *execDetailsBundle
	ruDetails *util.RUDetails
	noSpan    bool
}

// HasNoTracingSpan reports that this context and its parent chain carry no
// opentracing span. Callers must only rely on this when ctx itself is this
// exact *execDetailsCtx (i.e. not wrapped by an outer ContextWithSpan).
func (c *execDetailsCtx) HasNoTracingSpan() bool {
	return c.noSpan
}

func (c *execDetailsCtx) Value(key any) any {
	switch key {
	case util.ExecDetailsKey:
		return &c.bundle.execDetails
	case util.RUDetailsCtxKey:
		return c.ruDetails
	case StmtExecDetailKey:
		return &c.bundle.stmtDetails
	}
	return c.Context.Value(key)
}

// ContextWithInitializedExecDetails returns a context with initialized stmt execution, execution and resource usage details.
func ContextWithInitializedExecDetails(ctx context.Context) context.Context {
	b := &execDetailsBundle{}
	b.stmtDetails.ensureRUV2Metrics()
	return &execDetailsCtx{
		Context:   ctx,
		bundle:    b,
		ruDetails: util.NewRUDetails(),
		noSpan:    opentracing.SpanFromContext(ctx) == nil,
	}
}

// ContextWithMissingExecDetailsInitialized initializes any missing statement execution, execution,
// and resource usage details in the context while preserving existing objects.
func ContextWithMissingExecDetailsInitialized(ctx context.Context) context.Context {
	if c, ok := ctx.(*execDetailsCtx); ok && c.bundle.stmtDetails.getRUV2Metrics() != nil {
		return ctx
	}
	stmtDetails, _ := ctx.Value(StmtExecDetailKey).(*StmtExecDetails)
	if ctx.Value(util.ExecDetailsKey) == nil {
		ctx = context.WithValue(ctx, util.ExecDetailsKey, &util.ExecDetails{})
	}
	if ctx.Value(util.RUDetailsCtxKey) == nil {
		ctx = context.WithValue(ctx, util.RUDetailsCtxKey, util.NewRUDetails())
	}
	if stmtDetails == nil {
		stmtDetails = &StmtExecDetails{}
		if inheritedRUV2Metrics, _ := ctx.Value(RUV2MetricsCtxKey).(*RUV2Metrics); inheritedRUV2Metrics != nil {
			stmtDetails.setRUV2Metrics(inheritedRUV2Metrics)
		}
		ctx = context.WithValue(ctx, StmtExecDetailKey, stmtDetails)
	}
	if stmtDetails.getRUV2Metrics() == nil {
		if inheritedRUV2Metrics, _ := ctx.Value(RUV2MetricsCtxKey).(*RUV2Metrics); inheritedRUV2Metrics != nil {
			stmtDetails.setRUV2Metrics(inheritedRUV2Metrics)
		} else {
			stmtDetails.ensureRUV2Metrics()
		}
	}
	return ctx
}

// ContextWithInheritedRUV2Details reuses statement-level RUDetails and RUv2 metrics
// from source when ctx does not already carry them.
func ContextWithInheritedRUV2Details(ctx, source context.Context) context.Context {
	if source == nil {
		return ctx
	}
	if ctx.Value(util.RUDetailsCtxKey) == nil {
		if ruDetails, _ := source.Value(util.RUDetailsCtxKey).(*util.RUDetails); ruDetails != nil {
			ctx = context.WithValue(ctx, util.RUDetailsCtxKey, ruDetails)
		}
	}
	if RUV2MetricsFromContext(ctx) == nil {
		if metrics := RUV2MetricsFromContext(source); metrics != nil {
			ctx = contextWithRUV2Metrics(ctx, metrics)
		}
	}
	return ctx
}

// ContextWithRUV2Metrics returns a context with metrics as the active statement-level RUv2 metrics.
func ContextWithRUV2Metrics(ctx context.Context, metrics *RUV2Metrics) context.Context {
	return contextWithRUV2Metrics(ctx, metrics)
}

func contextWithRUV2Metrics(ctx context.Context, metrics *RUV2Metrics) context.Context {
	if metrics == nil {
		return ctx
	}
	if stmtDetails, _ := ctx.Value(StmtExecDetailKey).(*StmtExecDetails); stmtDetails != nil {
		stmtDetails.setRUV2Metrics(metrics)
		return ctx
	}
	return context.WithValue(ctx, RUV2MetricsCtxKey, metrics)
}

// SyncRUV2MetricsFromContext drains any raw RUv2 counters in ctx's RUDetails into
// the statement-level RUv2 metrics and returns the metrics object.
func SyncRUV2MetricsFromContext(ctx context.Context) *RUV2Metrics {
	if c, ok := ctx.(*execDetailsCtx); ok {
		metrics := c.bundle.stmtDetails.getRUV2Metrics()
		if metrics != nil {
			SyncRUV2MetricsFromRUDetails(metrics, c.ruDetails)
			return metrics
		}
	}
	metrics := RUV2MetricsFromContext(ctx)
	if metrics == nil {
		return nil
	}
	ruDetails, _ := ctx.Value(util.RUDetailsCtxKey).(*util.RUDetails)
	SyncRUV2MetricsFromRUDetails(metrics, ruDetails)
	return metrics
}

// GetExecDetailsFromContext gets stmt response duration, execution and resource usage details from context.
func GetExecDetailsFromContext(ctx context.Context) (writeSQLRespDuration time.Duration, tikvExecDetail util.ExecDetails, ruDetails *util.RUDetails) {
	if c, ok := ctx.(*execDetailsCtx); ok {
		return c.bundle.stmtDetails.WriteSQLRespDuration, LoadTiKVExecDetails(&c.bundle.execDetails), c.ruDetails
	}
	stmtDetailRaw := ctx.Value(StmtExecDetailKey)
	if stmtDetailRaw != nil {
		writeSQLRespDuration = stmtDetailRaw.(*StmtExecDetails).WriteSQLRespDuration
	}
	tikvExecDetailRaw := ctx.Value(util.ExecDetailsKey)
	if tikvExecDetailRaw != nil {
		tikvExecDetail = LoadTiKVExecDetails(tikvExecDetailRaw.(*util.ExecDetails))
	}
	if ruDetailsVal := ctx.Value(util.RUDetailsCtxKey); ruDetailsVal != nil {
		ruDetails = ruDetailsVal.(*util.RUDetails)
	} else {
		ruDetails = util.NewRUDetails()
	}

	return
}

// LoadTiKVExecDetails snapshots the fields in util.ExecDetails that are updated via atomic operations.
func LoadTiKVExecDetails(detail *util.ExecDetails) util.ExecDetails {
	if detail == nil {
		return util.ExecDetails{}
	}
	return util.ExecDetails{
		BackoffCount:       atomic.LoadInt64(&detail.BackoffCount),
		BackoffDuration:    atomic.LoadInt64(&detail.BackoffDuration),
		WaitKVRespDuration: atomic.LoadInt64(&detail.WaitKVRespDuration),
		WaitPDRespDuration: atomic.LoadInt64(&detail.WaitPDRespDuration),
		TrafficDetails: util.TrafficDetails{
			UnpackedBytesSentKVTotal:          atomic.LoadInt64(&detail.UnpackedBytesSentKVTotal),
			UnpackedBytesReceivedKVTotal:      atomic.LoadInt64(&detail.UnpackedBytesReceivedKVTotal),
			UnpackedBytesSentKVCrossZone:      atomic.LoadInt64(&detail.UnpackedBytesSentKVCrossZone),
			UnpackedBytesReceivedKVCrossZone:  atomic.LoadInt64(&detail.UnpackedBytesReceivedKVCrossZone),
			UnpackedBytesSentMPPTotal:         atomic.LoadInt64(&detail.UnpackedBytesSentMPPTotal),
			UnpackedBytesReceivedMPPTotal:     atomic.LoadInt64(&detail.UnpackedBytesReceivedMPPTotal),
			UnpackedBytesSentMPPCrossZone:     atomic.LoadInt64(&detail.UnpackedBytesSentMPPCrossZone),
			UnpackedBytesReceivedMPPCrossZone: atomic.LoadInt64(&detail.UnpackedBytesReceivedMPPCrossZone),
		},
	}
}

type canGetFloat64 interface {
	GetFloat64() float64
}

// Int64 is a wrapper of int64 to implement the canGetFloat64 interface.
type Int64 int64

// GetFloat64 implements the canGetFloat64 interface.
func (i Int64) GetFloat64() float64 { return float64(i) }

// Duration is a wrapper of time.Duration to implement the canGetFloat64 interface.
type Duration time.Duration

// GetFloat64 implements the canGetFloat64 interface.
func (d Duration) GetFloat64() float64 { return float64(d) }

// DurationWithAddr is a wrapper of time.Duration and string to implement the canGetFloat64 interface.
type DurationWithAddr struct {
	D    time.Duration
	Addr string
}

// GetFloat64 implements the canGetFloat64 interface.
func (d DurationWithAddr) GetFloat64() float64 { return float64(d.D) }

// Percentile is a struct to calculate the percentile of a series of values.
type Percentile[valueType canGetFloat64] struct {
	values   []valueType
	size     int
	isSorted bool

	minVal valueType
	maxVal valueType
	sumVal float64
	dt     *tdigest.TDigest
}

// Add adds a value to calculate the percentile.
func (p *Percentile[valueType]) Add(value valueType) {
	p.isSorted = false
	p.sumVal += value.GetFloat64()
	p.size++
	if p.dt == nil && len(p.values) == 0 {
		p.minVal = value
		p.maxVal = value
	} else {
		if value.GetFloat64() < p.minVal.GetFloat64() {
			p.minVal = value
		}
		if value.GetFloat64() > p.maxVal.GetFloat64() {
			p.maxVal = value
		}
	}
	if p.dt == nil {
		p.values = append(p.values, value)
		if len(p.values) >= MaxDetailsNumsForOneQuery {
			p.dt = tdigest.New()
			for _, v := range p.values {
				p.dt.Add(v.GetFloat64(), 1)
			}
			p.values = nil
		}
		return
	}
	p.dt.Add(value.GetFloat64(), 1)
}

// GetPercentile returns the percentile `f` of the values.
func (p *Percentile[valueType]) GetPercentile(f float64) float64 {
	if p.dt == nil {
		if !p.isSorted {
			p.isSorted = true
			slices.SortFunc(p.values, func(i, j valueType) int {
				return cmp.Compare(i.GetFloat64(), j.GetFloat64())
			})
		}
		return p.values[int(float64(len(p.values))*f)].GetFloat64()
	}
	return p.dt.Quantile(f)
}

// GetMax returns the max value.
func (p *Percentile[valueType]) GetMax() valueType {
	return p.maxVal
}

// GetMin returns the min value.
func (p *Percentile[valueType]) GetMin() valueType {
	return p.minVal
}

// MergePercentile merges two Percentile.
func (p *Percentile[valueType]) MergePercentile(p2 *Percentile[valueType]) {
	p.isSorted = false
	if p2.dt == nil {
		for _, v := range p2.values {
			p.Add(v)
		}
		return
	}
	p.sumVal += p2.sumVal
	p.size += p2.size
	if p.dt == nil {
		p.dt = tdigest.New()
		for _, v := range p.values {
			p.dt.Add(v.GetFloat64(), 1)
		}
		p.values = nil
	}
	p.dt.AddCentroidList(p2.dt.Centroids())
}

// Size returns the size of the values.
func (p *Percentile[valueType]) Size() int {
	return p.size
}

// Sum returns the sum of the values.
func (p *Percentile[valueType]) Sum() float64 {
	return p.sumVal
}

// FormatDuration uses to format duration, this function will prune precision before format duration.
// Pruning precision is for human readability. The prune rule is:
//  1. if the duration was less than 1us, return the original string.
//  2. readable value >=10, keep 1 decimal, otherwise, keep 2 decimal. such as:
//     9.412345ms  -> 9.41ms
//     10.412345ms -> 10.4ms
//     5.999s      -> 6s
//     100.45µs    -> 100.5µs
func FormatDuration(d time.Duration) string {
	if d <= time.Microsecond {
		return d.String()
	}
	unit := getUnit(d)
	if unit == time.Nanosecond {
		return d.String()
	}
	integer := (d / unit) * unit //nolint:durationcheck
	decimal := float64(d%unit) / float64(unit)
	if d < 10*unit {
		decimal = math.Round(decimal*100) / 100
	} else {
		decimal = math.Round(decimal*10) / 10
	}
	d = integer + time.Duration(decimal*float64(unit))
	return d.String()
}

func getUnit(d time.Duration) time.Duration {
	if d >= time.Second {
		return time.Second
	} else if d >= time.Millisecond {
		return time.Millisecond
	} else if d >= time.Microsecond {
		return time.Microsecond
	}
	return time.Nanosecond
}
