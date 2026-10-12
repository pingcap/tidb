// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

package export

import (
	"context"
	"time"

	"github.com/pingcap/tidb/br/pkg/utils"
	"github.com/pingcap/tidb/pkg/config"
	"go.uber.org/zap"
)

const serviceSafePointCleanupTimeout = 10 * time.Second

// removeServiceSafepoint releases only the registration owned by this dump.
func (d *Dumper) removeServiceSafepoint(gcSafePointKeeperCancel context.CancelFunc) {
	// Always cancel, including MySQL sources and failed keeper initialization.
	gcSafePointKeeperCancel()
	if d.tidbPDClientForGC == nil || d.serviceSafePoint.ID == "" {
		return
	}

	keyspaceName := config.GetGlobalConfig().KeyspaceName
	sp := d.serviceSafePoint
	d.tctx.L().Info("start to remove service safe point keeper", zap.Object("safePoint", sp), zap.String("keyspace-name", keyspaceName))
	// PD v1 deletes with TTL <= 0, while PD v2 requires TTL < 0 for explicit
	// deletion. Zero only expires a v2 record and leaves it for a later scan.
	sp.TTL = -1

	// Dump cancellation also cancels d.tctx. Detach cancellation for this bounded
	// cleanup RPC so an interrupted export can still release its GC protection.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(d.tctx), serviceSafePointCleanupTimeout)
	defer cancel()
	if err := utils.UpdateServiceSafePoint(ctx, d.tidbPDClientForGC, sp, keyspaceName); err != nil {
		d.tctx.L().Warn("failed to remove service safe point; registration will expire at its TTL", zap.Error(err))
		return
	}
	d.serviceSafePoint = utils.ServiceSafePoint{}
	d.tctx.L().Info("finish removing service safe point keeper")
}
