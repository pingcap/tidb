// Copyright 2026 PingCAP, Inc.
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

package ddl

import (
	"context"
	"time"

	"github.com/pingcap/failpoint"

	"github.com/pingcap/tidb/pkg/ddl/systable"
)

// pkdbActivationMaintenance separates owner lifetime from scheduler lifetime.
// Only this owner may stop/join normal workers and explicitly run activation's
// internal metadata jobs; ordinary table dependencies remain unchanged.
type pkdbActivationMaintenance struct {
	ownerCtx     context.Context
	gate         chan struct{}
	scheduler    *jobScheduler
	newScheduler func(context.Context) *jobScheduler
}

func newPkdbActivationMaintenance(ctx context.Context, scheduler *jobScheduler, create func(context.Context) *jobScheduler) *pkdbActivationMaintenance {
	m := &pkdbActivationMaintenance{ownerCtx: ctx, gate: make(chan struct{}, 1), scheduler: scheduler, newScheduler: create}
	m.gate <- struct{}{}
	return m
}

// run owns the maintenance window until transactions and schema sync finish.
// Joining the cancelled scheduler is the exclusion barrier, including reorg
// workers. Paused job rows are never resumed or cancelled by this barrier.
func (m *pkdbActivationMaintenance) run(requestCtx context.Context, fn func(context.Context, *jobScheduler) error) error {
	ctx, cancel := context.WithCancel(requestCtx)
	stopOwner := context.AfterFunc(m.ownerCtx, cancel)
	defer stopOwner()
	defer cancel()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.gate:
	}
	defer func() { m.gate <- struct{}{} }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.ownerCtx.Err(); err != nil {
		return err
	}
	failpoint.InjectCall("pkdbActivationSchedulerStopping", m.scheduler.schCtx)
	m.scheduler.close()
	m.scheduler = nil
	defer func() {
		// Rebuild runtime state instead of reusing cancelled workers/contexts.
		// A retired owner must never restart normal dispatch.
		if m.ownerCtx.Err() == nil {
			m.scheduler = m.newScheduler(m.ownerCtx)
			reorg := &m.scheduler.ddlCtx.reorgCtx
			reorg.setOwnerTS(max(time.Now().Unix(), reorg.getOwnerTS()+1))
			m.scheduler.start()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	maintenance := m.newScheduler(ctx)
	defer maintenance.cancel(context.Canceled)
	// Canonical job execution still requires the owner-side MDL version watcher.
	// Normal job dispatch remains stopped for the complete maintenance window.
	maintenance.wg.Run(func() { maintenance.schemaVerSyncer.SyncJobSchemaVerLoop(maintenance.schCtx) })
	defer func() { maintenance.cancel(context.Canceled); maintenance.wg.Wait() }()
	failpoint.InjectCall("pkdbActivationMaintenanceReady", maintenance.schCtx)
	return fn(maintenance.schCtx, maintenance)
}

func (m *pkdbActivationMaintenance) close() {
	<-m.gate
	defer func() { m.gate <- struct{}{} }()
	if m.scheduler != nil {
		m.scheduler.close()
		m.scheduler = nil
	}
}

// pkdbNewScheduler rebuilds only scheduler-local state after a maintenance
// window; persistence, submitter channels and completed-job notifications stay
// attached to the same DDL owner.
func (l *ownerListener) pkdbNewScheduler(parent context.Context) *jobScheduler {
	ctx, cancelFunc := context.WithCancelCause(parent)
	sysTblMgr := systable.NewManager(l.ddl.sessPool)
	return &jobScheduler{
		schCtx:            ctx,
		cancel:            cancelFunc,
		runningJobs:       newRunningJobs(),
		sysTblMgr:         sysTblMgr,
		schemaLoader:      l.ddl.schemaLoader,
		minJobIDRefresher: l.ddl.minJobIDRefresher,
		unSyncedTracker:   newUnSyncedJobTracker(),
		schemaVerMgr:      newSchemaVersionManager(l.ddl.store),
		schemaVerSyncer:   l.ddl.schemaVerSyncer,
		eventPublishStore: l.ddl.eventPublishStore,

		ddlCtx:         l.ddl.ddlCtx,
		ddlJobNotifyCh: l.jobSubmitter.ddlJobNotifyCh,
		sessPool:       l.ddl.sessPool,
		delRangeMgr:    l.ddl.delRangeMgr,

		ddlJobDoneChMap: l.ddlExecutor.ddlJobDoneChMap,
	}
}
