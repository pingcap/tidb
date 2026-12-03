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

// Copyright 2013 The ql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSES/QL-LICENSE file.

package ddl_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ngaut/pools"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestDDLHistoryBasic(t *testing.T) {
	var (
		ddlHistoryJobCount = 0
	)

	store := testkit.CreateMockStore(t)
	rs := pools.NewResourcePool(func() (pools.Resource, error) {
		newTk := testkit.NewTestKit(t, store)
		return newTk.Session(), nil
	}, 8, 8, 0)
	sessPool := session.NewSessionPool(rs)
	sessCtx, err := sessPool.Get()
	require.NoError(t, err)
	sess := session.NewSession(sessCtx)

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnLightning)
	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		t := meta.NewMutator(txn)
		return ddl.AddHistoryDDLJob(context.Background(), sess, t, &model.Job{
			ID: 1,
		}, false)
	})

	require.NoError(t, err)

	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		t := meta.NewMutator(txn)
		return ddl.AddHistoryDDLJob(context.Background(), sess, t, &model.Job{
			ID: 2,
		}, false)
	})

	require.NoError(t, err)

	job, err := ddl.GetHistoryJobByID(sessCtx, 1)
	require.NoError(t, err)
	require.Equal(t, int64(1), job.ID)

	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		jobs, err := ddl.GetLastNHistoryDDLJobs(m, 2)
		require.NoError(t, err)
		require.Equal(t, 2, len(jobs))
		return nil
	})

	require.NoError(t, err)

	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		jobs, err := ddl.GetAllHistoryDDLJobs(m)
		require.NoError(t, err)
		ddlHistoryJobCount = len(jobs)
		return nil
	})

	require.NoError(t, err)

	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		jobs, err := ddl.ScanHistoryDDLJobs(m, 2, 2)
		require.NoError(t, err)
		require.Equal(t, 2, len(jobs))
		require.Equal(t, int64(2), jobs[0].ID)
		require.Equal(t, int64(1), jobs[1].ID)
		return nil
	})

	require.NoError(t, err)

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/history-ddl-jobs-limit", "return(128)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/history-ddl-jobs-limit"))
	}()

	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		jobs, err := ddl.ScanHistoryDDLJobs(m, 0, 0)
		require.NoError(t, err)
		if ddlHistoryJobCount <= 128 {
			require.Equal(t, ddlHistoryJobCount, len(jobs))
		} else {
			require.Equal(t, 128, len(jobs))
		}
		require.True(t, len(jobs) > 2)
		require.Equal(t, int64(2), jobs[ddlHistoryJobCount-2].ID)
		require.Equal(t, int64(1), jobs[ddlHistoryJobCount-1].ID)
		return nil
	})

	require.NoError(t, err)

	// Cancelled jobs with near-limit top-level or multi-schema sub-job RawArgs
	// fall back to cleared args when history persistence hits kv.ErrEntryTooLarge.
	origLimit := kv.TxnEntrySizeLimit.Load()
	t.Cleanup(func() {
		kv.TxnEntrySizeLimit.Store(origLimit)
	})
	kv.TxnEntrySizeLimit.Store(4096)
	largeRawArgs := json.RawMessage(`{"pad":"` + strings.Repeat("a", 5000) + `"}`)

	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		cancelledMulti := &model.Job{
			ID:      3,
			Version: model.JobVersion2,
			Type:    model.ActionMultiSchemaChange,
			State:   model.JobStateCancelled,
			RawArgs: largeRawArgs,
			MultiSchemaInfo: &model.MultiSchemaInfo{
				SubJobs: []*model.SubJob{
					{Type: model.ActionModifyEngineAttribute, RawArgs: largeRawArgs},
				},
			},
		}
		return ddl.AddHistoryDDLJob(context.Background(), sess, m, cancelledMulti, false)
	})
	require.NoError(t, err)

	gotCancelled, err := ddl.GetHistoryJobByID(sessCtx, 3)
	require.NoError(t, err)
	require.Equal(t, model.JobStateCancelled, gotCancelled.State)
	require.Equal(t, "null", string(gotCancelled.RawArgs))
	require.Len(t, gotCancelled.MultiSchemaInfo.SubJobs, 1)
	require.Equal(t, "null", string(gotCancelled.MultiSchemaInfo.SubJobs[0].RawArgs))

	// Non-cancelled jobs must not silently strip RawArgs on ErrEntryTooLarge.
	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		syncedJob := &model.Job{
			ID:      4,
			Version: model.JobVersion2,
			Type:    model.ActionModifyEngineAttribute,
			State:   model.JobStateSynced,
			RawArgs: largeRawArgs,
		}
		return ddl.AddHistoryDDLJob(context.Background(), sess, m, syncedJob, false)
	})
	require.True(t, kv.ErrEntryTooLarge.Equal(err), "%v", err)

	// When only meta HSet hits kv.ErrEntryTooLarge, cancelled jobs still fall back
	// to cleared args and succeed.
	kv.TxnEntrySizeLimit.Store(origLimit)
	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		txn.SetOption(kv.SizeLimits, kv.TxnSizeLimits{Entry: 4096, Total: kv.TxnTotalSizeLimit.Load()})
		m := meta.NewMutator(txn)
		cancelledMetaOnly := &model.Job{
			ID:      5,
			Version: model.JobVersion2,
			Type:    model.ActionModifyEngineAttribute,
			State:   model.JobStateCancelled,
			RawArgs: largeRawArgs,
		}
		return ddl.AddHistoryDDLJob(context.Background(), sess, m, cancelledMetaOnly, false)
	})
	require.NoError(t, err)

	gotMetaOnly, err := ddl.GetHistoryJobByID(sessCtx, 5)
	require.NoError(t, err)
	require.Equal(t, model.JobStateCancelled, gotMetaOnly.State)
	require.Equal(t, "null", string(gotMetaOnly.RawArgs))

	// Cancelled ActionMViewRefreshOutOfPlaceCutover jobs must retain compact
	// NewMLogID arguments (rather than null) across both table and meta
	// ErrEntryTooLarge fallbacks so deferred placement GC can clean up NewMLogID.
	largeSources := make([]model.MViewRefreshSource, 200)
	for i := range largeSources {
		largeSources[i] = model.MViewRefreshSource{TableID: int64(1000 + i), MLogID: int64(2000 + i)}
	}
	for _, tc := range []struct {
		jobID    int64
		ver      model.JobVersion
		metaOnly bool
	}{
		{jobID: 6, ver: model.JobVersion2, metaOnly: false},
		{jobID: 7, ver: model.JobVersion2, metaOnly: true},
		{jobID: 8, ver: model.JobVersion1, metaOnly: false},
	} {
		cutoverJob := &model.Job{
			ID:      tc.jobID,
			Version: tc.ver,
			Type:    model.ActionMViewRefreshOutOfPlaceCutover,
			State:   model.JobStateCancelled,
		}
		cutoverJob.FillArgs(&model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
			OldMViewID:    20,
			ShadowTableID: 30,
			OldMLogID:     40,
			NewMLogID:     50,
			BuildSources:  largeSources,
		})
		_, encErr := cutoverJob.Encode(true)
		require.NoError(t, encErr)
		cutoverJob.ClearDecodedArgs()

		if tc.metaOnly {
			kv.TxnEntrySizeLimit.Store(origLimit)
		} else {
			kv.TxnEntrySizeLimit.Store(4096)
		}
		err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
			if tc.metaOnly {
				txn.SetOption(kv.SizeLimits, kv.TxnSizeLimits{Entry: 4096, Total: kv.TxnTotalSizeLimit.Load()})
			}
			m := meta.NewMutator(txn)
			return ddl.AddHistoryDDLJob(context.Background(), sess, m, cutoverJob, false)
		})
		require.NoError(t, err)

		gotCutover, getErr := ddl.GetHistoryJobByID(sessCtx, tc.jobID)
		require.NoError(t, getErr)
		require.Equal(t, model.JobStateCancelled, gotCutover.State)
		require.NotEqual(t, "null", string(gotCutover.RawArgs))
		gotArgs, argErr := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(gotCutover)
		require.NoError(t, argErr)
		require.NotNil(t, gotArgs)
		require.Equal(t, int64(50), gotArgs.NewMLogID)
		require.Empty(t, gotArgs.BuildSources)
	}
	kv.TxnEntrySizeLimit.Store(origLimit)
}

func TestScanHistoryDDLJobsWithErrorLimit(t *testing.T) {
	var (
		m                = &meta.Mutator{}
		startJobID int64 = 10
		limit            = 0
	)

	_, err := ddl.ScanHistoryDDLJobs(m, startJobID, limit)
	require.ErrorContains(t, err, "when 'start_job_id' is specified, it must work with a 'limit'")
}
