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

package importinto_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/pingcap/tidb/lightning/pkg/importinto"
	mockimport "github.com/pingcap/tidb/lightning/pkg/importinto/mock"
	"github.com/pingcap/tidb/pkg/importinto/jobstats"
	"github.com/pingcap/tidb/pkg/importsdk"
	sdkmock "github.com/pingcap/tidb/pkg/importsdk/mock"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestJobMonitorWaitForJobs(t *testing.T) {
	const (
		mb = int64(1000 * 1000)
	)
	tests := []struct {
		name    string
		jobs    []*importinto.ImportJob
		setup   func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater)
		wantErr bool
	}{
		{
			name: "no jobs",
			jobs: []*importinto.ImportJob{},
			setup: func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater) {
			},
		},
		{
			name: "one job success",
			jobs: []*importinto.ImportJob{
				{JobID: 1, GroupKey: "g1", ImportIdentity: "v1:original", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100 * mb}},
			},
			setup: func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater) {
				// First poll: running
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{
						JobID:  1,
						Status: "running",
						Phase:  "importing",
						CurrentStep: &jobstats.RawStepStats{
							Name:           "import",
							ProcessedBytes: 50 * mb,
							TotalBytes:     100 * mb,
						},
					},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(100 * mb)
				mockPU.EXPECT().UpdateFinishedSize(25 * mb)

				// Second poll: finished
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "finished", ImportedRows: 100},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(100 * mb)
				mockPU.EXPECT().UpdateFinishedSize(100 * mb)

				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
					require.Equal(t, importinto.CheckpointStatusFinished, cp.Status)
					require.Equal(t, "v1:original", cp.ImportIdentity)
					return nil
				})
			},
		},
		{
			name: "one job failed",
			jobs: []*importinto.ImportJob{
				{JobID: 1, GroupKey: "g1", ImportIdentity: "v1:original", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100 * mb}},
			},
			setup: func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater) {
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "failed", ResultMessage: "some error"},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(100 * mb)
				mockPU.EXPECT().UpdateFinishedSize(int64(0))

				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
					require.Equal(t, importinto.CheckpointStatusFailed, cp.Status)
					require.Equal(t, "v1:original", cp.ImportIdentity)
					return nil
				})
			},
			wantErr: true,
		},
		{
			name: "fast fail",
			jobs: []*importinto.ImportJob{
				{JobID: 1, GroupKey: "g1", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100 * mb}},
				{JobID: 2, GroupKey: "g1", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t2", TotalSize: 100 * mb}},
			},
			setup: func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater) {
				// Job 1 fails, Job 2 is running
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "failed", ResultMessage: "fail"},
					{JobID: 2, Status: "running"},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(200 * mb)
				mockPU.EXPECT().UpdateFinishedSize(int64(0))

				// Should record failure for job 1
				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
					require.Equal(t, importinto.CheckpointStatusFailed, cp.Status)
					return nil
				})

				// Should trigger fast fail and return error immediately
			},
			wantErr: true,
		},
		{
			name: "ignore old jobs",
			jobs: []*importinto.ImportJob{
				{JobID: 2, GroupKey: "g1", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t2", TotalSize: 100 * mb}},
			},
			setup: func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater) {
				// Job 1 is old failed job, Job 2 is current running job
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "failed"},
					{JobID: 2, Status: "running"},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(100 * mb)
				mockPU.EXPECT().UpdateFinishedSize(int64(0))

				// Next poll: Job 2 finished
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "failed"},
					{JobID: 2, Status: "finished"},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(100 * mb)
				mockPU.EXPECT().UpdateFinishedSize(100 * mb)

				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t2"), cp.TableName)
					require.Equal(t, importinto.CheckpointStatusFinished, cp.Status)
					return nil
				})
			},
		},
		{
			name: "GetJobsByGroup error",
			jobs: []*importinto.ImportJob{
				{JobID: 1, GroupKey: "g1", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100 * mb}},
			},
			setup: func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater) {
				// First poll error
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return(nil, errors.New("network error"))
				// Second poll success
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "finished"},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(100 * mb)
				mockPU.EXPECT().UpdateFinishedSize(100 * mb)

				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
					require.Equal(t, importinto.CheckpointStatusFinished, cp.Status)
					return nil
				})
			},
		},
		{
			name: "progress never rollbacks when jobs switch state",
			jobs: []*importinto.ImportJob{
				{JobID: 1, GroupKey: "g1", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t1", TotalSize: 100 * mb}},
				{JobID: 2, GroupKey: "g1", TableMeta: &importsdk.TableMeta{Database: "db", Table: "t2", TotalSize: 400 * mb}},
			},
			setup: func(mockSDK *sdkmock.MockSDK, mockCpMgr *mockimport.MockCheckpointManager, mockPU *mockimport.MockProgressUpdater) {
				// Poll 1: job1 is almost done, job2 hasn't started reporting step progress yet.
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{
						JobID:  1,
						Status: "running",
						Phase:  "importing",
						CurrentStep: &jobstats.RawStepStats{
							Name:           "import",
							ProcessedBytes: 100 * mb,
							TotalBytes:     100 * mb,
						},
					},
					{JobID: 2, Status: "pending"},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(500 * mb)
				mockPU.EXPECT().UpdateFinishedSize(50 * mb)

				// Poll 2: job1 becomes finished (step sizes are NULL in SHOW IMPORT JOBS for finished jobs),
				// job2 starts running. Group progress should not rollback.
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "finished"},
					{
						JobID:  2,
						Status: "running",
						Phase:  "importing",
						CurrentStep: &jobstats.RawStepStats{
							Name:           "import",
							ProcessedBytes: 2 * mb,
							TotalBytes:     400 * mb,
						},
					},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(500 * mb)
				mockPU.EXPECT().UpdateFinishedSize(101 * mb)
				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t1"), cp.TableName)
					require.Equal(t, importinto.CheckpointStatusFinished, cp.Status)
					return nil
				})

				// Poll 3: job2 finishes.
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return([]*importsdk.JobStatus{
					{JobID: 1, Status: "finished"},
					{JobID: 2, Status: "finished"},
				}, nil)
				mockPU.EXPECT().UpdateTotalSize(500 * mb)
				mockPU.EXPECT().UpdateFinishedSize(500 * mb)
				mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, common.UniqueTable("db", "t2"), cp.TableName)
					require.Equal(t, importinto.CheckpointStatusFinished, cp.Status)
					return nil
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			mockSDK := sdkmock.NewMockSDK(ctrl)
			mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
			mockPU := mockimport.NewMockProgressUpdater(ctrl)
			monitor := importinto.NewJobMonitor(mockSDK, mockCpMgr, time.Millisecond, time.Hour, log.L(), mockPU)

			tt.setup(mockSDK, mockCpMgr, mockPU)
			err := monitor.WaitForJobs(context.Background(), tt.jobs)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestJobMonitorVersionedTerminalStates(t *testing.T) {
	tests := []struct {
		name       string
		statuses   [][]*importsdk.JobStatus
		wantStatus importinto.CheckpointStatus
		wantErr    bool
	}{
		{
			name: "finished",
			statuses: [][]*importsdk.JobStatus{{
				{JobID: 1, Status: "finished", ContractVersion: jobstats.ContractVersion, StatusCategory: jobstats.StatusCategoryTerminal},
			}},
			wantStatus: importinto.CheckpointStatusFinished,
		},
		{
			name: "failed",
			statuses: [][]*importsdk.JobStatus{{
				{JobID: 1, Status: "failed", ContractVersion: jobstats.ContractVersion, StatusCategory: jobstats.StatusCategoryTerminal},
			}},
			wantStatus: importinto.CheckpointStatusFailed,
			wantErr:    true,
		},
		{
			name: "cancelled",
			statuses: [][]*importsdk.JobStatus{{
				{JobID: 1, Status: "cancelled", ContractVersion: jobstats.ContractVersion, StatusCategory: jobstats.StatusCategoryTerminal},
			}},
			wantStatus: importinto.CheckpointStatusFailed,
			wantErr:    true,
		},
		{
			name: "awaiting resolution is not terminal",
			statuses: [][]*importsdk.JobStatus{
				{{JobID: 1, Status: "awaiting-resolution", ContractVersion: jobstats.ContractVersion, StatusCategory: jobstats.StatusCategoryAttentionNeeded}},
				{{JobID: 1, Status: "finished", ContractVersion: jobstats.ContractVersion, StatusCategory: jobstats.StatusCategoryTerminal}},
			},
			wantStatus: importinto.CheckpointStatusFinished,
		},
		{
			name: "unknown terminal status is an error",
			statuses: [][]*importsdk.JobStatus{{
				{JobID: 1, Status: "future-terminal", ContractVersion: jobstats.ContractVersion, StatusCategory: jobstats.StatusCategoryTerminal},
			}},
			wantStatus: importinto.CheckpointStatusFailed,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockSDK := sdkmock.NewMockSDK(ctrl)
			mockCpMgr := mockimport.NewMockCheckpointManager(ctrl)
			mockPU := mockimport.NewMockProgressUpdater(ctrl)
			for _, statuses := range tt.statuses {
				mockSDK.EXPECT().GetJobsByGroup(gomock.Any(), "g1").Return(statuses, nil)
				mockPU.EXPECT().UpdateTotalSize(int64(100))
				if statuses[0].IsFinished() {
					mockPU.EXPECT().UpdateFinishedSize(int64(100))
				} else {
					mockPU.EXPECT().UpdateFinishedSize(int64(0))
				}
			}
			mockCpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, cp *importinto.TableCheckpoint) error {
					require.Equal(t, tt.wantStatus, cp.Status)
					return nil
				},
			)

			monitor := importinto.NewJobMonitor(mockSDK, mockCpMgr, time.Millisecond, time.Hour, log.L(), mockPU)
			err := monitor.WaitForJobs(context.Background(), []*importinto.ImportJob{{
				JobID:    1,
				GroupKey: "g1",
				TableMeta: &importsdk.TableMeta{
					Database:  "db",
					Table:     "t",
					TotalSize: 100,
				},
			}})
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestJobMonitorMultipleGroups(t *testing.T) {
	for _, failedJob := range []bool{false, true} {
		t.Run(map[bool]string{false: "transient lookup error", true: "terminal failure despite another lookup error"}[failedJob], func(t *testing.T) {
			ctrl := gomock.NewController(t)
			sdk := sdkmock.NewMockSDK(ctrl)
			cpMgr := mockimport.NewMockCheckpointManager(ctrl)
			jobs := []*importinto.ImportJob{
				{JobID: 1, GroupKey: "old-a", ImportIdentity: "identity-a", TableMeta: &importsdk.TableMeta{Database: "db", Table: "a"}},
				{JobID: 2, GroupKey: "old-b", ImportIdentity: "identity-b", TableMeta: &importsdk.TableMeta{Database: "db", Table: "b"}},
				{JobID: 3, ImportIdentity: "identity-c", TableMeta: &importsdk.TableMeta{Database: "db", Table: "c"}},
				{JobID: 4, GroupKey: "new-group", ImportIdentity: "identity-d", TableMeta: &importsdk.TableMeta{Database: "db", Table: "d"}},
			}
			completed := make(map[int64]bool)
			cpMgr.EXPECT().Update(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, cp *importinto.TableCheckpoint) error {
				require.Equal(t, jobs[cp.JobID-1].GroupKey, cp.GroupKey)
				require.Equal(t, jobs[cp.JobID-1].ImportIdentity, cp.ImportIdentity)
				completed[cp.JobID] = true
				return nil
			}).Times(map[bool]int{false: 4, true: 3}[failedJob])
			status := "finished"
			if failedJob {
				status = "failed"
			}
			sdk.EXPECT().GetJobsByGroup(gomock.Any(), "old-a").Return([]*importsdk.JobStatus{{JobID: 1, Status: status, ResultMessage: "terminal failure"}, {JobID: 99, Status: "failed"}}, nil).AnyTimes()
			first := sdk.EXPECT().GetJobsByGroup(gomock.Any(), "old-b").Return(nil, errors.New("lookup error"))
			if !failedJob {
				sdk.EXPECT().GetJobsByGroup(gomock.Any(), "old-b").After(first).DoAndReturn(func(_ context.Context, _ string) ([]*importsdk.JobStatus, error) {
					require.True(t, completed[1] && completed[3] && completed[4])
					return []*importsdk.JobStatus{{JobID: 2, Status: "finished"}}, nil
				})
			}
			sdk.EXPECT().GetJobsByGroup(gomock.Any(), "new-group").Return([]*importsdk.JobStatus{{JobID: 4, Status: "finished"}}, nil).AnyTimes()
			sdk.EXPECT().GetJobStatus(gomock.Any(), int64(3)).Return(&importsdk.JobStatus{JobID: 3, Status: "finished"}, nil).AnyTimes()
			monitor := importinto.NewJobMonitor(sdk, cpMgr, time.Millisecond, time.Minute, log.L(), nil)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := monitor.WaitForJobs(ctx, jobs)
			if failedJob {
				require.ErrorContains(t, err, "terminal failure")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
