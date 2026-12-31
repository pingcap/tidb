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
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

<<<<<<< HEAD
=======
func TestDropPartitionPropagatesMetadataUpdateError(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr", "return(1)")
	_, err := runDropPartitionWriteOnlyStep(t, nil)
	require.ErrorContains(t, err, "mock update version and tableInfo error")
}

func TestDropPartitionResolvesPlacementBeforeDeletingLabels(t *testing.T) {
	// If label deletion runs first, its PD error will mask the missing policy.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/dropPartitionLabelRulesError", "return(true)")
	job, err := runDropPartitionWriteOnlyStep(t, &model.PolicyRefInfo{ID: 99})
	require.True(t, meta.ErrPolicyNotExists.Equal(err), "unexpected error: %v", err)
	require.Equal(t, model.JobStateRunning, job.State)
	require.Equal(t, model.StateWriteOnly, job.SchemaState)
}

func runDropPartitionWriteOnlyStep(t *testing.T, policy *model.PolicyRefInfo) (*model.Job, error) {
	t.Helper()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	var job *model.Job
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	err = kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		require.NoError(t, metaMut.CreateDatabase(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}))
		definitions := []model.PartitionDefinition{
			{ID: 3, Name: ast.NewCIStr("p0"), LessThan: []string{"10"}},
			{ID: 4, Name: ast.NewCIStr("p1"), LessThan: []string{"20"}},
		}
		tblInfo := &model.TableInfo{
			ID: 2, Name: ast.NewCIStr("t"), State: model.StatePublic,
			PlacementPolicyRef: policy,
			Partition: &model.PartitionInfo{
				Type: ast.PartitionTypeRange, Enable: true, Num: 2,
				Definitions: definitions, DroppingDefinitions: definitions[:1],
				DDLState: model.StateWriteOnly, DDLAction: model.ActionDropTablePartition,
			},
		}
		require.NoError(t, metaMut.CreateTableOrView(1, tblInfo))
		job = &model.Job{
			Version: model.GetJobVerInUse(), Type: model.ActionDropTablePartition,
			SchemaID: 1, SchemaName: "test", TableID: 2, TableName: "t",
			State: model.JobStateRunning, SchemaState: model.StateWriteOnly,
		}
		job.FillArgs(&model.TablePartitionArgs{PartNames: []string{"p0"}})
		_, err := job.Encode(true)
		require.NoError(t, err)
		jobCtx := &jobContext{metaMut: metaMut, store: store, stepCtx: ctx}

		_, err = (&worker{}).onDropTablePartition(jobCtx, job)
		return err
	})
	return job, err
}

>>>>>>> e8950d5ec9f (ddl: retry PD errors during the write-only step of DROP PARTITION (#76070))
func TestAppendPhysicalTableIDs(t *testing.T) {
	table := &model.TableInfo{
		ID: 100,
		Partition: &model.PartitionInfo{
			Enable: true,
			Definitions: []model.PartitionDefinition{
				{ID: 101},
				{ID: 102},
			},
		},
	}

	ids := appendPhysicalTableIDs([]int64{1}, table)

	require.Equal(t, []int64{1, 100, 101, 102}, ids)
}
