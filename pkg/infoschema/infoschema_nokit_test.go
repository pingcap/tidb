// Copyright 2024 PingCAP, Inc.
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

package infoschema

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

// GetCache is exported for testing.
func (is *infoschemaV2) HasCache(tableID int64, schemaVersion int64) bool {
	key := tableCacheKey{tableID, schemaVersion}
	_, found := is.tableCache.Get(key)
	return found
}

func TestInfoSchemaAddDel(t *testing.T) {
	is := newInfoSchema(nil, nil)
	is.addSchema(&schemaTables{
		dbInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("test")},
	})
	require.Contains(t, is.schemaMap, "test")
	require.Contains(t, is.schemaID2Name, int64(1))
	is.delSchema(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")})
	require.Empty(t, is.schemaMap)
	require.Empty(t, is.schemaID2Name)
}

func TestLoadMaskingPoliciesRetryOnGenericError(t *testing.T) {
	is := newInfoSchema(nil, nil)
	calls := 0
	is.factory = func() (pools.Resource, error) {
		calls++
		return nil, errors.New("temporary load failure")
	}

	require.Error(t, is.loadMaskingPoliciesIfNeeded(context.Background()))
	require.False(t, is.maskingPoliciesLoaded)
	require.Equal(t, 1, calls)

	require.Error(t, is.loadMaskingPoliciesIfNeeded(context.Background()))
	require.False(t, is.maskingPoliciesLoaded)
	require.Equal(t, 2, calls)
}

func TestLoadMaskingPoliciesNoRetryWhenTableNotReady(t *testing.T) {
	is := newInfoSchema(nil, nil)
	calls := 0
	is.factory = func() (pools.Resource, error) {
		calls++
		return nil, ErrTableNotExists.GenWithStackByArgs("mysql", "tidb_masking_policy")
	}

	require.NoError(t, is.loadMaskingPoliciesIfNeeded(context.Background()))
	require.True(t, is.maskingPoliciesLoaded)
	require.Equal(t, 1, calls)

	require.NoError(t, is.loadMaskingPoliciesIfNeeded(context.Background()))
	require.Equal(t, 1, calls)
}

func TestInitWithOldInfoSchemaCopiesMaskingLoadedState(t *testing.T) {
	oldIS := newInfoSchema(nil, nil)
	oldIS.maskingPoliciesLoaded = true
	oldIS.maskingPolicyTableColumnMap[42] = map[int64]*model.MaskingPolicyInfo{
		7: {
			ID:       1,
			Name:     ast.NewCIStr("p"),
			TableID:  42,
			ColumnID: 7,
		},
	}

	builder := NewBuilder(nil, 0, nil, NewData(), false)
	require.NoError(t, builder.InitWithOldInfoSchema(oldIS))

	newIS := builder.infoSchema
	// The loaded state should be copied from the old InfoSchema
	require.True(t, newIS.maskingPoliciesLoaded)
	// The policy map should be copied
	policy, ok := newIS.maskingPolicyTableColumnMap[42][7]
	require.True(t, ok)
	require.Equal(t, int64(1), policy.ID)
}

func TestInitWithOldInfoSchemaDoesNotInheritMaskingLoadChannel(t *testing.T) {
	oldIS := newInfoSchema(nil, nil)
	oldIS.maskingPoliciesLoaded = false
	oldIS.maskingPoliciesLoad = &maskingPolicyLoad{done: make(chan struct{})}
	oldIS.maskingPolicyTableColumnMap[42] = map[int64]*model.MaskingPolicyInfo{
		7: {
			ID:       1,
			Name:     ast.NewCIStr("p"),
			TableID:  42,
			ColumnID: 7,
		},
	}

	builder := NewBuilder(nil, 0, nil, NewData(), false)
	require.NoError(t, builder.InitWithOldInfoSchema(oldIS))

	newIS := builder.infoSchema
	require.Nil(t, newIS.maskingPoliciesLoad)
	require.False(t, newIS.maskingPoliciesLoaded)
	policy, ok := newIS.maskingPolicyTableColumnMap[42][7]
	require.True(t, ok)
	require.Equal(t, int64(1), policy.ID)
}

func TestMaskingPolicyByNameAmbiguous(t *testing.T) {
	is := newInfoSchema(nil, nil)
	is.maskingPoliciesLoaded = true
	is.maskingPolicyTableColumnMap[101] = map[int64]*model.MaskingPolicyInfo{
		11: {
			ID:       1,
			Name:     ast.NewCIStr("dup"),
			TableID:  101,
			ColumnID: 11,
		},
	}
	is.maskingPolicyTableColumnMap[202] = map[int64]*model.MaskingPolicyInfo{
		22: {
			ID:       2,
			Name:     ast.NewCIStr("dup"),
			TableID:  202,
			ColumnID: 22,
		},
	}

	policy, ok, err := is.MaskingPolicyByName(context.Background(), ast.NewCIStr("dup"))
	require.NoError(t, err)
	require.False(t, ok)
	require.Nil(t, policy)
}

func TestNormalizeMaskingPolicyTableIDs(t *testing.T) {
	ids, hasFilter := normalizeMaskingPolicyTableIDs(nil)
	require.False(t, hasFilter)
	require.Nil(t, ids)

	ids, hasFilter = normalizeMaskingPolicyTableIDs([]int64{0, -1, 42, 42, 7})
	require.True(t, hasFilter)
	require.Equal(t, []int64{7, 42}, ids)

	ids, hasFilter = normalizeMaskingPolicyTableIDs([]int64{0, -1})
	require.True(t, hasFilter)
	require.Empty(t, ids)
}

func TestMaskingPolicyLoadErrorsAreReturned(t *testing.T) {
	for _, loadErr := range []error{errors.New("temporary load failure"), errors.New("key not exist"), ErrDatabaseNotExists.GenWithStackByArgs("missing")} {
		is := newInfoSchema(nil, nil)
		is.factory = func() (pools.Resource, error) { return nil, loadErr }
		_, _, err := is.MaskingPolicyByName(context.Background(), ast.NewCIStr("p"))
		require.ErrorIs(t, err, loadErr)
		_, _, err = is.MaskingPolicyByTableColumn(context.Background(), 1, 1)
		require.ErrorIs(t, err, loadErr)
		_, err = is.AllMaskingPolicies(context.Background())
		require.ErrorIs(t, err, loadErr)
		_, err = is.HasMaskingPolicies(context.Background())
		require.ErrorIs(t, err, loadErr)
		_, err = HasEnabledMaskingPolicy(context.Background(), is, 1)
		require.ErrorIs(t, err, loadErr)
		_, err = EnabledMaskingPolicyTableIDs(context.Background(), is)
		require.ErrorIs(t, err, loadErr)
		require.False(t, is.maskingPoliciesLoaded)
	}
}

func TestEnabledMaskingPolicyTablesWithMDL(t *testing.T) {
	base := newInfoSchema(nil, nil)
	base.maskingPolicyTableColumnMap = map[int64]map[int64]*model.MaskingPolicyInfo{
		1: {1: {TableID: 1, Status: model.MaskingPolicyStatusEnable}},
		2: {1: {TableID: 2, Status: model.MaskingPolicyStatusEnable}},
		3: {1: {TableID: 3, Status: model.MaskingPolicyStatusEnable}},
	}
	current := newInfoSchema(nil, nil)
	current.maskingPolicyTableColumnMap = map[int64]map[int64]*model.MaskingPolicyInfo{
		2: {1: {TableID: 2, Status: model.MaskingPolicyStatusDisable}},
		4: {1: {TableID: 4, Status: model.MaskingPolicyStatusEnable}},
	}
	is := &SessionExtendedInfoSchema{InfoSchema: base}
	is.SetMaskingPolicySchema(1, 4, current)
	is.SetMaskingPolicySchema(2, 2, current)

	ctx := context.Background()
	maskedTables, err := EnabledMaskingPolicyTableIDs(ctx, is)
	require.NoError(t, err)
	require.Equal(t, map[int64]struct{}{3: {}, 4: {}}, maskedTables)
	for tableID, expected := range map[int64]bool{2: false, 3: true, 4: true} {
		enabled, err := HasEnabledMaskingPolicy(ctx, is, tableID)
		require.NoError(t, err)
		require.Equal(t, expected, enabled, tableID)
	}
}

func TestMaskingPolicyLoadWaitCancellation(t *testing.T) {
	is := newInfoSchema(nil, nil)
	is.factory = func() (pools.Resource, error) { panic("waiter must not start another load") }
	is.maskingPoliciesLoad = &maskingPolicyLoad{done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	waiting := make(chan struct{})
	waitCtx := maskingPolicyWaitContext{Context: ctx, waiting: waiting}
	finished := make(chan error, 1)
	go func() {
		_, err := is.HasMaskingPolicies(waitCtx)
		finished <- err
	}()
	<-waiting
	cancel()
	require.ErrorIs(t, <-finished, context.Canceled)
	require.False(t, is.maskingPoliciesLoaded)
}

func TestMaskingPolicyLoadCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	is := newInfoSchema(nil, nil)
	is.factory = func() (pools.Resource, error) {
		cancel()
		return nil, context.Canceled
	}

	_, err := is.HasMaskingPolicies(ctx)
	require.Equal(t, context.Canceled, err)
	require.False(t, is.maskingPoliciesLoaded)
	require.Nil(t, is.maskingPoliciesLoad)
}

func TestMaskingPolicyLoadFailureSharedWithWaiters(t *testing.T) {
	const callers = 8
	firstErr, secondErr := errors.New("first load failure"), errors.New("second load failure")
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	is := newInfoSchema(nil, nil)
	is.factory = func() (pools.Resource, error) {
		if calls.Add(1) > 1 {
			return nil, secondErr
		}
		close(started)
		<-release
		return nil, firstErr
	}

	finished := make(chan error, callers)
	go func() { finished <- is.loadMaskingPoliciesIfNeeded(context.Background()) }()
	<-started
	for range callers - 1 {
		waiting := make(chan struct{})
		go func() {
			finished <- is.loadMaskingPoliciesIfNeeded(maskingPolicyWaitContext{Context: context.Background(), waiting: waiting})
		}()
		<-waiting
	}
	close(release)
	for range callers {
		require.ErrorIs(t, <-finished, firstErr)
	}
	require.Equal(t, int32(1), calls.Load())

	// The failure is not cached: a request arriving afterwards loads again.
	require.ErrorIs(t, is.loadMaskingPoliciesIfNeeded(context.Background()), secondErr)
	require.Equal(t, int32(2), calls.Load())
}

func TestMaskingPolicyLoaderCancellationNotSharedWithWaiters(t *testing.T) {
	retryErr := errors.New("retry load failure")
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	is := newInfoSchema(nil, nil)
	is.factory = func() (pools.Resource, error) {
		if calls.Add(1) > 1 {
			return nil, retryErr
		}
		close(started)
		<-release
		return nil, context.Canceled
	}

	loaderCtx, cancel := context.WithCancel(context.Background())
	loaderDone, waiterDone := make(chan error, 1), make(chan error, 1)
	go func() { loaderDone <- is.loadMaskingPoliciesIfNeeded(loaderCtx) }()
	<-started
	waiting := make(chan struct{})
	go func() {
		waiterDone <- is.loadMaskingPoliciesIfNeeded(maskingPolicyWaitContext{Context: context.Background(), waiting: waiting})
	}()
	<-waiting
	cancel()
	close(release)
	require.ErrorIs(t, <-loaderDone, context.Canceled)
	require.ErrorIs(t, <-waiterDone, retryErr)
	require.Equal(t, int32(2), calls.Load())
}

func TestMaskingPolicyCachedReadWithCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	is := newInfoSchema(nil, nil)
	is.maskingPoliciesLoaded = true
	is.factory = func() (pools.Resource, error) { panic("cached read must not load policies") }
	_, err := is.HasMaskingPolicies(ctx)
	require.NoError(t, err)
}

type maskingPolicyWaitContext struct {
	context.Context
	waiting chan struct{}
}

func (ctx maskingPolicyWaitContext) Done() <-chan struct{} {
	select {
	case <-ctx.waiting:
	default:
		close(ctx.waiting)
	}
	return ctx.Context.Done()
}
