// Package core Copyright 2022 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package core

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func randomPlanCacheKey() string {
	random := rand.New(rand.NewSource(time.Now().UnixNano()))
	return fmt.Sprintf("%v", random.Int())
}

func randomPlanCacheValue(types []*types.FieldType) *PlanCacheValue {
	plans := []base.Plan{&physicalop.Insert{}, &physicalop.Update{}, &physicalop.Delete{}, &physicalop.PhysicalTableScan{}, &physicalop.PhysicalTableDual{}, &physicalop.PhysicalTableReader{},
		&physicalop.PhysicalTableScan{}, &physicalop.PhysicalIndexJoin{}, &physicalop.PhysicalIndexHashJoin{},
		&physicalop.PhysicalIndexMergeJoin{}, &physicalop.PhysicalIndexMergeReader{},
		&physicalop.PhysicalIndexLookUpReader{}, &physicalop.PhysicalApply{},
		&physicalop.PhysicalApply{}, &physicalop.PhysicalLimit{}}
	random := rand.New(rand.NewSource(time.Now().UnixNano()))
	return &PlanCacheValue{
		Plan:       plans[random.Int()%len(plans)],
		ParamTypes: types,
	}
}

func TestLRUPlanCacheSuite(t *testing.T) {
	t.Run("ExactDecimalPrecision", testPlanCacheExactDecimalPrecision)
	t.Run("TestLRUPCPut", testLRUPCPut)
	t.Run("TestLRUPCGet", testLRUPCGet)
	t.Run("TestLRUPCDelete", testLRUPCDelete)
	t.Run("TestLRUPCDeleteAll", testLRUPCDeleteAll)
	t.Run("TestLRUPCSetCapacity", testLRUPCSetCapacity)
	t.Run("TestLRUPlanCacheRegressionCases", testLRUPlanCacheRegressionCases)
	t.Run("TestLRUPlanCacheMemoryUsage", testLRUPlanCacheMemoryUsage)
}

func testLRUPCPut(t *testing.T) {
	// test initialize
	mockCtx := coretestsdk.MockContext()
	mockCtx.GetSessionVars().EnablePlanCacheForParamLimit = true
	defer func() {
		domain.GetDomain(mockCtx).StatsHandle().Close()
	}()
	lruA := NewLRUPlanCache(0, 0, 0, mockCtx, false)
	require.Equal(t, lruA.capacity, uint(100))

	dropCnt := 0
	lru := NewLRUPlanCache(3, 0, 0, mockCtx, false)
	lru.onEvict = func(key string, value any) {
		dropCnt++
	}
	require.Equal(t, uint(3), lru.capacity)

	keys := make([]string, 5)
	vals := make([]*PlanCacheValue, 5)
	pTypes := [][]*types.FieldType{{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeEnum)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDate)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeLong)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeInt24)},
	}

	// one key corresponding to multi values
	for i := range 5 {
		keys[i] = "key-1"
		opts := pTypes[i]
		vals[i] = &PlanCacheValue{
			ParamTypes: opts,
		}
		lru.Put(keys[i], vals[i], opts)
	}
	require.Equal(t, lru.size, lru.capacity)
	require.Equal(t, uint(3), lru.size)

	// test for non-existent elements
	require.Equal(t, dropCnt, 2)
	for i := range 2 {
		bucket, exist := lru.buckets[keys[i]]
		require.True(t, exist)
		for _, element := range bucket {
			require.NotEqual(t, vals[i], element.Value.(*planCacheEntry).PlanValue)
		}
	}

	// test for existent elements
	root := lru.lruList.Front()
	require.NotNil(t, root)
	for i := 4; i >= 2; i-- {
		entry, ok := root.Value.(*planCacheEntry)
		require.True(t, ok)
		require.NotNil(t, entry)

		// test key
		key := entry.PlanKey
		require.NotNil(t, key)
		require.Equal(t, keys[i], key)

		bucket, exist := lru.buckets[keys[i]]
		require.True(t, exist)
		matchOpts := pTypes[i]
		element, exist := lru.pickFromBucket(bucket, matchOpts)
		require.NotNil(t, element)
		require.True(t, exist)
		require.Equal(t, root, element)

		// test value
		value, ok := entry.PlanValue.(*PlanCacheValue)
		require.True(t, ok)
		require.Equal(t, vals[i], value)

		root = root.Next()
	}

	// test for end of double-linked list
	require.Nil(t, root)
}

func testLRUPCGet(t *testing.T) {
	mockCtx := coretestsdk.MockContext()
	mockCtx.GetSessionVars().EnablePlanCacheForParamLimit = true
	defer func() {
		domain.GetDomain(mockCtx).StatsHandle().Close()
	}()
	lru := NewLRUPlanCache(3, 0, 0, mockCtx, false)

	keys := make([]string, 5)
	vals := make([]*PlanCacheValue, 5)
	pTypes := [][]*types.FieldType{{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeEnum)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDate)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeLong)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeInt24)},
	}
	// 5 bucket
	for i := range 5 {
		keys[i] = fmt.Sprintf("key-%v", i%4)
		opts := pTypes[i]
		vals[i] = &PlanCacheValue{
			ParamTypes: opts,
		}
		lru.Put(keys[i], vals[i], opts)
	}

	// test for non-existent elements
	for i := range 2 {
		opts := pTypes[i]
		value, exists := lru.Get(keys[i], opts)
		require.False(t, exists)
		require.Nil(t, value)
	}

	for i := 2; i < 5; i++ {
		opts := pTypes[i]
		value, exists := lru.Get(keys[i], opts)
		require.True(t, exists)
		require.NotNil(t, value)
		require.Equal(t, vals[i], value)
		require.Equal(t, uint(3), lru.size)
		require.Equal(t, uint(3), lru.capacity)

		root := lru.lruList.Front()
		require.NotNil(t, root)

		entry, ok := root.Value.(*planCacheEntry)
		require.True(t, ok)
		require.Equal(t, keys[i], entry.PlanKey)

		value, ok = entry.PlanValue.(*PlanCacheValue)
		require.True(t, ok)
		require.Equal(t, vals[i], value)
	}
}

func testLRUPCDelete(t *testing.T) {
	mockCtx := coretestsdk.MockContext()
	mockCtx.GetSessionVars().EnablePlanCacheForParamLimit = true
	defer func() {
		domain.GetDomain(mockCtx).StatsHandle().Close()
	}()
	lru := NewLRUPlanCache(3, 0, 0, mockCtx, false)

	keys := make([]string, 3)
	vals := make([]*PlanCacheValue, 3)
	pTypes := [][]*types.FieldType{{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeEnum)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDate)},
	}
	for i := range 3 {
		keys[i] = fmt.Sprintf("key-%v", i)
		opts := pTypes[i]
		vals[i] = &PlanCacheValue{
			ParamTypes: opts,
		}
		lru.Put(keys[i], vals[i], opts)
	}
	require.Equal(t, 3, int(lru.size))

	lru.Delete(keys[1])

	value, exists := lru.Get(keys[1], pTypes[1])
	require.False(t, exists)
	require.Nil(t, value)
	require.Equal(t, 2, int(lru.size))

	_, exists = lru.Get(keys[0], pTypes[0])
	require.True(t, exists)

	_, exists = lru.Get(keys[2], pTypes[2])
	require.True(t, exists)
}

func testLRUPCDeleteAll(t *testing.T) {
	ctx := coretestsdk.MockContext()
	lru := NewLRUPlanCache(3, 0, 0, ctx, false)
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	keys := make([]string, 3)
	vals := make([]*PlanCacheValue, 3)
	pTypes := [][]*types.FieldType{{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeEnum)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDate)},
	}
	for i := range 3 {
		keys[i] = fmt.Sprintf("key-%v", i)
		opts := pTypes[i]
		vals[i] = &PlanCacheValue{
			ParamTypes: opts,
		}
		lru.Put(keys[i], vals[i], opts)
	}
	require.Equal(t, 3, int(lru.size))

	lru.DeleteAll()

	for i := range 3 {
		opts := pTypes[i]
		value, exists := lru.Get(keys[i], opts)
		require.False(t, exists)
		require.Nil(t, value)
		require.Equal(t, 0, int(lru.size))
	}
}

func testLRUPCSetCapacity(t *testing.T) {
	ctx := coretestsdk.MockContext()
	lru := NewLRUPlanCache(5, 0, 0, ctx, false)
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	dropCnt := 0
	lru.onEvict = func(key string, value any) {
		dropCnt++
	}
	require.Equal(t, uint(5), lru.capacity)

	keys := make([]string, 5)
	vals := make([]*PlanCacheValue, 5)
	pTypes := [][]*types.FieldType{{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeEnum)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDate)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeLong)},
		{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeInt24)},
	}

	// one key corresponding to multi values
	for i := range 5 {
		keys[i] = "key-1"
		opts := pTypes[i]
		vals[i] = &PlanCacheValue{
			ParamTypes: opts,
		}
		lru.Put(keys[i], vals[i], opts)
	}
	require.Equal(t, lru.size, lru.capacity)
	require.Equal(t, uint(5), lru.size)

	err := lru.SetCapacity(3)
	require.NoError(t, err)

	// test for non-existent elements
	require.Equal(t, dropCnt, 2)
	for i := range 2 {
		bucket, exist := lru.buckets[keys[i]]
		require.True(t, exist)
		for _, element := range bucket {
			require.NotEqual(t, vals[i], element.Value.(*planCacheEntry).PlanValue)
		}
	}

	// test for existent elements
	root := lru.lruList.Front()
	require.NotNil(t, root)
	for i := 4; i >= 2; i-- {
		entry, ok := root.Value.(*planCacheEntry)
		require.True(t, ok)
		require.NotNil(t, entry)

		// test value
		value, ok := entry.PlanValue.(*PlanCacheValue)
		require.True(t, ok)
		require.Equal(t, vals[i], value)

		root = root.Next()
	}

	// test for end of double-linked list
	require.Nil(t, root)

	err = lru.SetCapacity(0)
	require.ErrorContains(t, err, "capacity of LRU cache should be at least 1")
}

func testLRUPlanCacheRegressionCases(t *testing.T) {
	t.Run("put-with-mem-guard", func(t *testing.T) {
		ctx := coretestsdk.MockContext()
		lru := NewLRUPlanCache(3, 0.1, 1, ctx, false)
		defer func() {
			domain.GetDomain(ctx).StatsHandle().Close()
		}()
		pTypes := []*types.FieldType{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)}
		key := "key-1"
		opts := pTypes
		val := &PlanCacheValue{ParamTypes: opts}

		require.NotPanics(t, func() {
			lru.Put(key, val, opts)
		})
	})

	t.Run("evicting-shrinks-buckets", func(t *testing.T) {
		ctx := coretestsdk.MockContext()
		lru := NewLRUPlanCache(3, 0, 0, ctx, false)
		defer func() {
			domain.GetDomain(ctx).StatsHandle().Close()
		}()
		require.Equal(t, uint(3), lru.capacity)

		keys := make([]string, 5)
		vals := make([]*PlanCacheValue, 5)
		pTypes := [][]*types.FieldType{{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)},
			{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeEnum)},
			{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDate)},
			{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeLong)},
			{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeInt24)},
		}

		// one key corresponding to multi values
		for i := range 5 {
			keys[i] = fmt.Sprintf("key-%v", i)
			opts := pTypes[i]
			vals[i] = &PlanCacheValue{ParamTypes: opts}
			lru.Put(keys[i], vals[i], opts)
		}
		require.Equal(t, lru.size, lru.capacity)
		require.Equal(t, uint(3), lru.size)
		require.Equal(t, len(lru.buckets), 3)
	})
}

func testLRUPlanCacheMemoryUsage(t *testing.T) {
	pTypes := []*types.FieldType{types.NewFieldType(mysql.TypeFloat), types.NewFieldType(mysql.TypeDouble)}
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	ctx.GetSessionVars().EnablePreparedPlanCacheMemoryMonitor = true
	lru := NewLRUPlanCache(3, 0, 0, ctx, false)
	evict := make(map[string]any)
	lru.onEvict = func(key string, value any) {
		evict[key] = value
	}
	var res int64 = 0
	// put
	for range 3 {
		k := randomPlanCacheKey()
		v := randomPlanCacheValue(pTypes)
		opts := pTypes
		lru.Put(k, v, opts)
		res += int64(len(k)) + v.MemoryUsage()
		require.Equal(t, lru.MemoryUsage(), res)
	}
	// evict
	p := &physicalop.PhysicalTableScan{}
	k := "key-3"
	v := &PlanCacheValue{Plan: p}
	opts := pTypes
	lru.Put(k, v, opts)
	res += int64(len(k)) + v.MemoryUsage()
	for kk, vv := range evict {
		res -= int64(len(kk)) + vv.(*PlanCacheValue).MemoryUsage()
	}
	require.Equal(t, lru.MemoryUsage(), res)
	// delete
	lru.Delete(k)
	res -= int64(len(k)) + v.MemoryUsage()
	require.Equal(t, lru.MemoryUsage(), res)
	// delete all
	lru.DeleteAll()
	require.Equal(t, lru.MemoryUsage(), int64(0))
}

func testPlanCacheExactDecimalPrecision(t *testing.T) {
	for _, instance := range []bool{false, true} {
		t.Run(fmt.Sprint(instance), func(t *testing.T) {
			// Exercise the cache interfaces directly to ensure precision variants
			// coexist under one key, including insertion after a narrower miss.
			var get func(string, any) (any, bool)
			var put func(string, any, any)
			var count func() int
			if instance {
				pc := NewInstancePlanCache(1<<20, 1<<20)
				get = pc.Get
				put = func(k string, v, p any) { require.True(t, pc.Put(k, v, p)) }
				count = func() int { return len(pc.All()) }
			} else {
				ctx := coretestsdk.MockContext()
				defer domain.GetDomain(ctx).StatsHandle().Close()
				pc := NewLRUPlanCache(10, 0, 0, ctx, false)
				get, put, count = pc.Get, pc.Put, pc.Size
			}
			decimal := func(p, s int) []*types.FieldType {
				tp := types.NewFieldType(mysql.TypeNewDecimal)
				tp.SetFlen(p)
				tp.SetDecimal(s)
				return []*types.FieldType{tp}
			}
			signatures := [][]*types.FieldType{decimal(10, 8), decimal(7, 5), decimal(10, 5)}
			values := make([]*PlanCacheValue, len(signatures))
			for i, params := range signatures {
				_, hit := get("same-key", params)
				require.False(t, hit)
				values[i] = &PlanCacheValue{ParamTypes: params, exactDecimalParamOffsets: []int{0}, Memory: 100}
				put("same-key", values[i], params)
				require.Equal(t, i+1, count())
			}
			for i, params := range signatures {
				v, hit := get("same-key", params)
				require.True(t, hit)
				require.Same(t, values[i], v)
			}
			// Plans without precision-sensitive expressions keep the existing
			// compatibility rule; the strict policy must not affect other keys.
			relaxed := &PlanCacheValue{ParamTypes: signatures[0], Memory: 100}
			put("relaxed-key", relaxed, signatures[0])
			v, hit := get("relaxed-key", signatures[1])
			require.True(t, hit)
			require.Same(t, relaxed, v)
		})
	}
}

func TestIsUnmodifiedSessionInfoSchemaAndSnapshotVersions(t *testing.T) {
	baseIS := infoschema.MockInfoSchema(nil)
	require.True(t, isUnmodifiedSessionInfoSchema(baseIS))

	extPlain := &infoschema.SessionExtendedInfoSchema{InfoSchema: baseIS}
	require.True(t, isUnmodifiedSessionInfoSchema(extPlain))

	extTemp := &infoschema.SessionExtendedInfoSchema{
		InfoSchema:           baseIS,
		LocalTemporaryTables: &infoschema.SessionTables{},
	}
	require.False(t, isUnmodifiedSessionInfoSchema(extTemp))

	extMDL := &infoschema.SessionExtendedInfoSchema{
		InfoSchema: baseIS,
		MdlTables:  &infoschema.SessionTables{},
	}
	require.False(t, isUnmodifiedSessionInfoSchema(extMDL))
}
