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
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

func TestCalculateMaxRU(t *testing.T) {
	require.Equal(t, uint64(10000), calculateMaxRU(1, 2))
	require.Equal(t, uint64(20000), calculateMaxRU(2, 2))
	require.Equal(t, uint64(5000), calculateMaxRU(0, 0))
	require.Equal(t, uint64(math.MaxUint64), calculateMaxRU(math.MaxInt, math.MaxInt))
}

func TestValidateResourceGroupQuota(t *testing.T) {
	newGroup := func(name string, ru, min uint64) *model.ResourceGroupInfo {
		return &model.ResourceGroupInfo{
			Name: pmodel.NewCIStr(name),
			ResourceGroupSettings: &model.ResourceGroupSettings{
				RURate:    ru,
				MinRURate: min,
			},
		}
	}

	reserve := newGroup("reserve", math.MaxInt32, 1000)
	finite := newGroup("finite", 9000, 0)
	require.NoError(t, validateResourceGroupQuota([]*model.ResourceGroupInfo{reserve}, finite, 10000, false, false))

	tooHigh := newGroup("too_high", 9001, 0)
	require.ErrorContains(t, validateResourceGroupQuota([]*model.ResourceGroupInfo{reserve}, tooHigh, 10000, false, false), "available RU 9000")
	require.NoError(t, validateResourceGroupQuota([]*model.ResourceGroupInfo{reserve}, tooHigh, 10000, false, true))

	newReserve := newGroup("new_reserve", math.MaxInt32, 500)
	require.ErrorContains(t, validateResourceGroupQuota([]*model.ResourceGroupInfo{reserve, finite}, newReserve, 10000, true, true), "resource group 'finite'")

	finite.RURate = 8500
	require.NoError(t, validateResourceGroupQuota([]*model.ResourceGroupInfo{reserve, finite}, newReserve, 10000, true, true))

	totalTooHigh := newGroup("new_reserve", math.MaxInt32, 9001)
	require.ErrorContains(t, validateResourceGroupQuota([]*model.ResourceGroupInfo{reserve, finite}, totalTooHigh, 10000, true, true), "total MIN_RU_PER_SEC")

	minAboveLimit := newGroup("min_above_limit", 100, 101)
	require.ErrorContains(t, validateResourceGroupQuota(nil, minAboveLimit, 10000, true, false), "exceeds RU_PER_SEC 100")
}
