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

package executor

import (
	"testing"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/stretchr/testify/require"
)

func TestIndexLookUpHelperShouldFallback(t *testing.T) {
	cases := []struct {
		name          string
		expectedCnt   float64
		indexRows     float64
		helperHandles int
		returned      int
		consumed      int64
		scanned       int64
		filterScanned int64
		filterFound   int64
		fallback      bool
	}{
		{name: "fewer matches than the limit", expectedCnt: 100, indexRows: 100000, helperHandles: 50, fallback: true},
		{name: "few matches, long walk", expectedCnt: 100, indexRows: 1000000, helperHandles: 1000, fallback: true},
		{name: "many matches, short walk", expectedCnt: 100, indexRows: 100000, helperHandles: 50000},
		{name: "limit already reached", expectedCnt: 10, indexRows: 100000, helperHandles: 5, returned: 10},
		{name: "walk almost done by the estimate", expectedCnt: 100, indexRows: 100000, helperHandles: 5000, scanned: 99990},
		{name: "too little observed", expectedCnt: 100, indexRows: 100000, helperHandles: 50000,
			consumed: indexLookUpHelperMinObserved - 1, scanned: indexLookUpHelperMinObserved - 1},
		{name: "estimate refuted, observed rate is low", expectedCnt: 100, indexRows: 1000, helperHandles: 2000,
			returned: 1, consumed: 500000, scanned: 500000, fallback: true},
		{name: "estimate refuted, observed rate is enough", expectedCnt: 100, indexRows: 1000, helperHandles: 2000,
			returned: 90, consumed: 2000, scanned: 2000},
		{name: "filtered walk finds few handles", expectedCnt: 100, indexRows: 1000, helperHandles: 2000,
			scanned: 2000000, filterScanned: 2000000, filterFound: 3, fallback: true},
		{name: "filtered walk finds handles densely", expectedCnt: 100, indexRows: 1000, helperHandles: 200000,
			scanned: 20000, filterScanned: 20000, filterFound: 10000},
	}
	for _, c := range cases {
		h := &indexLookUpHelper{expectedCnt: c.expectedCnt, indexRows: c.indexRows, emitted: kv.NewHandleMap(), consumedEntries: c.consumed}
		for i := range c.returned {
			h.emitted.Set(kv.IntHandle(i), struct{}{})
		}
		h.scanned.Store(c.scanned)
		h.filterScanned.Store(c.filterScanned)
		h.filterFound.Store(c.filterFound)
		require.Equal(t, c.fallback, h.shouldFallback(c.helperHandles), c.name)
	}
}
