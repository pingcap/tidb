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

package domain

import (
	"errors"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestAutoAnalyzeTableFailuresRefresherOwnership(t *testing.T) {
	isOwner := true
	queries := 0
	var result int64
	var queryErr error
	// duringQuery runs inside the query, so a test step can change the ownership while it runs.
	var duringQuery func()
	r := &autoAnalyzeTableFailuresRefresher{
		isOwner: func() bool { return isOwner },
		query: func(time.Time) (int64, error) {
			queries++
			if duringQuery != nil {
				duringQuery()
				duringQuery = nil
			}
			return result, queryErr
		},
	}
	failures := func() float64 { return testutil.ToFloat64(metrics.AutoAnalyzeTableFailures) }
	updateTime := func() float64 { return testutil.ToFloat64(metrics.AutoAnalyzeTableFailuresUpdateTime) }
	now := time.Now()
	t.Cleanup(resetAutoAnalyzeTableFailuresMetric)

	// The owner refreshes on the first check.
	result = 4
	r.check(now)
	require.Equal(t, 1, queries)
	require.Equal(t, float64(4), failures())
	require.NotZero(t, updateTime())

	// It does not query again within the interval.
	now = now.Add(time.Minute)
	r.check(now)
	require.Equal(t, 1, queries)

	// A non-owner clears the metric.
	isOwner = false
	r.check(now)
	require.Equal(t, 1, queries)
	require.Zero(t, failures())
	require.Zero(t, updateTime())

	// A new owner refreshes on its first check, without waiting for the interval.
	isOwner = true
	result = 2
	now = now.Add(time.Minute)
	r.check(now)
	require.Equal(t, 2, queries)
	require.Equal(t, float64(2), failures())

	// The ownership is lost during the query and regained before the next check.
	// The result is not published, and the next check refreshes again.
	now = now.Add(autoAnalyzeTableFailuresInterval)
	result = 7
	duringQuery = func() { isOwner = false }
	r.check(now)
	require.Equal(t, 3, queries)
	require.Zero(t, failures())
	require.Zero(t, updateTime())
	isOwner = true
	now = now.Add(time.Minute)
	r.check(now)
	require.Equal(t, 4, queries)
	require.Equal(t, float64(7), failures())

	// A query error as the owner keeps the last value and the update time,
	// and the next attempt waits for the interval.
	lastUpdateTime := updateTime()
	now = now.Add(autoAnalyzeTableFailuresInterval)
	queryErr = errors.New("mock query error")
	r.check(now)
	require.Equal(t, 5, queries)
	require.Equal(t, float64(7), failures())
	require.Equal(t, lastUpdateTime, updateTime())
	now = now.Add(time.Minute)
	r.check(now)
	require.Equal(t, 5, queries)

	// A query error after the ownership is lost during the query clears the metric,
	// and the next check as the owner retries without waiting for the interval.
	now = now.Add(autoAnalyzeTableFailuresInterval)
	duringQuery = func() { isOwner = false }
	r.check(now)
	require.Equal(t, 6, queries)
	require.Zero(t, failures())
	require.Zero(t, updateTime())
	isOwner = true
	queryErr = nil
	result = 1
	now = now.Add(time.Minute)
	r.check(now)
	require.Equal(t, 7, queries)
	require.Equal(t, float64(1), failures())
}
