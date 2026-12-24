// Copyright 2015 PingCAP, Inc.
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
	"github.com/pingcap/tidb/pkg/statistics/handle/analyze"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/stringutil"
)

const analyzeStatsHandleKey = stringutil.StringerStr("analyzeStatsHandle")

// GetDomain gets domain from context.
// might return nil if the session is a cross keyspace one.
func GetDomain(ctx contextutil.ValueStoreContext) *Domain {
	v, ok := ctx.GetDomain().(*Domain)
	if ok {
		return v
	}
	return nil
}

// BindAnalyzeStatsHandle supplies a handle for one ANALYZE statement on a session
// without a domain. Call the returned function to restore the previous binding.
func BindAnalyzeStatsHandle(ctx contextutil.ValueStoreContext, h *analyze.Handle) func() {
	previous := ctx.Value(analyzeStatsHandleKey)
	ctx.SetValue(analyzeStatsHandleKey, h)
	return func() {
		if previous == nil {
			ctx.ClearValue(analyzeStatsHandleKey)
		} else {
			ctx.SetValue(analyzeStatsHandleKey, previous)
		}
	}
}

// GetAnalyzeStatsHandle returns the stats handle that ANALYZE uses in the session: the one of
// the session's domain, or the one bound to the session when it has no domain.
func GetAnalyzeStatsHandle(ctx contextutil.ValueStoreContext) *analyze.Handle {
	if do := GetDomain(ctx); do != nil {
		h := do.StatsHandle()
		if h == nil {
			return nil
		}
		return h.AnalyzeHandle()
	}
	h, _ := ctx.Value(analyzeStatsHandleKey).(*analyze.Handle)
	return h
}
