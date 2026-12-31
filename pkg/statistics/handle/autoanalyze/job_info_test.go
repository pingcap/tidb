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

package autoanalyze

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTruncateJobInfo(t *testing.T) {
	const maxJobInfoLen = 65535
	const repeatCount = 20000

	short := "analyze table t with 10 buckets, 10 topn, " +
		"0.1 samplerate, 0.5 ndvrate"
	require.Equal(t, short, TruncateJobInfo(short, maxJobInfoLen))

	long := strings.Repeat("col_a,", repeatCount) +
		", 0.1 samplerate, 0.5 ndvrate"
	got := TruncateJobInfo(long, maxJobInfoLen)
	require.LessOrEqual(t, len(got), maxJobInfoLen)
	require.True(t, strings.HasSuffix(got, "0.5 ndvrate"))
}
