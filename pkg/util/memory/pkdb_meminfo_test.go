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

package memory

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestApplyMemTotalLimit(t *testing.T) {
	t.Cleanup(func() { SetMemTotalLimit(0) })

	SetMemTotalLimit(0)
	require.Equal(t, uint64(400), applyMemTotalLimit(400))

	SetMemTotalLimit(200)
	require.Equal(t, uint64(200), applyMemTotalLimit(400))
	require.Equal(t, uint64(100), applyMemTotalLimit(100))
}
