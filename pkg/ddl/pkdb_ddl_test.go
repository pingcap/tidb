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

	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/stretchr/testify/require"
)

func TestDDLInstanceCount(t *testing.T) {
	tidbxServer := func(localTiKVAddr string) *infosync.ServerInfo {
		return &infosync.ServerInfo{StaticServerInfo: infosync.StaticServerInfo{LocalTiKVAddr: localTiKVAddr}}
	}

	require.Equal(t, 2, ddlInstanceCount(map[string]*infosync.ServerInfo{
		"tidb-1": {},
		"tidb-2": {},
	}))
	require.Equal(t, 1, ddlInstanceCount(map[string]*infosync.ServerInfo{
		"go":   tidbxServer("127.0.0.1:20160"),
		"rust": tidbxServer("127.0.0.1:20160"),
	}))
	require.Equal(t, 2, ddlInstanceCount(map[string]*infosync.ServerInfo{
		"go-1":   tidbxServer("127.0.0.1:20160"),
		"rust-1": tidbxServer("127.0.0.1:20160"),
		"go-2":   tidbxServer("127.0.0.1:20161"),
		"rust-2": tidbxServer("127.0.0.1:20161"),
	}))
}
