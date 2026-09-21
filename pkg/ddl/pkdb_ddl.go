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

import "github.com/pingcap/tidb/pkg/domain/infosync"

func ddlInstanceCount(serverInfo map[string]*infosync.ServerInfo) int {
	instances := make(map[string]struct{}, len(serverInfo))
	for id, info := range serverInfo {
		if info != nil && info.LocalTiKVAddr != "" {
			id = "tidbx:" + info.LocalTiKVAddr
		}
		instances[id] = struct{}{}
	}
	return len(instances)
}
