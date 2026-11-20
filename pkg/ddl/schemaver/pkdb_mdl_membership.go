// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package schemaver

import (
	"fmt"

	"github.com/pingcap/tidb/pkg/domain/infosync"
	disttaskutil "github.com/pingcap/tidb/pkg/util/disttask"
)

func mdlInstanceID(info *infosync.ServerInfo) string {
	instance := disttaskutil.GenerateExecID(info)
	if info.LocalTiKVAddr == "" {
		return instance
	}
	// Fused Go and Rust share a SQL address but hold separate transactions.
	// Their distinct status ports identify both MDL participants while the
	// existing start-time check still removes old registrations after restart.
	return fmt.Sprintf("%s/%d", instance, info.StatusPort)
}
