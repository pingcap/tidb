// Copyright 2026 PingCAP, Inc.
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

package keyspace

import (
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestIsUltraSingleKeyspaceGC(t *testing.T) {
	origin := config.GetGlobalConfig().KeyspaceName
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = origin
		})
	})

	tests := []struct {
		name         string
		keyspaceName string
		want         bool
	}{
		{"ultra magic keyspace runs full global GC", ultraKeyspaceName, true},
		{"null keyspace is not ultra", "", false},
		{"ordinary keyspace is not ultra", "tenant_a", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config.UpdateGlobal(func(conf *config.Config) {
				conf.KeyspaceName = tt.keyspaceName
			})
			require.Equal(t, tt.want, IsUltraSingleKeyspaceGC())
		})
	}
}
