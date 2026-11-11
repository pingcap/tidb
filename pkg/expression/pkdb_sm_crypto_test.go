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

package expression

import (
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestEncryptionSelfCheckDisabledWithoutLibraries(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = ""
		cfg.Security.SMCrypto.FisecCryptoCard.SDFLibraryPath = "/missing/libsgd.so"
	})
	ctx := mock.NewContext()
	f, err := funcs[ast.EncryptionSelfCheck].getFunction(ctx, nil)
	require.NoError(t, err)
	datum, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, "SM crypto is disabled", datum.GetString())
}

func TestEncryptionSelfCheckSoftware(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.SMCrypto.Backend = config.SMCryptoBackendSoftware
	})
	ctx := mock.NewContext()
	f, err := funcs[ast.EncryptionSelfCheck].getFunction(ctx, nil)
	require.NoError(t, err)
	datum, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, "SM crypto self test skipped for the software backend", datum.GetString())
}
