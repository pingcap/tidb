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
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestDisabledCryptoAlgorithmsRejectFunctions(t *testing.T) {
	defer config.RestoreFunc()()

	for _, function := range []string{ast.MD5, ast.SHA1, ast.VitessHash} {
		t.Run(function, func(t *testing.T) {
			config.UpdateGlobal(func(cfg *config.Config) {
				cfg.Security.DisableInsecureAlgorithms = true
			})
			ctx := createContext(t)
			_, err := funcs[function].getFunction(ctx, []Expression{NewOne()})
			require.Error(t, err)
			require.Contains(t, err.Error(), "security.disable-insecure-algorithms")
		})
	}
}

func TestDisabledAESECB(t *testing.T) {
	defer config.RestoreFunc()()

	ctx := createContext(t)
	require.NoError(t, ctx.GetSessionVars().SetSystemVar(variable.BlockEncryptionMode, "aes-128-ecb"))

	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Security.DisableInsecureAlgorithms = true
	})

	err := ctx.GetSessionVars().SetSystemVar(variable.BlockEncryptionMode, "aes-128-ecb")
	require.Error(t, err)

	args := []types.Datum{types.NewDatum("plaintext"), types.NewDatum("key")}
	_, err = funcs[ast.AesEncrypt].getFunction(ctx, datumsToConstants(args))
	require.Error(t, err)
	require.Contains(t, err.Error(), "security.disable-insecure-algorithms")
}

func TestSecureIntegerTidbShard(t *testing.T) {
	defer config.RestoreFunc()()
	ctx := createContext(t)
	var values [2]int64
	for i, enabled := range []bool{false, true} {
		config.UpdateGlobal(func(cfg *config.Config) { cfg.Security.DisableInsecureAlgorithms = enabled })
		fn, err := funcs[ast.TiDBShard].getFunction(ctx, []Expression{NewOne()})
		require.NoError(t, err)
		value, isNull, err := fn.evalInt(ctx, chunk.Row{})
		require.NoError(t, err)
		require.False(t, isNull)
		values[i] = value
	}
	require.NotEqual(t, values[0], values[1])
}
