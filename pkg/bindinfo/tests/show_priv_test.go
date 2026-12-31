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

package tests

import (
	"testing"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

// TestShowGlobalBindingsPrivilegeOnTableLoadError checks that SHOW GLOBAL
// BINDINGS does not leak a binding on a table the user has no SELECT
// privilege on when loading the table info fails.
func TestShowGlobalBindingsPrivilegeOnTableLoadError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("create database secret_db")
	root.MustExec("create table secret_db.t (a int, b int, key(a))")
	root.MustExec("create global binding for select * from secret_db.t where a = 1 " +
		"using select /*+ use_index(t, a) */ * from secret_db.t where a = 1")
	root.MustExec("create user low_priv")

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "low_priv", Hostname: "%"}, nil, nil, nil))

	// The user has no privilege on secret_db.t.
	require.Len(t, tk.MustQuery("show global bindings").Rows(), 0)

	// The table is not in the infoschema cache, and loading it fails.
	// The privilege check must still hide the binding.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/skipGet", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/mockLoadTableInfoError", "return(true)")
	rows := tk.MustQuery("show global bindings").Rows()
	require.Len(t, rows, 0)
}
