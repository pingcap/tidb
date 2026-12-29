// Copyright 2023 PingCAP, Inc.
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

package executor_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/sem"
	"github.com/stretchr/testify/require"
)

func TestSecurityEnhancedMode(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	sem.Enable()
	defer sem.Disable()
	tk.MustExec("create table test.t (id int);")

	// When SEM is enabled these features are restricted to all users
	// regardless of what privileges they have available.
	tk.MustGetErrMsg("IMPORT INTO test.t FROM '/file.csv'", "[planner:8132]Feature 'IMPORT INTO from server disk' is not supported when security enhanced mode is enabled")
}

func TestImportIntoEndpointDomains(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create table test.t (id int)")
	// An unknown option stops accepted sources before any storage access.
	checkSource := func(t *testing.T, uri string, allowed bool) {
		t.Helper()
		sql := "IMPORT INTO test.t FROM '" + uri + "' WITH unknown_option=1"
		if allowed {
			require.ErrorIs(t, tk.QueryToErr(sql), exeerrors.ErrUnknownOption, storage.RedactURL(uri))
		} else {
			err := tk.ExecToErr(sql)
			require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidURI, storage.RedactURL(uri))
			require.ErrorContains(t, err, variable.TiDBCloudStorageAllowedEndpoints)
			require.NotContains(t, err.Error(), "secret-value")
		}
	}
	const source = "s3://bucket/data.csv?access-key=ak&secret-access-key=secret-value&endpoint="
	const custom = "https://bucket.region.example.com"
	admin := testkit.NewTestKit(t, store)
	for _, version := range []string{"disabled", "v1"} {
		t.Run(version, func(t *testing.T) {
			if version == "v1" {
				sem.Enable()
				t.Cleanup(sem.Disable)
			}
			checkSource(t, "gs://bucket/data.csv", true)
			checkSource(t, source, true)
			for _, scheme := range []string{"azure", "azblob"} {
				checkSource(t, scheme+"://bucket/data.csv?account-name=account123&sas-token=secret-value", true)
				checkSource(t, scheme+"://bucket/data.csv?account-name=invalid_name&sas-token=secret-value", false)
			}
			err := tk.ExecToErr("IMPORT INTO test.t FROM 's3://bucket/%zz?secret-access-key=secret-value'")
			require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidURI)
			require.NotContains(t, err.Error(), "secret-value")
			const malformed = "gs://bucket/data.csv?region=%zz&secret-access-key=secret-value"
			t.Run("malformed source query", func(t *testing.T) {
				err := tk.ExecToErr("IMPORT INTO test.t FROM '" + malformed + "'")
				require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidURI)
				require.NotContains(t, err.Error(), "secret-value")
			})
			checkSource(t, source+"https://storage.googleapis.com", true)
			checkSource(t, source+"https://oss-cn-hangzhou.aliyuncs.com", true)
			checkSource(t, source+"http%3A%2F%2FSTORAGE.GOOGLEAPIS.COM%3A8080%2F", true)
			for _, endpoint := range []string{
				"https://s3.us-east-1.amazonaws.com", "https://s3.cn-north-1.amazonaws.com.cn",
				"https://account.blob.core.windows.net", "https://ks3-cn-beijing.ksyuncs.com",
				"https://tos-cn-beijing.ivolces.com", "https://tos-cn-shanghai.volces.com",
				"https://cos.ap-beijing.myqcloud.com", "https://cos.ap-beijing.tencentcos.cn",
				"https://obs.ap-southeast-1.myhuaweicloud.com", "https://obs.cn-north-1.myhwclouds.com",
				"https://s3.bj.bcebos.com", "https://tos-s3-ap-southeast-1.bytepluses.com",
				custom, "http://127.0.0.1", "http://[::1]", "https://aliyuncs.com",
				"https://storage.googleapis.com.example.org", "https://oss-cn-hangzhou.aliyuncs.com.example.org",
				"https://storage.googleapis.com@other.example.org", "https://other.example.org/storage.googleapis.com",
				"https://storage.googleapis.com&ENDPOINT=http://localhost",
				"https://storage.googleapis.com&endpoint=http://localhost", "https://%25zz",
				"https://user:secret-value@storage.googleapis.com", "file://storage.googleapis.com",
			} {
				checkSource(t, source+endpoint, false)
			}
			checkSource(t, "gs://bucket/data.csv?endpoint=https://storage.googleapis.com", false)
			checkSource(t, "oss://bucket/data.csv?endpoint=https://oss-cn-hangzhou.aliyuncs.com", false)
			checkSource(t, "gcs://bucket/data.csv?EndPoint="+custom, false)
			checkSource(t, "azblob://bucket/data.csv?%65ndpoint="+custom, false)
			err = tk.QueryToErr("IMPORT INTO test.t FROM 'gs://bucket/data.csv' WITH cloud_storage_uri='azblob://sort?account-name=invalid_name&sas-token=secret-value'")
			require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidURI)
			require.NotContains(t, err.Error(), "secret-value")
			t.Run("malformed sort query", func(t *testing.T) {
				err := tk.QueryToErr("IMPORT INTO test.t FROM 'gs://bucket/data.csv' WITH cloud_storage_uri='" + malformed + "'")
				require.ErrorIs(t, err, exeerrors.ErrInvalidOptionVal)
				require.NotContains(t, err.Error(), "secret-value")
			})
			for _, endpoint := range []string{custom, "https://s3.amazonaws.com"} {
				err = tk.QueryToErr("IMPORT INTO test.t FROM 'gs://bucket/data.csv' WITH cloud_storage_uri='s3://sort?endpoint=" + endpoint + "'")
				require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidURI)
				require.ErrorContains(t, err, variable.TiDBCloudStorageAllowedEndpoints)
			}
			admin.MustExec("set global tidb_cloud_storage_allowed_endpoints = '*.internal.example, *.Example.COM'")
			t.Cleanup(func() { admin.MustExec("set global tidb_cloud_storage_allowed_endpoints = default") })
			checkSource(t, source+custom, true)
			checkSource(t, source+"https://storage.internal.example:8443", true)
			checkSource(t, source+"https://storage.googleapis.com", true)
			checkSource(t, source+"https://s3.amazonaws.com", false)
			checkSource(t, "gs://bucket/data.csv?endpoint="+custom, true)
			checkSource(t, source+"https://example.com", false)
			checkSource(t, source+"https://notexample.com", false)
			checkSource(t, source+"https://storage.example.com.other.org", false)
			checkSource(t, source+custom+"&ENDPOINT=http://localhost", false)
			if version == "disabled" {
				// A later invalid option stops execution before storage access.
				err := tk.QueryToErr("IMPORT INTO test.t FROM 'gs://bucket/data.csv' WITH cloud_storage_uri='s3://sort?endpoint=" + custom + "', __max_engine_size='invalid'")
				require.ErrorIs(t, err, exeerrors.ErrInvalidOptionVal)
				require.ErrorContains(t, err, "__max_engine_size")
				tk.MustQuery("select @@global.tidb_cloud_storage_allowed_endpoints").Check(testkit.Rows("*.internal.example,*.example.com"))
				require.ErrorIs(t, admin.ExecToErr("set global tidb_cloud_storage_allowed_endpoints = '*,bad..example'"), variable.ErrWrongValueForVar)
				checkSource(t, source+custom, true)
				admin.MustExec("set global tidb_cloud_storage_allowed_endpoints = '127.0.0.1,::1'")
				checkSource(t, source+"http://127.0.0.1:9000", true)
				checkSource(t, source+"http://127.0.0.2:9000", false)
				checkSource(t, source+"http://[::1]:9000", true)
				checkSource(t, source+"http://[::2]:9000", false)
				admin.MustExec("set global tidb_cloud_storage_allowed_endpoints = ''")
				checkSource(t, source+"http://127.0.0.1:9000", false)
			}
			admin.MustExec("set global tidb_cloud_storage_allowed_endpoints = 'db-tc'")
			checkSource(t, source+"http://DB-TC:9000", true)
			checkSource(t, source+"http://other.db-tc:9000", false)
			checkSource(t, source+"http://db-tc.default.svc.cluster.local:9000", false)
			admin.MustExec("set global tidb_cloud_storage_allowed_endpoints = '*'")
			checkSource(t, source+custom, true)
			checkSource(t, source+"http://localhost:9000", true)
			checkSource(t, source+"http://127.0.0.1:9000", true)
			checkSource(t, source+"https://user:secret-value@storage.example.org", false)
			checkSource(t, source+"file://storage.example.org", false)
			checkSource(t, "azblob://bucket/data.csv?account-name=invalid_name&sas-token=secret-value", false)
		})
	}
}

func TestImportIntoValidateColAssignmentsWithEncodeCtx(t *testing.T) {
	cases := []struct {
		exprs []string
		error string
	}{
		{
			exprs: []string{"'x'", "1+@1", "concat('hello', 'world')", "getvar('var1')", "uncompress(compress(@raw))"},
		},
		{
			exprs: []string{"setvar('a', 'b')"},
			error: "FUNCTION setvar is not supported in IMPORT INTO column assignment, index 0",
		},
		{
			exprs: []string{"current_user()"},
			error: "FUNCTION current_user is not supported in IMPORT INTO column assignment, index 0",
		},
		{
			exprs: []string{"current_role()"},
			error: "FUNCTION current_role is not supported in IMPORT INTO column assignment, index 0",
		},
		{
			exprs: []string{"connection_id()"},
			error: "FUNCTION connection_id is not supported in IMPORT INTO column assignment, index 0",
		},
		{
			exprs: []string{"1", "tidb_is_ddl_owner()"},
			error: "FUNCTION tidb_is_ddl_owner is not supported in IMPORT INTO column assignment, index 1",
		},
		{
			exprs: []string{"sleep(1)"},
			error: "FUNCTION sleep is not supported in IMPORT INTO column assignment, index 0",
		},
		{
			exprs: []string{"LAST_INSERT_ID()"},
			error: "FUNCTION last_insert_id is not supported in IMPORT INTO column assignment, index 0",
		},
	}

	for i, c := range cases {
		t.Run(fmt.Sprintf("case-%d-%s", i, strings.Join(c.exprs, ",")), func(t *testing.T) {
			assigns := make([]*ast.Assignment, 0, len(c.exprs))
			for _, exprStr := range c.exprs {
				stmt, err := parser.New().ParseOneStmt("select "+exprStr, "", "")
				require.NoError(t, err)
				expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
				assigns = append(assigns, &ast.Assignment{
					Expr: expr,
				})
			}

			err := executor.ValidateImportIntoColAssignmentsWithEncodeCtx(&importer.Plan{}, assigns)
			if c.error == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, c.error)
			}
		})
	}
}

func TestImportIntoReadOnlyEntry(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database ro_import")
	tk.MustExec("create table ro_import.t(a int)")
	tk.MustExec("alter database ro_import read only = 1")
	tk.MustGetErrCode("import into ro_import.t from ''", 3989)
	tk.MustGetErrCode("import into ro_import.t from select 1 with disable_precheck", 3989)
}
