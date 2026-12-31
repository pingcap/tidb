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
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/importinto"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/mock"
	semv1 "github.com/pingcap/tidb/pkg/util/sem"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
	"github.com/stretchr/testify/require"
	tikvutil "github.com/tikv/client-go/v2/util"
)

var (
	semTestPatternFnsFac = func(sqlRules ...string) map[string][2]func(t *testing.T, tk *testkit.TestKit) {
		return map[string][2]func(t *testing.T, tk *testkit.TestKit){
			"v1": {
				func(t *testing.T, tk *testkit.TestKit) { semv1.Enable() },
				func(t *testing.T, tk *testkit.TestKit) { semv1.Disable() },
			},
			"v2": {
				func(t *testing.T, tk *testkit.TestKit) {
					t.Helper()
					// in SEM V1, "import_with_external_id", "import_from_local" are forbidden
					// completely, but in SEM V2, it's taken as restricted SQL, which
					// requires RESTRICTED_SQL_ADMIN privilege, when SEM enabled, root
					// doesn't have this privilege by default.
					// we must add this Auth as default testkit session doesn't have user
					// info.
					require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))

					require.NoError(t, semv2.EnableBy(&semv2.Config{TiDBVersion: "v0.0.0",
						RestrictedSQL: semv2.SQLRestriction{Rule: sqlRules}}))
				},
				func(t *testing.T, tk *testkit.TestKit) { semv2.Disable() },
			},
		}
	}
	semTestPatternFns = semTestPatternFnsFac("import_from_local", "import_with_external_id")
)

func TestSecurityEnhancedMode(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create table test.t (id int);")
	for i, fns := range semTestPatternFns {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			fns[0](t, tk)
			t.Cleanup(func() {
				fns[1](t, tk)
			})

			// SEM v1 and the SEM v2 import_from_local rule restrict server-side files.
			tk.MustMatchErrMsg("IMPORT INTO test.t FROM '/file.csv'", `(?i).*Feature 'IMPORT INTO .*from.*' is not supported when security enhanced mode is enabled`)
			require.ErrorIs(t, tk.ExecToErr("EXPLAIN EXPLORE REPLAYER 'replayer.zip'"), plannererrors.ErrNotSupportedWithSem)
		})
	}

	for name, restriction := range map[string]semv2.VariableRestriction{
		"hidden":    {Name: vardef.TiDBEnableAutoAnalyze, Hidden: true},
		"read-only": {Name: vardef.TiDBEnableAutoAnalyze, Readonly: true},
	} {
		t.Run("replayer with "+name+" auto-analyze", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
			require.NoError(t, semv2.EnableBy(&semv2.Config{
				TiDBVersion:         "v0.0.0",
				RestrictedVariables: []semv2.VariableRestriction{restriction},
			}))
			t.Cleanup(semv2.Disable)
			tk.MustContainErrMsg("EXPLAIN EXPLORE REPLAYER 'replayer.zip'", "RESTRICTED_VARIABLES_ADMIN")
		})
	}
}

func TestImportCredentialsFilePrivilege(t *testing.T) {
	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	admin.MustExec("create table test.t (id int)")
	admin.MustExec("create user 'loader'@'localhost'")
	admin.MustExec("grant select, insert, update, delete, alter on test.t to 'loader'@'localhost'")
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "loader", Hostname: "localhost"}, nil, nil, nil))

	// Compile only, so accepted statements never open a file or connect to storage.
	compile := func(sql string) error {
		node, err := parser.New().ParseOneStmt(sql, "", "")
		if err != nil {
			return err
		}
		compiler := executor.Compiler{Ctx: tk.Session()}
		_, err = compiler.Compile(context.Background(), node)
		return err
	}
	const source = "gs://bucket/data.csv?credentials-file=private-credentials.json"
	statements := []string{
		"LOAD DATA INFILE '" + source + "' INTO TABLE test.t",
		"IMPORT INTO test.t FROM 'gcs://bucket/data.csv?%43redentials_File=private-credentials.json'",
		"IMPORT INTO test.t FROM 'gs://bucket/data.csv' WITH cloud_storage_uri='" + source + "'",
		"IMPORT INTO test.t FROM 'gs://bucket/data.csv?credentials-file=&CREDENTIALS_FILE=private-credentials.json'",
	}
	require.NoError(t, compile("LOAD DATA LOCAL INFILE '"+source+"' INTO TABLE test.t"))
	require.NoError(t, compile("LOAD DATA INFILE 'gs://bucket/data.csv' INTO TABLE test.t"))
	require.NoError(t, compile("IMPORT INTO test.t FROM 'gs://bucket/data.csv?credentials-file=' WITH cloud_storage_uri='gcs://sort'"))
	require.NoError(t, compile("IMPORT INTO test.t FROM 's3://bucket/data.csv?credentials-file=ignored'"))

	checkUnusedLoadDataOption := func(t *testing.T) {
		t.Helper()
		const option = " INTO TABLE test.t WITH cloud_storage_uri='" + source + "'"
		require.NoError(t, compile("LOAD DATA INFILE 'gs://bucket/data.csv'"+option))
		require.NoError(t, compile("LOAD DATA LOCAL INFILE 'data.csv'"+option))
	}

	grantFile := func(t *testing.T) {
		t.Helper()
		admin := testkit.NewTestKitWithSession(t, store, admin.Session())
		admin.MustExec("grant file on *.* to 'loader'@'localhost'")
		t.Cleanup(func() { admin.MustExec("revoke file on *.* from 'loader'@'localhost'") })
	}
	for _, mode := range []string{"disabled", "v2"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "v2" {
				// The import_from_local rule only considers the data source.
				require.NoError(t, semv2.EnableBy(&semv2.Config{
					TiDBVersion:   "v0.0.0",
					RestrictedSQL: semv2.SQLRestriction{Rule: []string{"import_from_local"}},
				}))
				t.Cleanup(semv2.Disable)
			}
			checkUnusedLoadDataOption(t)
			for _, sql := range statements {
				err := compile(sql)
				require.ErrorIs(t, err, plannererrors.ErrSpecificAccessDenied, sql)
				require.ErrorContains(t, err, "FILE")
				require.NotContains(t, err.Error(), "private-credentials.json")
			}
			grantFile(t)
			for _, sql := range statements {
				require.NoError(t, compile(sql), sql)
			}
		})
	}
	t.Run("v1", func(t *testing.T) {
		grantFile(t)
		semv1.Enable()
		t.Cleanup(semv1.Disable)
		checkUnusedLoadDataOption(t)
		require.ErrorContains(t, compile("IMPORT INTO test.t FROM '/file.csv'"), "IMPORT INTO from server disk")
		for _, sql := range statements {
			err := compile(sql)
			require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem, sql)
			require.ErrorContains(t, err, "with credentials-file", sql)
			require.NotContains(t, err.Error(), "private-credentials.json")
		}
	})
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
			require.ErrorIs(t, tk.QueryToErr(sql), exeerrors.ErrUnknownOption, objstore.RedactURL(uri))
		} else {
			err := tk.ExecToErr(sql)
			require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidURI, objstore.RedactURL(uri))
			require.ErrorContains(t, err, vardef.TiDBCloudStorageAllowedEndpoints)
			require.NotContains(t, err.Error(), "secret-value")
		}
	}
	const source = "s3://bucket/data.csv?access-key=ak&secret-access-key=secret-value&endpoint="
	const custom = "https://bucket.region.example.com"
	admin := testkit.NewTestKit(t, store)
	for _, version := range []string{"disabled", "v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			if fns, ok := semTestPatternFns[version]; ok {
				fns[0](t, tk)
				t.Cleanup(func() { fns[1](t, tk) })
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
			if kerneltype.IsClassic() || version == "disabled" {
				err := tk.QueryToErr("IMPORT INTO test.t FROM 'gs://bucket/data.csv' WITH cloud_storage_uri='azblob://sort?account-name=invalid_name&sas-token=secret-value'")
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
					require.ErrorContains(t, err, vardef.TiDBCloudStorageAllowedEndpoints)
				}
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

func TestClassicS3ExternalID(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("only for classic")
	}
	store := testkit.CreateMockStore(t)
	outerTK := testkit.NewTestKit(t, store)
	outerTK.MustExec("create table test.t (id int);")

	bak := config.GetGlobalKeyspaceName()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "aaa"
	})
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = bak
		})
	})

	t.Run("SEM enabled, explicit external ID is allowed, and we don't change it", func(t *testing.T) {
		for i, fns := range semTestPatternFnsFac() {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				fns[0](t, tk)
				t.Cleanup(func() {
					fns[1](t, tk)
				})
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/importer/NewImportPlan", func(plan *plannercore.ImportInto) {
					u, err := url.Parse(plan.Path)
					require.NoError(t, err)
					require.Contains(t, u.Query(), s3like.S3ExternalID)
					require.Equal(t, "allowed", u.Query().Get(s3like.S3ExternalID))
					panic("FAIL IT, AS WE CANNOT RUN IT HERE")
				})
				tk.MustExec("IMPORT INTO test.t FROM 's3://bucket?EXTERNAL-ID=allowed'")
				tk.MustQuery("select * from test.t").Check(testkit.Rows())
			})
		}
	})

	t.Run("SEM disabled, explicit external ID is also allowed, and we don't change it", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/importer/NewImportPlan", func(plan *plannercore.ImportInto) {
			u, err := url.Parse(plan.Path)
			require.NoError(t, err)
			require.Contains(t, u.Query(), s3like.S3ExternalID)
			require.Equal(t, "allowed", u.Query().Get(s3like.S3ExternalID))
			panic("FAIL IT, AS WE CANNOT RUN IT HERE")
		})
		tk.MustExec("IMPORT INTO test.t FROM 's3://bucket?EXTERNAL-ID=allowed'")
		tk.MustQuery("select * from test.t").Check(testkit.Rows())
	})
}

func TestNextGenS3ExternalID(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen")
	}
	originalMode := deploymode.Get()
	require.NoError(t, deploymode.Set(deploymode.Premium))
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})
	store := testkit.CreateMockStore(t)
	outerTK := testkit.NewTestKit(t, store)
	outerTK.MustExec("create table test.t (id int);")

	t.Run("SEM enabled, forbid set external ID for S3 like store", func(t *testing.T) {
		for i, fns := range semTestPatternFns {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				fns[0](t, tk)
				t.Cleanup(func() {
					fns[1](t, tk)
				})
				for _, schema := range []string{"s3", "oss"} {
					tk.MustMatchErrMsg(fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket?EXTERNAL-ID=abc'", schema), `(?i).*Feature 'IMPORT INTO .*external.*' is not supported when security enhanced mode is enabled`)
				}
			})
		}
	})

	t.Run("SEM enabled, require explicit auth for S3 like store", func(t *testing.T) {
		for i, fns := range semTestPatternFns {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				fns[0](t, tk)
				t.Cleanup(func() {
					fns[1](t, tk)
				})
				for _, schema := range []string{"s3", "oss"} {
					tk.MustMatchErrMsg(fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket'", schema), `(?i).*Feature 'IMPORT INTO .*without access key/secret access key or role ARN' is not supported when security enhanced mode is enabled`)
				}
			})
		}
	})

	t.Run("SEM enabled, set external ID to keyspace name", func(t *testing.T) {
		bak := config.GetGlobalKeyspaceName()
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = "aaa"
		})
		t.Cleanup(func() {
			config.UpdateGlobal(func(conf *config.Config) {
				conf.KeyspaceName = bak
			})
		})
		for i, fns := range semTestPatternFns {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				fns[0](t, tk)
				t.Cleanup(func() {
					fns[1](t, tk)
				})
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/importer/NewImportPlan", func(plan *plannercore.ImportInto) {
					u, err := url.Parse(plan.Path)
					require.NoError(t, err)
					require.Contains(t, u.Query(), s3like.S3ExternalID)
					require.Equal(t, "aaa", u.Query().Get(s3like.S3ExternalID))
					require.Equal(t, "s+k", u.Query().Get(s3like.S3SecretAccessKey))
					panic("FAIL IT, AS WE CANNOT RUN IT HERE")
				})
				for _, schema := range []string{"s3", "oss"} {
					err := tk.QueryToErr(fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket?access-key=ak&secret-access-key=s+k'", schema))
					require.ErrorContains(t, err, "FAIL IT, AS WE CANNOT RUN IT HERE")
				}
			})
		}
	})

	t.Run("SEM disabled, allow explicit S3 external id, should not change it", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)

		bak := config.GetGlobalKeyspaceName()
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = "aaa"
		})
		t.Cleanup(func() {
			config.UpdateGlobal(func(conf *config.Config) {
				conf.KeyspaceName = bak
			})
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/importer/NewImportPlan", func(plan *plannercore.ImportInto) {
			u, err := url.Parse(plan.Path)
			require.NoError(t, err)
			require.Contains(t, u.Query(), s3like.S3ExternalID)
			require.Equal(t, "allowed", u.Query().Get(s3like.S3ExternalID))
			panic("FAIL IT, AS WE CANNOT RUN IT HERE")
		})
		err := tk.QueryToErr("IMPORT INTO test.t FROM 's3://bucket?external-id=allowed'")
		require.ErrorContains(t, err, "FAIL IT, AS WE CANNOT RUN IT HERE")
	})

	t.Run("Starter SEM enabled, require and preserve explicit external ID", func(t *testing.T) {
		require.NoError(t, deploymode.Set(deploymode.Starter))
		bak := config.GetGlobalKeyspaceName()
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = "aaa"
		})
		t.Cleanup(func() {
			config.UpdateGlobal(func(conf *config.Config) {
				conf.KeyspaceName = bak
			})
			require.NoError(t, deploymode.Set(deploymode.Premium))
		})
		for i, fns := range semTestPatternFns {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				fns[0](t, tk)
				t.Cleanup(func() {
					fns[1](t, tk)
				})
				for _, schema := range []string{"s3", "oss"} {
					for _, query := range []string{
						"access-key=ak&secret-access-key=sk",
						"EXTERNAL_ID=&access-key=ak&secret-access-key=sk",
						"external-id=allowed&EXTERNAL_ID=&access-key=ak&secret-access-key=sk",
					} {
						tk.MustMatchErrMsg(
							fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket?%s'", schema, query),
							`(?i).*The URI of data source is invalid.*external ID is required for Starter deployments.*`)
					}
					tk.MustMatchErrMsg(
						fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket?external-id=allowed'", schema),
						`(?i).*Feature 'IMPORT INTO .*without access key/secret access key or role ARN' is not supported when security enhanced mode is enabled`)
				}
				for _, tc := range []struct {
					name  string
					param string
					value string
				}{
					{name: "canonical", param: "external-id", value: "allowed"},
					{name: "alias", param: "EXTERNAL_ID", value: "caller-provided"},
				} {
					t.Run(tc.name, func(t *testing.T) {
						testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/importer/NewImportPlan", func(plan *plannercore.ImportInto) {
							u, err := url.Parse(plan.Path)
							require.NoError(t, err)
							require.Equal(t, []string{tc.value}, u.Query()[tc.param])
							panic("FAIL IT, AS WE CANNOT RUN IT HERE")
						})
						for _, schema := range []string{"s3", "oss"} {
							err := tk.QueryToErr(fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket?%s=%s&access-key=ak&secret-access-key=sk'", schema, tc.param, tc.value))
							require.ErrorContains(t, err, "FAIL IT, AS WE CANNOT RUN IT HERE")
						}
					})
				}
			})
		}
	})

	t.Run("Starter SEM disabled, external ID remains optional", func(t *testing.T) {
		require.NoError(t, deploymode.Set(deploymode.Starter))
		t.Cleanup(func() {
			require.NoError(t, deploymode.Set(deploymode.Premium))
		})
		tk := testkit.NewTestKit(t, store)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/importer/NewImportPlan", func(plan *plannercore.ImportInto) {
			u, err := url.Parse(plan.Path)
			require.NoError(t, err)
			require.NotContains(t, u.Query(), s3like.S3ExternalID)
			panic("FAIL IT, AS WE CANNOT RUN IT HERE")
		})
		err := tk.QueryToErr("IMPORT INTO test.t FROM 's3://bucket'")
		require.ErrorContains(t, err, "FAIL IT, AS WE CANNOT RUN IT HERE")
	})
}

func TestNextGenUnsupportedLocalSortAndOptions(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen")
	}
	store := testkit.CreateMockStore(t)
	outerTK := testkit.NewTestKit(t, store)
	outerTK.MustExec("create table test.t (id int);")
	for i, fns := range semTestPatternFns {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			testNextGenUnsupportedLocalSortAndOptions(t, store, func(t *testing.T, tk *testkit.TestKit) {
				fns[0](t, tk)
				t.Cleanup(func() {
					fns[1](t, tk)
				})
			})
		})
	}
}

func TestCancelImportJobWithoutDXFTask(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("import job and dxf task is submitted together in classic, no such case")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	ctx := tikvutil.WithInternalSourceType(context.Background(), kv.InternalDistTask)
	manager, err := storage.GetTaskManager()
	require.NoError(t, err)
	require.NoError(t, manager.InitMeta(ctx, ":4000", ""))

	assertNoDXFTask := func(jobID int64) {
		taskKey := importinto.TaskKey(jobID)
		tk.MustQuery("select count(1) from mysql.tidb_global_task where task_key = ?", taskKey).
			Check(testkit.Rows("0"))
		tk.MustQuery("select count(1) from mysql.tidb_global_task_history where task_key = ?", taskKey).
			Check(testkit.Rows("0"))
	}

	jobID, err := importer.CreateJob(ctx, tk.Session().GetSQLExecutor(), "test", "t", 1,
		tk.Session().GetSessionVars().User.String(), "", &importer.ImportParameters{
			Format: importer.DataFormatCSV,
		}, 0)
	require.NoError(t, err)
	assertNoDXFTask(jobID)

	tk.MustExec(fmt.Sprintf("cancel import job %d", jobID))
	tk.MustQuery("select status, error_message from mysql.tidb_import_jobs where id = ?", jobID).
		Check(testkit.Rows("cancelled cancelled by user"))
	assertNoDXFTask(jobID)

	backgroundJobID, err := importer.CreateJob(ctx, tk.Session().GetSQLExecutor(), "test", "t", 1,
		tk.Session().GetSessionVars().User.String(), "", &importer.ImportParameters{
			Format: importer.DataFormatCSV,
		}, 0)
	require.NoError(t, err)
	assertNoDXFTask(backgroundJobID)

	// The KILL path enters the helper with a fresh background context.
	require.NoError(t, executor.CancelAndWaitImportJobForTest(context.Background(), backgroundJobID))
	tk.MustQuery("select status, error_message from mysql.tidb_import_jobs where id = ?", backgroundJobID).
		Check(testkit.Rows("cancelled cancelled by user"))
	assertNoDXFTask(backgroundJobID)

	err = tk.ExecToErr(fmt.Sprintf("cancel import job %d", jobID))
	require.ErrorIs(t, err, exeerrors.ErrLoadDataInvalidOperation)
	require.ErrorContains(t, err, "The current job status cannot perform the operation. CANCEL")
	tk.MustQuery("select status, error_message from mysql.tidb_import_jobs where id = ?", jobID).
		Check(testkit.Rows("cancelled cancelled by user"))
	assertNoDXFTask(jobID)

	runningJobID, err := importer.CreateJob(ctx, tk.Session().GetSQLExecutor(), "test", "t", 1,
		tk.Session().GetSessionVars().User.String(), "", &importer.ImportParameters{
			Format: importer.DataFormatCSV,
		}, 0)
	require.NoError(t, err)
	require.NoError(t, importer.StartJob(ctx, tk.Session().GetSQLExecutor(), runningJobID, importer.JobStepImporting))
	assertNoDXFTask(runningJobID)

	err = tk.ExecToErr(fmt.Sprintf("cancel import job %d", runningJobID))
	require.ErrorContains(t, err, "job state changed during cancel, please try again later")
	tk.MustQuery("select status, step from mysql.tidb_import_jobs where id = ?", runningJobID).
		Check(testkit.Rows("running importing"))
	assertNoDXFTask(runningJobID)
}

func testNextGenUnsupportedLocalSortAndOptions(t *testing.T, store kv.Storage, initFn func(t *testing.T, tk *testkit.TestKit)) {
	t.Run("import from select", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		initFn(t, tk)
		err := tk.ExecToErr("IMPORT INTO test.t FROM select 1")
		require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
		require.ErrorContains(t, err, "IMPORT INTO from select")
	})

	t.Run("local sort", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		initFn(t, tk)
		err := tk.QueryToErr("IMPORT INTO test.t FROM 's3://bucket/*.csv?access-key=ak&secret-access-key=sk'")
		require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
		require.ErrorContains(t, err, "IMPORT INTO with local sort")
	})

	t.Run("unsupported options", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		initFn(t, tk)
		bak := variable.ValidateCloudStorageURI
		variable.ValidateCloudStorageURI = func(ctx context.Context, uri string) error {
			return nil
		}
		t.Cleanup(func() {
			variable.ValidateCloudStorageURI = bak
		})
		tk.MustExec("set global tidb_cloud_storage_uri='s3://bucket/tmp'")
		t.Cleanup(func() {
			tk.MustExec("set global tidb_cloud_storage_uri=''")
		})
		for _, option := range []string{
			"disk_quota",
			"max_write_speed",
			"cloud_storage_uri",
			"thread",
			"__max_engine_size",
			"checksum_table",
			"record_errors",
		} {
			err := tk.QueryToErr(fmt.Sprintf("IMPORT INTO test.t FROM 's3://bucket/*.csv?access-key=ak&secret-access-key=sk' with %s='1'", option))
			require.ErrorIs(t, err, exeerrors.ErrLoadDataUnsupportedOption)
			require.ErrorContains(t, err, option)
		}
		for _, option := range []string{
			"__force_merge_step",
			"__manual_recovery",
		} {
			err := tk.QueryToErr(fmt.Sprintf("IMPORT INTO test.t FROM 's3://bucket/*.csv?access-key=ak&secret-access-key=sk' with %s", option))
			require.ErrorIs(t, err, exeerrors.ErrLoadDataUnsupportedOption)
			require.ErrorContains(t, err, option)
		}
	})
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

// maintenanceImportOpenSpy observes child side effects at the import admission boundary.
type maintenanceImportOpenSpy struct {
	exec.BaseExecutor
	opened bool
}

func (s *maintenanceImportOpenSpy) Open(context.Context) error {
	s.opened = true
	return nil
}

func TestMaintenanceMode(t *testing.T) {
	const ddlUnavailableMessage = "[executor:8277]During the maintenance window, DDL is currently unavailable. It will be available after maintenance finishes"
	const importUnavailableMessage = "[executor:8277]During the maintenance window, IMPORT INTO is currently unavailable. It will be available after maintenance finishes"
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MaintenanceMode = true
	})
	// Startup's restricted DDL must work even when user job admission is disabled.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	if kerneltype.IsClassic() {
		// Bypass config validation to verify the runtime guards are NextGen-only.
		tk.MustExec("create table maintenance_classic (a int)")
		tk.MustExec("alter table maintenance_classic add column b int")
		tk.MustExec("drop table maintenance_classic")
		sctx := mock.NewContext()
		child := &maintenanceImportOpenSpy{BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0)}
		importExec := &executor.ImportIntoExec{BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, child)}
		require.NoError(t, importExec.Open(context.Background()))
		require.True(t, child.opened)
		return
	}
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
	for _, sql := range []string{
		"create table test.starter_target (a int)",
		"create table test.starter_source (a int)",
		"alter table test.starter_source add column upgrade_column int",
		"alter table test.starter_source drop column upgrade_column",
	} {
		rs, err := tk.Session().ExecuteInternal(ctx, sql)
		require.NoError(t, err)
		require.Nil(t, rs)
	}

	t.Run("user DDL", func(t *testing.T) {
		for _, sql := range []string{
			"create table starter_rejected (a int)",
			"alter table starter_target add column b int",
			"alter table starter_target add column b int, add column c int",
			"drop table starter_target",
			"create database starter_rejected_db",
			"create global temporary table starter_global_temp (a int) on commit delete rows",
		} {
			require.ErrorContains(t, tk.ExecToErr(sql), ddlUnavailableMessage)
			tk.MustGetErrCode(sql, 8277)
		}
		require.ErrorContains(t, tk.ExecToErr("explain analyze alter table starter_target add column b int"), ddlUnavailableMessage)
		tk.MustQuery("show tables like 'starter_rejected'").Check(testkit.Rows())
		tk.MustQuery("select count(*) from information_schema.columns where table_schema = 'test' and table_name = 'starter_target'").Check(testkit.Rows("1"))
		tk.MustExec("prepare starter_ddl from 'create table starter_prepared (a int)'")
		require.ErrorContains(t, tk.ExecToErr("execute starter_ddl"), ddlUnavailableMessage)
		tk.MustExec("deallocate prepare starter_ddl")
		id, _, _, err := tk.Session().PrepareStmt("create table starter_binary_prepared (a int)")
		require.NoError(t, err)
		_, err = tk.Session().ExecutePreparedStmt(context.Background(), id, nil)
		require.ErrorContains(t, err, ddlUnavailableMessage)
		require.NoError(t, tk.Session().DropPreparedStmt(id))
		tk.MustQuery("show tables like 'starter_prepared'").Check(testkit.Rows())
		tk.MustQuery("show tables like 'starter_binary_prepared'").Check(testkit.Rows())
	})

	t.Run("local temporary DDL and DML", func(t *testing.T) {
		tk.MustExec("create temporary table starter_temp (a int)")
		tk.MustExec("insert into starter_temp values (1)")
		tk.MustQuery("select * from starter_temp").Check(testkit.Rows("1"))
		tk.MustExec("drop temporary table starter_temp")
		tk.MustExec("insert into starter_source values (1)")
		tk.MustExec("update starter_source set a = 2")
		tk.MustQuery("select * from starter_source").Check(testkit.Rows("2"))
		tk.MustExec("delete from starter_source")
	})

	for _, closeSession := range []bool{false, true} {
		t.Run(fmt.Sprintf("release existing table locks/close=%t", closeSession), func(t *testing.T) {
			t.Cleanup(config.RestoreFunc())
			config.UpdateGlobal(func(conf *config.Config) {
				conf.EnableTableLock = true
				conf.DelayCleanTableLock = 0
				conf.MaintenanceMode = false
			})
			lockTK := testkit.NewTestKit(t, store)
			closed := false
			t.Cleanup(func() {
				config.UpdateGlobal(func(conf *config.Config) {
					conf.MaintenanceMode = false
				})
				if !closed {
					lockTK.Session().Close()
				}
			})
			lockTK.MustExec("use test")
			lockTK.MustExec("lock tables starter_target write")
			require.Len(t, lockTK.Session().GetAllTableLocks(), 1)
			require.ErrorContains(t, tk.ExecToErr("insert into starter_target values (1)"), "Table 'starter_target' was locked")
			config.UpdateGlobal(func(conf *config.Config) {
				conf.MaintenanceMode = true
			})
			require.ErrorContains(t, lockTK.ExecToErr("lock tables starter_source write"), ddlUnavailableMessage)
			require.Len(t, lockTK.Session().GetAllTableLocks(), 1)
			if closeSession {
				lockTK.Session().Close()
				closed = true
			} else {
				lockTK.MustExec("unlock tables")
			}
			require.Empty(t, lockTK.Session().GetAllTableLocks())
			tk.MustExec("insert into starter_target values (1)")
			tk.MustExec("delete from starter_target")
		})
	}

	t.Run("rejected table lock preserves session state", func(t *testing.T) {
		t.Cleanup(config.RestoreFunc())
		config.UpdateGlobal(func(conf *config.Config) {
			conf.EnableTableLock = true
		})
		lockTK := testkit.NewTestKit(t, store)
		lockTK.MustExec("use test")
		require.ErrorContains(t, lockTK.ExecToErr("lock tables starter_target write"), ddlUnavailableMessage)
		require.Empty(t, lockTK.Session().GetAllTableLocks())
		lockTK.MustExec("create temporary table starter_lock_temp (a int)")
		lockTK.MustExec("insert into starter_lock_temp values (1)")
		lockTK.MustQuery("select * from starter_lock_temp").Check(testkit.Rows("1"))
		lockTK.MustExec("drop temporary table starter_lock_temp")
		lockTK.MustExec("unlock tables")
	})

	t.Run("IMPORT INTO", func(t *testing.T) {
		for _, sql := range []string{
			"import into starter_target from 's3://bucket/disabled.csv'",
			"import into starter_target from 's3://bucket/disabled.csv' with detached",
		} {
			require.ErrorContains(t, tk.ExecToErr(sql), importUnavailableMessage)
			tk.MustGetErrCode(sql, 8277)
		}
		tk.MustQuery("show import jobs").Check(testkit.Rows())
		tk.MustQuery("select count(*) from mysql.tidb_global_task").Check(testkit.Rows("0"))
		tk.MustQuery("select count(*) from mysql.tidb_global_task_history").Check(testkit.Rows("0"))
	})

	t.Run("import admission precedes child Open", func(t *testing.T) {
		sctx := mock.NewContext()
		child := &maintenanceImportOpenSpy{BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0)}
		importExec := &executor.ImportIntoExec{BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, child)}
		require.ErrorContains(t, importExec.Open(context.Background()), importUnavailableMessage)
		require.False(t, child.opened)
		sctx.GetSessionVars().InRestrictedSQL = true
		require.NoError(t, importExec.Open(context.Background()))
		require.True(t, child.opened)
	})

	config.UpdateGlobal(func(conf *config.Config) {
		conf.MaintenanceMode = false
	})
	tk.MustExec("create table starter_enabled (a int)")
	tk.MustExec("alter table starter_enabled add column b int")
	tk.MustExec("drop table starter_enabled")
}
