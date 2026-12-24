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

	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sem"
	"github.com/stretchr/testify/require"
)

func TestSecurityEnhancedMode(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	sem.Enable()
	defer sem.Disable()
	tk.MustExec("create table test.t (id int);")

<<<<<<< HEAD
	// When SEM is enabled these features are restricted to all users
	// regardless of what privileges they have available.
	tk.MustGetErrMsg("IMPORT INTO test.t FROM '/file.csv'", "[planner:8132]Feature 'IMPORT INTO from server disk' is not supported when security enhanced mode is enabled")
=======
			// When SEM is enabled these features are restricted to all users
			// regardless of what privileges they have available.
			tk.MustMatchErrMsg("IMPORT INTO test.t FROM '/file.csv'", `(?i).*Feature 'IMPORT INTO .*from.*' is not supported when security enhanced mode is enabled`)
		})
	}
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
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/NewImportPlan", func(plan *plannercore.ImportInto) {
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
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/NewImportPlan", func(plan *plannercore.ImportInto) {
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
				for _, schema := range []string{"s3", "ks3", "oss", "tos"} {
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
				for _, schema := range []string{"s3", "ks3", "oss", "tos"} {
					tk.MustMatchErrMsg(fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket'", schema), `(?i).*Feature 'IMPORT INTO .*without access key/secret access key or role ARN' is not supported when security enhanced mode is enabled`)
				}
				tk.MustMatchErrMsg("IMPORT INTO test.t FROM 'tos://bucket?role-arn=arn'", `(?i).*Feature 'IMPORT INTO from TOS with role ARN' is not supported when security enhanced mode is enabled`)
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
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/NewImportPlan", func(plan *plannercore.ImportInto) {
					u, err := url.Parse(plan.Path)
					require.NoError(t, err)
					require.Contains(t, u.Query(), s3like.S3ExternalID)
					require.Equal(t, "aaa", u.Query().Get(s3like.S3ExternalID))
					require.Equal(t, "s+k", u.Query().Get(s3like.S3SecretAccessKey))
					if u.Scheme == "tos" {
						backend, err := objstore.ParseBackend(plan.Path, nil)
						require.NoError(t, err)
						s, err := objstore.New(context.Background(), backend, nil)
						require.NoError(t, err)
						s.Close()
					}
					panic("FAIL IT, AS WE CANNOT RUN IT HERE")
				})
				for _, schema := range []string{"s3", "ks3", "oss", "tos"} {
					err := tk.QueryToErr(fmt.Sprintf("IMPORT INTO test.t FROM '%s://bucket?region=cn-beijing&access-key=ak&secret-access-key=s+k'", schema))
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
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/NewImportPlan", func(plan *plannercore.ImportInto) {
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
				for _, schema := range []string{"s3", "ks3", "oss", "tos"} {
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
				tk.MustMatchErrMsg(
					"IMPORT INTO test.t FROM 'tos://bucket?external-id=allowed&role-arn=arn'",
					`(?i).*Feature 'IMPORT INTO from TOS with role ARN' is not supported when security enhanced mode is enabled`)
				for _, tc := range []struct {
					name  string
					param string
					value string
				}{
					{name: "canonical", param: "external-id", value: "allowed"},
					{name: "alias", param: "EXTERNAL_ID", value: "caller-provided"},
				} {
					t.Run(tc.name, func(t *testing.T) {
						testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/NewImportPlan", func(plan *plannercore.ImportInto) {
							u, err := url.Parse(plan.Path)
							require.NoError(t, err)
							require.Equal(t, []string{tc.value}, u.Query()[tc.param])
							panic("FAIL IT, AS WE CANNOT RUN IT HERE")
						})
						for _, schema := range []string{"s3", "ks3", "oss", "tos"} {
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
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/NewImportPlan", func(plan *plannercore.ImportInto) {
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
		taskKey := taskkey.ForJob(jobID)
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
	t.Run("import from select requires global sort", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		initFn(t, tk)
		err := tk.ExecToErr("IMPORT INTO test.t FROM select 1")
		require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
		require.ErrorContains(t, err, "IMPORT INTO with local sort")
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
>>>>>>> c7dce8a94f0 (executor, session: share an endpoint allowlist for IMPORT INTO and LOAD DATA (#75237))
}

func TestImportIntoValidateColAssignmentsWithEncodeCtx(t *testing.T) {
	cases := []struct {
		exprs []string
		error string
	}{
		{
			exprs: []string{"'x'", "1+@1", "concat('hello', 'world')", "getvar('var1')"},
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
