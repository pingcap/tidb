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

//! Go `ddl/schema_version.go`: a job's next schema version and its diff.

use super::*;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// Go `jobCtx.setSchemaVersion(jobCtx, job)`: the next schema version,
/// generated under the DDL's schema version lock, which the job holds until
/// its step commits.
pub(super) fn set_schema_version(
    session: &crate::job_txn::StepSession,
    job_id: i64,
) -> Result<i64, DdlPlanError> {
    session
        .schema_ver
        .set_schema_version(job_id)
        .map_err(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)))
}

/// Go `updateSchemaVersion`: the job's next schema version
/// (`setSchemaVersion`), stamped on `diff` and stored (`SetSchemaDiff`).
pub(super) fn update_schema_version(
    meta: &JobMeta<'_, '_>,
    active: &mut ActiveDdlJob,
    mut diff: SchemaDiff,
) -> Result<(i64, SchemaDiff), DdlPlanError> {
    // Go `failpoint.InjectCall("beforeUpdateSchemaVersion", job, &err)`:
    // the callback reads the job and may set the error.
    let mut call = (active.job.clone(), None::<String>);
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", &mut call);
    if let Some(error) = call.1 {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)));
    }
    let meta_error = |error| job_meta_error(meta, error);
    let session = meta.inspect(|txn| txn.session()).map_err(meta_error)?;
    let schema_version = set_schema_version(&session, active.job.id)?;
    diff.version = schema_version;
    meta.set_schema_diff(&diff).map_err(meta_error)?;
    active.job.last_schema_version = schema_version;
    Ok((schema_version, diff))
}

/// Go `SetSchemaDiffForMultiInfos`: each extra table not already in the diff
/// becomes an affected option of its own schema.
pub(crate) fn set_schema_diff_for_multi_infos(diff: &mut SchemaDiff, infos: &[(i64, i64)]) {
    if infos.is_empty() {
        return;
    }
    let mut affected: Vec<AffectedOption> = diff.affected_options.iter_deref().map(|a| a.read().clone()).collect();
    let mut seen: Vec<i64> = std::iter::once(diff.table_id).chain(affected.iter().map(|a| a.table_id)).collect();
    for &(schema_id, table_id) in infos {
        if seen.contains(&table_id) {
            continue;
        }
        seen.push(table_id);
        affected.push(AffectedOption {
            schema_id,
            old_schema_id: schema_id,
            table_id,
            old_table_id: table_id,
            ..AffectedOption::default()
        });
    }
    diff.affected_options = GoSharedPointerSlice::from(affected);
}
