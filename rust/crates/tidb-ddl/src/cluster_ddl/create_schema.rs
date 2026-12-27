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

//! CREATE DATABASE as Go runs it: `executor.CreateSchemaWithInfo` queues a
//! job whose schema id `assignGIDsForJobs` draws, and the owner's
//! `onCreateSchema` publishes the database in one step.

use super::executor_alter::{Executor, ExecutorResult};
use super::*;
use crate::executor::ExecutorStore;
use crate::OnExist;
use tidb_infoschema::infoschema_errors::ERR_DATABASE_EXISTS;

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.CreateSchema`.
    pub(crate) fn create_schema(
        &mut self,
        name: &str,
        if_not_exists: bool,
        options: &[tidb_ast::DatabaseOption],
    ) -> ExecutorResult {
        let (charset, collate) = database_charset_collation(options, self.context)?;
        let policy = options.iter().rev().find_map(|option| match option {
            tidb_ast::DatabaseOption::PlacementPolicy(policy) => policy_ref_named(policy),
            _ => None,
        });
        self.create_schema_with_info(
            DBInfo {
                name: CiString::new(name),
                charset,
                collate,
                placement_policy_ref: policy,
                ..DBInfo::default()
            },
            OnExist::if_not_exists(if_not_exists),
        )
    }

    /// Go `executor.CreateSchemaWithInfo`.
    pub(crate) fn create_schema_with_info(&mut self, mut info: DBInfo, on_exist: OnExist) -> ExecutorResult {
        if self.info_schema()?.schema_by_name(info.name.original()).is_some() {
            // Go keeps the stack: the error may be seen as an error.
            let error = ERR_DATABASE_EXISTS.gen_with_stack_by_args(&[info.name.original().into()]);
            return match on_exist {
                OnExist::Ignore => {
                    self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
                    Ok(())
                }
                // Go: "can we implement MariaDB's CREATE OR REPLACE SCHEMA?"
                OnExist::Error | OnExist::Replace => Err(error.into()),
            };
        }
        // Go (bf712cf67f6, 8419665a010): a read-only database (BR restore
        // carries the flag) needs every node to enforce it, checked after an
        // existing schema has answered.
        if info.read_only {
            alter_schema::check_schema_read_only_compatibility()?;
        }
        // Go `checkTooLongSchema`.
        tidb_ddl_build::check_too_long_identifier(info.name.lowercase())?;
        tidb_ddl_build::table_info_build::check_charset_and_collation(&info.charset, &info.collate)?;
        self.handle_database_placement(&mut info)?;
        let mut job = session_job(self.context, ActionType::ACTION_CREATE_SCHEMA);
        job.schema_name = info.name.lowercase().into();
        job.involving_schema_info = involving_schema(info.name.lowercase(), info.placement_policy_ref.as_ref());
        // `assignGIDsForJobs` draws the schema id.
        let args = tidb_model::CreateSchemaArgs {
            db_info: GoField::new(Some(GoShared::new(info))),
        };
        let submitted = self.do_ddl_job2(job, JobArgsValue::CreateSchema(Some(GoShared::new(args))));
        self.ignore_job_error(submitted, on_exist == OnExist::Ignore, &ERR_DATABASE_EXISTS)
    }
}
