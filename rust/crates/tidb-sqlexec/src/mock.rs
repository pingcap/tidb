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

//! An executor of no rows, for the tests of the packages that run statements.

use crate::{ExecutionContext, OptionFuncAlias, RecordSet, RestrictedSqlExecutor, Result, SqlExecutor};

/// Answers every statement with no rows.
#[derive(Default)]
pub struct NoRows;

impl SqlExecutor for NoRows {
    fn execute(
        &self,
        _context: &dyn ExecutionContext,
        _sql: &str,
    ) -> Result<Vec<Box<dyn RecordSet>>> {
        Ok(Vec::new())
    }

    fn execute_internal(
        &self,
        _context: &dyn ExecutionContext,
        _sql: &str,
        _arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Option<Box<dyn RecordSet>>> {
        Ok(None)
    }

    fn execute_stmt(
        &self,
        _context: &dyn ExecutionContext,
        _statement: &tidb_ast::Stmt,
    ) -> Result<Option<Box<dyn RecordSet>>> {
        Ok(None)
    }
}

impl RestrictedSqlExecutor for NoRows {
    fn parse_with_params(
        &self,
        _context: &dyn ExecutionContext,
        sql: &str,
        _arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<tidb_ast::Stmt> {
        Err(format!("unparsed {sql}").into())
    }

    fn exec_restricted_stmt(
        &self,
        _context: &dyn ExecutionContext,
        _statement: &tidb_ast::Stmt,
        _options: &[OptionFuncAlias],
    ) -> Result<(Vec<Vec<tidb_datatype::Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
        Ok((Vec::new(), Vec::new()))
    }

    fn exec_restricted_sql(
        &self,
        _context: &dyn ExecutionContext,
        _options: &[OptionFuncAlias],
        _sql: &str,
        _arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<(Vec<Vec<tidb_datatype::Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
        Ok((Vec::new(), Vec::new()))
    }
}
