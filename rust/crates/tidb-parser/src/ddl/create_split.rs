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

//! Creation-side `CREATE TABLE ... SPLIT` parser leaf.

use tidb_ast::CreateTableSplit;
use tidb_lexer::kw;

use crate::{PResult, Parser};

impl<'sql> Parser<'sql> {
    /// Go `SplitIndexListOpt`.
    pub(super) fn parse_create_table_splits(&mut self) -> PResult<Vec<CreateTableSplit>> {
        let mut splits = Vec::new();
        while self.is_kw(kw::SPLIT) {
            self.advance();
            let (target, option) = self.parse_split_index_option()?;
            splits.push(CreateTableSplit { target, option });
        }
        Ok(splits)
    }
}
