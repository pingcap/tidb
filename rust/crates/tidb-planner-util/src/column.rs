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

//! Go `pkg/planner/util/column.go`: index columns resolved to expression
//! columns.

use tidb_expr::column::Column;
use tidb_model::{ColumnInfo, GoShared, IndexColumn, IndexInfo};

/// Go `types.UnspecifiedLength`.
const UNSPECIFIED_LENGTH: i64 = tidb_datatype::UNSPECIFIED_LENGTH;

/// Go `indexCol2Col`: the column of `cols` whose `colInfos` entry names the
/// index column, a copy flagged `IsPrefix` when the index holds only a
/// prefix of it.
fn index_col_2_col(col_infos: &[GoShared<ColumnInfo>], cols: &[Column], col: &IndexColumn) -> Option<Column> {
    for (i, info) in col_infos.iter().enumerate() {
        let info = info.read();
        if info.name.lowercase() == col.name.lowercase() {
            if col.length > 0 && info.field_type.flen() > col.length {
                let mut c = cols[i].clone();
                c.is_prefix = true;
                return Some(c);
            }
            return Some(cols[i].clone());
        }
    }
    None
}

/// One index column resolved by [`index_col_2_col`], with its length.
///
/// `types.UnspecifiedLength` says that a column does not have a prefix
/// length (see the `hasPrefix` function in util/ranger, for example): a
/// length is only given for a column with a prefix length shorter than its
/// full length.
fn index_col_with_length(col_infos: &[GoShared<ColumnInfo>], cols: &[Column], col: &IndexColumn) -> Option<(Column, i64)> {
    let column = index_col_2_col(col_infos, cols, col)?;
    let full = Some(col.length) == column.ret_type.as_deref().map(|ty| ty.flen());
    let length = if full { UNSPECIFIED_LENGTH } else { col.length };
    Some((column, length))
}

/// Go `IndexInfo2PrefixCols`: the index's leading columns that `cols`
/// holds, up to the first it does not, with their lengths.
#[must_use]
pub fn index_info_2_prefix_cols(
    col_infos: &[GoShared<ColumnInfo>],
    cols: &[Column],
    index: &IndexInfo,
) -> Vec<(Column, i64)> {
    index.columns.iter_deref().map_while(|col| index_col_with_length(col_infos, cols, &col.read())).collect()
}

/// Go `IndexInfo2FullCols`: every index column with its length, `None`
/// where `cols` does not hold it.
#[must_use]
pub fn index_info_2_full_cols(
    col_infos: &[GoShared<ColumnInfo>],
    cols: &[Column],
    index: &IndexInfo,
) -> Vec<Option<(Column, i64)>> {
    index.columns.iter_deref().map(|col| index_col_with_length(col_infos, cols, &col.read())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_ast::CiString;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::expression::Expression;
    use tidb_model::GoSharedPointerSlice;

    /// Go `TestIndexInfo2Cols`; Go `IndexInfo2Cols` answers both lists at once.
    #[test]
    fn test_index_info_2_cols() {
        let column = |id: i64| {
            let mut column = Column::new(id, FieldType::new(FieldTypeCode::LongLong));
            column.id = id;
            column
        };
        let (col0, col1, col2) = (column(0), column(1), column(2));
        let col_info = |id: i64| GoShared::new(ColumnInfo { id, name: CiString::new(&id.to_string()), ..Default::default() });
        let (col_info0, col_info1, col_info2) = (col_info(0), col_info(1), col_info(2));
        let index_col = |name: &str| GoShared::new(IndexColumn { name: CiString::new(name), ..Default::default() });
        let index_info = IndexInfo { columns: GoSharedPointerSlice::from_handles(vec![Some(index_col("0")), Some(index_col("1")), Some(index_col("2"))]), ..Default::default() };

        let res_cols = index_info_2_prefix_cols(&[col_info0.clone()], &[col0.clone()], &index_info);
        assert_eq!(res_cols.len(), 1);
        assert!(res_cols[0].0.equal_column(&Expression::Column(col0.clone())));

        let res_cols = index_info_2_prefix_cols(&[col_info1.clone()], &[col1.clone()], &index_info);
        assert_eq!(res_cols.len(), 0);

        let res_cols =
            index_info_2_prefix_cols(&[col_info0.clone(), col_info1], &[col0.clone(), col1.clone()], &index_info);
        assert_eq!(res_cols.len(), 2);
        assert!(res_cols[0].0.equal_column(&Expression::Column(col0.clone())));
        assert!(res_cols[1].0.equal_column(&Expression::Column(col1.clone())));

        // If col1 has been pruned, the prefix columns should just be [col0]
        let cols = [col0.clone(), col2.clone()];
        let col_infos = [col_info0, col_info2];
        let res_cols = index_info_2_prefix_cols(&col_infos, &cols, &index_info);
        assert_eq!(res_cols.len(), 1);
        assert!(res_cols[0].0.equal_column(&Expression::Column(col0.clone())));

        // If col1 has been pruned, the full columns should be [col0, nil, col2]
        let res_cols = index_info_2_full_cols(&col_infos, &cols, &index_info);
        assert_eq!(res_cols.len(), 3);
        assert!(res_cols[0].as_ref().unwrap().0.equal_column(&Expression::Column(col0.clone())));
        assert!(res_cols[1].is_none());
        // The index columns' length 0 is a prefix length shorter than the column's.
        assert!(res_cols.iter().flatten().all(|(_, length)| *length == 0));
        assert!(res_cols[2].as_ref().unwrap().0.equal_column(&Expression::Column(col2.clone())));
    }
}
