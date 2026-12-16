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

package ddl

import (
	"fmt"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression/fulltext"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/metabuild"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

// On the classic kernel a FULLTEXT index is materialised in TiKV as a positional
// inverted index. To the DDL machinery it is an ordinary non-unique KV index
// that carries IndexInfo.TiKVFullText, and the ordinary ADD INDEX job builds
// it; the marker is what makes the storage layer tokenize the last column
// instead of indexing its value. Any column before the last is an ordinary
// key column, encoded ahead of the term, so that the entries of one value of
// it, such as one tenant, form a contiguous range a search can be confined to.
//
// The next-gen kernel never reaches this code: its preprocessor rewrites a
// FULLTEXT index into a columnar index, which is held by the columnar engine.

// checkTiKVFullTextClusterSupport refuses to create a FULLTEXT index in TiKV
// while a node in the cluster would not maintain it. The DDL version
// detection loop records whether every node is at least tikvFullTextFirstVer.
func checkTiKVFullTextClusterSupport() error {
	if model.GetJobVerInUse() < model.JobVersion2 {
		// The analyzer snapshot travels in typed job arguments, which the
		// untyped v1 layout cannot carry.
		return dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index requires DDL job version 2, which the cluster does not use yet")
	}
	if !model.GetTiKVFullTextSupported() {
		return dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index requires every TiDB node in the cluster to support it; upgrade the remaining nodes first")
	}
	return nil
}

// checkTiKVFullTextIndexEnabled refuses to create a FULLTEXT index built in
// TiKV unless the session turned on tidb_enable_tikv_fulltext_index. Until
// the read path is in place such an index could be written but never used by
// a query, so the statement fails as it does without this feature.
func checkTiKVFullTextIndexEnabled(sctx sessionctx.Context) error {
	vars := sctx.GetSessionVars() //nolint:forbidigo
	if !vars.EnableTiKVFullTextIndex {
		return dbterror.ErrUnsupportedAddColumnarIndex.FastGen("FULLTEXT index is only supported in starter deployment mode")
	}
	return nil
}

// IsTiKVFullTextIndexOption reports whether an index option describes a
// FULLTEXT index built in TiKV. The preprocessor marks the option on the
// classic kernel; NormalizeTiKVFullTextIndex does the same for callers that
// build metadata without the preprocessor.
func IsTiKVFullTextIndexOption(option *ast.IndexOption) bool {
	return option != nil && option.Tp == ast.IndexTypeFulltext
}

// NormalizeTiKVFullTextIndex turns a FULLTEXT index definition as written
// into the form index building takes, and returns the option, never nil,
// and the key parts to build the index from.
//
// As in MySQL, the column list names the columns that are tokenized. One is
// supported; several, which MySQL searches as one document, are refused
// rather than read as anything else. Key columns, which confine a search to
// one value of each instead of being tokenized, are named by KEY_COLUMNS.
// Index building takes them as the key parts ahead of the tokenized column,
// the order in which the index encodes them, and the returned option no
// longer names them, so DDL job arguments carry the built form only. The
// definition itself is not modified.
func NormalizeTiKVFullTextIndex(option *ast.IndexOption, partSpecs []*ast.IndexPartSpecification) (*ast.IndexOption, []*ast.IndexPartSpecification, error) {
	normalized := ast.IndexOption{}
	if option != nil {
		normalized = *option
	}
	normalized.Tp = ast.IndexTypeFulltext
	keyColumns := normalized.FullTextKeyColumns
	normalized.FullTextKeyColumns = nil
	if len(partSpecs) > 1 {
		return nil, nil, dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index over several columns is not supported; name the columns that confine a search with KEY_COLUMNS (col, ...)")
	}
	if len(keyColumns) == 0 {
		return &normalized, partSpecs, nil
	}
	seen := make(map[string]struct{}, len(keyColumns)+1)
	for _, spec := range partSpecs {
		if spec.Column != nil {
			seen[spec.Column.Name.L] = struct{}{}
		}
	}
	parts := make([]*ast.IndexPartSpecification, 0, len(keyColumns)+len(partSpecs))
	for _, col := range keyColumns {
		if _, dup := seen[col.Name.L]; dup {
			return nil, nil, infoschema.ErrColumnExists.GenWithStackByArgs(col.Name.O)
		}
		seen[col.Name.L] = struct{}{}
		parts = append(parts, &ast.IndexPartSpecification{Column: col, Length: types.UnspecifiedLength})
	}
	return &normalized, append(parts, partSpecs...), nil
}

// checkTiKVFullTextColumnParsers refuses a parser named on a column, as in
// (col WITH (NGRAM)). That form gives each column of a columnar FULLTEXT
// index its own analyzers; the index built in TiKV tokenizes one column with
// the one parser WITH PARSER names.
func checkTiKVFullTextColumnParsers(parts []*ast.FullTextIndexPartSpecification) error {
	for _, part := range parts {
		if part != nil && len(part.ParserSpecs) > 0 {
			return dbterror.ErrUnsupportedIndexType.GenWithStack(
				"FULLTEXT index does not support a parser on a column; name the parser with WITH PARSER")
		}
	}
	return nil
}

// tikvFullTextParserType resolves the parser a FULLTEXT index built in TiKV
// tokenizes with from the WITH PARSER option. The parser's settings come from
// the innodb_ft_* and ngram_token_size variables, as in MySQL, so parameters
// written on the parser, which configure the columnar index's analyzers, are
// refused rather than ignored.
func tikvFullTextParserType(indexOption *ast.IndexOption) (model.FullTextParserType, error) {
	if indexOption == nil {
		return model.FullTextParserTypeStandardV1, nil
	}
	spec := indexOption.FullTextParser
	if spec == nil {
		// A DDL job from a binary that only knew the parser's name.
		if indexOption.ParserName.L == "" {
			return model.FullTextParserTypeStandardV1, nil
		}
		parserType := model.GetFullTextParserTypeBySQLName(indexOption.ParserName.L)
		if parserType == model.FullTextParserTypeInvalid {
			return parserType, dbterror.ErrUnsupportedIndexType.GenWithStack("Unsupported parser '%s'", indexOption.ParserName.O)
		}
		return parserType, nil
	}
	if spec.ParserType == model.FullTextParserTypeInvalid {
		return spec.ParserType, dbterror.ErrUnsupportedIndexType.GenWithStack("Unsupported parser '%s'", spec.ParserName.O)
	}
	if spec.Ngram != nil || spec.PathHierarchy != nil {
		return spec.ParserType, dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index does not support parameters on parser %s", spec.ParserType.SQLName())
	}
	return spec.ParserType, nil
}

// buildTiKVFullTextInfoWithCheck validates a FULLTEXT index definition and
// resolves the analyzer it is built with: the parser named by the definition,
// and the settings snapshot carried by the meta-build context.
//
// The DDL owner has no session behind its context; it passes the snapshot the
// statement's session captured into the job as jobAnalyzer, which is then the
// analyzer of the index and the one compared with the existing indexes.
//
// columns are the columns the index is built over: the table's, plus any
// hidden column an expression key part has been given, which the index
// refuses.
func buildTiKVFullTextInfoWithCheck(
	ctx *metabuild.Context,
	columns []*model.ColumnInfo,
	indexPartSpecifications []*ast.IndexPartSpecification,
	indexOption *ast.IndexOption,
	tblInfo *model.TableInfo,
	jobAnalyzer *model.TiKVFullTextIndexInfo,
) (*model.TiKVFullTextIndexInfo, error) {
	// The last column is the one tokenized; the key holds a term of it. The
	// columns before it are key columns, encoded ahead of the term as they
	// would be in an ordinary index, which is why they keep the ordinary
	// column rules (buildIndexColumns applies them) while the tokenized
	// column is exempt from the key-length rule.
	if len(indexPartSpecifications) == 0 {
		return nil, dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index must specify a column name")
	}
	if indexOption != nil && indexOption.Global {
		return nil, dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index does not support GLOBAL")
	}
	if indexOption != nil && indexOption.Condition != nil {
		return nil, dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index does not support a partial condition")
	}
	var textCol *model.ColumnInfo
	for i, idxPart := range indexPartSpecifications {
		if idxPart.Column == nil {
			return nil, dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index must specify column names")
		}
		// A prefix length would make the key of a key column a prefix of its
		// value, so an equality on it could no longer be answered by the key
		// alone, and a DESC key column would put a term's entries in the
		// wrong order for the posting-list merge.
		if idxPart.Length != types.UnspecifiedLength {
			return nil, dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index does not support prefix length")
		}
		if idxPart.Desc {
			return nil, dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index does not support DESC order")
		}
		colInfo := model.FindColumnInfo(columns, idxPart.Column.Name.L)
		if colInfo == nil {
			return nil, infoschema.ErrColumnNotExists.GenWithStackByArgs(idxPart.Column.Name, tblInfo.Name)
		}
		// An expression key part has been given a hidden column by now; the
		// index tokenizes and keys table columns.
		if colInfo.Hidden {
			return nil, dbterror.ErrUnsupportedIndexType.GenWithStack("FULLTEXT index does not support an expression key part")
		}
		if i == len(indexPartSpecifications)-1 {
			textCol = colInfo
			if err := checkTiKVFullTextColumn(colInfo); err != nil {
				return nil, err
			}
		}
	}

	parserType, err := tikvFullTextParserType(indexOption)
	if err != nil {
		return nil, err
	}

	info := metabuild.DefaultTiKVFullTextAnalyzer()
	if ctx != nil {
		var err error
		if info, err = ctx.GetTiKVFullTextAnalyzer(); err != nil {
			return nil, errors.Trace(err)
		}
	}
	info.ParserType = parserType
	info.Collation = textCol.GetCollate()
	info.Version = model.CurrentTiKVFullTextVersion
	if jobAnalyzer != nil {
		info = *jobAnalyzer
	}
	// Each term is stored as its sort key under the column's collation, so
	// the index is only readable while the column keeps it.
	if info.Collation != textCol.GetCollate() {
		return nil, dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index analyzed under collation %s, but %s is %s", info.Collation, textCol.Name, textCol.GetCollate())
	}
	if err := fulltext.ValidateTiKVFullTextIndex(&info); err != nil {
		return nil, dbterror.ErrUnsupportedIndexType.GenWithStack(fmt.Sprintf("FULLTEXT index with %s", err))
	}
	// A MATCH over the column compiles its search string with the analyzer
	// of one index over that column, and the terms it looks up must be the
	// terms every such index stores; so every FULLTEXT index over a column
	// is built with the same analyzer, and which one serves a query never
	// depends on the order the indexes were created in.
	for _, existing := range tblInfo.Indices {
		other := existing.TiKVFullTextColumn()
		if other == nil || other.Name.L != textCol.Name.L || existing.TiKVFullText.SameAnalyzer(&info) {
			continue
		}
		return nil, dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index over %s must use the parser and analyzer settings of the existing FULLTEXT index %s", textCol.Name, existing.Name)
	}
	return &info, nil
}

// checkTiKVFullTextColumn checks that a column can be tokenized: it must hold
// text the analyzer can read.
func checkTiKVFullTextColumn(colInfo *model.ColumnInfo) error {
	if !types.IsString(colInfo.FieldType.GetType()) {
		return dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index requires a string column, but %s is %s", colInfo.Name, colInfo.FieldType.String())
	}
	// A binary column holds bytes, not text. The analyzer would still produce
	// tokens from it, splitting whatever byte sequences happen to look like
	// words, so the index would build and quietly contain nonsense.
	if types.IsBinaryStr(&colInfo.FieldType) {
		return dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index requires a non-binary string column, but %s is %s",
			colInfo.Name, colInfo.FieldType.String())
	}
	if !fulltext.CollationHasSortKey(colInfo.GetCollate()) {
		return dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index does not support collation %s of %s", colInfo.GetCollate(), colInfo.Name)
	}
	// The analyzer reads UTF-8. TiDB stores the other charsets it supports
	// in their own encoding, which would tokenize as garbage.
	switch colInfo.GetCharset() {
	case charset.CharsetUTF8MB4, charset.CharsetUTF8, charset.CharsetASCII, charset.CharsetLatin1:
	default:
		return dbterror.ErrUnsupportedIndexType.GenWithStack(
			"FULLTEXT index requires a utf8mb4, utf8, ascii or latin1 column, but %s is %s",
			colInfo.Name, colInfo.GetCharset())
	}
	return nil
}
