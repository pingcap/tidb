-- gorun 2d5f0e4a879e
ERR: 8200 Unsupported add columnar index: unsupported TiFlash store count is 0
OK
OK
OK
OK
ERR: 1146 Table 'test.nosuch' doesn't exist
ERR: 1347 'test.noseq' is not SEQUENCE
ERR: 1146 Table 'test.nosuch' doesn't exist
ERR: 1146 Table 'test.nosuch' doesn't exist
ERR: 1146 Table 'test.nosuch' doesn't exist
ERR: 1146 Table 'test.nosuch' doesn't exist
ERR: 1146 Table 'test.nosuch' doesn't exist
RS:1|1|2
RS:3
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 19 near "'sq')"
ERR: 1146 Table 'test.i' doesn't exist
RS:4
RS:10|<nil>|11
ERR: 1221 'FTS_MATCH_WORD()' in SELECT requires a matching 'FTS_MATCH_WORD()' in WHERE. A valid example: SELECT FTS_MATCH_WORD(...) FROM <TABLE> WHERE FTS_MATCH_WORD(...)
ERR: 1221 FTS_MATCH_WORD fields must be columns
ERR: 1221 'FTS_MATCH_WORD()' in SELECT requires a matching 'FTS_MATCH_WORD()' in WHERE. A valid example: SELECT FTS_MATCH_WORD(...) FROM <TABLE> WHERE FTS_MATCH_WORD(...)
ERR: 1235 This version of TiDB doesn't yet support 'match against a non-constant string'
ERR: 1221 full text search can only be used with a matching current TiFlash full-text index path
ERR: 1105 cannot use 'MATCH ... AGAINST' outside of fulltext index
ERR: 1105 cannot use 'MATCH ... AGAINST' outside of fulltext index
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1105 cannot use 'MATCH ... AGAINST' outside of fulltext index
ERR: 1235 This version of TiDB doesn't yet support 'match against a non-constant string'
ERR: 1235 This version of TiDB doesn't yet support 'Doesn't support match search on a non-string column without fulltext index'
RS:
ERR: 1105 cannot use 'MATCH ... AGAINST' outside of fulltext index
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 66 near ">0"
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1054 Unknown column 'a' in 'order clause'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
RS:  └─TableReader|10000.00|root||data:TableFullScan;Projection|1000.00|root||test.t2.id;└─Selection|1000.00|root||match_against("hello world", test.t2.a);└─TableFullScan|10000.00|cop[tikv]|table:t2|keep order:false, stats:pseudo
RS:Warning|1105|Scalar function 'match_against'(signature: FTSMatchExpression, return type: double) is not supported to push down to tikv now.;Warning|1105|Scalar function 'match_against'(signature: FTSMatchExpression, return type: double) is not supported to push down to tikv now.
ERR: 1235 This version of TiDB doesn't yet support 'MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)'
RS:1;2
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near "like(1,2,3)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 12 near "ilike('a','A',92)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 10 near "div(4,2)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 17 near ")"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 18 near ")"
RS:8.0.11.0-TiDB-v8.4.0-this-is-a-placeholder
ERR: 1146 Table 'test.i' doesn't exist
