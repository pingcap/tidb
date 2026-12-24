-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:
RS:a,b,
RS:a,b,
RS:Warning|1260|Some rows were cut by GROUPCONCAT(test.t.c);Warning|3126|Hint set_var(group_concat_max_len=5) is ignored as conflicting/duplicated.
RS:1
RS:Warning|3128|Unresolved name 'nosuch' for set_var hint
RS:0
RS:Warning|3637|Variable 'autocommit' might not be affected by SET_VAR hint.
RS:1
RS:Warning|1232|Incorrect argument type to variable 'max_execution_time';Warning|1232|Incorrect argument type to variable 'max_execution_time'
RS:+10:00
RS:
RS:1
RS:
ERR: 1366 Incorrect int value: '4x' for column 'a' at row 1
RS:Error|1366|Incorrect int value: '4x' for column 'a' at row 1
RS:1|1;2|2;3|3
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
RS:Error|1292|Truncated incorrect DOUBLE value: '5x'
RS:<nil>|1
OK
OK
RS:a,b,|4
RS:a,b,|4
RS:1024
RS:1
RS:Warning|1105|MAX_EXECUTION_TIME() is defined more than once, only the last definition takes effect: MAX_EXECUTION_TIME(2000)
RS:3
RS:3
RS:Warning|1105|Setting the MEMORY_QUOTA to 0 means no memory limit
RS:3
RS:
RS:1|1|a
RS:1|1|a
RS:Warning|1176|Key 'nosuch' doesn't exist in table 't'
RS:1|1|a
RS:Warning|1815|use_index(test.nosuch, b) is inapplicable, check whether the table(test.nosuch) exists
RS:1|1|a
RS:Warning|1815|use_index(test.t2, b) is inapplicable, check whether the table(test.t2) exists
RS:1
RS:
RS:1;2
RS:Warning|1815|use_index_merge(test.t, b, nosuch) is inapplicable, check whether the indexes (nosuch) exist, or the indexes are conflicted with use_index/ignore_index/force_index hints.
RS:1;2;3
RS:Warning|1815|There are no matching table names for (nosuch) in optimizer hint /*+ HASH_JOIN(nosuch) */ or /*+ TIDB_HJ(nosuch) */. Maybe you can use the table alias name
RS:1;2;3
RS:Warning|1815|Join hints are conflict, you can only specify one type of join
RS:1;2;3
RS:Warning|1815|Some INL_JOIN and NO_INDEX_JOIN hints conflict, NO_INDEX_JOIN may be ignored;Warning|1815|Some INL_JOIN and NO_INDEX_JOIN hints conflict, NO_INDEX_JOIN may be ignored;Warning|1815|Some INL_JOIN and NO_INDEX_JOIN hints conflict, NO_INDEX_JOIN may be ignored
RS:1;2;3
RS:Warning|1815|There are no matching table names for (nosuch) in optimizer hint /*+ LEADING(t2, nosuch) */. Maybe you can use the table alias name;Warning|1815|leading hint is inapplicable, check if the leading hint table is valid
RS:1;2;3
RS:Warning|1815|We can only use one leading hint at most, when multiple leading hints are used, all leading hints will be invalid
RS:1;2;3
RS:Warning|1815|We can only use the straight_join hint, when we use the leading hint and straight_join hint at the same time, all leading hints will be invalid
RS:1;1;1
RS:Warning|1815|Optimizer aggregation hints are conflicted
RS:2;3;3
RS:
RS:1;2;3
RS:
RS:1;2;3
RS:Warning|1815|Join hints conflict after join reorder phase, you can only specify one type of join;Warning|1815|Join hints conflict after join reorder phase, you can only specify one type of join
RS:1;2;3
RS:Warning|1815|No available path for table test.t with the store type tiflash of the hint /*+ read_from_storage */, please check the status of the table replica and variable value of tidb_isolation_read_engines(map[0:{} 1:{} 2:{}])
RS:1;2;3
RS:Warning|1815|Storage hints are conflict, you can only specify one storage type of table test.t
RS:1;2;3
RS:
RS:1;2;3
RS:Warning|1815|Duplicate query block name x, only the first one is effective
RS:1;2;3
RS:Warning|1815|The qb_name hint x is unused, please check whether the table list in the qb_name hint x is correct
RS:1;2;3
RS:
RS:1;2;3
RS:Warning|1815|Hint use_index(@`sel_3` `t2` `b`) is ignored due to unknown query block name
RS:1;2;3
RS:Warning|1815|Hint use_index(@`nosuch` `t2` `b`) is ignored due to unknown query block name
RS:1;2;3
RS:Warning|1815|The SEMI_JOIN_REWRITE hint is not used correctly, maybe it's not in a subquery or the subquery is not IN/EXISTS clause.
RS:1;2;3
RS:
RS:
RS:
RS:1;2;3
RS:Warning|1815|NO_DECORRELATE() is inapplicable because it's not in an IN subquery, an EXISTS subquery, an ANY/ALL/SOME subquery or a scalar subquery.
RS:1;2;3
RS:Warning|1815|NO_DECORRELATE() and SEMI_JOIN_REWRITE() are in conflict. Both will be ineffective.
RS:1;2;3
RS:Warning|1815|NO_DECORRELATE() is inapplicable because there are no correlated columns.
RS:1|1|a|1|a;2|2|b|2|b;3|3|c|3|c
RS:
RS:1;2;3
RS:Warning|1815|Hint merge() is inapplicable. Please check whether the hint is used in the right place, you should use this hint inside the CTE.
RS:3
RS:Warning|1815|Optimizer Hint LIMIT_TO_COP is inapplicable
RS:1;2;3
RS:
RS:1
RS:
RS:1
RS:Warning|1105|RESOURCE_GROUP() is defined more than once, only the last definition takes effect: RESOURCE_GROUP(x)
RS:1;2;3
RS:
RS:1;2;3
RS:
RS:1;2;3
RS:
RS:1|1|a;2|2|b;3|3|c
RS:
RS:3
RS:Warning|1815|The agg can not push down to the MPP side, the MPP_1PHASE_AGG() hint is invalid
RS:1;2;3
RS:Warning|1815|The join can not push down to the MPP side, the broadcast_join() hint is invalid;Warning|1815|The join can not push down to the MPP side, the broadcast_join() hint is invalid;Warning|1815|The join can not push down to the MPP side, the broadcast_join() hint is invalid
RS:1;2;3
RS:1;2;3
RS:
RS:1;2;3
RS:
RS:1;2;3
RS:
RS:1;2;3
RS:
RS:1;2;3
RS:
RS:1;2;3
RS:Warning|1105|the hintdata for NTH_PLAN() is too small, hint ignored
OK
RS:Warning|1176|Key 'nosuch' doesn't exist in table 't'
OK
RS:
OK
RS:
