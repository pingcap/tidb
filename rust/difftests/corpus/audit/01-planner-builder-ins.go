-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:1|110|a|111|222|0;2|120|b|121|242|0;3|30|<nil>|31|62|1
OK
RS:1|110|p|111|222;2|120|q|121|242;3|30|r|31|62
OK
OK
OK
ERR: 1054 Unknown column 'b.w' in 'field list'
OK
RS:1|110|ppp|111|222;2|120|qqq|121|242;3|30|rrr|31|62
ERR: 1054 Unknown column 'w' in 'field list'
ERR: 1054 Unknown column 'b.w' in 'field list'
OK
OK
ERR: 1136 Column count doesn't match value count at row 1
ERR: 1054 Unknown column 'k' in 'field list'
OK
RS:1|21|ppp|22|44;2|41|qqq|42|84;3|61|rrr|62|124
ERR: 1054 Unknown column 'nosuch' in 'field list'
ERR: 1054 Unknown column 'nosuch' in 'field list'
ERR: 3105 The value specified for generated column 'g' in table 'a' is not allowed.
ERR: 1062 Duplicate entry '1' for key 'a.PRIMARY'
ERR: 1054 Unknown column 'b.y' in 'field list'
OK
OK
OK
OK
RS:1|10|pp|11|22;2|20|qq|21|42;3|30|rr|31|62;4|2|<nil>|3|6
ERR: 1052 Column 'w' in field list is ambiguous
OK
ERR: 1105 Can't find column Column#19 in schema Column: [test.a.x,test.a.y,test.a.z,test.a.g,test.a.h,test.a.ts,test.b.x,test.b.y,Column#11,Column#12,Column#13,Column#14] PKOrUK: [] NullableUK: []
ERR: 1105 Can't find column Column#19 in schema Column: [test.a.x,test.a.y,test.a.z,test.a.g,test.a.h,test.a.ts,test.b.x,test.b.y,Column#11,Column#12,Column#13,Column#14] PKOrUK: [] NullableUK: []
RS:1|30|pp|31|62;2|30|qq|31|62;3|30|rr|31|62;4|2|<nil>|3|6
OK
ERR: 1052 Column 'x' in field list is ambiguous
OK
RS:1|30|1-1|31|62;2|30|2-2|31|62;3|30|3-3|31|62;4|2|<nil>|3|6
OK
RS:1|31|31k3162|32|64
ERR: 1054 Unknown column 'new.y' in 'field list'
ERR: 1054 Unknown column 'n' in 'field list'
OK
RS:1|37|4242|38|76;2|37|4343|38|76;3|30|3-3|31|62;4|2|<nil>|3|6
OK
RS:1|38|3939393939393939|39|78;2|38|3939393939393939|39|78;3|30|3-3|31|62;4|2|<nil>|3|6
OK
RS:1|6|3344|7|14|6;2|15|6677|16|32|6;3|30|3-3|31|62|6;4|2|<nil>|3|6|6
OK
RS:1|31|303030|32|64;2|76|757575|77|154;3|30|3-3|31|62;4|2|<nil>|3|6
ERR: 1406 Data Too Long, field len 20, data len 25
RS:1|31|303030|32|64;2|76|757575|77|154;3|30|3-3|31|62;4|2|<nil>|3|6
OK
OK
OK
RS:1|39|40414040q|40|80;2|76|757575|77|154;3|30|3-3|31|62;4|2|<nil>|3|6
OK
OK
RS:1|51|52545252q|52|104;2|76|757575|77|154;3|30|3-3|31|62;4|2|<nil>|3|6
OK
OK
OK
RS:1|51|52545252q|52|104;2|76|qq|77|154;3|30|rq|31|62;4|2|<nil>|3|6
ERR: 3105 The value specified for generated column 'g' in table 'a' is not allowed.
ERR: 1062 Duplicate entry '1' for key 'a.PRIMARY'
OK
ERR: 3105 The value specified for generated column 'g' in table 'a' is not allowed.
ERR: 3105 The value specified for generated column 'g' in table 'a' is not allowed.
ERR: 1136 Column count doesn't match value count at row 1
ERR: 1136 Column count doesn't match value count at row 1
ERR: 1136 Column count doesn't match value count at row 2
ERR: 1110 Column 'x' specified twice
ERR: 1054 Unknown column 'nosuch' in 'field list'
ERR: 1062 Duplicate entry '1' for key 'a.PRIMARY'
OK
ERR: 1062 Duplicate entry '1' for key 'a.PRIMARY'
OK
OK
OK
ERR: 1364 Field 'x' doesn't have a default value
OK
OK
ERR: 1054 Unknown column 'a.x' in 'where clause'
OK
OK
ERR: 1364 Field 'x' doesn't have a default value
ERR: 1364 Field 'x' doesn't have a default value
ERR: 1136 Column count doesn't match value count at row 1
ERR: 1048 Column 'x' cannot be null
RS:11|<nil>|<nil>|<nil>|<nil>;1|51|52545252q|52|104;21|<nil>|<nil>|<nil>|<nil>;22|23|<nil>|24|48;23|1|<nil>|2|4;24|<nil>|<nil>|<nil>|<nil>;25|<nil>|<nil>|<nil>|<nil>;26|25|<nil>|26|52;28|29|<nil>|30|60;29|1|<nil>|2|4;2|76|qq|77|154;3|30|rq|31|62;4|2|<nil>|3|6
OK
RS:Warning|1048|Column 'x' cannot be null;Warning|1062|Duplicate entry '1' for key 'a.PRIMARY';Warning|1366|Incorrect int value: 'a' for column 'y' at row 1;Warning|1366|Incorrect int value: 'b' for column 'y' at row 2
OK
OK
OK
ERR: 1747 PARTITION () clause on non partitioned table
ERR: 1054 Unknown column '_tidb_rowid' in 'field list'
ERR: 1062 Duplicate entry '1' for key 'b.PRIMARY'
ERR: 1051 Unknown table ''
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 33 near "insert into b select * from c"
ERR: 1060 Duplicate column name '8'
OK
RS:0|3|<nil>|4|8;11|<nil>|<nil>|<nil>|<nil>;1|6|<nil>|7|14;21|<nil>|<nil>|<nil>|<nil>;22|23|<nil>|24|48;23|1|<nil>|2|4;24|<nil>|<nil>|<nil>|<nil>;25|<nil>|<nil>|<nil>|<nil>;26|25|<nil>|26|52;28|29|<nil>|30|60;29|1|<nil>|2|4;2|20|<nil>|21|42;31|0|<nil>|1|2;3|30|<nil>|31|62;4|2|<nil>|3|6
RS:1|10|p;2|20|q;3|30|r;7|8|x;9|8|x
