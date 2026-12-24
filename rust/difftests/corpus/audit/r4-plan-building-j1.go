-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
RS:1;2
ERR: 1054 Unknown column 't2.a' in 'field list'
ERR: 1054 Unknown column 't2.a' in 'field list'
ERR: 1052 Column 'b' in from clause is ambiguous
ERR: 1054 Unknown column 't2.a' in 'field list'
ERR: 1054 Unknown column 't2.a' in 'order clause'
ERR: 1054 Unknown column 't2.a' in 'group statement'
ERR: 1054 Unknown column 't2.a' in 'where clause'
RS:1|1|1|1;1|1|1|2;1|1|1|3;1|1|1|4;2|2|2|2;2|2|2|3;2|2|2|4;3|<nil>|3|3;3|<nil>|3|4
RS:1|1|1|2|2;1|1|1|3|3;2|2|2|3|3;2|2|2|4|4;3|<nil>|3|4|4;3|<nil>|3|5|5
RS:1|1|1|6;2|2|2|9;3|<nil>|3|12
RS:
RS:1|1|1|1
ERR: 3809 Invalid use of LATERAL: ON condition contains subqueries
ERR: 3809 Invalid use of LATERAL: ON condition contains subqueries
ERR: 1105 ON condition doesn't support subqueries yet
RS:1|1|1|1|1|10;2|2|2|2|3|20;3|<nil>|3|<nil>|<nil>|<nil>
ERR: 1105 ON condition doesn't support subqueries yet
RS:1|1|1|10|2
RS:1|1|1|1|10|2;2|2|2|3|20|4
RS:1|1|100|1|10;2|2|200|2|<nil>
RS:1|1|1;2|<nil>|2
RS:1|1|1|1|1|100;2|2|2|2|2|200
ERR: 1052 Column 'a' in from clause is ambiguous
ERR: 1052 Column 'a' in from clause is ambiguous
ERR: 1054 Unknown column 'zz' in 'from clause'
RS:1|1|1|1|10;2|2|2|3|20
ERR: 1052 Column 'b' in field list is ambiguous
ERR: 1052 Column 'b' in from clause is ambiguous
ERR: 1052 Column 'b' in field list is ambiguous
RS:1|1|1|1|10|1|100|1|7
RS:1|1;2|2;<nil>|<nil>
ERR: 1060 Duplicate column name 'a'
ERR: 1052 Column 'a' in field list is ambiguous
ERR: 1060 Duplicate column name '1'
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 34 near "(c)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 34 near "(c,c)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 38 near "(c,d)"
RS:1|1;2|3
RS:1;2
