-- gorun 2d5f0e4a879e
OK
OK
OK
RS:<nil>|<nil>|1|10|<nil>|11|11
RS:12|13|14
ERR: 1146 Table 'test.nope' doesn't exist
ERR: 1146 Table 'sq.x' doesn't exist
ERR: 4135 Sequence 'test.sq' has run out
RS:1|2|3|4|5
ERR: 4135 Sequence 'test.sc' has run out
RS:-1|-3|-5|3|1|-1
RS:-4|-5|<nil>|3
OK
OK
OK
OK
OK
OK
RS:1|4;2|5;3|6
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 22 near "'100'),setval(s3,'x')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 20 near "1.5)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 22 near "x'ff')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 49 near "+1)"
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 19 near "@a)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 21 near "null)"
OK
ERR: 1347 'test.t1' is not SEQUENCE
