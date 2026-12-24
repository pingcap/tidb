-- gorun 2d5f0e4a879e
RS:65|65|-65|65|65|65
RS:65|12594|9999.9|12594
RS:0|1|1
RS:utf8mb4_bin|utf8mb4_bin|utf8mb4|utf8_bin|binary|binary
RS:1
ERR: 1115 Unsupported character introducer: 'gbk'
RS:�
RS:E4B8AD
OK
OK
OK
OK
OK
ERR: 3144 Cannot create a JSON value from a string with CHARACTER SET 'binary'.
OK
RS:12594|<nil>|<nil>|<nil>|<nil>|<nil>;65|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|12594|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|12|<nil>;<nil>|中|<nil>|<nil>|<nil>|<nil>
OK
RS:v|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v` (`a`, `b`, `c`, `d`, `e`) AS SELECT x'41' AS `a`,b'1000001' AS `b`,b'1' AS `c`,x'41' AS `d`,x'41' AS `e`|utf8mb4|utf8mb4_bin
RS:A|A||A|A
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 45 near "0x"
RS:65
RS:65
