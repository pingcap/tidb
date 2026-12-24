-- gorun 2d5f0e4a879e
OK
OK
RS:0|0|1
RS:0
OK
OK
RS:2027
OK
RS:2024-01-31 10:11:13
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(cast(v as char)),hex(cast(v as char(2))),hex(cast(v as char charset gbk)),hex(convert(v using utf8mb4)) from z"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(cast(x'61ff62' as char)),hex(cast(x'61ff62' as char(2)))"
OK
RS:Warning|3854|Cannot convert string 'a\xFFb' from binary to utf8mb4
RS:61
OK
RS:Warning|1366|Incorrect string value '\xFF' for column 's'
RS:61
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast(v as char) from z"
