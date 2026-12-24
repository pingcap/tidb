-- gorun 2d5f0e4a879e
OK
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(cast(v as char)) from z"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(cast(v as char(2))) from z"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(convert(v using utf8mb4)) from z"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(cast(v as char charset gbk)) from z"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(cast(x'61ff62' as char))"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select length(cast(v as char)),cast(v as char)='a',concat(cast(v as char),'x')='ax' from z"
OK
RS:61
OK
RS:61FF62
