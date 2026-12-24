-- gorun 2d5f0e4a879e
OK
ERR: 1292 Truncated incorrect DOUBLE value: '1x'
RS:Error|1292|Truncated incorrect DOUBLE value: '1x'
OK
ERR: 1292 Truncated incorrect DOUBLE value: '1x'
OK
OK
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x'
ERR: 1105 strconv.Atoi: parsing "31x": invalid syntax
RS:Error|1105|strconv.Atoi: parsing "31x": invalid syntax;Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '2y'
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select * from g"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from g where b=2"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select b+1 from g"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select b from g2 where b=2"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from g where a+'1x'=2"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select * from g2 where a+'1x'=2"
RS:TableReader|8000.00|root||data:Selection;└─Selection|8000.00|cop[tikv]||eq(plus(cast(test.g2.a, double BINARY), 1), 2);└─TableFullScan|10000.00|cop[tikv]|table:g2|keep order:false, stats:pseudo
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select * from g"
OK
ERR: 1292 Truncated incorrect DOUBLE value: '1x'
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select * from g2"
