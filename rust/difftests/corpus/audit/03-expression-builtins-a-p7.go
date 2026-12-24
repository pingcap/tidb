-- gorun 2d5f0e4a879e
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select bi*dd from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dd*bi from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select d20*dd from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select a*b from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select b*a from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dd*b from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select b*b from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast(bi*dd as char) from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select a*d20 from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select a/b,a div b,a%b from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dd/bi,bi/dd,dd%bi,dd div bi from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select a+b,a-b,b-a,dd+dd from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sum(a),avg(a),sum(dd),sum(b),avg(b) from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select round(dd,29),round(dd,-30),truncate(a,-60),ceil(dd),floor(dd),round(a,30) from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select -a,abs(dd),sign(b),pow(b,2),sqrt(b) from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast(a as signed),cast(a as unsigned),cast(b as char(5)),cast(a as double),cast(dd as decimal(10,2)) from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from m where bi*dd > 922337203599999999999999999999999999999999999999999999.9999"
OK
ERR: 1690 DECIMAL value is out of range in '(65, 20)'
ERR: 1690 DECIMAL value is out of range in '(65, 20)'
RS:
OK
RS:Warning|1292|Truncated incorrect DECIMAL value: '0.000000000000000000000000000001';Warning|1690|DECIMAL value is out of range in '(65, 20)';Warning|1690|DECIMAL value is out of range in '(65, 20)'
RS:0.00000000000000000000;999999999999999999999999999999999999999999999.99999999999999999999;999999999999999999999999999999999999999999999.99999999999999999999
