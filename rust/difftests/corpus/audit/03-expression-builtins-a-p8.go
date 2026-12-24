-- gorun 2d5f0e4a879e
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select a+b from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select a-b from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dd+dd from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select round(a,30) from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select round(dd,29) from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select a+0.5 from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select 12345678901234567890123456789012345678901234567890123456789012345+1.234567890123456789"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select 12345678901234567890123456789012345678901234567890123456789012345*1.234567890123456789"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select p*q from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select p*q*r from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select p*r*k from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select k*k*k*k*k*k*k*k from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select r*r*0.000000000000000001 from m"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sum(p*q),sum(r*p) from m"
ERR: 1264 Out of range value for column 'k' at row 1
ERR: 1264 Out of range value for column 'k' at row 1
ERR: 1264 Out of range value for column 'k' at row 1
ERR: 1690 DECIMAL value is out of range in '(5, 2)'
ERR: 1690 DECIMAL value is out of range in '(5, 2)'
ERR: 1690 DECIMAL value is out of range in '(5, 2)'
ERR: 1264 Out of range value for column 'k' at row 1
ERR: 1264 Out of range value for column 'k' at row 1
ERR: 1690 BIGINT value is out of range in '(test.m.bi * test.m.bi)'
ERR: 1264 Out of range value for column 'k' at row 1
