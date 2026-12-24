-- gorun 2d5f0e4a879e
OK
OK
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
ERR: 1365 Division by 0
ERR: 1365 Division by 0
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
ERR: 1292 Truncated incorrect DOUBLE value: '12�'
RS:1;2;3
OK
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
RS:1;2;3
ERR: 1292 Truncated incorrect DOUBLE value: '0x'
RS:1;2;3
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where s"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where id=2 and s"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select if(s,1,2),case when s then 1 else 2 end,not s,s and 1,s or 0,s xor 1,s is true,s is false from e1"
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select if(s,1,2),case when s then 1 else 2 end,not s,s and 1,s or 0,s xor 1,s is true,s is false from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where id=2 and s"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where id=2 and concat(s,'y')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select e1.id from e1 join e1 b on e1.id=b.id and e1.s where e1.id>0"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select e1.id from e1 left join e1 b on e1.id=b.id and concat(e1.s,b.s)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select u,max(s) m from e1 group by u having m"
