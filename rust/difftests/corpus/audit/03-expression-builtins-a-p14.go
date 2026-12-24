-- gorun 2d5f0e4a879e
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sum(v),avg(v) from (select v from e1 limit 10) x"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select bit_or(v) from (select v from e1 limit 10) x"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from (select id,v from e1 limit 10) x where v order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from (select id,v from e1 limit 10) x where concat(v) order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from (select id,v from e1 limit 10) x where v or 0 order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where v order by id"
RS:1;2;3
RS:  └─Selection|8000.00|cop[tikv]||concat(test.e1.v);TableReader|8000.00|root||data:Projection;└─Projection|8000.00|cop[tikv]||test.e1.id;└─TableFullScan|10000.00|cop[tikv]|table:e1|keep order:false, stats:pseudo
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where v+0 order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from (select id,y from e1 limit 10) x where not date(y) order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id,date(y),not date(y),date(y)>0,date(y) is null,date(0),not date(0) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where not date(y) order by id"
RS:  └─Selection|8000.00|cop[tikv]||not(istrue_with_null(cast(date(cast(test.e1.y, datetime BINARY)), bigint BINARY)));TableReader|8000.00|root||data:Projection;└─Projection|8000.00|cop[tikv]||test.e1.id;└─TableFullScan|10000.00|cop[tikv]|table:e1|keep order:false, stats:pseudo
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id,round(f,2),round(f),round(f,1),truncate(f,1) from e1"
RS:0.1|0.1|0.1000000015
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id,round(f,2),round(f,10),truncate(f,1) from e1"
OK
OK
RS:1|0.1;2|2.5;3|-1
OK
RS:1|0.1;2|2.55;3|-1.005
OK
RS:1|0.1;2|2.55;3|-1.005
OK
RS:1|0.10000000149011612;2|2.549999952316284;3|1.0049999952316284
OK
RS:1|0;2|3;3|-1
OK
RS:1|1.1000000014901161;2|5.549999952316284;3|-2.0049999952316284
OK
RS:1|2024-01-31 20:00:00;2|2024-01-31 15:00:00;3|<nil>
OK
OK
RS:1|2024-01-31 12:00:00;2|2024-01-31 13:00:00;3|<nil>
OK
RS:1|2024-01-31 12:00:00;2|2024-01-31 10:00:01;3|<nil>
RS:2024-01-01 05:00:00|2024-01-01 00:05:00
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from e1 where date_add(dt,interval en day_hour)>'2024-01-01' order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id,json_type(s) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select json_type(s) from (select s from e1 limit 3) x"
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select mask_full(en) from (select en from e1 limit 1) x"
