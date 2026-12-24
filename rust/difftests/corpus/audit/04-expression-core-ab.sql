create table t(i int, u bigint unsigned, r double, d decimal(10,2), s varchar(20), sb varbinary(20), g varchar(20) collate utf8mb4_general_ci, dt datetime(3), da date, tm time(2), ts timestamp, j json, b bit(8), e enum('a','b'), st set('a','b'), y year, v vector(2), f float, k varchar(10) charset gbk)
insert into t values (1,18446744073709551615,-1.5,2.55,'12abc',x'80ff','ÀB','2020-02-29 23:59:59.999','2020-12-31','-838:59:59','2038-01-19 03:14:07','{"a": [1, 2]}',b'01100001','a','a,b',1901,'[1,2]',1.1,'中文')
insert into t values (-3,0,1e300,-99999999.99,'2020-01-02 03:04:05.678','','a ','1000-01-01','0001-01-01','23:59:59.99','1970-01-02','"1.5"',b'0',null,'',2155,'[0,0]',-0.0,'a')
insert into t values (2147483647,3,0,0,'-1.5e3','abc','$.a','9999-12-31 23:59:59','9999-12-31','00:00:00','2020-03-08 02:30:00','[1,"x",null]',b'11111111','b','b',2000,'[-1,1e10]',3e38,'')
insert into t(i) values (null)
insert into t(i,s,j,g,dt) values (0,'','null','%','2021-01-01')
set tidb_enable_vectorized_expression=1
