create table t(id int primary key,i bigint,m bigint,mx bigint,n1 bigint,z0 bigint,u bigint unsigned,um bigint unsigned,uh bigint unsigned,d decimal(20,3),dn decimal(65,0),f double,b blob,j json,nn bigint)
insert into t values(1,3,-9223372036854775808,9223372036854775807,-1,0,5,18446744073709551615,9223372036854775808,-0.500,-99999999999999999999999999999999999999999999999999999999999999999,1e308,compress('hello hello hello'),'0',null)
set tidb_enable_vectorized_expression=0
