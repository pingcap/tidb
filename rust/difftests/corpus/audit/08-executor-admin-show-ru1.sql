create table t(a int primary key, b int, c json, key(b))
insert into t values(1,1,'{"a":1}'),(2,2,'{"a":2}'),(3,3,null)
