create table t(a int primary key, b varchar(300), c int, key(c))
insert into t with recursive x(n) as (select 1 union all select n+1 from x where n<900) select n, repeat('x',300), n%7 from x
insert into t select a+1000,b,c from t
insert into t select a+2000,b,c from t
