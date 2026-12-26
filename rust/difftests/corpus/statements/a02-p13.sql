explain format='brief' select /*+ inl_join(s2) */ * from s1 join s2 on s1.a=s2.a where s2.a in (3,4,5,6) and s2.c>3
create table t4_0 (a int not null, b int, c int, d varchar(20), primary key (d, a) clustered, key i0 (c, b), key i1 (d(2)), key i2 (d), unique key u (a, c))
create table t4_1 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered, key i0 (b), key i1 (d))
insert into t4_0 with recursive q as (select 1 n union all select n+1 from q where n<300) select n,n%7,n%11,concat('x',n%9) from q
insert into t4_1 with recursive q as (select 1 n union all select n+1 from q where n<300) select n,n%130,n%11,concat('x',n%9) from q
analyze table t4_0,t4_1
explain format='brief' select /*+ use_index(y,i0) */ * from t4_1 y where y.b in (93,118,3,124) and y.a<>19 and y.a>38 and y.d='x6'
explain format='brief' select /*+ use_index(y,i0) */ * from t4_1 y where y.b in (93,118,3,124) and y.a<>19 and y.a>38
