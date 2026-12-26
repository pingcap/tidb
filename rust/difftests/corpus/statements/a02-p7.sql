create table s1(a int,b int,c int,e int,key ia(a),key iab(a,b))
create table s2(a int,b int,c int,e int,key ia(a),key iab(a,b))
insert into s1 with recursive q as (select 1 n union all select n+1 from q where n<600) select n%50,n%7,n%11,if(n%5=0,null,n) from q
insert into s2 with recursive q as (select 1 n union all select n+1 from q where n<600) select n%60,n%13,n%11,n from q
analyze table s1,s2
explain format='brief' select /*+ inl_join(s2) */ * from s1 join s2 on s1.a=s2.a where (s2.a,s2.b)>(36,7)
explain format='brief' select /*+ inl_join(s2) */ * from s1 join s2 on s1.a=s2.a where s2.a in (3,4,5,6) and s2.c>3
create table t4_0 (a int not null, b int, c int, d varchar(20), primary key (d, a) clustered, key i0 (c, b), key i1 (d(2)), key i2 (d), unique key u (a, c))
create table t4_1 (a int not null, b int not null, c int, d varchar(20), primary key (a) clustered, key i0 (b), key i1 (d))
insert into t4_0 with recursive q as (select 1 n union all select n+1 from q where n<300) select n,n%7,n%11,concat('x',n%9) from q
insert into t4_1 with recursive q as (select 1 n union all select n+1 from q where n<300) select n,n%130,n%11,concat('x',n%9) from q
analyze table t4_0,t4_1
explain format='brief' select /*+ inl_hash_join(y) */ y.a from t4_0 x join t4_1 y on x.a = y.b where x.a in (93,118,3,124) and y.a<>19 and y.a>38 and y.d='x6'
explain format='brief' select /*+ inl_hash_join(y) */ x.d, y.a, min(y.b), count(*) from t4_0 x join t4_1 y on x.a = y.b where x.b <> 0 and x.a in (93, 118, 3, 124) group by x.d,y.a
create table t2_0 (a int not null, b int, c int, d varchar(20), primary key (a, b) clustered, key i0 (c), key i1 (c, d))
insert into t2_0 with recursive q as (select 1 n union all select n+1 from q where n<600) select n%50,n,n%200,concat('x',n%9) from q
analyze table t2_0
explain format='brief' select x.c, x.a, max(x.b), count(*) from t2_0 x use index(i0) where x.a = 25 and x.c between 159 and 172 group by x.c, x.a
create table t3_1 (a int not null, b int not null, c int, d varchar(20), primary key (d, a) clustered, key i0 (d, b))
insert into t3_1 with recursive q as (select 1 n union all select n+1 from q where n<600) select n,n%7,n%11,elt(1+n%8,'aa1','xb2','zc3','ba13','q1','q2','q3','q4') from q
analyze table t3_1
explain format='brief' select /*+ use_index_merge(x) */ x.a, x.d, x.b, x.c from t3_1 x where ((x.d is null or x.d in ('aa1', 'xb2', 'zc3')) or x.d = 'ba13') order by x.b
explain format='brief' select /*+ use_index_merge(x,i0) */ x.a, x.d, x.b, x.c from t3_1 x where x.d = 'aa1' or x.d = 'ba13' order by x.b
create table mt(a int,b int,c int)
alter table mt set tiflash replica 1
