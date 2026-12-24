create table t(id bigint unsigned primary key, v int)
insert into t values(18446744073709551615,1),(9223372036854775808,2),(1,3),(9223372036854775807,4)
select * from t where id=18446744073709551615
select * from t where id=-1
select * from t where id in (18446744073709551615,-1,1,9223372036854775808)
select * from t where id in (18446744073709551615,1) order by id desc
select * from t where id=1.0
select * from t where id=1.5
select * from t where id='1'
select * from t where id='1x'
select * from t where id in ('1',1.5,null)
select * from t where id=null
update t set v=9 where id=18446744073709551615
delete from t where id in (9223372036854775808,1)
select * from t
create table s(a int, b varchar(10) collate utf8mb4_general_ci, c decimal(8,2), d datetime, e enum('x','y'), f float, bi binary(4), ch char(5), primary key(a,b) clustered, unique key uc(c), unique key ud(d), unique key ue(e), unique key uf(f), unique key ubi(bi), unique key uch(ch), unique ucd(c,d))
insert into s values(1,'aB',1.5,'2020-01-01','x',1.1,'a','ch  '),(2,'b',null,null,null,null,null,null),(3,'c',null,null,null,null,null,null),(4,'d ',2.25,'2021-01-01 10:00:00','y',2.5,'ab\0\0','x')
select * from s where a=1 and b='AB'
select * from s where a=1 and b='ab '
select * from s where (a,b) in ((1,'AB'),(4,'D'),(9,'z'))
select a from s where c=1.5
select a from s where c=1.50
select a from s where c='1.5'
select a from s where c=1.501
select a from s where c is null
select a from s where c in (1.5,2.25,3)
select a from s where d='2020-01-01'
select a from s where d='2020-01-01 00:00:00.0'
select a from s where d=20200101
select a from s where d in ('2020-01-01','2021-01-01 10:00:00')
select a from s where d='bad'
select a from s where e='x'
select a from s where e=1
select a from s where e in ('x','zz')
select a from s where f=1.1
select a from s where f=2.5
select a from s where bi='a'
select a from s where bi='a\0\0\0'
select a from s where bi='ab\0\0'
select a from s where ch='ch'
select a from s where ch='ch  '
select a from s where ch='x' and a=5
select a from s where c=1.5 and d='2020-01-01'
select a from s where (c,d) in ((1.5,'2020-01-01'),(2.25,'2021-01-01 10:00:00'))
begin
update s set c=9.99 where c=1.5
select a,c from s where c=9.99
select a,c from s where c=1.5
select a,c from s where c in (1.5,9.99,2.25)
select a,c from s where c in (1.5,9.99,2.25) for update
delete from s where a=4 and b='d'
select a,c from s where c in (1.5,9.99,2.25) for update
select a from s where (a,b) in ((1,'AB'),(4,'D'),(9,'z')) for update
rollback
create table pp(id int, v int, primary key(id)) partition by hash(id) partitions 4
insert into pp values(1,1),(2,2),(3,3),(4,4),(5,5)
select * from pp where id=3
select * from pp partition(p1) where id=3
select * from pp partition(p3) where id=3
select * from pp where id in (1,3,5,77)
select * from pp partition(p1,p2) where id in (1,3,5,77)
select * from pp where id in (1,3,5,77) order by id desc limit 2
create table pr(id int, v int, unique key(id)) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))
insert into pr values(1,1),(12,2),(null,3),(null,4)
select * from pr where id=100
select * from pr where id in (1,12,100,null)
select * from pr where id is null
update pr set v=v+1 where id=12
update pr set id=13 where id=12
delete from pr where id in (13,1)
select * from pr
create table pl(a varchar(10) collate utf8mb4_general_ci, v int, unique key(a)) partition by list columns(a) (partition p0 values in ('a','b'), partition p1 values in ('c',null))
insert into pl values('A',1),('c',2),(null,3)
insert into pl values('z',1)
select * from pl where a='a'
select * from pl where a in ('A','B','C','z')
select * from pl where a='z'
create table gi(id int, v int, k int, unique key uk(k) global, key(v)) partition by hash(id) partitions 3
insert into gi values(1,1,1),(2,2,2),(3,3,3),(4,4,4)
insert into gi values(5,5,1)
insert into gi values(5,5,1) on duplicate key update id=6
select * from gi
select * from gi where k=1
select * from gi where k in (1,2,3)
select * from gi partition(p0) where k=1
select * from gi partition(p0) where k in (1,2,3)
replace into gi values(9,9,2),(10,10,3)
select row_count()
select * from gi
update gi set id=id+1 where k<4
select * from gi use index(uk) where k>0
admin check table gi
select * from t where id=1 and id=2
select * from t where id=9223372036854775808
select 1 from t where id=18446744073709551616
select v from t where id=18446744073709551615 or id=1
