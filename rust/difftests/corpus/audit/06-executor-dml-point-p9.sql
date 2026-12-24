create table t(id int primary key, a int, b int, c varchar(20), key(a), key(b), key abc(a,b), key(c))
insert into t values(1,1,1,'a'),(2,2,2,'b'),(3,3,3,'c'),(4,4,4,'d'),(5,null,5,'e'),(6,6,null,'f'),(7,1,7,null)
select /*+ use_index_merge(t,a,b) */ * from t where a=1 or b=2
select /*+ use_index_merge(t,a,b) */ * from t where a>1 or b>5 order by id limit 3
select /*+ use_index_merge(t,a,b) */ * from t where a>1 and b<4
select /*+ use_index_merge(t,a,b) */ * from t where a=1 or b=2 or c='d' order by a limit 2
select /*+ use_index_merge(t,a,b) */ * from t where a in (1,2) or b in (3,4) order by a,id limit 1,2
begin
insert into t values(8,1,8,'n'),(9,9,2,'m')
delete from t where id=1
update t set a=100 where id=2
select /*+ use_index_merge(t,a,b) */ * from t where a=1 or b=2
select /*+ use_index_merge(t,a,b) */ * from t where a=1 or b=2 order by a desc limit 2
select /*+ use_index_merge(t,a,b) */ * from t where a>1 and b<4
select /*+ use_index_merge(t,a,b) */ id from t where a=1 or b=2 for update
rollback
create table mv(id int primary key, j json, k int, index mvi((cast(j as signed array))), index mk(k, (cast(j->'$.x' as char(10) array))))
insert into mv values(1,'[1,2,3]',1),(2,'[2,3]',1),(3,'[]',2),(4,null,2),(5,'{"x":["a","b"]}',1)
insert into mv values(6,'["a"]',1)
insert into mv values(1,'[1,1,1]',1)
select * from mv where 2 member of (j)
select * from mv where json_overlaps(j,'[1,3]')
select * from mv where json_contains(j,'[2,3]')
select /*+ use_index_merge(mv,mvi) */ id from mv where json_contains(j,'[2,3]')
select /*+ use_index_merge(mv,mvi) */ id from mv where json_overlaps(j,'[1,3]') and k=1
select /*+ use_index(mv,mk) */ id from mv where k=1 and 'a' member of (j->'$.x')
begin
insert into mv values(7,'[2,9]',1)
update mv set j='[9]' where id=1
select /*+ use_index_merge(mv,mvi) */ id from mv where 2 member of (j)
select /*+ use_index_merge(mv,mvi) */ id from mv where json_overlaps(j,'[9,3]')
delete from mv where 2 member of (j)
select * from mv
commit
admin check table mv
create table umv(id int primary key, j json, unique index u((cast(j as signed array))))
insert into umv values(1,'[1,2]'),(2,'[3]')
insert into umv values(3,'[2,4]')
insert into umv values(3,'[2,4]') on duplicate key update j='[7,8]'
insert ignore into umv values(3,'[7]'),(4,'[3,9]'),(5,'[10]')
show warnings
replace into umv values(3,'[7,3,11]')
select row_count()
select * from umv
create table p(id int, a int, b int, key(a), key(b), primary key(id)) partition by range(id) (partition p0 values less than (10), partition p1 values less than (100))
insert into p values(1,1,1),(2,2,2),(11,1,3),(12,5,1),(20,3,3)
select /*+ use_index_merge(p,a,b) */ * from p where a=1 or b=1
select /*+ use_index_merge(p,a,b) */ * from p partition(p1) where a=1 or b=1
select /*+ use_index_merge(p,a,b) */ * from p where a=1 or b=1 order by a limit 2
select /*+ use_index(p,a) */ * from p where a>0 order by a desc limit 2
select /*+ use_index(p,a) */ * from p where a>0 order by a
begin
insert into p values(30,1,9),(3,9,1)
delete from p where id=1
select /*+ use_index_merge(p,a,b) */ * from p where a=1 or b=1
select /*+ use_index(p,a) */ * from p where a>0 order by a desc limit 3
select /*+ use_index(p,a) */ b from p where a=1 for update
rollback
create table u(id bigint unsigned primary key, a int unsigned, key(a))
insert into u values(1,1),(9223372036854775808,4294967295),(18446744073709551615,0)
select * from u where id>1 order by id
select * from u where id>1 order by id desc limit 1
select * from u use index(a) where a>=0 order by a desc
begin
insert into u values(9223372036854775807,7),(9223372036854775809,8)
select * from u where id>1 order by id
select * from u where id>1 order by id desc limit 2
select * from u where id<9223372036854775809 order by id desc limit 2
select * from u use index(a) where a>0 order by a limit 2
rollback
create table cl(a varchar(10) collate utf8mb4_unicode_ci, b int, c int, primary key(a,b) clustered, key(c))
insert into cl values('A',1,1),('b',2,2),('C',3,3)
begin
insert into cl values('B',1,2),('d',4,1)
delete from cl where a='a'
select * from cl where a>='B' order by a,b
select * from cl use index(c) where c>0 order by c desc
select * from cl where a='B' order by b desc
update cl set b=b+1 where a='b' order by b desc
select * from cl
commit
select * from cl
