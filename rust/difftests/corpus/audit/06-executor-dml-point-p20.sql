create table t(a int, b varchar(10), c decimal(5,2) unsigned)
insert into t values(1,'x',1.5),(2,'2x',2.5),(3,'3',3)
set @a='1x'+1
show warnings
set @b=1/0
show warnings
select @a,@b
do 1/0, '1x'+1
show warnings
show tables where '1x'=1
show warnings
-- expect-diff: open audit finding
show warnings
select '1x'+1
show warnings
show count(*) warnings
select @@warning_count
select 1/0
select @@warning_count,@@error_count
select * from nosuch
select @@warning_count,@@error_count
explain update t set a=1/0
show warnings
explain update t set a='1x' where b='1x'+0
show warnings
explain format='brief' delete from t where a='1x'
show warnings
show warnings
insert into t select a,b,c from t
select row_count()
select row_count()
set @x=1
select row_count()
update t set a=1 where a=1
select row_count()
show tables
select row_count()
update t set a=5 where a=1
do 1
select row_count()
update t set a=6 where a=5
explain select 1
select row_count()
delete from t where a=6
begin
select row_count()
commit
select sql_calc_found_rows * from t limit 1
select found_rows()
select found_rows()
select * from t
show warnings
select found_rows()
select * from t
show create table t
select found_rows()
select * from t
explain select * from t
select found_rows()
select * from t
show tables
select found_rows()
select * from t
set @a=1
select found_rows()
select * from t
do 1
-- expect-diff: open audit finding
select found_rows()
select * from t
explain format='brief' analyze select 1
select found_rows()
select * from t
update t set a=9 where a=2
select found_rows()
select * from t
-- expect-diff: open audit finding
select found_rows()
split table t between (0) and ('1x') regions 2
show warnings
split table t between (0) and ('10x') regions 2
select c-5 from t
select cast(c-5 as unsigned) from t
create table t2(a int default '1x')
create table t3(a date default '2020-00-00')
create table t4(a date default '0000-00-00')
set sql_mode=''
create table t2(a int default '1x')
show warnings
create table t3(a date default '2020-00-00')
show warnings
insert into t values('1x','abcdefghijklmn',-1)
show warnings
update t set a=1/0,c=-3
show warnings
delete from t where 1/0 is null and a='1x'
show warnings
set sql_mode='strict_trans_tables,error_for_division_by_zero'
update t set a=1/0
delete from t where 1/0
show warnings
update ignore t set a=1/0,c=-3
show warnings
delete from t where a='1x'
delete ignore from t where a='1x'
show warnings
