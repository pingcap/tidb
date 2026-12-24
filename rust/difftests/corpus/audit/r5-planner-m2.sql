create table t15(id int primary key,s varchar(40))
insert into t15 values(1,'abc'),(2,'2024-01-07'),(3,null),(4,'ab_x')
select id from t15 where s in (select unix_timestamp(s) from t15)
select id from t15 where unix_timestamp(s)=1
select id from t15 where cast(s as decimal(10,2))=1
select id from t15 where cast(s as double) = unix_timestamp(s)
select id from t15 where s = unix_timestamp(s)
create masking policy p on t15(s) as (unix_timestamp(s)) enable
select id from t15 where s in (select s from t15)
select id from t15 where s=(select s from t15 where id=1)
select convert(s using latin1),convert(s using gbk) from t15
create table u(id int primary key, s varchar(20))
insert into u values(1,'abc')
create masking policy p2 on u(s) as (convert(mask_full(s) using gbk)) enable
select * from u
select id from u where s in (select 'abc')
select id from u where 'abc' in (select s from u)
select id from u where 'XXX' in (select s from u)
select id from u where 'abc'=(select s from u)
