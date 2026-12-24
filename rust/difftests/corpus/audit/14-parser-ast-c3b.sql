set names utf8
select '中文', hex('中文'), charset('中文'), length('中文')
select '中文' as `列`
create table `表`(`列` varchar(20) comment '注释' default '默认')
insert into `表` values ('中'),('文字')
select `列`, hex(`列`) from 表 where 列='中'
select 列 from 表 order by 列
show create table 表
select _utf8mb4'中', hex(_utf8mb4'中'), hex(_gbk'中'), hex(_binary'中'), hex(n'中')
create table e1(a enum('中','国'), b set('中','国'), c varchar(5) charset gbk default '中')
show create table e1
insert into e1 values('中','国,中','国')
select a+0,b+0,hex(c) from e1
create view v中 as select '中' as x, `列` from 表 where `列` in ('文字')
-- expect-diff: open audit finding
show create view v中
select * from v中
-- expect-diff: open audit finding
select '誠\\', hex('誠'), '許\'x'
-- expect-diff: open audit finding
select column_name, column_comment from information_schema.columns where table_schema='test' and table_name='表'
select concat('中',x'e4b8ad')
select * from 表 where 列 like '中%' or 列 = '\中'
select 中 from 表
select 1 from 中
select 1 中
create table pt(a varchar(9) charset gbk) partition by list columns(a) (partition p0 values in ('中'), partition p1 values in ('国'))
show create table pt
select tidb_decode_sql_digests('[]'), tidb_encode_sql_digest('select ''中''')
prepare s from 'select "中", hex("中")'
execute s
set @a='中'
select @a, hex(@a), charset(@a)
select '�', hex('�')
select '��'
select hex('� ')
select '�'
-- expect-diff: open audit finding
insert into e1(c) values ('�')
-- expect-diff: open audit finding
select `�` from e1
select '�\''
select hex('���'), hex('😀'), hex('��')
select 1 /* � */
select 1 -- �
select hex(_utf8mb4'�'), hex(_binary'�')
