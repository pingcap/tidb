set names gb18030
-- expect-diff: open audit finding
select '����', hex('����'), charset('����'), length('����')
-- expect-diff: open audit finding
select '����' as `��`
create table `��`(`��` varchar(20) comment 'ע��' default 'Ĭ��')
insert into `��` values ('��'),('����')
-- expect-diff: open audit finding
select `��`, hex(`��`) from �� where ��='��'
-- expect-diff: open audit finding
select �� from �� order by ��
-- expect-diff: open audit finding
show create table ��
select _utf8mb4'��', hex(_utf8mb4'��'), hex(_gbk'��'), hex(_binary'��'), hex(n'��')
create table e1(a enum('��','��'), b set('��','��'), c varchar(5) charset gbk default '��')
show create table e1
insert into e1 values('��','��,��','��')
select a+0,b+0,hex(c) from e1
create view v�� as select '��' as x, `��` from �� where `��` in ('����')
-- expect-diff: open audit finding
show create view v��
-- expect-diff: open audit finding
select * from v��
-- expect-diff: open audit finding
select '�\\\', hex('�\'), '�S\'x'
-- expect-diff: open audit finding
select column_name, column_comment from information_schema.columns where table_schema='test' and table_name='��'
select concat('��',x'e4b8ad')
-- expect-diff: open audit finding
select * from �� where �� like '��%' or �� = '\��'
-- expect-diff: open audit finding
select �� from ��
select 1 from ��
select 1 ��
create table pt(a varchar(9) charset gbk) partition by list columns(a) (partition p0 values in ('��'), partition p1 values in ('��'))
show create table pt
select tidb_decode_sql_digests('[]'), tidb_encode_sql_digest('select ''��''')
prepare s from 'select "��", hex("��")'
-- expect-diff: open audit finding
execute s
set @a='��'
-- expect-diff: open audit finding
select @a, hex(@a), charset(@a)
select '�', hex('�')
-- expect-diff: open audit finding
select '��'
select hex('� ')
select '�'
insert into e1(c) values ('�')
select `�` from e1
-- expect-diff: open audit finding
select '�\''
select hex('���'), hex('😀'), hex('��')
select 1 /* � */
select 1 -- �
select hex(_utf8mb4'�'), hex(_binary'�')
