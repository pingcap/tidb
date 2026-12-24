create table k1(a varchar(20), b int) partition by key(a) partitions 7
insert into k1 values('a',1),('A',2),('a ',3),('a  ',4),(null,5),('',6),('zzz',7),('é',8),('e',9),('中文',10),(' a',11)
select b,(select group_concat(x.b order by b) from k1 partition(p0) x) from k1 where b=1
select group_concat(b order by b) from k1 partition(p0)
select group_concat(b order by b) from k1 partition(p1)
select group_concat(b order by b) from k1 partition(p2)
select group_concat(b order by b) from k1 partition(p3)
select group_concat(b order by b) from k1 partition(p4)
select group_concat(b order by b) from k1 partition(p5)
select group_concat(b order by b) from k1 partition(p6)
create table k2(a varchar(20) collate utf8mb4_general_ci, b int, c varbinary(10), d decimal(10,3), e double, f datetime(3), g float, h bigint unsigned, i date, j time(2), k year, l enum('x','y'), m char(5), n bit(10)) partition by key(a) partitions 5
insert into k2 values('a',1,'a ',1.5,1e20,'2020-01-01 10:00:00.123',1.1,18446744073709551615,'2020-01-01','10:00:00.12',2020,'x','a ',b'101'),('A',2,'a',-1.500,0.1,'2020-01-01 10:00:00',1e10,0,null,'-10:00:00',1999,'y','A',b'0'),('é',3,x'00ff',0,-0.0,'0001-01-01',3.25,1,'9999-12-31','0:0:0',null,null,'',null)
select group_concat(b order by b) from k2 partition(p0)
select group_concat(b order by b) from k2 partition(p1)
select group_concat(b order by b) from k2 partition(p2)
select group_concat(b order by b) from k2 partition(p3)
select group_concat(b order by b) from k2 partition(p4)
alter table k2 partition by key(c) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(d) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(e) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(f) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(g) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(h,i) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(j,k) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(l,m) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
alter table k2 partition by key(n) partitions 11
select group_concat(b order by b) from k2 partition(p0,p1,p2)
select group_concat(b order by b) from k2 partition(p3,p4,p5)
select group_concat(b order by b) from k2 partition(p6,p7)
select group_concat(b order by b) from k2 partition(p8,p9)
create table rc(a datetime(3), b varchar(10), c int) partition by range columns(a,b) (partition p0 values less than ('2020-01-01 10:00:00.1234','m'), partition p1 values less than ('2020-06-01', maxvalue), partition p2 values less than (maxvalue, maxvalue))
show create table rc
insert into rc values('2020-01-01 10:00:00.123','a',1),('2020-01-01 10:00:00.123','z',2),(null,null,3),('2020-06-01',null,4),('2020-06-01','zz',5),('2021-01-01','',6),('2020-01-01 10:00:00.124','a',7)
select c from rc partition(p0)
select c from rc partition(p1)
select c from rc partition(p2)
select c from rc where a='2020-01-01 10:00:00.123' and b='z'
create table rd(a datetime, c int) partition by range columns(a) (partition p0 values less than ('2020-01-01 10:00:00.6'), partition p1 values less than (maxvalue))
show create table rd
insert into rd values('2020-01-01 10:00:00',1),('2020-01-01 10:00:01',2)
select c from rd partition(p0)
create table rv(a varchar(10) collate utf8mb4_general_ci, c int) partition by range columns(a) (partition p0 values less than ('b'), partition p1 values less than ('M'), partition p2 values less than (maxvalue))
insert into rv values('A',1),('B',2),('b',3),('l',4),('M',5),('m',6),('Z',7),(null,8),('b ',9)
select c from rv partition(p0)
select c from rv partition(p1)
select c from rv partition(p2)
select c from rv where a='B'
create table lc(a varchar(10) collate utf8mb4_general_ci, b int, c int) partition by list columns(a,b) (partition p0 values in (('a',1),('b',2)), partition p1 values in (('a',2),('c',null),(null,1)), partition pd default)
insert into lc values('A',1,1),('a ',2,2),('C',null,3),(null,1,4),('x',1,5),(null,null,6),('b',1,7)
select c from lc partition(p0)
select c from lc partition(p1)
select c from lc partition(pd)
create table li(a bigint unsigned, c int) partition by list(a) (partition p0 values in (1,18446744073709551615), partition p1 values in (null,3))
insert into li values(18446744073709551615,1),(null,2),(3,3)
insert into li values(4,4)
insert into li values(18446744073709551614,4)
select c from li partition(p0)
select c from li partition(p1)
create table ri(a bigint unsigned, c int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (18446744073709551615))
insert into ri values(18446744073709551614,1),(9223372036854775808,2)
insert into ri values(18446744073709551615,3)
select c from ri partition(p1)
create table ts(a timestamp, c int) partition by range(unix_timestamp(a)) (partition p0 values less than (1577836800), partition p1 values less than (maxvalue))
set time_zone='+08:00'
insert into ts values('2020-01-01 07:59:59',1),('2020-01-01 08:00:00',2)
select c from ts partition(p0)
set time_zone='+00:00'
insert into ts values('2020-01-01 00:00:00',3),('2019-12-31 23:59:59',4)
select c from ts partition(p0)
select * from ts where a='2020-01-01 00:00:00'
create table hb(a bit(64), b int) partition by hash(a) partitions 3
insert into hb values(b'1111111111111111111111111111111111111111111111111111111111111111',1)
insert into hb values(5,1),(6,2)
select b from hb partition(p2)
create table h2(a datetime, b int) partition by hash(to_days(a)) partitions 5
insert into h2 values('0000-00-00',1)
set sql_mode=''
insert into h2 values('0000-00-00',1),('2020-02-30',2),('2020-01-01',3)
select b from h2 partition(p0)
select b from h2 partition(p1)
select b from h2 partition(p2)
select b from h2 partition(p3)
