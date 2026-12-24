create table t(a int, f double default 1.5e10, b bit(9) default b'101', c varbinary(5) default x'41', s varchar(20) default 'a\\b''c', e double generated always as (a*1.5e-3), g varchar(20) generated always as (concat('a\\''b', a)), h varbinary(10) generated always as (concat(x'0aff', a)), i int generated always as (a+b'0011'), j decimal(20,3) generated always as (a+1.50), k int generated always as (a is true), l double generated always as (a+1e300), m bigint unsigned generated always as (a+18446744073709551610), n varchar(30) generated always as (concat(_latin1'x', _utf8mb4'y', _binary'z', N'n')))
show create table t
create view v as select 1.50, 1e5, 1.5e-10, b'0011', x'0aff', 0xff, 'a\\b''c"d', _latin1'x', _utf8mb4'x' as z, true, false, null, -5, 18446744073709551615, 99999999999999999999999.5, .5, 5., 0b01, date'2020-01-01', time'10:11:12.5', timestamp'2020-01-01 00:00:00', "x\ny", 'tab\t%\_', N'q', 1e-7, 1e21,1.0e0
-- expect-diff: open audit finding
show create view v
-- expect-diff: open audit finding
select * from v
create table c1(a varchar(10) check (a <> 'x\\y'), b int check (b < 1.50e2 and b <> x'41'))
show create table c1
prepare s from 'select ?+1.50, b\'11\''
create table p(a int, b varchar(10)) partition by list columns(b)(partition p0 values in ('a\\b','c''d',null), partition p1 values in (_utf8mb4'zz'))
show create table p
create table p2(a double) partition by range columns(a)(partition p0 values less than (1))
