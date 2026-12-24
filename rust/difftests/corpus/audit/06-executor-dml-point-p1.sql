create table s1(v varchar(20))
insert into s1 values('abc'),('5')
create table t1(a int, b varchar(3), c date, d decimal(4,1), e tinyint, y year, f enum('x','y'), g timestamp, j json, bi bit(3))
-- expect-diff: open audit finding
insert into t1(a) select 'abc'
-- expect-diff: open audit finding
insert into t1(a) select v from s1
-- expect-diff: open audit finding
insert into t1(b) select 'abcdef'
-- expect-diff: open audit finding
insert into t1(c) select '2020-13-01'
-- expect-diff: open audit finding
insert into t1(d) select 123456
-- expect-diff: open audit finding
insert into t1(e) select 1000
-- expect-diff: open audit finding
insert into t1(y) select 'zz'
-- expect-diff: open audit finding
insert into t1(f) select 'q'
-- expect-diff: open audit finding
insert into t1(g) select '2020-02-30'
insert into t1(j) select '{'
-- expect-diff: open audit finding
insert into t1(bi) select 100
insert ignore into t1(a) select 'abc'
show warnings
insert ignore into t1(b) select 'abcdef'
show warnings
insert ignore into t1(c) select '2020-13-01'
-- expect-diff: open audit finding
show warnings
insert ignore into t1(d) select 123456
show warnings
insert ignore into t1(e) select 1000 union all select 2000
show warnings
insert ignore into t1(y) select 'zz'
show warnings
insert ignore into t1(f) select 'q'
show warnings
insert ignore into t1(g) select '2020-02-30'
-- expect-diff: open audit finding
show warnings
insert ignore into t1(j) select '{'
show warnings
insert ignore into t1(bi) select 100
show warnings
insert into t1(a) values ('abc')
insert into t1(b) values ('abcdef')
insert into t1(c) values ('2020-13-01')
insert into t1(d) values (123456)
insert into t1(e) values (1000)
insert into t1(y) values ('zz')
insert into t1(f) values ('q')
insert into t1(g) values ('2020-02-30')
insert into t1(j) values ('{')
insert into t1(bi) values (100)
insert ignore into t1(a,b,c,d,e,y,f,g,bi) values ('abc','abcdef','2020-13-01',123456,1000,'zz','q','2020-02-30',100)
show warnings
insert ignore into t1(j) values ('{')
show warnings
-- expect-diff: open audit finding
select * from t1
create table ta(a tinyint primary key auto_increment, b int)
insert into ta values(126,1)
insert into ta(b) values(2),(3)
select * from ta
insert ignore into ta(b) values(2),(3)
show warnings
-- expect-diff: open audit finding
insert ignore into ta(b) select 5
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
insert ignore into ta(b) select 5 union all select 6
-- expect-diff: open audit finding
show warnings
insert ignore into ta(b) values(9) on duplicate key update b=100
show warnings
select * from ta
insert ignore into ta(b) select 9 on duplicate key update b=101
show warnings
select * from ta
replace into ta(b) values(2)
replace into ta(b) select 2
select * from ta
set sql_mode=''
insert into ta(b) values(2),(3)
show warnings
insert into ta(b) select 5
show warnings
replace into ta(b) values(2)
show warnings
insert into ta(b) values(9) on duplicate key update b=102
show warnings
select * from ta
insert into t1(a) select 'abc'
show warnings
insert into t1(b) select 'abcdef'
show warnings
insert into t1(c) select '2020-13-01'
-- expect-diff: open audit finding
show warnings
insert into t1(j) select '{'
insert into t1(f) select 'q'
show warnings
