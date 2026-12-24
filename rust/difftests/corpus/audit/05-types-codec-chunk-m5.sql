create table t(id int primary key,a decimal(65,30),f float,d double)
insert into t(id,a) values(1,99999999999999999999999999999999999.99)
insert into t(id,d) values(2,1e300),(3,-1e300),(4,1e39),(5,3.4028235e38),(6,3.4028236e38),(7,1e-46),(8,1.17549435e-38)
-- expect-diff: open audit finding
select id,cast(a as float) from t where id=1
-- expect-diff: open audit finding
select cast(99999999999999999999999999999999999999999999999999999999999999999 as float)
-- expect-diff: open audit finding
select id,cast(d as float) from t
select cast('1e40' as float)
-- expect-diff: open audit finding
select cast(1e40 as float)+1
select cast(1e40 as float)=0
select cast(1e40 as float)>1e38
create table u(f float)
-- expect-diff: open audit finding
insert into u select d from t where id=2
insert into u values(1e40)
-- expect-diff: open audit finding
insert into u select cast(d as float) from t where id=2
insert ignore into u values(1e40),(-1e40)
show warnings
set sql_mode=''
insert into u values(1e40),(-1e40),(3.4028236e38)
show warnings
-- expect-diff: open audit finding
select * from u
-- expect-diff: open audit finding
select f*10 from u
