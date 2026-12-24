create table c1(id int primary key,a decimal(5,2), b decimal(10,4), ti tinyint, d decimal(20,4))
insert into c1 values(1,7.5,2.25,3,10.5)
create view v1 as select ti div d a1, d div ti a2, d mod ti a3, d/ti a4, ti div 1.5 a5, 7.5 div 2 a6 from c1
-- expect-diff: open audit finding
desc v1
select * from v1
create table t2(x decimal(65,30))
insert into t2 select d div ti from c1
select * from t2
select d div ti union select 1 from c1
select d div ti from c1 union select 1.55
select concat(d div ti), cast(d div ti as char), json_array(d div ti), (d div ti)/3 from c1
