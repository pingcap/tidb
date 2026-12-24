create table a3(a varchar(6), b int, c int, primary key(a,b) clustered, unique key(c))
insert into a3 values('a',1,1),('b',2,2)
update a3 set a=default where c=77
-- expect-diff: open audit finding
update a3 set a=default where c=18446744073709551615
update a3 set a=default where c=1
-- expect-diff: open audit finding
update a3 set b=default where a=x'61' and b=18446744073709551615
-- expect-diff: open audit finding
update a3 set a=default(a) where c=18446744073709551615
update a3 set a=default where 1=0
insert into a3(b,c) values(5,5)
insert into a3(a,b,c) values(default,6,6)
select * from a3
show create table a3
select column_name,column_default,is_nullable from information_schema.columns where table_name='a3' and table_schema=database() order by 1
create table b3(a int, b int, primary key(a,b))
-- expect-diff: open audit finding
update b3 set a=default where a=18446744073709551615
update b3 set a=default where 1=0
create table c3(a int not null, b int, key(a))
update c3 set a=default where a=18446744073709551615
update c3 set a=default where 1=0
update c3 set b=nosuch where 1=0
