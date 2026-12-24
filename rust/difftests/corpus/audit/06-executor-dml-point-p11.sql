create table parent(id int primary key)
create table child(id int, pid int, foreign key(pid) references parent(id))
-- expect-diff: open audit finding
desc child
-- expect-diff: open audit finding
select column_name,column_key from information_schema.columns where table_schema=database() and table_name='child'
create table c2(id int, pid int, key k(pid), foreign key(pid) references parent(id))
desc c2
create table c3(id int, pid int)
alter table c3 add foreign key(pid) references parent(id)
desc c3
alter table child add column z int
-- expect-diff: open audit finding
desc child
create table c4(a int, b int, unique key u(a,b))
desc c4
alter table c4 add index (b)
desc c4
alter table c4 drop index u
desc c4
