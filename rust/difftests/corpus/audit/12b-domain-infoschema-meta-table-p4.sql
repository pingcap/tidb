create table p(id int primary key, b int) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than(30), partition p3 values less than(40))
create table z(id int primary key)
insert into z values(1)
insert into p values(1,1),(11,1),(21,1),(31,1)
begin pessimistic
select * from z for update
insert into p values(1,2),(12,2),(22,2),(32,2)
rollback
