create table x1(d date) partition by hash(datediff(d,'2020-01-01')) partitions 2
show create table x1
create table x2(d date)
alter table x2 partition by hash(datediff(d,'2020-01-01')) partitions 2
show create table x2
create table x3(d datetime) partition by range columns(d) (partition p0 values less than ('2020-01-01'))
show create table x3
