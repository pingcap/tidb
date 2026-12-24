create table g(a int primary key nonclustered, b int, c varchar(20), unique key gb(b) global) partition by hash(a) partitions 3
insert into g values(1,1,'a'),(2,2,'b'),(3,3,'c'),(4,null,null),(5,5,'d')
admin cleanup index g gb
select * from g where b=1
admin check table g
