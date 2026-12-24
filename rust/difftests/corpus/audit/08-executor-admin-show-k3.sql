create table gp3(a int, b int, c int, key u(b) global) partition by range(a) (partition p0 values less than(10), partition p1 values less than(20))
insert into gp3 values(1,1,1),(12,2,2),(13,null,3)
admin check table gp3
admin cleanup index gp3 u
