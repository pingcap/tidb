create table cl(a varchar(10), b int, c int, primary key(a,b) clustered, key c(c), unique key uc(c,a), key a(a(1)))
insert into cl values('A',1,1),('b ',2,2),('c',3,null)
admin checksum table cl
admin checksum table cl,cl
create table g(a int, b int, unique key gb(b) global,key(a)) partition by hash(a) partitions 3
admin checksum table g
create temporary table tt(a int)
admin checksum table tt
admin checksum table nosuch
create sequence sq
-- expect-diff: open audit finding
admin checksum table sq
-- expect-diff: open audit finding
admin checksum table information_schema.tables
alter table cl compact
show warnings
alter table cl compact tiflash replica
show warnings
alter table cl compact partition p0 tiflash replica
alter table g compact partition p0 tiflash replica
show warnings
alter table g compact partition px tiflash replica
alter table nosuch compact tiflash replica
alter table sq compact tiflash replica
show warnings
-- expect-diff: open audit finding
recommend index run
recommend index run for 'select * from cl where c=1'
recommend index run for ';'
recommend index show option
recommend index set max_num_index=1
recommend index set nosuch=1
recommend index set max_num_index=1,max_num_index=10000
recommend index run for 'select a from cl where b=1'
recommend index run for 'select a from cl where b=1; select * from g where a>1 and b=2'
-- expect-diff: open audit finding
recommend index run for 'insert into cl values(1,2,3)'
recommend index run for 'select nosuch from cl'
recommend index apply 1
-- expect-diff: open audit finding
recommend index status
load stats ''
-- expect-diff: open audit finding
load stats '/nonexistent'
admin plugins enable x
admin plugins disable x
split table cl between ('a',1) and ('z',1) regions 4
-- expect-diff: open audit finding
split table g index gb between (0) and (1000) regions 4
split table g between (0) and (1000) regions 4
-- expect-diff: open audit finding
split table sq between (0) and (1000) regions 4
split table cl between (1) and ('z') regions 4
split partition table g partition(p0) between (0) and (1000) regions 4
split partition table g partition(px) between (0) and (1000) regions 4
split table cl index c by (1),(2)
split table cl index nosuch by (1),(2)
split table cl by ('a')
split table g between (0) and (1000) regions 2000
split table g between (0) and (1) regions 100
split table g between (100) and (1) regions 100
split table cl index c between ('x') and (1) regions 4
split table cl index c between (null) and (1) regions 4
