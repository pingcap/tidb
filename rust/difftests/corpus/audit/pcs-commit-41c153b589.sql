create table hp(k int default 1) partition by hash(k) partitions 3
create table hn(k int default -1)
insert into hn values(-1)
alter table hp exchange partition p1 with table hn
