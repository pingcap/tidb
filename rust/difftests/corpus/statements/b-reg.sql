drop table if exists rg1
create table rg1 (id int primary key, c varchar(20) default 'dflt')
insert into rg1 values (1,'secret')
create masking policy p_rg1 on rg1(c) as default(c) enable
select * from rg1
drop masking policy p_rg1 on rg1
create masking policy p_rg2 on rg1(c) as mask_full(c,'X') enable
select upper(c), (select max(c) from rg1), c is null from rg1
select id from rg1 where c = 'secret'
create user if not exists rgu
grant create masking policy on *.* to rgu
show grants for rgu
select embed_text('a','b')
show raw import jobs
select @@tidb_mem_arbitrator_mode
create table rg2 (a int, b int)
create table rg3 (c int, d int)
explain format='brief' select * from rg2 join rg3 on rg2.a=rg3.c where rg2.a < 5 and rg3.c in (1,2,7)
