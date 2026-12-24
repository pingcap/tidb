create table p(id int primary key, s varchar(6), a int, key ks(s))
create table r(id int primary key, c varchar(6) collate utf8mb4_general_ci, s varchar(6), d decimal(6,2), key kc(c))
insert into p values (1,'a',1),(2,'A',2),(3,'b',3),(4,'B',4)
insert into r values (1,'a','a',1),(2,'A','A',2),(3,'b','b',3),(4,'B','B',4),(5,'b ','b ',1)
set @@session.tidb_opt_insubq_to_join_and_agg=0
set @@session.tidb_opt_enable_semi_join_rewrite=0
select id from p where s in (select c from r)
select id from p where exists (select 1 from r where r.c=p.s)
select /*+ semi_join_rewrite(@sel_2) */ id from p where s in (select c from r)
select id from p where s in (select /*+ semi_join_rewrite() */ c from r)
explain select id from p where s in (select /*+ semi_join_rewrite() */ c from r)
select id from p where exists (select /*+ semi_join_rewrite() */ 1 from r where r.c=p.s)
explain select id from p where exists (select /*+ semi_join_rewrite() */ 1 from r where r.c=p.s)
set @@session.tidb_opt_enable_semi_join_rewrite=1
select id from p where s in (select c from r)
select id from p where exists (select 1 from r where r.c=p.s)
set @@session.tidb_opt_enable_semi_join_rewrite=0
set @@session.tidb_opt_insubq_to_join_and_agg=1
select id from p where s in (select c from r)
explain select id from p where s in (select c from r)
select /*+ hash_join_build(p) */ id from p where s in (select c from r)
select /*+ inl_hash_join(r@sel_2) */ id from p where s in (select c from r)
explain select /*+ inl_hash_join(r@sel_2) */ id from p where s in (select c from r)
select id from p where s in (select /*+ hash_agg() */ c from r)
