create table t(id bigint primary key, v int, k int, key kk(k))
create table g(x int primary key)
set cte_max_recursion_depth=100000
insert into g with recursive c as (select 0 x union all select x+1 from c where x<9999) select x from c
delete from t
begin optimistic
insert into t select x*2,1,x*2 from g
insert into t select id-1,2,k-1 from t where id>0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin optimistic
insert into t select x*2,1,x*2 from g
insert into t select id+1,2,k+1 from t
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin optimistic
insert into t select x*300,1,x*300 from g
insert into t select id-7,2,k-7 from t where id>0 order by id desc
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin optimistic
insert into t select x*300,1,x*300 from g
insert into t select id+100000000,2,k-100000000 from t use index(kk) order by k desc
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin optimistic
insert into t select x*2,1,x*2 from g
insert into t select id-1,2,k+1 from t use index(kk) where k>0 order by k
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin optimistic
insert into t select x*2,1,x*2 from g
update t set k=k-1 where k>=0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin optimistic
insert into t select x*2,1,x*2 from g
update t use index(kk) set k=k+3 where k>=0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin optimistic
insert into t select x*2,1,x*2 from g
delete from t where k%4=0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*2,1,x*2 from g
insert into t select id-1,2,k-1 from t where id>0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*2,1,x*2 from g
insert into t select id+1,2,k+1 from t
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*300,1,x*300 from g
insert into t select id-7,2,k-7 from t where id>0 order by id desc
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*300,1,x*300 from g
insert into t select id+100000000,2,k-100000000 from t use index(kk) order by k desc
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*2,1,x*2 from g
insert into t select id-1,2,k+1 from t use index(kk) where k>0 order by k
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*2,1,x*2 from g
update t set k=k-1 where k>=0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*2,1,x*2 from g
update t use index(kk) set k=k+3 where k>=0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
delete from t
begin pessimistic
insert into t select x*2,1,x*2 from g
delete from t where k%4=0
select count(*),sum(id),count(distinct id),sum(k),sum(v) from t
select count(*) from t
rollback
