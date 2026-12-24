create table t(id int primary key, a int)
create table y(id int primary key, a int)
create table z(v int, w int, key(v))
insert into t with recursive c as (select 1 n union all select n+1 from c where n<200) select n,n%7 from c
insert into y select id,a+1 from t
insert into z select id%21,id from t where id<=20
insert into z values(0,100)
select @@tidb_opt_join_reorder_through_proj
set tidb_opt_join_reorder_through_proj=off
set tidb_opt_join_reorder_threshold=0
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d left join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v join t t4 on t4.id=d.id+1
select count(*)>0,sum(d.k<>z.v) from (select id,r,r+1 k from (select id,a r from t) q) d join z on d.k=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v
set tidb_opt_join_reorder_through_proj=off
set tidb_opt_join_reorder_threshold=10
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d left join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v join t t4 on t4.id=d.id+1
select count(*)>0,sum(d.k<>z.v) from (select id,r,r+1 k from (select id,a r from t) q) d join z on d.k=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v
set tidb_opt_join_reorder_through_proj=on
set tidb_opt_join_reorder_threshold=0
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d left join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v join t t4 on t4.id=d.id+1
select count(*)>0,sum(d.k<>z.v) from (select id,r,r+1 k from (select id,a r from t) q) d join z on d.k=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v
set tidb_opt_join_reorder_through_proj=on
set tidb_opt_join_reorder_threshold=10
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d left join z on d.k = z.v
select count(*)>0 c, sum(d.k<>z.v) bad, sum(d.r+1<>d.k) bad2 from (select x.id, x.r, x.r+1 k from (select id, a r from t) x join y on x.id=y.id) d join z on d.k = z.v join t t4 on t4.id=d.id+1
select count(*)>0,sum(d.k<>z.v) from (select id,r,r+1 k from (select id,a r from t) q) d join z on d.k=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v join y on y.id=d.id
select count(*)>0,sum(d.r+1<>z.v) from (select id,a r from t) d join z on d.r+1=z.v
