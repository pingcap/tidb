create table t(a int)
create view v as select * from t
create sequence sq
show table v regions
show table zr.v regions
show table sq regions
show table v index a regions
show table v partition (p0) regions
show table v distributions
show table nosuch regions
show table t next_row_id
show table v next_row_id
split table v by (1)
split table sq by (1),(2)
split table v between (1) and (10) regions 2
split table v between (1) and (10000) regions 2
split table v index a by (1)
split table sq index `primary` by (1)
split partition table v by (1)
split table v partition(p0) by (1)
split table v by (1,2)
split table v by (null)
split table v by ('a')
