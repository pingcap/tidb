create table t(id int primary key auto_increment, a int, key(a))
insert into t(a) values (1),(2),(3)
-- expect-diff: open audit finding
explain format='brief' select * from t where id=last_insert_id()
explain format='brief' select * from t where id=last_insert_id(2)
-- expect-diff: open audit finding
explain format='brief' select * from t where a>last_insert_id()
select * from t where id=last_insert_id()
-- expect-diff: open audit finding
explain format='brief' update t set a=1 where id=last_insert_id()
-- expect-diff: open audit finding
explain format='brief' select last_insert_id()+1 from t
select last_insert_id(7),last_insert_id()
select last_insert_id()
explain format='brief' select * from t where a=found_rows()
explain format='brief' select * from t where a=row_count()
explain format='brief' select * from t where a=@a
explain format='brief' select * from t where a=database()
