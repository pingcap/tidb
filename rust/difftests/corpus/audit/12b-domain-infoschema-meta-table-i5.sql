create table ix2 (a varchar(20), b text, c json, key a5(a(5)), key ab(a desc, b(3)), key mv((cast(c as signed array))), unique key uq(a))
create table fk1 (id int primary key, x int, key(x))
create table fk2 (id int, y int, constraint fkx foreign key (y) references fk1(x) on delete cascade on update set null, constraint fky foreign key (id) references fk1(id))
create table fk3 (id int, y int)
alter table fk3 add constraint fkx foreign key (y) references fk1(x)
-- expect-diff: open audit finding
show columns from fk2
show columns from fk3
show create table fk2
select table_name,index_name,non_unique,seq_in_index,column_name,collation,cardinality,sub_part,packed,nullable,index_type,comment,index_comment,is_visible,expression from information_schema.statistics where table_schema=database()
-- expect-diff: open audit finding
select @@tidb_plan_replayer_file_retention_time, @@tidb_enable_on_duplicate_expression_reuse
