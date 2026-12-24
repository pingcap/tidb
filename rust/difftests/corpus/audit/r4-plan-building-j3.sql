create table t(id int, a varchar(10))
insert into t values(1,'a'),(2,'b')
-- expect-diff: open audit finding
select (first_value(a) over ()) collate utf8mb4_bin u from t
-- expect-diff: open audit finding
select first_value(a) over () collate utf8mb4_bin u from t
-- expect-diff: open audit finding
select concat((first_value(a) over ()) collate utf8mb4_bin) u from t
-- expect-diff: open audit finding
select 1 from t order by (first_value(a) over ()) collate utf8mb4_bin
select (first_value(a) over ()) in ('a') from t
select (first_value(a) over ()) like 'a' from t
select (first_value(a) over ()) regexp 'a' from t
select (first_value(a) over ()) is null, (row_number() over ()) is true, (row_number() over ()) between 1 and 2 from t
select case row_number() over (order by id) when 1 then 2 else 3 end from t
select cast(row_number() over (order by id) as char) from t
select extract(day from (first_value('2020-01-02') over ())) from t
select (row_number() over (), 1) = (1,1) from t
select -(row_number() over (order by id)) from t
select (select row_number() over ()) from t
-- expect-diff: open audit finding
select @x := row_number() over (order by id) from t
select date_add((first_value('2020-01-02') over ()), interval 1 day) from t
select date_add('2020-01-01', interval (row_number() over (order by id)) day) from t
-- expect-diff: open audit finding
select (row_number() over ()) = any (select 1) from t
-- expect-diff: open audit finding
select (row_number() over (order by id)) in (select 1) from t
select a from t group by a having row_number() over () > 1
select a from t where row_number() over () > 1
select sum(row_number() over ()) from t
select row_number() over (order by row_number() over ()) from t
-- expect-diff: open audit finding
select (sum(id)) collate utf8mb4_bin from t
select id, (min(a) collate utf8mb4_bin) from t group by id
select max(a) collate utf8mb4_bin, id from t
