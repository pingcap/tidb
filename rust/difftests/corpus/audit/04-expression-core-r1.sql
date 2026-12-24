create table s1 (id int primary key, a int, b int, unique key uk((tidb_shard(a)), a))
insert into s1 values (1,1,1),(2,2,2),(3,3,3),(4,100,4),(5,200,5)
select * from s1 where a = 100
explain format='brief' select * from s1 where a = 100
prepare st from 'select * from s1 where a = ?'
set @a=100, @b=200
-- expect-diff: open audit finding
execute st using @a
-- expect-diff: open audit finding
execute st using @b
-- expect-diff: open audit finding
execute st using @b
prepare st2 from 'select * from s1 where a in (?,?)'
set @c=1,@d=3
execute st2 using @a,@b
execute st2 using @c,@d
execute st2 using @a,@d
create table b1 (id int primary key, v varbinary(20), c varchar(20) collate utf8mb4_bin, g varchar(20) collate utf8mb4_general_ci, key iv(v), key ic(c), key ig(g))
insert into b1 values (1, x'FF25', 'a', 'a'),(2,x'FF26','A','A'),(3,x'FF','a ','a '),(4,x'00','ab','AB'),(5,x'8081','é','é'),(6,null,null,null),(7,'','','')
select id from b1 use index(iv) where v like x'FF25'
-- expect-diff: open audit finding
explain format='brief' select id from b1 use index(iv) where v like x'FF25'
select id from b1 use index(iv) where v like x'FF5C25'
-- expect-diff: open audit finding
explain format='brief' select id from b1 use index(iv) where v like x'FF5C25'
select id from b1 use index(iv) where v like x'805F'
select id from b1 use index(ic) where c like 'a%'
select id from b1 use index(ig) where g like 'a%'
select id from b1 use index(ig) where g like 'a_'
select id from b1 use index(ic) where c like 'a_'
select id from b1 use index(ic) where c like 'a'
select id from b1 use index(ig) where g like 'a'
-- expect-diff: open audit finding
explain format='brief' select id from b1 use index(ig) where g like 'a_'
-- expect-diff: open audit finding
explain format='brief' select id from b1 use index(ig) where g like 'ab%'
explain format='brief' select id from b1 use index(ic) where c like 'a %'
