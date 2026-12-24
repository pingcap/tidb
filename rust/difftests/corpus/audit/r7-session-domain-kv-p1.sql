select 1/0
selec
-- expect-diff: open audit finding
show warnings
select cast('a' as signed)
select * from nosuch
show warnings
select get_lock('a',-1)
show warnings
select get_lock('a',-1)
select release_lock('A')
select release_all_locks()
select is_used_lock('a')
select get_lock('',1)
select get_lock(null,1)
select get_lock('b',null)
select get_lock('b',99999999999)
show warnings
select get_lock(repeat('x',65),1)
select is_free_lock(repeat('x',65))
select release_lock(repeat('x',65))
select release_all_locks()
select is_used_lock(null)
select is_free_lock('zz')
select get_lock('b',1.5)
select get_lock('b','abc')
show warnings
select release_all_locks()
set @@sql_mode=''
select get_lock('c',-5), release_lock('c'), release_lock('c')
show warnings
