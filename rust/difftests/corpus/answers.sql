admin show slow
admin show ddl job queries
admin show ddl job queries 1,
admin show ddl job queries ,1
admin show ddl job queries limit
admin show ddl job queries limit 5,
admin show ddl job queries limit 5 offset
admin show 't' next_row_id
admin show @t next_row_id
admin check index 't' status
admin checksum table a.'t'
admin set bdr ignored primary
admin unset bdr
admin reload cluster
admin create workload
admin plugins
admin plugins disable
admin plugins foo p1
admin plugins enable 'p'
admin plugins enable select
ADMIN ALTER DDL JOBS 10 THREAD := -3, BATCH_SIZE = +100
admin alter ddl jobs 1 'Foo'=2
admin alter ddl jobs 1 @foo=2
admin alter ddl jobs 1 3=2
admin cancel ddl jobs 1,
admin cancel ddl job 1
admin cancel ddl foo 1
admin pause ddl job 1
admin pause ddl foo 1
admin resume ddl job 1
admin resume ddl foo 1
ALTER TABLE t ALTER COLUMN @a DROP DEFAULT
ALTER TABLE t RENAME COLUMN 'a' TO @b
ALTER TABLE t RENAME INDEX 'a' TO @b
alter table t placement fourreplicas
analyze local incremental table 't' partition @p index @i,@j with 1 topn,2 buckets
analyze incremental table t all columns with 2 topn
analyze incremental table t predicate columns
analyze incremental table t columns a,b with 1 buckets
analyze incremental table t update histogram on a with 1 buckets
create global binding from history using 'digest'
drop binding for grant select on t to u
set binding enabled for grant select on t to u
create binding
create binding from history using
create binding from history using plan digest 'x',
drop binding
drop binding for sql ignored
drop binding for sql digest 'x',
create global temporary table t (id int) on commit delete rows split region table by (1)
create table t (id int) split index @idx by (1)
create user ttt require with
split table t between (1) and (2) regions -1
split table t between (1) and (2) regions +2
split table t between (1) and (2) regions -9223372036854775808
create algorithm = unexpected view v as select 1
create database 'app'
create database app char utf8 placement 123
alter database 'db1' charset utf8
alter database character utf8 placement p
split table t by ()
DROP INDEX 1 ON 't'
RENAME TABLE 'a' TO 'b'
DROP VIEW 'v' CASCADE
TRUNCATE 't'
DROP PROCEDURE IF EXISTS 'db'.'p'
DROP STATS 't' PARTITION @p
ANALYZE TABLE 't' PARTITION 'p' INDEX 'i',@j WITH 1 TOPN
ANALYZE TABLE t COLUMNS @a,'b'
ANALYZE TABLE t UPDATE HISTOGRAM ON @a,'b'
alter table t compact tikv
alter table t compact partition 'p'
alter table pt exchange partition 'p' with table a.1
alter table pt drop partition 'p', @q
alter table t rename to 'x'
alter table t add index idx(a) comment 'old' comment 'new' global local invisible invisible where a > 1 where b > 2
ALTER TABLE t add stats_extended 's' cardinality ('a',@b)
ALTER TABLE t drop stats_extended if exists 's'
ALTER TABLE t MODIFY c INT AFTER @a
ALTER TABLE t ORDER BY @a DESC
ALTER TABLE t ADD PARTITION (PARTITION p VALUES LESS THAN (1) (SUBPARTITION 's' COMMENT 'x'))
ALTER TABLE t SPLIT TABLE BY 1,2
ALTER TABLE t SPLIT INDEX @i BY (1)
ALTER TABLE t SPLIT REGION
ALTER TABLE t ANALYZE PARTITION @p INDEX @i,@j WITH 1 TOPN,2 BUCKETS
alter table t modify embedding vector<float4>(16384)
create table t (a int, index idx(a) comment 'old' comment 'new' global local invisible invisible where a > 1 where a > 2)
create table t (a int) autoextend_size=4096
create table t (a int) default encryption = 'Y'
create table t (a int) default placement policy = p1
flashback table a,b to 'c'
ADMIN REPAIR TABLE 't' CREATE TABLE t (a int)
optimize table 't'
optimize table @t
optimize table _utf8
optimize table a.'x'
flashback database 'M' to 123
call 'x'()
call @x()
call @@x()
call s.@@x()
call s.-()
import into t (a,) from '/file.csv'
import into t (a,@1) set b=@1+100 from '/file.csv' format 'sql file' with detached, thread:=1
select @@autocommit := 1
select @@session.autocommit := 1
select @@global.autocommit := 1
show databases where Database like 'test_%'
select database from t
select dec from t
select {D '2024-01-01'}
select char, trim, json_sum_crc32 from t
select cast, extract, convert, timestampadd, timestampdiff, get_format, adddate, subdate from t
select approx_count_distinct(distinct a) from t
select convert(a, signed array) from t
create table t (a int unsigned signed,b int signed unsigned,c int zerofill signed,d int zerofill signed unsigned,e boolean zerofill signed,f year(4) unsigned zerofill signed)
create table t(a enum(), b set())
select /*+ qb_name(qb, v1@sel_1.v2@sel_2.@sel_3) */ a from t
select /*+ qb_name(qb, @sel_1.v@sel_2) */ a from t
select /*+ use_index(t1, idx1) IGNORE_INDEX() use_index(t2, idx2) */ * from t1, t2
select /*+ read_from_storage(tikv) */ 1 from t1
create index i on t(a) invisible visible global local
create table t(a int, unique type (a), index ('a'))
create table t(a int, constraint 'c' unique(a))
create table t(a int, foreign key(a) references x on delete)
create table t(a int, foreign key(a) references x on delete set)
create table t(a int, foreign key(a) references x match on delete cascade)
create index on t(a)
create index 'i' on t(a)
create masking policy 'p' on 'db'.'t'('c') as c restrict on ('ctas')
alter table t modify masking policy 'p' set 'expression' = c
create statistics 1 (bogus) on a.1(c)
create statistics 'x' (dependency) on 't'(@c)
drop statistics
drop statistics @x
slow query
slow query where a=1 order by b limit 2
kill query @id
ALTER TABLE t DROP FIRST PARTITION LESS THAN (10)
ALTER TABLE t DROP FIRST PARTITION LESS THAN (10) IF EXISTS FIRST PARTITION LESS THAN (20)
alter table t partition 'p' comment='x'
alter table t partition @p engine=innodb
alter table t partition p affinity='table'
create table t (a int) partition by hash(a) update indexes ('idx' global, @idx2 local)
create table t (a int) partition by linear range(a) (partition p values less than (1))
create table t (a int) partition by linear list(a) (partition p values in (1))
create table t (a int) partition by linear system_time (partition h history,partition c current)
CREATE TABLE t (c1 integer) PARTITION BY KEY ALGORITHM := 2 (c1)
create placement policy 'policy one' voters=0 learners=0,
create placement policy @p followers=1
alter placement policy @'p' voters=0
query watch drop 7
query watch drop
query watch add action
query watch add action =
query watch add sql text to x
query watch add resource group 'rg'
query watch remove resource group 'rg'
query watch add action switch_group('x')
query watch add action switch_group(@x)
query watch add action switch_group(@@x)
alter resource group rg ru_per_sec burstable=
alter resource group rg query_limit=(exec_elapsed watch exact)
alter resource group rg background=(task_types
drop resource group if exists 'rg 1'
drop resource group 1
create resource group @rg ru_per_sec=1
alter resource group rg query_limit=(action=switch_group(@slow))
create resource group rg query_limit=(watch=`plan`)
create resource group rg query_limit=(watch='plan')
select * from t for update order by a
select * from t for update limit 1
select * from t limit 1 order by a
select * from t union select * from t2 for update order by a
select * from t union select * from t2 limit 1 order by a
select * from t union select * from t2 limit 1 for update order by a
select * from t use index (asc)
select * from t use index (key)
select * from t use index ('idx')
select * from t tablesample region()
delete from t tablesample regions()
delete from t1 as of timestamp @a
select 1 union select 2 into outfile '/tmp/x'
select * from t1 x as of timestamp @a
create sequence 's'
alter sequence @s restart
drop sequence 's', @t
create sequence db.s comment='hi' cycle engine=InnoDB row_format=compact
alter range global primary_region='us'
alter range @r placement policy @p
alter instance 'RELOAD' 'TLS'
alter instance 'reload' tls
alter instance @reload @tls
set role resource
set role current_user
set default role none to user()
set @@xx.xx.xx = 666
set names utf8; set autocommit = 1
show table status from
show tables from
show 'databases'
show @engines
show 'grants'
show 'bindings'
show 'placement' 'labels'
show 'profile' cpu
show 'open' tables
show 'table' status
show 'extended' columns from t
show 'slave' status
show 'backup' logs status
show 'br' job 1
show create table 't'
show create database 123
show create database
show create 'placement' 'policy' @p
show create 'resource' 'group' 123
show distribution job -1
show distribution job 1+2
show tables from 123
show columns from t from 123
show index from t from 123
show table t index i distributions
show binary 'log' status
show count(*) 'errors'
show global 'bindings'
lock stats t1, schema.t2 partition p0, p1
lock stats 'a'
lock stats t partition select,1
lock stats t partition p,
explain format = brief sche.tabl colum
explain analyze sche.tabl
use 'db'
use @db
use @@db
traffic capture to '/tmp' duration=''
traffic replay from '/tmp' speed=x read_only=garbage
traffic replay from '/tmp' speed='1.2' read_only='true'
alter user if exists 'app'@'localhost', app2 resource group 'rg 2'
alter user app require
alter user app with
insert into t values (1) on duplicate key update c = (values(c) + 1)
insert into t values (1) on duplicate key update c = values(c) + (values(a) > 1)
select a in (values(a), 2) from t
select cast(a as char(3) binary)
select cast(a as char binary charset latin1)
select cast(a as char charset latin1 binary)
select cast(a as char charset binary)
select cast(a as char character set utf8mb4)
select cast(a as char char set utf8mb4)
select cast(a as char charset 'latin1')
select cast(a as char charset nosuch)
create table t (a char(3) binary charset latin1)
create table t (a char(3) binary charset latin1 binary)
create table t (a char(3) charset latin1 binary)
create table t (a char(3) charset = latin1)
create table t (a text ascii)
create table t (a text byte)
create table t (a text unicode)
create table t (a long byte)
create table t (a long varchar byte)
create table t (a enum('a') ascii)
create table t (a nchar(3) charset latin1)
create table t (a national varchar(3) binary)
create table t (a int) default charset 'utf8'
create table t (a int) charset = tb
create table t (a int) collate = binary
create table t (a int) charset binary
create table t (a int) engine_attribute = abc
create table t (a int) engine = binary
create table t (a int) row_format = 'x'
create table t (a int) row_format = dynamic
create table t (a int) insert_method = 'last'
create table t (a int) tablespace 'x'
create table t (a int) secondary_engine 'x' secondary_engine = null
create table t (a int) default comment 'x'
create table t (a int) default engine = innodb
create table t (a int) default placement policy p
create table t (a int) placement policy set default
create table t (a int) default encryption 'y'
select a collate binary
select a collate 'utf8mb4_bin'
select convert(a using binary)
select convert(a using 'latin1')
load data infile 'a' into table t charset utf8
load data infile 'a' into table t character set 'utf8'
load data infile 'a' into table t character set nosuch
create database d char set utf8
create database d char utf8
create database d charset 'binary' collate 'binary'
create table t (a int default (1+2))
create table t (a int default ((1)))
create table t (a int default (1))
create table t (a int default -1)
create table t (a int default (-1))
create table t (a int default +1.5)
create table t (a int default (a))
create table t (a int default a)
create table t (a int default current_date)
create table t (a int default (current_date()))
create table t (a int default ((curdate())))
create table t (a int default curtime())
create table t (a int default current_time)
create table t (a int default ((now(3))))
create table t (a int default next value for s)
create table t (a int default ((nextval(s.t))))
create table t (a int default user())
create table t (a int default rand())
create table t (a int default ((rand())))
create table t (a int default (upper(substring_index(user(),'@',1))))
create table t (a int default (cast(1 as signed)))
create table t (a int default json_object('a',1))
create table t (a int default uuid_to_bin(uuid()))
create table t (a int default (uuid()) )
create table t (a int default replace('a','b','c'))
create table t (a int default (date_format(now(),'%Y')))
create table t (a int default _utf8'a')
create table t (a int default 'a' 'b')
create table t (a int default x'12')
create table t (a int default _utf8 x'12')
create table t (a int default true)
create table t (a int default (null))
create table t (a int default date '2020-01-01')
create table t (a int default vec_from_text('[1]'))
create table t (a int default (sysdate()))
create table t (a int default _utf8'a' collate utf8_bin)
create table t (a int default 1 collate utf8_bin)
create table t (a int default (1) + 1)
create table t (a int default now)
create table t (a int default localtime)
create table t (a int on update current_date)
create table t (a int on update (now()))
create table t (a int) select 1
create table t (a int) (select 1)
create table t (select 1)
create table t as (select 1)
create table t (a int) as (select 1) order by 1
create table t (a int) as (select 1) union (select 2)
create table t select 1 union select 2
create table t (with x as (select 1) select * from x)
create table t with x as (select 1) select * from x
create table t engine=innodb (select 1)
create table t ignore (select 1)
create table t (like t2)
create table t partition by hash(a) partitions 2 (select 1)
create table t (a int) partition by hash(a) (select 1)
alter table t partition p0
alter table t partition p0 comment 'a'
alter table t partition p0 comment 'a' engine innodb
alter table t partition p0 abc = 'x'
alter table t partition p0 attributes = 'x'
alter table t affinity = 'x'
alter table t affinity x
alter table t affinity_policy = 'x'
alter table t algorithm=inplace partition p0
alter table t comment 'a' partition p0
alter table t add column a int, partition p0 comment 'a'
select 1 limit 1 order by 1
select 1 from t for update limit 1
select 1 from t order by 1 for update into outfile 'a'
select 1 from t into outfile 'a' for update
table t limit 1 order by a
values row(1) limit 1 order by 1
(select 1) limit 1 order by 1
(select 1) order by 1 for update
select 1 union select 2 limit 1 order by 1
select 1 limit 1 union select 2
(select 1) union (select 2) limit 1 order by 1
update t set a=1 limit 1 order by a
delete from t limit 1 order by a
start transaction with
start transaction with consistent
start transaction read write as of timestamp now()
start transaction read only as of timestamp now() - interval 1 second
begin read only
drop role a@b, 'c'@'d', e
create role issuer
drop role issuer@a
create table t (a point srid 4326)
create table t (a point srid 0x10)
create table t (a point srid x'112233445566')
create table t (a point srid 4294967296)
create table t (a int, spatial key k (a))
create table t (a int, spatial (a) comment 'x')
create table t (a int, spatial index k using btree (a))
alter table t add spatial k (a)
select cast(a as point array)
select json_sum_crc32(a as point array)
select cast(a as geometry)
create table t (a dec(3))
alter table t alter a set default (1+2)
alter table t alter a set default date '2020-01-01'
alter table t alter a set default _utf8'x'
alter table t alter a set default 'x' 'y'
alter table t alter column a set default (now())
alter range r placement policy = 'x'
alter range r placement policy = default
alter range r placement policy set default
alter database d placement policy default
grant load from s3 on *.* to u
grant load from x on *.* to u
grant select into s3 on *.* to u
grant select into on *.* to u
grant create masking policy on *.* to u
grant create masking x on *.* to u
grant select on *.* to u
alter table t add column a int, algorithm=inplace
alter table t algorithm=inplace, add column a int
alter table t add column a int remove partitioning
alter table t add column a int, remove partitioning
alter table t add column a int partition by hash(a) partitions 2
alter table t
alter ignore table t add column a int
load data infile 'a' into table t ignore 1 lines
load data infile 'a' into table t ignore x
admin show ddl
admin show ddl jobs 3 where a = 1
admin show ddl job queries 1, 2
admin show ddl job queries limit 2
alter table t partition by list columns () (partition p0)
select /*+ hash_join(t1) foo(1) */ 1
select /*+ hash_join(t1) foo() */ 1
select /*+ hash_join(t1), bka(t1), tidb_inlj(@qb t2, t3) */ 1
select /*+ hash_join(t1),, bka(t1) */ 1
select /*+ hash_join(t1), */ 1
select /*+ */ 1
select /*+ use_index(t,) use_index(t idx) use_index(t, a, b) use_index(@q t@r a) */ 1
select /*+ use_index(t a b) */ 1
select /*+ use_index() */ 1
select /*+ use_index(db.t partition(p0 p1, p2) a) */ 1
select /*+ skip_scan(t a) no_skip_scan(t a, b) no_skip_scan() no_skip_scan(t) tiflash_lm_filter(t a, b) tiflash_lm_filter(t) */ 1
select /*+ hypo_index(t, a, b) index_join(t) merge(t) merge(@q) merge() index_merge_join(@q a) */ 1
select /*+ leading(@q (a, b), c) leading(@q (a@x, b), c) leading(a, (b, (c, d))) leading(((a))) */ 1
select /*+ leading() */ 1
select /*+ max_execution_time(18446744073709551615) nth_plan(18446744073709551615) max_execution_time(@q 007) */ 1
select /*+ max_execution_time(18446744073709551616) */ 1
select /*+ max_execution_time(1.5) */ 1
select /*+ max_execution_time(1e5) */ 1
select /*+ max_execution_time(x'10') */ 1
select /*+ max_execution_time(b'10') */ 1
select /*+ max_execution_time(0X10) */ 1
select /*+ max_execution_time(0B10) */ 1
select /*+ max_execution_time(<= 1) */ 1
select /*+ max_execution_time(a -> 1) */ 1
select /*+ max_execution_time(-> 1) */ 1
select /*+ max_execution_time(->> 1) */ 1
select /*+ max_execution_time(? 1) */ 1
select /*+ max_execution_time(\N) */ 1
select /*+ max_execution_time(N'a') */ 1
select /*+ max_execution_time(@@a) */ 1
select /*+ max_execution_time('abc) */ 1
select /*+ max_execution_time(.1e) */ 1
select /*+ max_execution_time(&& || &^ := ) */ 1
select /*+ max_execution_time(||) */ 1
select /*+ max_execution_time(&^) */ 1
select /*+ max_execution_time(:=) */ 1
select /*+ max_execution_time(>=) */ 1
select /*+ max_execution_time(<<) */ 1
select /*+ max_execution_time(>>) */ 1
select /*+ max_execution_time(!=) */ 1
select /*+ max_execution_time(<>) */ 1
select /*+ max_execution_time(<=>) */ 1
select /*+ max_execution_time({) */ 1
select /*+ set_var(a=1.5) set_var(a=-1.5) set_var(a=+1e5) set_var(a=-0) set_var(a=007) set_var(a='x') set_var(a=on) set_var(a=0x10) set_var(a=-5) */ 1
select /*+ set_var(a=-9223372036854775809) */ 1
select /*+ set_var(a=-9223372036854775808) */ 1
select /*+ set_var(a=99999999999999999999) */ 1
select /*+ set_var(a=x'10') */ 1
select /*+ set_var(a=) */ 1
select /*+ foo(a=1.5) */ 1
select /*+ foo(a=1) foo(a b c) foo(a, b 5) foo(a, 5) foo(@q 5) foo(5) `foo`(5) `hash_join`(5) 0x1a(5) */ 1
select /*+ foo(a,) */ 1
select /*+ foo(@q a) */ 1
select /*+ foo */ 1
select /*+ olap(a) */ 1
select /*+ use_index(partition a) */ 1
select /*+ use_index(`partition` a) */ 1
select /*+ memory_quota(1 GB) memory_quota(9999999999999 GB) memory_quota(@q 5 mb) */ 1
select /*+ memory_quota(1 KB) */ 1
select /*+ time_range('a' 'b') time_range('a', 'b') */ 1
select /*+ qb_name(a, ) qb_name(a, b . c@d) qb_name(a, @d .@e) qb_name(a) qb_name(a, . . b) */ 1
select /*+ qb_name(a, @sel_1.@sel_2) */ 1
select /*+ qb_name(a, b.c) */ 1
select /*+ read_from_storage(tikv[a, b], TiFlash[c@d]) read_from_storage(@q tikv[@r a]) */ 1
select /*+ read_from_storage(tikv) */ 1
select /*+ read_from_storage(tikv[]) */ 1
select /*+ read_from_storage(foo[a]) */ 1
select /*+ use_toja(true) use_cascades(@q False) query_type(olap) query_type(@q OLTP) */ 1
select /*+ use_toja(1) */ 1
select /*+ resource_group(rg) resource_group(`default`) resource_group(default) */ 1
select /*+ resource_group(@q rg) */ 1
select /*+ hash_agg(@) hash_agg(@a) semi_join_rewrite(@q) no_decorrelate(@q) write_slow_log */ 1
select /*+ write_slow_log(true) */ 1
select /*+ semijoin() semijoin(@q firstmatch, loosescan) no_semijoin(materialization) join_order(a) join_fixed_order() */ 1
select /*+ join_order() */ 1
select /*+ join_fixed_order */ 1
select /*+ hash_join(t1) -- x
select /*+ hash_join(t1) # x */ 1
select /*+ hash_join(t1) /* x */ 1
select /*+ _utf8(5) _binary(a) n(5) as(5) of(5) foo(as of) foo(count) count(5) */ 1
update /*+ foo(1) */ t set a = 1
delete /*+ hash_join(t */ from t
insert /*+ foo(1) */ into t values (1)
replace /*+ foo(1) */ into t values (1)
select distinct /*+ foo(1) */ 1
select 1 from t for update /*+ foo(1) */
select 1 from /*+ foo(1) */ t
load data /*+ foo */ infile 'a' into table t
import into /*+ foo */ t from 'a'
ALTER TABLE x UNION = (y); ; 
alter table t SECONDARY_LOAD 
alter table t SECONDARY_LOAD
create table t (a int) engine_attribute='a' 
create table t (a int storage disk)
create table t (a int storage memory default 1, b int)
create database d encryption='Y'
create database d encryption 'y' charset utf8
create table t (a int) encryption='Y'
create table t (a int) encryption='n' comment 'a'
create user u with max_queries_per_hour 5
create user u with max_user_connections 5 max_queries_per_hour 5 account lock
create user u with max_user_connections 5
alter user u with max_queries_per_hour 5 comment 'a'
alter table t add partition no_write_to_binlog
alter table t add partition local partitions 5
alter table t add partition if not exists local (partition p values less than (1)), add column a int
alter table t last partition less than (5) no_write_to_binlog
alter table t coalesce partition local 5
alter table t coalesce partition local 5, add column b int
alter table t reorganize partition local
alter table t optimize partition local all
alter table t check partition all
alter table t check partition p, q
alter table t discard partition p tablespace
alter table t import tablespace
alter table t discard tablespace, add column a int
create table t (a int, fulltext index (a) with parser ngram)
create table t (a int references t(a) match full on delete set default)
create table t (a int references t(a) match full)
alter table t password 'a'
create table t (a int) secondary_engine null
create table t (a int) secondary_engine = 'x'
create table t (a int) union (a,b) comment 'x'
create table t (a int) union (a,b), comment 'x'
drop stats t global
drop stats t partition p, q
drop stats t
select a /*+ hash_join(t) */ from t
create /*+ foo(1) */ table t (a int)
select '\xff'
select _binary'\xff', 1.
select 1e400
select 1.1e400
insert /*+ */ into t values (1)
select 1., .5, 00.50, 0.0, 00., 000123.4500, 1.23456789012345678901234567890123456789012345678901234567890123456789, .000
select 1e5, 1.5e10, 1E-5, 1.0e0, 1e100, 123456789012345678901234567890e0, 0e0, 1e-400, 1.7976931348623157e308, 100000000000000000000.0, 1e21, 1e20
select 99999999999999999999, 18446744073709551615, 18446744073709551616, 007
select 12345678901234567890123456789012345678901234567890123456789012345678901234567890.123456789
select 0.1234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890
select 1234567890123456789012345678901234567890123456789012345678901234567890123.45678901234
select /*+hash_join(t1) foo()*/ 1
select /*+hash_join(t1), */ 1
select /*+nth_plan(x'10')*/ 1
select /*+nth_plan(a ->> 1)*/ 1
select /*+set_var(a = -9223372036854775809)*/ 1
DO ROW_NUMBER() OVER (PARTITION BY a DESC)
DO ROW_NUMBER() OVER (PARTITION BY a DESC, b ASC)
DO ROW_NUMBER() OVER (PARTITION BY 1, 'a')
TRAFFIC REPLAY FROM 'd' SPEED 1.5e2
TRAFFIC REPLAY FROM 'd' SPEED 1e21
TRAFFIC REPLAY FROM 'd' SPEED 1e20
TRAFFIC REPLAY FROM 'd' SPEED 1e-5
TRAFFIC REPLAY FROM 'd' SPEED 1e-4
TRAFFIC REPLAY FROM 'd' SPEED 123456789e0
TRAFFIC REPLAY FROM 'd' SPEED 1.50
CREATE TABLE x STATS_SAMPLE_RATE 1.5e2
CREATE TABLE x STATS_SAMPLE_RATE 1e21
CREATE TABLE x STATS_SAMPLE_RATE 1e-5
CREATE TABLE x STATS_SAMPLE_RATE 1e-4
CREATE TABLE x STATS_SAMPLE_RATE 1.50
CREATE TABLE x STATS_SAMPLE_RATE .5
ANALYZE TABLE x WITH 1.5e2 SAMPLERATE
ANALYZE TABLE x WITH 1e21 SAMPLERATE
ANALYZE TABLE x WITH 1e-5 SAMPLERATE
ANALYZE TABLE x WITH 1e-4 SAMPLERATE
ANALYZE TABLE x WITH 1.50 SAMPLERATE
ANALYZE TABLE x WITH .5 SAMPLERATE
DO 1e2, 1.5e2, 1e21, 1e-5, 0.50, 1.
SET @a = 1e2
SET BINDING ENABLED FOR SQL DIGEST ''
CREATE USER 's' @ "d"
UPDATE a, b SET a.x=1 RETURNING a
UPDATE a, b SET a.x=1 WHERE 1 ORDER BY a
UPDATE a JOIN b SET a.x=1 WHERE 1 ORDER BY a LIMIT 1
DELETE a FROM a, b WHERE 1 RETURNING a
SELECT DISTINCT ALL a FROM t
SELECT ALL DISTINCT a FROM t
SELECT ALL SQL_NO_CACHE DISTINCT a FROM t
SELECT DISTINCT DISTINCT a FROM t
SELECT ALL ALL a FROM t
CREATE USER 'a' IDENTIFIED WITH '' AS 'x'
CREATE USER 'a' IDENTIFIED WITH ''
CREATE USER 'a' IDENTIFIED WITH 'mysql_native_password' AS 0x32
CREATE USER 'a' IDENTIFIED BY 0x32
CREATE USER 'a' IDENTIFIED BY PASSWORD x'32'
ALTER TABLE t ALTER a SET DEFAULT -1
ALTER TABLE t ALTER a SET DEFAULT 1
ALTER TABLE t ALTER a SET DEFAULT (1)
ALTER TABLE t ALTER a SET DEFAULT (-1)
CREATE INDEX i ON t (a) PRE_SPLIT_REGIONS AUTO
CREATE INDEX i ON t (a) PRE_SPLIT_REGIONS = 4
GRANT SELECT(a.b, c) ON t TO 's'
GRANT SELECT(a.b, c.d.e) ON t TO 's'
SET @@a.b.c = 1
SELECT @@a.b.c
SELECT @@a.b.c.d
SELECT a.action()
SELECT a.Action()
SELECT a.now()
SELECT a.`action`()
SET PASSWORD = 's'
SET PASSWORD := 's'
SET PASSWORD = 's' RETAIN CURRENT PASSWORD
SET PASSWORD := 's' RETAIN CURRENT PASSWORD
SET PASSWORD = PASSWORD('s')
SET PASSWORD := PASSWORD('s')
SET PASSWORD = 1
SET PASSWORD = 's', a = 1
SET PASSWORD FOR a = 's'
SET PASSWORD FOR a := 's'
SET PASSWORD FOR a := PASSWORD('s') RETAIN CURRENT PASSWORD
SET PASSWORD = DEFAULT
SET a = 1, PASSWORD = 's'
SET @@xx.yy.zz.w = 1
SET @@global.a.b.c = 1
SET @@session.a.b.c = 1
SET @@instance.a.b.c = 1
SET @@xx.`yy`.zz = 1
SET a.b.c = 1
FLUSH TABLES *.x
FLUSH TABLES *.x, a.b WITH READ LOCK
FLUSH TABLE WITH READ LOCK
SHOW DISTRIBUTION JOB -1
SHOW DISTRIBUTION JOB 1+2
SHOW DISTRIBUTION JOB 9999999999999999999
SHOW DISTRIBUTION JOB 1 WHERE a = 1
SHOW TABLE t INDEX i DISTRIBUTIONS
SHOW TABLE t PARTITION (p) INDEX i REGIONS
SHOW TABLE t PARTITION (p) INDEX i DISTRIBUTIONS
SHOW TABLE t NEXT_ROW_ID WHERE a=1
SHOW TABLE t PARTITION (p) NEXT_ROW_ID
LOCK STATS a, b PARTITION p
LOCK STATS a PARTITION (p)
UNLOCK STATS a, b PARTITION (p)
LOCK STATS a PARTITION p, q
SHOW STORAGE_CLASS
SELECT x'F'
SELECT 0XFF
SELECT 0XF
SELECT x'ABC'
SELECT _utf8 x'F'
SELECT _gbk 'a'
SELECT _utf8 0XF
SELECT {D '2020-01-01'}
SELECT {d '2020-01-01'}
SELECT {T '10:10:10'}
SELECT {ts '2020-01-01'}
SELECT CONVERT(a, SIGNED ARRAY)
SELECT CAST(a AS SIGNED ARRAY)
SELECT CAST(a AS VECTOR<DOUBLE>)
SELECT CAST(a AS VECTOR<DOUBLE>(3))
SELECT CAST(a AS VECTOR<FLOAT4>)
CREATE TABLE t (a VECTOR<DOUBLE>)
CREATE TABLE t (a VECTOR<DOUBLE>(3) NOT NULL)
CREATE TABLE t (a ENUM())
CREATE TABLE t (a INT UNSIGNED SIGNED)
CREATE TABLE t (a UUID(36))
CREATE TABLE t (a UUID)
CREATE TABLE t (a YEAR(18446744073709551615))
CREATE TABLE t (a CHAR(18446744073709551615))
CREATE TABLE t (a INT(18446744073709551615))
CREATE TABLE t (a BIT(18446744073709551615))
CREATE TABLE t (a VARCHAR(18446744073709551615))
CREATE TABLE t (a DATETIME(18446744073709551615))
CREATE TABLE t (a DECIMAL(18446744073709551615))
CREATE TABLE t (a DECIMAL(18446744073709551615, 18446744073709551615))
CREATE TABLE t (a FLOAT(18446744073709551615))
CREATE TABLE t (a FLOAT(18446744073709551614))
CREATE TABLE t (a VECTOR(18446744073709551615))
CREATE TABLE t (a CHAR(9223372036854775808))
CREATE TABLE t (a DATETIME(9223372036854775808))
SELECT CAST(a AS CHAR(18446744073709551615))
SELECT CAST(a AS CHAR(4294967296))
SELECT CAST(a AS CHAR(9223372036854775808))
SELECT CAST(a AS BINARY(18446744073709551615))
SELECT CAST(a AS DATETIME(18446744073709551615))
SELECT CAST(a AS DATETIME(0)), CAST(a AS TIME(0))
SELECT CAST(a AS DECIMAL(18446744073709551615))
SELECT CAST(a AS DECIMAL(4294967296, 4294967296))
SELECT CAST(a AS VECTOR(18446744073709551615))
SELECT WEIGHT_STRING(a AS CHAR(18446744073709551615))
SELECT WEIGHT_STRING(a AS CHAR(9223372036854775808))
CREATE TABLE t (a VARCHAR(9) COLLATE utf8mb4_bin COLLATE utf8mb4_bin)
CREATE TABLE t (a VARCHAR(9) COLLATE utf8mb4_bin NOT NULL COLLATE utf8mb4_bin, b int)
CREATE TABLE t (a VARCHAR(9) NOT NULL COLLATE utf8mb4_bin COLLATE utf8mb4_bin)
CREATE TABLE t (a VARCHAR(9) NOT NULL COLLATE utf8mb4_bin COLLATE nosuch)
CREATE TABLE t (a INT GENERATED ALWAYS AS ROW START)
CREATE TABLE t (a INT AS ROW END NOT NULL)
CREATE TABLE t (a INT AS ROW x)
CREATE TABLE t (a DATETIME ON UPDATE now)
CREATE TABLE t (a DATETIME ON UPDATE now, b INT)
CREATE TABLE t (a DATETIME ON UPDATE curdate)
CREATE TABLE t (a DATETIME ON UPDATE now(1))
CREATE TABLE t (a INT REFERENCES b (c) ON DELETE CASCADE ON DELETE CASCADE)
CREATE TABLE t (a INT REFERENCES b (c) ON DELETE CASCADE ON UPDATE CASCADE ON DELETE CASCADE)
CREATE TABLE t (a INT REFERENCES b (c) ON UPDATE CASCADE ON UPDATE CASCADE)
CREATE TABLE t (a INT REFERENCES b (c) ON UPDATE SET DEFAULT ON UPDATE CURRENT_TIMESTAMP)
CREATE TABLE t (a INT REFERENCES b (c) ON DELETE CASCADE ON UPDATE CURRENT_TIMESTAMP)
CREATE TABLE t (a INT REFERENCES b (c) ON DELETE CASCADE ON x)
CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES b (c) ON DELETE CASCADE ON DELETE CASCADE)
CREATE TABLE t (a INT) PARTITION BY LINEAR RANGE (a) (PARTITION p VALUES LESS THAN (1))
CREATE TABLE t (a INT) PARTITION BY LINEAR LIST (a)
CREATE TABLE t (a INT) PARTITION BY LINEAR HASH (a)
CREATE TABLE t (a INT) PARTITION BY SYSTEM_TIME INTERVAL 1 DAY LIMIT 3
CREATE TABLE t (a INT) PARTITION BY SYSTEM_TIME LIMIT 3 INTERVAL 1 DAY
CREATE TABLE t (a INT) PARTITION BY KEY ALGORITHM := 1 (a)
CREATE TABLE t (a INT) PARTITION BY KEY ALGORITHM = 3 (a)
CREATE TABLE t (a INT) PARTITION BY KEY ALGORITHM = 0 (a)
CREATE TABLE t (a INT) PARTITION BY KEY ALGORITHM = 3 a
CREATE TABLE t (a INT) PARTITION BY RANGE (a) SUBPARTITION BY RANGE (a)
CREATE TABLE t (a INT) PARTITION BY RANGE (a) SUBPARTITION BY LINEAR KEY (a) SUBPARTITIONS 2 (PARTITION p VALUES LESS THAN (1))
ALTER TABLE t DROP FIRST PARTITION LESS THAN (3)
ALTER TABLE t FIRST PARTITION LESS THAN (3)
ALTER TABLE t FIRST PARTITION LESS THAN (3) IF EXISTS
ALTER TABLE t MERGE FIRST PARTITION LESS THAN (3)
ALTER TABLE t DROP FIRST PARTITION
ALTER TABLE t DROP first
ALTER TABLE t DROP COLUMN first
ALTER TABLE t DROP PARTITION p
SELECT * FROM t TABLESAMPLE REGION ()
SELECT * FROM t TABLESAMPLE REGIONS ()
FLASHBACK TABLE TO TIMESTAMP '2020-01-01'
FLASHBACK DATABASE TO TIMESTAMP '2020-01-01'
FLASHBACK TABLE TO TSO 12
FLASHBACK TABLE TO TIMESTAMP x
FLASHBACK DATABASE TO TSO 12
FLASHBACK CLUSTER TO TIMESTAMP x
FLASHBACK CLUSTER TO TSO 'a'
FLASHBACK CLUSTER TO TSO 0
ALTER TABLE t PLACEMENT POLICY SET
ALTER TABLE t PLACEMENT POLICY = SET DEFAULT
ALTER TABLE t PLACEMENT POLICY SET DEFAULT
UPDATE LATERAL (SELECT 1) x SET a = 1
UPDATE {x1 a} SET b = 1
UPDATE {x1 a}, c SET b = 1
UPDATE a, b SET x = 1 LIMIT 1
UPDATE a, b SET x = 1 LIMIT a
UPDATE a FULL OUTER JOIN b ON 1 SET x = 1
UPDATE a AS OF TIMESTAMP '1' SET x = 1
UPDATE a TABLESAMPLE SYSTEM () SET x = 1
UPDATE t SET a = 1 LIMIT 1, 2
UPDATE t SET a = 1 LIMIT 1 OFFSET 2
DELETE FROM t AS OF TIMESTAMP '1'
DELETE FROM t TABLESAMPLE SYSTEM ()
DELETE FROM t AS x USE INDEX (i) WHERE 1
DELETE FROM t.* USING t
DELETE FROM t2.*, t3.* USING t2, t3
DELETE FROM t PARTITION (p) USING t
DELETE FROM a.b.* USING t
DELETE FROM a.b.c USING t
DELETE FROM t USING t ORDER BY a
DELETE FROM t USING t LIMIT 1
DELETE FROM t USING t RETURNING a
DELETE FROM t.*
DELETE t FROM t ORDER BY a
DELETE t FROM t WHERE 1 LIMIT 1
DELETE t.* FROM t
DELETE t FROM t USING t
DELETE FROM t x USING t
DELETE FROM *.t
DELETE *.t FROM t
DELETE FROM *.t USING t
DELETE FROM t USING
DELETE t
DELETE t,
DELETE FROM t,
REPLACE INTO t VALUES (1) AS x
REPLACE INTO t SET a = 1 AS x
REPLACE INTO t VALUES (1) AS x (a, b)
REPLACE INTO t VALUES (1) AS x ON DUPLICATE KEY UPDATE a = 1
REPLACE INTO t VALUES (1) ON DUPLICATE KEY UPDATE a = 1
REPLACE INTO t VALUES (1) RETURNING a
EXPLAIN REPLACE INTO t VALUES (1) AS x
INSERT INTO t VALUES (1) AS x (a, b) ON DUPLICATE KEY UPDATE a = 1
DISTRIBUTE TABLE t RULE 'a' ENGINE 'b'
DISTRIBUTE TABLE t RULE = 'a' ENGINE = 'b' TIMEOUT = 'c'
DISTRIBUTE TABLE t RULE = '' ENGINE = '' TIMEOUT = ''
DISTRIBUTE TABLE t ENGINE = 'b' RULE = 'a'
DISTRIBUTE TABLE t RULE 'a'
DISTRIBUTE TABLE t PARTITION (p, q) RULE 'a' ENGINE 'b'
IMPORT INTO t (a, @b) FROM SELECT 1
IMPORT INTO t (a, @b) SET a = 1 FROM SELECT 1 WITH x
IMPORT INTO t (a) SET a = 1 FROM SELECT 1
IMPORT INTO t (a) SET a = 1 FROM (SELECT 1) WITH x = 1
IMPORT INTO t (a.b.c) FROM SELECT 1
IMPORT INTO t (a.b) FROM 'x'
IMPORT INTO t FROM (SELECT 1)
IMPORT INTO t FROM ((SELECT 1))
IMPORT INTO t FROM (SELECT 1) UNION SELECT 2
IMPORT INTO t FROM (SELECT 1) LIMIT 1
IMPORT INTO t FROM (WITH a AS (SELECT 1) SELECT 1)
IMPORT INTO t FROM (TABLE a)
IMPORT INTO t FROM VALUES ROW (1)
IMPORT INTO t FROM VALUES (1)
IMPORT INTO t FROM (a)
LOAD DATA INFILE 'x' INTO TABLE t (a.b, @c)
GRANT SELECT ON a TO b WITH GRANT OPTION
GRANT SELECT ON a TO b WITH MAX_QUERIES_PER_HOUR 1
GRANT SELECT ON a TO b WITH MAX_USER_CONNECTIONS 1
GRANT SELECT ON a TO b WITH MAX_USER_CONNECTIONS -1
GRANT SELECT ON a TO b WITH MAX_USER_CONNECTIONS 1 GRANT OPTION
GRANT SELECT ON a TO b WITH x
GRANT PROXY ON a TO b WITH MAX_UPDATES_PER_HOUR 1
GRANT PROXY ON a TO b WITH GRANT OPTION
REVOKE EXECUTE (a) FROM 's' @ "d"
REVOKE EXECUTE (a) FROM a
REVOKE EXECUTE FROM a
REVOKE EXECUTE FROM a, b c
GRANT EXECUTE TO a
GRANT EXECUTE TO a b
GRANT EXECUTE, a TO b
GRANT a, 'b'@'c' ON d TO e
GRANT a, 'b'@'c' ON d TO e WITH GRANT OPTION
GRANT 'b' ON d TO e x
EXPLAIN ALTER TABLE t ANALYZE PARTITION p
EXPLAIN ALTER TABLE t COMPACT
EXPLAIN ALTER TABLE t ADD COLUMN a INT
EXPLAIN ANALYZE ''
EXPLAIN ''
EXPLAIN 'a'
EXPLAIN FORMAT = 'brief' ''
EXPLAIN EXPLORE ''
EXPLAIN EXPLORE ANALYZE ''
EXPLAIN EXPLORE REPLAYER ''
PLAN REPLAYER DUMP EXPLAIN ''
PLAN REPLAYER DUMP EXPLAIN ANALYZE ''
PLAN REPLAYER LOAD ''
PLAN REPLAYER CAPTURE '' ''
PLAN REPLAYER CAPTURE REMOVE '' ''
PLAN REPLAYER DUMP EXPLAIN WITH a AS (SELECT 1) UPDATE t SET a = 1
PLAN REPLAYER DUMP EXPLAIN WITH a AS (SELECT 1) DELETE FROM t
PLAN REPLAYER DUMP EXPLAIN WITH a AS (SELECT 1) SELECT 1
PLAN REPLAYER DUMP EXPLAIN ALTER TABLE t COMPACT
PLAN REPLAYER DUMP EXPLAIN SHOW TABLES
PLAN REPLAYER DUMP EXPLAIN CREATE TABLE t (a INT)
BATCH LIMIT 1 WITH a AS (SELECT 1) UPDATE t SET a = 1
BATCH LIMIT 1 WITH a AS (SELECT 1) DELETE FROM t
BATCH LIMIT 1 WITH a AS (SELECT 1) SELECT 1
BATCH LIMIT 1 DRY RUN WITH a AS (SELECT 1) DELETE FROM t
BATCH LIMIT 1 INSERT INTO t WITH a AS (SELECT 1) SELECT 1
TRACE WITH a AS (SELECT 1) UPDATE t SET a = 1
TRACE WITH a AS (SELECT 1) DELETE FROM t
TRACE FORMAT = '' SELECT 1
CREATE PROCEDURE p() WITH a AS (SELECT 1) UPDATE t SET a = 1
CREATE PROCEDURE p() WITH a AS (SELECT 1) DELETE FROM t
DROP BINDING FOR SQL DIGEST ''
DROP BINDING FOR SQL DIGEST 'a', ''
DROP BINDING FOR SQL DIGEST 'a', '', @b
CREATE BINDING FROM HISTORY USING PLAN DIGEST 'd', ''
CREATE BINDING FROM HISTORY USING PLAN DIGEST ''
CREATE BINDING FOR DELETE FROM a USING DELETE FROM a
DROP BINDING FOR DELETE FROM a USING DELETE FROM a
SET BINDING ENABLED FOR DELETE FROM a USING DELETE FROM a
SET BINDING ENABLED FOR DELETE FROM a USING a
CREATE BINDING FOR DELETE FROM a USING a USING DELETE FROM a USING a
CREATE BINDING FOR DELETE FROM a, b USING DELETE FROM a
CREATE BINDING FOR DELETE FROM a WHERE 1 USING DELETE FROM a WHERE 1
DROP BINDING FOR DELETE FROM a USING WITH b AS (SELECT 1) SELECT 1
DROP BINDING FOR DELETE FROM a USING (SELECT 1)
DROP BINDING FOR DELETE FROM a USING TABLE b
DROP BINDING FOR DELETE FROM a USING VALUES ROW (1)
DROP BINDING FOR WITH b AS (SELECT 1) DELETE FROM a
CREATE BINDING USING SELECT 1 INTO OUTFILE 'a'
CREATE BINDING USING WITH a AS (SELECT 1) SELECT 1
CREATE BINDING USING WITH a AS (SELECT 1) UPDATE t SET a = 1
ADMIN CHECK INDEX t i (18446744073709551615, 1)
ADMIN CHECK INDEX t i (1, 2), (3, 4)
CREATE USER a IDENTIFIED WITH '' BY ''
ALTER USER a WITH
ALTER USER a WITH MAX_QUERIES_PER_HOUR
ALTER USER a WITH MAX_QUERIES_PER_HOUR 1
CREATE INDEX i ON t (a) PRE_SPLIT_REGIONS = 0
CREATE INDEX i ON t (a) PRE_SPLIT_REGIONS = 0 PRE_SPLIT_REGIONS AUTO
CREATE INDEX i ON t (a) PRE_SPLIT_REGIONS AUTO COMMENT 'a'
CREATE INDEX i ON t (a) COMMENT 'a' PRE_SPLIT_REGIONS AUTO
SELECT a FROM t 'x'
SELECT a FROM t AS 'x'
SELECT a FROM (SELECT 1) 'x'
SELECT t.*, action.*, a.action.* FROM t
SELECT a.b.c.* FROM t
SELECT `a`.`b`.* FROM t
ROLLBACK TO savepoint
ROLLBACK TO SAVEPOINT savepoint
ROLLBACK TO SAVEPOINT
ROLLBACK TO a
CANCEL DISTRIBUTION JOB 1
CANCEL DISTRIBUTION JOB 9999999999999999999
CANCEL DISTRIBUTION JOB 'a'
ALTER TABLE t ALTER a SET DEFAULT +1
ALTER TABLE t ALTER a SET DEFAULT -1.5
ALTER TABLE t ALTER a SET DEFAULT 'a'
ALTER TABLE t ALTER a SET DEFAULT TRUE
ALTER TABLE t ALTER a SET DEFAULT now()
ALTER TABLE t ALTER a SET DEFAULT (a+1)
DO `b`.ACTION()
DO `b`.NOW()
DO b.`foo`()
DO b.FOO()
DO b.COUNT()
SELECT FTS_MATCH_WORD(a WITH PARSER ngram, b)
SELECT FTS_MATCH_WORD('x', a+1 WITH PARSER ngram)
SELECT FTS_MATCH_WORD()
SELECT FTS_MATCH_WORD
SELECT FTS_MATCH_WORD FROM FTS_MATCH_WORD
SELECT * FROM FTS_MATCH_WORD(1)
WITH FTS_MATCH_WORD(a) AS (SELECT 1) SELECT 1
alter table t algorithm = xyz
alter table t Algorithm xyz, add column a int
alter table t algorithm = `copy`
alter table t algorithm = lock
alter table t lock = xyz
alter table t lock = `none`
alter table t lock = default
alter table t lock share
create index i on t (a) algorithm = xyz
create index i on t (a) lock = xyz algorithm = copy
create index i on t (a) lock none lock none
create index i on t (a) algorithm copy algorithm copy
create table t (a int, fulltext key `` (a))
create table t (a int, spatial key `` (a))
create table t (a int, key `` (a))
create table t (a int, constraint `` key (a))
create table t (a int, constraint `` key k (a))
create table t (a int, constraint c unique u using hash (a))
create table t (a int, key type btree (a))
create table t (a int, key k type btree (a))
create table t (a int, key using btree (a))
create table t (a int, constraint c vector index (a))
create table t (a int, constraint columnar index (a))
alter table t add constraint c vector index (a)
alter table t add vector index if not exists v (a)
alter table t add vector int
alter table t add columnar int
alter table t add spatial int
alter table t add fulltext int
alter table t add column key int
alter table t add constraint check (a > 1)
alter table t add constraint c check (a > 1) not enforced
alter table t add constraint c foreign key f (a) references t2 (a)
alter table t add foreign key if not exists f (a) references t2 (a)
alter table t add (a int, key k (a), check (a > 1))
alter table t add column if not exists (a int)
alter table t compact tikv replica
alter table t compact tiflash
alter table t compact partition p0, p1 tiflash replica
alter table t remove ttl, add column a int
alter table t add column a int remove ttl
alter table t comment 'a' affinity_policy 'x'
alter table t algorithm copy affinity_policy 'x'
alter table t algorithm copy, algorithm copy affinity_policy 'x'
alter table t `affinity_policy` 'x'
alter table t partition by hash (a) partitions 2
alter table t add column a int, partition by hash (a)
alter table t reorganize partition
alter table t split index i between (1) and (2) regions 3
alter table t comment 'a', split index i between (1) and (2) regions 3
alter table t comment 'a' split index i between (1) and (2) regions 3
alter table t comment 'a', engine innodb comment 'b'
alter table t with validation without validation
alter table t force, force
alter table t force auto_increment 3
create table t (a int) force auto_increment 3
create table t (a int) force auto_random_base = 3, comment 'a'
create table t (a int) comment 'a',
create table t (a int) comment 'a', partition by hash(a) partitions 3
create table t (a int) password 'x'
create table t (a int) ttl = a + interval 1 day
create table t (a int) ttl = a + interval 1+1 day
create table t (a int) ttl = a + interval '1' xday
create table t (a int) ttl_enable = 'x'
create table t (a int) ttl_job_interval = 'x'
create table t (a int) stats_auto_recalc = 3
create table t (a int) encryption = 'x'
create table t (a int) union = (a, *)
create table t (a int) partition by hash (a) (partition p0 collate utf8_bin)
create table t (a int) partition by hash (a) (partition p0 comment 'a' max_rows 3 placement policy p)
create sequence s comment 'a', start 3
CREATE USER 's' @"d"
CREATE USER 's'@ "d"
CREATE USER 's'@"d"
CREATE USER 's'@ d
CREATE USER 's' @ d
CREATE USER 's' @d
CREATE USER s @ 'd'
CREATE USER s @'d'
CREATE USER s@ 'd'
CREATE USER s @ `d`
CREATE USER 's'@
CREATE USER 's' @ 
SELECT @ 'a'
SELECT @ `a`
SELECT @ a
SELECT @'a', @`a`, @a
SELECT @
GRANT 's' @ "d" TO a
GRANT 's' @ "d" ON a TO a
GRANT s @ "d" TO a
GRANT EXECUTE TO a;
FLASHBACK TABLE a TO TIMESTAMP '2020-01-01'
FLASHBACK TABLE a TO TIMESTAMP
FLASHBACK TABLE a TO TIMESTAMP x
FLASHBACK TABLE TO
FLASHBACK TABLE TO x
FLASHBACK TABLE to TO y
FLASHBACK DATABASE TO
FLASHBACK SCHEMA TO TSO a
FLASHBACK CLUSTER TO TIMESTAMP
FLASHBACK CLUSTER
ALTER USER a PASSWORD EXPIRE WITH MAX_USER_CONNECTIONS 1
CREATE USER a WITH
CREATE USER a WITH COMMENT 'x'
ALTER TABLE t DROP first, ADD a INT
ALTER TABLE t DROP FIRST PARTITION BY HASH (a)
ALTER TABLE t DROP first CASCADE
ALTER TABLE t DROP FIRST PARTITION LESS THAN (3) IF EXISTS
CREATE TABLE t (a INT) PARTITION BY RANGE (a) INTERVAL (10) LAST PARTITION LESS THAN (3)
CREATE TABLE t (a INT) PARTITION BY RANGE (a) INTERVAL (10) FIRST PARTITION LESS THAN (3)
CREATE TABLE t (a INT) PARTITION BY RANGE (a) INTERVAL (10) FIRST PARTITION LESS THAN (3) NULL PARTITION
SELECT DISTINCT ALL 1
SELECT ALL DISTINCT 1
SELECT ALL SQL_NO_CACHE DISTINCT 1
SELECT DISTINCT SQL_NO_CACHE ALL 1 FROM t WHERE x y
SELECT ALL ALL 1
SELECT DISTINCT DISTINCT 1
SELECT DISTINCTROW ALL 1
SELECT HIGH_PRIORITY ALL DISTINCT a FROM t
SELECT ROW_NUMBER() OVER (PARTITION BY a DESC, b ORDER BY c)
SELECT ROW_NUMBER() OVER (PARTITION BY a ASC)
SELECT action.*, action.b.* FROM t
SELECT `x y`.* FROM t
SELECT status.* FROM t
SELECT now.* FROM t
SELECT a.now.*, count.* FROM t
SELECT select.* FROM t
DO `b`.Action()
DO `b`.`ACTION`()
DO b.now()
DO b.`now`()
DO b.foo()
DO b.`a``b`()
DO b.`a b`()
DO b.count()
DO b.SELECT()
DO b.select()
DO b.sum(1)
DO b.database()
DO b.now(3)
DO b.NOW()
DO b.SUBSTRING()
DO b.CAST()
DO b.SUM()
ALTER TABLE b ALTER a SET DEFAULT -1
ALTER TABLE b ALTER a SET DEFAULT +1
ALTER TABLE b ALTER a SET DEFAULT 1
ALTER TABLE b ALTER a SET DEFAULT TRUE
ALTER TABLE b ALTER a SET DEFAULT DATE '2020-01-01'
ALTER TABLE b ALTER a SET DEFAULT NULL
ALTER TABLE b ALTER a SET DEFAULT (NULL)
ALTER TABLE b ALTER a SET DEFAULT (1+1)
ALTER TABLE b ALTER a SET DEFAULT x'31'
ALTER TABLE b ALTER a SET DEFAULT _utf8'31'
create table t(a int default +1)
create table t(a int default -1)
create procedure p(a char binary) commit
create procedure p(a char(7) binary) commit
create procedure p(a varchar(7) charset utf8 binary) commit
create procedure p(a varchar(7) collate utf8_bin) commit
create procedure p(a varchar(7) binary charset utf8 ) commit
create procedure p(a enum('a') charset binary) commit
create procedure p() begin declare a char(7) binary; end
create procedure p() begin declare a char(7) charset utf8 collate utf8_bin default 'a'; end
select action.*
select action.b.*
select admin.b.*
select now.*
select fts_match_word.*
select `a`.action.*
select a.select.*
select (select 1) as 'a' from t
SELECT * FROM (SELECT 1) AS 'invalid'
SELECT * FROM (SELECT 1) 'invalid'
SELECT * FROM t AS 'invalid'
SELECT * FROM t AS 1
SELECT * FROM t AS select
SELECT * FROM (t AS 'x' join s)
plan replayer dump explain slow query limit 1
plan replayer dump explain slow query fetch first 2 rows only
plan replayer dump explain slow query limit 1 offset 2
CREATE TABLE x STATS_SAMPLE_RATE 1e20
CREATE TABLE x STATS_SAMPLE_RATE 123456789e0
CREATE TABLE x STATS_SAMPLE_RATE 1e6
ANALYZE TABLE x WITH 1e20 SAMPLERATE
ANALYZE TABLE x WITH 123456789e0 SAMPLERATE
ANALYZE TABLE x WITH 100000e0 SAMPLERATE
TRAFFIC REPLAY FROM 'd' SPEED 0e0
CREATE TABLE t (a FLOAT(18446744073709551614, 2))
CREATE TABLE t (a FLOAT(9223372036854775807))
CREATE TABLE t (a FLOAT(0))
CREATE TABLE t (a FLOAT(54))
CREATE TABLE t (a DOUBLE(54, 3))
create index i using btree on t (a) using hash
create index i using btree on t (a)
create index i type rtree on t (a) type btree
create index i on t (a) type btree using hash
create table t (a int, primary key i using btree (a) using hash)
create table t (a int, unique key i using btree (a) using hash)
create table t (a int, unique i using btree (a) using hash)
create table t (a int, key i using btree (a) using hash)
create table t (a int, index i using btree (a) using hash)
create table t (a int, key i using btree (a))
create table t (a int, key using btree (a) using hash)
create table t (a int, key i (a) using hash)
create table t (a int, key i using btree (a) comment 'x')
create table t (a int, vector index i ((vec_cosine_distance(a))) using hnsw)
create table t (a int, vector index i using hnsw ((vec_cosine_distance(a))) using hash)
alter table t add vector index i using hnsw ((vec_cosine_distance(a))) using hash
create vector index i using hnsw on t ((vec_cosine_distance(a))) using hash
create columnar index i using inverted on t (a) using hash
create table t (a int, fulltext i using btree (a) using hash)
create table t (a int, fulltext i (a) using hash)
create table t (a int, spatial i using btree (a) using hash)
kill uuid(a)
kill uuid(1)
kill uuid(bit_and)
kill uuid(bit_and )
do uuid(bit_and)
do uuid(bit_and )
select bit_and from t
select count from t
do (count)
do (count )
kill replace(1,2,3)
kill replace()
do replace()
kill connection_id()
kill (connection_id())
do 1 + @u := 2
do (@u := 2) + 1
do 1 + (@u := 2)
do 1 = @u := 2
do 1 = @u := 2 + 3
do 1 = @u := 2 and 3
do 1 = @u := 2 = 3
do 1 = @u := 2 in (3)
do 1 = @u := not 2
do 1 = @u := @v := 2
do not @u := 2
do !@u := 2
do -@u := 2
do 1 and @u := 2
do 1 and @u := 2 and 3
do @u := 2 and 3
do 1 in (@u := 2)
do 1 between @u := 2 and 3
do 1 like @u := 2
do 1 = any (select 1) = @u := 1
do binary @u := 1
do interval @u := 1 day + a
do 1 is true = @u := 2
do case @u := 1 when 1 then @u := 2 end
do @u := 1 is null
do 1 = @u := 1 is null
do 1 = @u := 2 or 3
do 1 = @u := 2 not in (3)
flush tidb plugins
flush tidb plugins a
flush tidb plugins a, b
flush no_write_to_binlog tidb plugins a
create role 's' @
create role 's' @''
create role 's'
create user 's' @
drop role 's' @
drop user 's' @
grant 'r' @ to u
set default role 'r' @ to 'u' @
show grants for '1' using required
show grants for '1' using a
show grants for '1' using required@x
show grants for '1' using a, required
plan replayer explain select 1
plan replayer load 'x'
plan replayer dump explain select 1
select 1.89000000000000000000000000000000000000000000000000000000000000000000000000000000000000000
select 0.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001
select ( * ), 1
alter table t partition p storage 's'
alter table t partition p storage policy 's'
create or replace placement x
alter placement x
create placement x
drop placement x
show create materialized x
alter materialized x
create materialized x
drop materialized x
show create placement x
show placement x
show materialized x
refresh materialized x
DO (((SELECT 1)) ORDER BY a LIMIT 1);
DO (((SELECT 1)) LIMIT 1);
DO (((SELECT 1)) UNION SELECT 2);
DO (((SELECT 1)) ORDER BY a);
select * from (((select 1)) order by 1 limit 1) x;
(((select 1)) order by 1 limit 1);
select 1 in (((select 1)) order by 1 limit 1);
select exists (((select 1)) order by 1 limit 1);
insert into t (((select 1)) order by 1 limit 1);
DO ((SELECT 1) ORDER BY a LIMIT 1);
DO ((SELECT 1) LIMIT 1);
DO ((SELECT 1) FETCH FIRST ROW ONLY);
DO (((SELECT 1) LIMIT 1) LIMIT 2);
alter table t add column b int default a;
alter table t add column b int default next;
alter table t add column b int default lastval;
alter table t force, discard tablespace;
alter table t force, import tablespace;
alter table t discard tablespace, force;
alter table t add column a int, discard tablespace;
alter table t add column a int, remove partitioning;
grant select @c on test.* to x;
grant select@'c' to x;
create table t (a int) comment 'x', index i (a);
create table t (a int) comment 'x', data x;
create table t (a int), index i (a);
alter table t comment 'x' index i;
trace load data infile 'x' into table t;
trace format='row' load data infile 'x' into table t;
trace load x;
do 1 >= any(select 1) - 1;
do 1 >= any(select 1) is null;
do 1 in (1) - is false;
show binary log status;
show binary logs;
show import group 'x';
show import group group;
explain import into t from 'x';
explain import x;
explain import a from 'x';
show materialized view logs a from b;
show materialized view logs from b;
alter user user() discard old password password;
select values(1);
select values (a);
plan replayer dump explain('a', , 'b');
alter user user() identified by 'x' require ssl;
alter user user() discard old password account lock;
select ((select 1)) + 1;
select (((select 1)));
select 1 in ((select 1));
select interval ((select 1)) day + '2020-01-01';
grant drop @x on t to u;
create role select@'x';
do 1 + @u := 2;
do 1 = @u := 2, @a := @b := 3, (@c := 1), not @u := 1, 1 and @u := 2;
do 1 = @u + 1;
do 1 = @u is null;
kill uuid();
kill uuid(1);
flush tidb plugins;
create role 's'@'';
show grants for 'a' using required;
plan replayer explain select 1;
create table t (a varchar(18446744073709551615));
create table t (a varchar);
create table t (a national varchar(18446744073709551615));
create table t (a nvarchar(18446744073709551615));
create table t (a varbinary(18446744073709551615));
create table t (a char(18446744073709551615), b binary(18446744073709551615), c bit(18446744073709551615));
create procedure p(a varchar(18446744073709551615)) select 1;
create procedure p(a national varchar(18446744073709551615), b char, c binary, d national char, e bit, f decimal, g float) select 1;
select (values(a) > 1);
select (values(a), 2);
select (values (a));
select ((values (a)) + 1);
select a in (values(a), 2);
select exists (values(a));
select (values row(1));
select interval (values(a)) day + b;
show stats_locked.x;
show `stats_buckets`;
show stats_buckets.x;
show profile fetch first row only;
show profile cpu for query 1 fetch first 2 rows only;
alter placement table a;
alter materialized table a;
alter materialized x;
create table t1 (id int) partition by range (id) (partition p1 values less than (10) (a);
create table t1 (id int) partition by range (id) (partition p1 values less than (10) (subpartition a), partition p2 values less than (20) (subpartition b));
select 1 optionally enclosed by 'x';
do 1 to tso 0;
alter table t add masking text;
alter table t drop masking;
alter table t modify masking int;
alter table t enable masking x;
alter table t drop masking policy;
show collation;
show `collation`;
show open tables;
show extended full columns from t;
show extended columns from t;
show @triggers;
show slave status;
show binding_cache status;
show placement labels;
show placement;
show table status;
show materialized view a remain_logs;
show materialized views;
insert into t values (1) on duplicate key update c = (values(c) + 1);
(values(a));
values(a);
select (values);
insert into t (values(a));
alter table t add a serial as (1);
alter table t add b.a serial as (1);
alter table t add c.b.a serial as (1);
alter table t add a int auto_increment as (1);
alter table t add b.a int auto_increment as (1);
alter table t add b.a int as (1) auto_increment;
create table t (a serial as (1));
create table t (t.a serial as (1));
create table t (t.a serial default value as (1));
create table t (t.a serial default value on update now());
alter table t modify a serial as (1);
alter table t change a b serial as (1);
create table t (a int) start transaction
create table t (a int) start transaction comment 'a'
create table t (a int) max_rows 007
create table t (a int) max_rows 99999999999999999999999
create table t (a int) ttl = a + interval null day
create table t (a int) ttl = a + interval 'a' 'b' day
create table t (a int) ttl = a + interval _utf8 'a' day
create table t (a int) ttl = a + interval -1 day
create table t (a int) row_format = 'dynamic'
create table t (a int) row_format = foo
create table t (a int) stats_sample_rate = 1.50
create table t (a int) insert_method = last
create table t (a int) insert_method = first
create table t (a int) insert_method = no
create table t (a int) comment 'a', start transaction
create table t (a int srid 0x10, b int srid x'11', c int srid 5000000000)
create table t (a int srid 0xfffffffff)
create table t (a int srid 0b11)
create table t (a int srid 1.5)
select group_concat(a order by a separator ';') over () from t
select group_concat(distinct a, b) over w from t
select cast(a as point), cast(a as geometrycollection array), cast(a as geometry)
select json_sum_crc32(a as point)
alter table t add b int default (quick 1);
alter table t add b int default (a 1);
alter table t add b int default (quick);
alter table t add b int default (quick(1));
alter table t add b int default quick 1;
alter table t add b int default quick;
update t set a.b.c = 1;
insert into t set a.b.c = 1;
insert into t (a.b.c) values (1);
insert into t values (1) on duplicate key update a.b.c = 1;
update t set a.b.c = default;
select a.b.c from t;
delete from t order by a.b.c;
load data infile 'x' into table t (a.b.c) set a.b.c = 1;
analyze incremental table t, primary;
analyze incremental table t, a;
analyze incremental table t index a;
select 1 = @u := 2 like 3 * 2;
select 1 = @u := 2 like 3 is null;
select 1 = @u := 2 = 3;
select 1 = @u := 2 and 3;
create table a data 7;
create table a data directory 'x';
trace set default names, @v = a;
trace set default role x;
trace set role x;
with b as (select 1) update t set b.b.c = 1;
with b as (select 1) select b.b.c from t;
with b as (select b.b.c) select 1;
with b as (select 1) delete from t where b.b.c=1;
with b as (select 1) update t set a=b.b.c;
with b as (select 1) update t, b.x set a=1;
with b as (select 1) select b.x.* from b.x;
with b as (select 1) select 1 from t use index (a), b.b;
batch on b.b.c limit 1 update t set b.b.c=1;
with recursive b as (select 1) select * from t join u using (b.b.c);
select 2 like 3 * 2;
select 1 = @u := 2 like 3 + 2;
select 1 = @u := 2 between 1 and 3 * 2;
select 1 = @u := 2 in (1) * 2;
select 1 = 2 like 3 * 2;
select 1 = @u := 2 regexp 3 * 2;
trace select 1 1;
trace set x;
trace set @a = 1;
trace set global x = ;
trace set password = 'x';
trace set names utf8;
trace set charset utf8;
trace set transaction read only;
trace set config tikv a = 1;
trace set session_states 'x';
trace set resource group x;
trace commit x;
trace begin x;
trace plan;
trace format = 'row';
explain set a = 1;
analyze incremental table t;
analyze incremental table t partition p;
analyze incremental table t partition p, q index;
analyze incremental table t partition p x;
analyze incremental table t with 1 buckets;
analyze incremental table t all columns;
analyze incremental table t update histogram on a;
trace set default x;
trace set default names;
trace set role none;
trace set names;
trace set @a;
trace set global;
trace set session x;
trace set persist x = 1;
trace set local x = 1;
trace set x = 1, names utf8;
trace set names utf8, default role x;
trace set session transaction read only;
trace set password for u = 'x';
trace set password;
trace set role x, y;
trace set role default;
trace set role all except x;
trace set;
alter table t add b int default (next 1);
alter table t add b int default (next);
alter table t add b int default (nextval 1);
alter table t add b int default (nextval);
alter table t add b int default (uuid);
alter table t add b int default (uuid 1);
alter table t add b int default ((quick 1));
alter table t add b int default ((quick));
alter table t add b int default (standard 1);
alter table t add b int default (standard(1));
alter table t add b int default (now 1);
alter table t add b int default (current_date 1);
alter table t add b int default (curdate 1);
alter table t add b int default (date 1);
alter table t add b int default (`a`.b);
alter table t add b int default (`a`.b(1));
with b as (select 1) insert into t (b.b.c) values (1);
with b as (select 1) select match(b.b.c) against ('x');
with b as (select 1) select default(b.b.c), values(b.b.c);
insert into t with b as (select 1) select 1 on duplicate key update b.b.c=1;
load data infile 'x' into table t (b.b.c) set b.b.c = 1;
create table a index 7;
create table a (b int) data;
create table a (b int) index i (b);
create table a (b int) comment 'x' data 7;
create table a (b int), data 7;
create table a (b int) comment 'x', index 7;
alter table b partition b index primary;
alter table t data 7;
alter table t index 7;
alter table t data directory 'x';
alter table t comment 'x', index i;
alter table t comment 'x' data x;
alter table t add column b int data 7;
alter table t drop index i, data 7;
create sequence s data 7;
create table a (b int) partition by hash(b) (partition p data 7);
alter table t storage x;
alter table t storage media x;
alter table t partition p storage x;
create table t (a int) storage x;
create table t (a int) storage engine x;
create table t (a int) partition by hash(a) (partition p storage x);
create table t storage;
show materialized view logs a;
show materialized view logs a where;
show materialized view logs x y;
show materialized view logs;
show materialized view logs from a;
show materialized view logs where 1;
show materialized view logs in a like 'x';
show materialized view log a;
show materialized views a;
show materialized views a where 1;
show materialized view a;
show materialized view a b;
select @v := b is true not;
select @v := b not;
select @v := 1 = 1 in (1);
select @v := 1 + 1;
select (@v := 1) not;
select (@v := 1) + 1;
select a in (@v := 1) + 1;
select (@v := 1) = 1;
select 1 + (@v := 1) + 1;
create table t (vector int)
create table t (vector index)
create table t (columnar int)
create table t (vector index int)
alter table t add vector index int
alter table t add columnar index (a)
alter table t add column vector int
alter table t add (vector int)
create table t values row(1)
create table t values(3)
insert into t values row(1)
insert into t (a) values row(1)
insert into t (
insert into t (a) (
insert into t (select 1)
insert into t (a
drop role issuer , 'r2'
drop role issuer
create role issuer , 'r2'
set role issuer
drop role subject, account
grant issuer to u
create user u require
create user u require ssl ssl
create user u require ssl and x509
create user u require ssl x509
create user u require none
create user u require subject 'a' subject 'b'
analyze incremental table t
analyze incremental table t index
analyze incremental table t index a
slow
help t
help 't'
binlog t
select * from ( (select 1) t
select * from ((select 1) t)
select * from ((select 1) t limit 1
create global temporary table t (a int)
create global temporary table t (a int) on commit
create temporary table t (a int) on commit delete rows
create table t (a int) on commit delete rows
create table t like t2 on commit delete rows
create table t (a uuid)
create table t (a sql_variant)
create table t (a int) partition by range (a) a
create table t (a int) partition by range (a) select 1
create table t (a int) partition by hash (a) partitions 0
alter table t merge partition p0
alter table t merge first partition less than (60)
alter table t set
alter table t set hypo tiflash replica 1
explain analyze format
explain format
explain analyze format = brief select 1
grant load on *.* to u
grant grant config on *.* to u
show binding_cache
show storage_class
admin show
admin set role primary
select row(a)
select row(a, b), row()
select select
create table t (a int constraint)
create table t (a int constraint c)
create table t (a int check)
desc *
desc
desc 1
select * from t as of timestamp @a
select * from t group by a with
admin show t
admin show t next_row_id
admin show next_row_id
admin show next_row_id next_row_id
admin show t.
admin show all jobs
admin show ddl job
admin show ddl jobs 1 2
admin show bdr
admin show telemetry
admin cleanup
admin cleanup table
admin cleanup table lock
admin cleanup table lock t
admin cleanup jobs
admin flush
admin flush t
admin flush session
admin flush global plan_cache
admin reload
admin reload cluster x
admin pause
admin pause ddl
admin pause ddl jobs
admin resume x
admin cancel ddl x
admin capture
admin capture x
admin evolve
admin create
admin create workload x
admin plugins x
admin set
admin set bdr
admin set bdr x
admin set bdr role
admin set bdr role x
admin unset bdr x
admin alter
admin alter x
admin alter ddl jobs
admin check
admin check x
admin recover
admin recover x
admin repair
admin repair table t
admin checksum
admin checksum x
admin
admin x
create view v as select a from t group by a with check option
create view v as select a from t group by a with cascaded check option
create view v as select a from t with check option
create table t (a int) partition by range (a) split
create table t (a int) partition by range (a) on
create table t (a int) partition by range (a) as x
create table t (a int) partition by range (a),
create table t (a int) partition by range (a) comment 'a'
create table t (a int) partition by range (a) partitions 3
alter table t partition by range (a)
alter table t partition by range (a) a
alter table t partition by range (a), add column b int
create table t (a int) partition by range (a) (partition p0), 
create table t (a int) partition by range (a) with x
create table t (a int) partition by range (a) index
select * from as of timestamp 1
select * from as x
select * from as
select * from t as of 1
select * from as of
select * from ((t)
select * from ((t) x)
select * from ((select 1) union select 2) t
select * from ((select 1) union select 2
select * from ((select 1) limit 1) t
select * from ((select 1) t, t2)
select * from ((select 1) as t join t2
select * from ((select 1) as of
select * from ((select 1) + 1) t
select * from ((select 1) t) x
select * from (select 1
select * from (select 1)
alter resource x
alter resource
alter resource group
create resource group r ru_per_sec x
create resource group r ru_per_sec = x
create resource group r priority x
create resource group r query_limit x
create resource group r query_limit=(x)
create resource group r query_limit=(exec_elapsed x)
create resource group r query_limit=(action x)
create resource group r query_limit=(watch x)
create resource group r burstable = x
create resource group r background = (x)
create resource group r background = (task_types x)
set default
set default x
set default role x to
desc * . t
desc t *
desc t . *
show tables from *
truncate table *
drop table *
create table * (a int)
create table t (a int) character set character set utf8
create table t (a int) charset utf9 = 1
create table t (a int) charset utf9 a
create table t (a int) charset utf9 ,
create table t (a int) charset utf9 comment 'a'
create table t (a char charset utf9 a)
create table t (a char charset utf9)
create table t (a int) collate a b
create table t (a int) collate a = 1
set names utf9 a
set names utf9
set names utf9 collate a b
create table t (a int references t(a) on
create table t (a int references t(a) on x
create table t (a int references t(a) on delete
create table t (a int references t(a) on delete cascade on update x
create table t (a int references t(a) on delete cascade on delete cascade)
create table t (a int references t(a) on update cascade on delete cascade on update cascade)
create table t (a int references t(a) on update current_timestamp)
create table t (a int constraint primary key)
create table t (a int constraint c primary key)
create table t (a int constraint c check (1))
create table t (a int constraint check (1))
create table t (a int constraint c not enforced)
grant all on *.* to
grant create temporary on *.* to u
grant create temporary tables on *.* to u
grant alter x on *.* to u
grant replication on *.* to u
grant replication x on *.* to u
grant lock on *.* to u
grant show on *.* to u
grant show x on *.* to u
grant operate on *.* to u
grant binlog on *.* to u
grant binlog monitor on *.* to u
grant grant on *.* to u
grant trigger x on *.* to u
create temporary table t like t2 on commit preserve rows
create global temporary table t like t2
create global temporary table t like t2 a
create table t (a int) on commit
create table t (a int) on x
create table t (a int) on commit delete
create table t (a int) on commit preserve rows
create global temporary table t (a int) on commit preserve rows
create sequence s start
create sequence s data directory 'a'
create sequence s a
create sequence s index
create sequence s start transaction
create sequence s comment 'a', cache 3
create sequence s comment 'a' cache 3
select 1 /* abc
select /* abc
/* abc
select 1 /*! abc
select 1 /*+ abc
create /*+ x */ view v as select 1
analyze table t with default buckets, default topn, default samples, default samplerate, default ndvrate
analyze table t with 4 buckets, default topn
analyze table t partition a with default buckets
analyze table t with default cmsketch width
analyze table t with 0.5 buckets
analyze table t with 0.5 samplerate 3 topn
analyze table t with 1 samples,
analyze table t with
analyze table t, t2 index a
analyze table t, t2 partition p
analyze table t, t2 columns a
analyze table t, t2 all columns
analyze table t, t2 update histogram on a
analyze table t partition p update histogram on a
analyze table t update
analyze table t update histogram on a with 3 buckets
analyze table t drop histogram on a with 3 buckets
analyze table t drop histogram on a
analyze table t columns
analyze table t predicate
analyze table t index primary, a
analyze table t index , a
analyze table t index
analyze table t partition p index with 3 buckets
analyze incremental table t, t2 index a
analyze incremental table t partition p index a
analyze incremental table t partition p columns a
analyze local table t
alter table t analyze partition p index
alter table t analyze partition p index primary
alter table t analyze partition p with default topn
alter table t analyze partition p columns a
ALTER DATABASE CHARSET = utf8
ALTER DATABASE CHARSET utf8
ALTER DATABASE CHARSET 'utf8'
ALTER DATABASE CHARSET charset utf8
ALTER DATABASE CHARSET encryption 'N'
ALTER DATABASE CHARSET default charset utf8
ALTER DATABASE CHARSET character set utf8
ALTER DATABASE CHARSET read only = 1
ALTER DATABASE CHAR SET utf8
ALTER DATABASE CHARACTER SET utf8
ALTER DATABASE DEFAULT CHARSET utf8
ALTER DATABASE DEFAULT CHARSET = utf8
ALTER DATABASE ENCRYPTION = 'N'
ALTER DATABASE ENCRYPTION 'N'
ALTER DATABASE ENCRYPTION ENCRYPTION 'N'
ALTER DATABASE ENCRYPTION charset utf8
ALTER DATABASE ENCRYPTION read only = 1
ALTER DATABASE DEFAULT ENCRYPTION = 'N'
ALTER DATABASE PLACEMENT POLICY = x
ALTER DATABASE x PLACEMENT POLICY = x
ALTER DATABASE READ ONLY = 2
ALTER DATABASE READ ONLY 7
ALTER DATABASE x READ ONLY 7
ALTER DATABASE x READ ONLY 0
ALTER DATABASE x READ ONLY = 0 charset utf8
ALTER DATABASE x charset utf8 READ ONLY = 0
ALTER DATABASE x READ ONLY =
ALTER DATABASE x READ x
ALTER DATABASE x READ-ONLY
ALTER DATABASE x SET TIFLASH REPLICA 18446744073709551616
ALTER DATABASE x SET TIFLASH REPLICA 1 LOCATION LABELS 'a', 'b'
ALTER DATABASE x DEFAULT SET TIFLASH REPLICA 1
ALTER DATABASE x
ALTER DATABASE x charset utf8, collate utf8_bin
FLASHBACK TABLE a TO TSO 0
FLASHBACK DATABASE a TO TSO 0
FLASHBACK DATABASE a TO TSO 18446744073709551616
FLASHBACK DATABASE a TO tso
FLASHBACK DATABASE a TO timestamp
FLASHBACK DATABASE a TO timestamp 5
FLASHBACK TABLE a TO timestamp
FLASHBACK TABLE a TO timestamp x
FLASHBACK TABLE a, b TO x
FLASHBACK TABLE a, b
FLASHBACK TABLE a, b TO timestamp 'x'
FLASHBACK CLUSTER TO timestamp now()
FLASHBACK CLUSTER TO x
FLASHBACK TABLE a TO `tso`
FLASHBACK TABLE a TO `timestamp` 'x'
DROP INDEX a ON t LOCK = x
DROP INDEX a ON t LOCK = shared ALGORITHM = copy
DROP INDEX a ON t LOCK = shared LOCK = none
DROP INDEX a ON t ALGORITHM = x
DROP HYPO INDEX a ON t ALGORITHM = copy
DROP INDEX a ON t ALGORITHM = copy lock = `none`
CREATE INDEX a ON t (a) LOCK = x y
CREATE ALGORITHM = unexpected VIEW v AS SELECT 1
CREATE VIEW v AS SELECT 1 WITH LOCAL CASCADED CHECK OPTION
CREATE VIEW v AS SELECT 1 SQL SECURITY INVOKER
split table t between (1) and (2) regions 9223372036854775808
recover table by job 9223372036854775808
recover table a 9223372036854775808
recover table by
recover table by job
cancel import job 'a'
cancel import job
show import job 'a'
show import job 9223372036854775808
show profile for query 9223372036854775808
show profile for query x
alter user a with max_queries_per_hour 9223372036854775808
alter user a password expire interval 9223372036854775808 day
alter user a password_lock_time 9223372036854775808
alter user a failed_login_attempts 9223372036854775808
alter user a password history 9223372036854775807
restore database * from 's' snapshot = 1 month ago
restore database * from 's' snapshot = 1 second ago
restore database * from 's' snapshot = 1 sql_tsi_second ago
restore database * from 's' snapshot = 1 second
restore database * from 's' snapshot = 1 quarter ago
restore database * from 's' last_backup 1 second ago
restore database * from 's' csv_header = fields
restore database * from 's' csv_header = 5
restore database * from 's' csv_header = 18446744073709551615
restore database * from 's' checksum = 7
restore database * from 's' checksum = optional analyze off
restore database * from 's' checksum true analyze = 9223372036854775808
restore database * from 's' on duplicate = REPLACE backend 'Local'
restore database * from 's' on_duplicate ignore backend x
restore database * from 's' concurrency true
restore database * from 's' online 5
restore database * from 's' rate_limit 5 mb/second
restore database * from 's' rate_limit 5 mb/minute
restore database * from 's' rate_limit 5
restore database * from 's' encryption_keyfile 'x'
restore database * from 's' nosuch 'x'
backup database x.y to 's'
stop backup logs gc_ttl 'x'
resume backup logs gc_ttl 'x'
pause backup logs gc_ttl 'x'
pause backup logs gc_ttl = 5
show br job 9223372036854775808
cancel br job x
coalesce x
alter table t coalesce partition 18446744073709551616
batch limit 18446744073709551616 delete from t
select * from t for update wait 1.5
select * from t for update wait 18446744073709551616
select * from t limit 18446744073709551616
load data infile 'x' into table t ignore 18446744073709551616 lines
alter table t alter column a set default 18446744073709551616
create table t (a bigint auto_random(18446744073709551616))
create table t (a varchar(18446744073709551616))
create table t (a int(18446744073709551616))
create table t (a decimal(18446744073709551616, 5))
create table t (a datetime(18446744073709551616))
create table t (a datetime default now(18446744073709551616))
create table t (a datetime on update now(18446744073709551616))
create table t (a int) partition by hash(a) partitions 18446744073709551616
create table t (a int) auto_increment 18446744073709551616
create table t (a int) shard_row_id_bits 18446744073709551616
create table t (a int) auto_increment -1
create table t (a int) storage disk
create table t (a int) storage memory
create table t (a int) storage disk autoextend_size a ietf_quotes yes
create sequence s comment 'a' start 3
create table t (id int) split between () and () regions 0
create table t (id int) split region primary (1)
split table t by (1), ()
import into t from (with c as (select 1) select * from c)
alter table t coalesce partition local 1
lock tables *.a read
lock tables a read, b
select nextval(c)
select setval(c, 1)
set charset = utf8mb4
alter range
alter range global
show databases where `Database` like 'test_%'
show databases where database() = 1
select 1 'a'
select 'a' 'b' 'c'
select hex(_gbk '3F')
create table t (a int, constraint cn_vector vector index inline_vector (a))
create table t (a int, constraint cn columnar index i (a) using inverted)
create table t (a int, constraint c fulltext i (a))
alter table t add fulltext key `FullText` (`name` asc)
SELECT rows FROM t
create index i on t(a) pre_split_regions = 0
alter table t split index idx by (1)
alter table `test `.t affinity_policy='fixed'
SELECT APPROX_COUNT_DISTINCT(DISTINCT a) FROM t
SELECT APPROX_COUNT_DISTINCT(DISTINCTROW a) FROM t
SELECT APPROX_COUNT_DISTINCT(ALL a) FROM t
SELECT APPROX_COUNT_DISTINCT(*) FROM t
SELECT APPROX_COUNT_DISTINCT(a, ALL b) FROM t
SELECT APPROX_COUNT_DISTINCT(a, b) FROM t
SELECT APPROX_COUNT_DISTINCT(a) OVER () FROM t
SELECT APPROX_PERCENTILE(a, 50) FROM t
SELECT APPROX_PERCENTILE(a, 50) OVER w FROM t
SELECT APPROX_PERCENTILE(DISTINCT a) FROM t
SELECT APPROX_PERCENTILE(a) FROM t
SELECT JSON_ARRAYAGG(a) OVER () FROM t
select 1 'F\ETCH'
ADMIN SHOW TELEMETRY
ADMIN SHOW NEXT_ROW_ID
show databases where Database='mysql'
create table a (id int REFERENCES a (id) MATCH)
create table a (id int REFERENCES a (id) MATCH ON update NO ACTION)
show materialized views from 'test'
show materialized view logs from 'test'
ALTER TABLE t ADD FULLTEXT KEY `FullText` (`name` ASC)
CREATE TABLE child (id INT, parent_id INT, fulltext INDEX full_id ((parent_id+1)))
select `lastval`(c)
select lastval(c)
select lastval(c + 1)
create table child (id int, pid int, foreign key (pid) references parent(id) on delete no)
calibrate resource duration='h'
calibrate resource duration='1s'
create table t (a int, primary key (a) pre_split_regions = auto)
select * from `test `.t
select * from ` `.t
select * from ``.t
select * from t.``
select * from `t `
select `a `.b from t
drop table `test `.t
create database `test `
use `test `
show tables from `test `
insert into `test `.t values (1)
alter table `test `.t add column a int
create table `test `.t (a int)
select `test `.t.* from x
delete `test `.t from t
grant select on `test `.t to u
show columns from t from `test `
select nextval(`test `.s)
create view `test `.v as select 1
create sequence `test `.v
create user u default role `a `
call `test `.p()
select `test `.f(1)
rename table `test `.a to `test `.b
split table `test `.a by (1)
select `test `.a.b
create binding for select * from `test `.t using select * from `test `.t
alter table t add masking.x int
alter table t add masking.*
alter table t add masking int
alter table t add column masking.x int
alter table t drop masking.x
alter table t modify masking.x int
alter table t add stats_extended s cardinality(a.b, c)
alter table t add stats_extended s dependency(a.b.c)
alter table t add stats_extended s correlation(b, c)
alter table t drop stats_extended s
do x.setval(a)
do x.nextval(a)
do x.count(a)
do x.lastval(a)
do x.now()
do x.`Setval`(a)
do x.fOo(a)
do x.quarter(a)
do x.date_format(a, 1)
create table t (a int default nextval)
create table t (a int default nextval(s))
create table t (a int default next)
create table t (a int default (nextval(s)))
create table t (a int default lastval(s))
create table t (a int default setval(s, 1))
flush stats_delta full outer join
flush stats_delta full outer
flush stats_delta full
flush stats_delta full.a
flush tables full outer join
load data infile 'x' into table t set a := 1
load data infile 'x' into table t set a = 1, b := 2
load data infile 'x' into table t set a := default
import into t set a := 1 from 'x'
drop query expansion
drop query x
drop query watch 1
drop resource x
drop role query x
drop x
create binding using ((values()))
create binding using ((values(1)))
create binding using ((values row(1)))
create binding for ((values(1))) using select 1
set config `` a = 1
set config `a` b = 1
set config a b = 1
set config '' a = 1
set config 'x' a = 1
show materialized view a last
show materialized view a exact
show materialized view a `remain_logs`
show materialized view log on a last
select 1 over ``
select count(1) over (`` order by a) from t
select * from t window `` as ()
select count(1) over (`w`) from t window w as ()
do ``.a
call ``.a
call ``.a.b
select ``.* from t
select a.``.* from t
select ``.``.* from t
select ``.``.a from t
select a.``.b from t
select ``.f(1)
show index from t from ``
show columns from t in ``
show tables from ``
show columns from ``.t from ``
use ``
drop database ``
grant select on ``.t to u
grant select on ``.* to u
select 1 as ``
select * from t as ``
select * from ``
select * from (select 1) ``
create user ``
create user ``@``
select @``
select @@``
set @`` = 1
set names ``
create index `` on t (a)
create table t (index `` (a))
create table t (constraint `` primary key (a))
create table t (constraint `` unique (a))
create table t (constraint `` check (a))
alter table t add constraint `` foreign key (a) references b (c)
alter table t rename to ``.b
alter table t order by ``.a
create table t (a int references ``.x (a))
create view v (``) as select 1
insert into t (``.a) values (1)
insert into t () values ()
delete ``.t from t
update t set ``.a = 1
load data infile 'x' into table t (``.a, @``)
prepare `` from 'x'
execute ``
create sequence `` start 1
drop procedure ``.x
savepoint ``
lock tables ``.a read
create placement policy ``
alter table t placement policy = ``
alter table t engine = ``
alter table t charset = ``
create table t (a int) partition by hash(a) (partition ``)
create table t (a int collate ``)
select a collate `` from t
flush stats_delta ``.*
flush stats_delta ``.t
lock stats ``.t
analyze table t index ``
analyze table t partition ``
explain format = `` select 1
desc t ``
desc t ``.a
kill `` 1
create resource group `` ru_per_sec = 1
set role ``
create role ``
grant `` to `u`
revoke `` from `u`
with `` as (select 1) select 1
with a (``) as (select 1) select 1
alter user u attribute ''
create statistics `` (cardinality) on t (a)
create sequence s comment 'a' start transaction
create sequence s start 3 comment 'a'
alter sequence s comment 'a' start 3
create table t (a int) start 3
create table t (a int) comment 'a' start 3
create table t (a int) comment 'a', start 3
show table status next_row_id
show table status regions
show table status partition (p) regions
show table status index i regions
show table status.t regions
show table status distributions
show table status
show table status from a like 'x'
show table status x
rollback to ``
rollback to savepoint ``
split table t index `` by (1)
split table t index `` between (1) and (2) regions 3
alter table t split index `` between (1) and (2) regions 3
create table t (a float(18446744073709551615, 0))
alter table t add masking.x
alter table t add masking.x.y
alter table t add masking.x.y int
alter table t add masking.
alter table t add masking.x,
alter table t modify masking.x.y
alter table t drop masking.x.y
admin show ddl next_row_id
admin show slow next_row_id
admin show ddl.t next_row_id
admin show ddl jobs
admin show bdr next_row_id
admin show ddl job next_row_id
drop role full outer join
drop role full
set role full outer join
grant full outer join to u
create role full outer join
insert into t values (1) as ``
insert into t values (1) as `` (a)
insert into t values (1) as a (``)
set default role none @x to u
set default role none@x to u
set default role none, a to u
set default role none to u
set default role all@x to u
set default role all to u
set role none@x
set role none, a
set role default@x
set role all except none@x
select interval(with a as (select 1) select 1)
select interval(with a as (select 1) select 1) day
select interval((select 1), 2)
select interval(select 1)
select 1 + interval(with a as (select 1) select 1) day
alter table t add masking . x . y
alter table t add masking . action . y
alter table t add masking.action.y
alter table t add masking.action int
alter table t add masking . action int
alter table t add masking . policy int
alter table t add masking . policy p on (a) as b
alter table t add masking . x int
alter table t add masking .x int
alter table t add masking. x int
alter table t add masking . *
select ! interval((select 1), 2)
select ! interval((select 1))
select ! interval((select 1)) day
select ! interval(select 1)
select ! interval((select 1) union select 2)
select ! interval((select 1)+1, 2)
select ! interval(values row(1))
select ! interval(table t)
select ! interval 1 day
select ! interval()
select ! interval(1)
select ! interval(1) day
select interval(table t)
select interval(table t) day
admin show ddl jobs 5
admin show ddl jobs next_row_id
admin show slow recent 5
admin show bdr role
admin show telemetry next_row_id
admin show ddl.ddl next_row_id
alter table t modify masking . x int
alter table t change a masking . x int
alter table t change masking . a masking int
alter table t add column masking . x int
alter table t add masking . x int after b
alter table t add masking int after masking . x
alter table t drop masking . x
alter table t add (masking . x int)
create table t (masking . x int)
grant a to timestamp 'x'
grant a to timestamp
grant a to tso 5
grant select on t to timestamp 'x'
rename table a to timestamp 'x'
alter table a rename to timestamp 'x'
set default role a to timestamp 'x'
rename user a to timestamp 'x'
rollback to timestamp 'x'
rollback to tso 5
flush firewall x to timestamp 'x'
explain format = `\N` select 1
explain format = '\\N' select 1
explain format = 'a\'b' select 1
explain format = `a'b` select 1
trace format = 'a\\b' select 1
grant full outer join on t to u
grant a, full outer join to u
revoke full outer join from u
grant full to u
grant full outer to u
select 'a\\b', _utf8mb4'a\\b', x'5c', concat('\\')
create table t (a int comment 'a\\b', b enum('x\\y'), c varchar(5) default 'p\\q', check (c <> '\\')) comment 'c\\d'
create view v as select 'a\\b'
create user 'a\\b' identified by 'x\\y'
select * from t where a like 'x\\%' escape '\\'
select * from t where a like 'x\\%' escape '|'
select a as 'x\\y' from t
select `a\b` from `t\u`
set @a = 'x\\y'
set names utf8 collate 'x\\y'
load data infile 'a\\b' into table t fields escaped by '\\' lines terminated by '\\n'
select * into outfile 'a\\b' fields escaped by '\\' from t
create global binding for select 'a\\b' using select 'a\\b'
create table t (a int) partition by list columns (a) (partition p values in ('\\'))
prepare s from 'select \'a\\\\b\''
select group_concat(a separator '\\')
select json_extract(a, '$\\')
select /*+ set_var(a='x\\y') */ 1
backup database * to 'local:///a\\b'
import into t from 'a\\b' with x='\\'
split table t between ('\\') and ('x') regions 2
alter resource group x query_limit=(exec_elapsed='1\\s')
create placement policy x constraints='\\'
comment
grant select on `a\b`.* to 'u\\'@'\\'
show tables like 'a\\b'
flashback table t to `a\b`
admin show ddl jobs where a = '\\'
kill tidb 'x\\'
analyze table t with 5 buckets
create procedure p() begin declare a varchar(5) default '\\'; end
select '\\' collate 'x\\'
select a->'$\\' from t
plan replayer load 'a\\b'
create resource group x ru_per_sec=5 background=(task_types='a\\b')
show grants for a using ''@'', b@'x'
show full outer join
show full tables
grant a x
grant select x
grant select, b
grant a
grant select to u
revoke a on t from u
revoke a x
select 1 into outfile 'a' columns optionally enclosed x
select 1 into outfile 'a' columns optionally enclosed by.x
select 1 into outfile 'a' columns optionally x
select 1 into outfile 'a' columns optionally
select 1 into outfile 'a' columns optionally enclosed
select 1 into outfile 'a' columns optionally enclosed by x
show session_states
show session_states like 'a'
show session_states where a = 1
show session_states like @@session.x
show session_states from a
flashback database b to ``
flashback database b
flashback table b to ``
undrop table b
query watch remove resource group ``
query watch remove resource group a
query watch remove 0
grant all, `` on t to u
grant `` on t to u
grant `` to u
grant a, `` to u
revoke `` from u
revoke `` on t from u
grant select, `` `` on t to u
grant a b, `` c on t to u
alter table t delay_key_write 0 force
alter table t delay_key_write 0 force = 1
alter table t delay_key_write 0, force
alter table t force = 1
alter table t delay_key_write 0 force auto_increment 5
alter table t comment 'a' force auto_random_base 5
alter table t comment 'a' force x
create table t (a int) comment 'a' force
create table t (a int) force auto_increment 5
create table t (a int) force
create table t (a int) force x
create sequence s comment 'a' force
explain explore analyze select 1 union select 2
explain explore select 1 union select 2
explain explore analyze (select 1)
explain explore select 1 intersect x
explain explore 'x'
explain explore analyze 'x'
explain explore analyze insert into t values (1)
explain explore analyze with a as (select 1) select * from a
explain explore analyze table t
explain explore analyze values row(1)
explain explore analyze select 1 for update
explain explore analyze select 1 into outfile 'x'
select sql_no_cache sql_cache 1
select sql_cache sql_no_cache 1
select sql_no_cache distinct sql_cache 1
select sql_cache distinct sql_no_cache 1
select sql_no_cache all sql_cache 1
select sql_no_cache sql_cache sql_no_cache 1
select sql_cache sql_cache 1
select sql_no_cache high_priority sql_cache 1
create table t (a char varchar(10))
create table t (a char varying(10))
create table t (a char varchar)
create table t (a character varchar(10))
create table t (a nchar varchar(10))
create table t (a nchar varying(10))
create table t (a nchar varcharacter(10))
create table t (a national varchar(10))
create table t (a national char varying(10))
create table t (a national char varchar(10))
create table t (a national varcharacter(10))
create table t (a national character varying(10))
create table t (a varchar varying(10))
create table t (a varcharacter(10))
create table t (a long varchar)
create table t (a long varcharacter)
create table t (a long char varying)
create table t (a long char varchar)
create table t (a long)
create table t (a long varbinary)
create table t (a int constraint `` check (a))
grant proxy @u to b
grant proxy@x to b
grant proxy to b
grant proxy on a to b
grant proxy x to b
grant proxy, a to b
grant proxy on a.b to b
grant proxy(a) on t to b
grant `proxy` on a to b
revoke proxy on a from b
revoke proxy from b
revoke proxy@x from b
grant proxy @ 'x' to b
grant a @ 'x' to b
calibrate resource duration '1h' duration '1h'
calibrate resource duration interval 1 day duration interval 1 day
calibrate resource duration interval 1 day duration '1h'
calibrate resource duration '1h' duration interval 1 day
calibrate resource start_time '1' start_time '2'
create sequence s force 5
create sequence s cache 3 force
create sequence s comment 'a' force 5
create table t (a int) force 5
alter table t force 5
alter table t comment 'a' force
create procedure p(in a enum('a\nb','c''d','e\\f','g\0h','i\rj','k\tl')) select 1
create procedure p(in a set('A\'b')) select 1
delete a.b.c from t
delete ``.b.c from t
delete ``.b.alter from t
delete ``.``.* from t
delete a.b.* from t
delete a.`` from t
select {fn @a := 1} + 1
select {ts '2020-01-01'} + 1
select (@a := 1) + 1
select {x @a := 1 + 1} ^ 2
select case when @a := 1 then 2 end + 1
select a in (@a := 1) + 1
select if(1, @a := 2, 3) + 1
show engines
show engines LIKE 'a'
show engines WHERE a = 1
show engines LIKE 'a' WHERE b
show engines LIKE 'a' LIMIT 1
show engines FROM z
show engines IN z LIKE 'a'
show engines LIMIT 1
show engines ORDER BY a
show engines ORDER BY a LIMIT 2, 1
show engines z
show databases
show databases LIKE 'a'
show databases WHERE a = 1
show databases LIKE 'a' WHERE b
show databases LIKE 'a' LIMIT 1
show databases FROM z
show databases IN z LIKE 'a'
show databases LIMIT 1
show databases ORDER BY a
show databases ORDER BY a LIMIT 2, 1
show databases z
show config
show config LIKE 'a'
show config WHERE a = 1
show config LIKE 'a' WHERE b
show config LIKE 'a' LIMIT 1
show config FROM z
show config IN z LIKE 'a'
show config LIMIT 1
show config ORDER BY a
show config ORDER BY a LIMIT 2, 1
show config z
show tables
show tables LIKE 'a'
show tables WHERE a = 1
show tables LIKE 'a' WHERE b
show tables LIKE 'a' LIMIT 1
show tables FROM z
show tables IN z LIKE 'a'
show tables LIMIT 1
show tables ORDER BY a
show tables ORDER BY a LIMIT 2, 1
show tables z
show tables from a
show tables from a LIKE 'a'
show tables from a WHERE a = 1
show tables from a LIKE 'a' WHERE b
show tables from a LIKE 'a' LIMIT 1
show tables from a FROM z
show tables from a IN z LIKE 'a'
show tables from a LIMIT 1
show tables from a ORDER BY a
show tables from a ORDER BY a LIMIT 2, 1
show tables from a z
show table status LIKE 'a'
show table status WHERE a = 1
show table status LIKE 'a' WHERE b
show table status LIKE 'a' LIMIT 1
show table status FROM z
show table status IN z LIKE 'a'
show table status LIMIT 1
show table status ORDER BY a
show table status ORDER BY a LIMIT 2, 1
show table status z
show full tables LIKE 'a'
show full tables WHERE a = 1
show full tables LIKE 'a' WHERE b
show full tables LIKE 'a' LIMIT 1
show full tables FROM z
show full tables IN z LIKE 'a'
show full tables LIMIT 1
show full tables ORDER BY a
show full tables ORDER BY a LIMIT 2, 1
show full tables z
show columns from a
show columns from a LIKE 'a'
show columns from a WHERE a = 1
show columns from a LIKE 'a' WHERE b
show columns from a LIKE 'a' LIMIT 1
show columns from a FROM z
show columns from a IN z LIKE 'a'
show columns from a LIMIT 1
show columns from a ORDER BY a
show columns from a ORDER BY a LIMIT 2, 1
show columns from a z
show full fields in a from b
show full fields in a from b LIKE 'a'
show full fields in a from b WHERE a = 1
show full fields in a from b LIKE 'a' WHERE b
show full fields in a from b LIKE 'a' LIMIT 1
show full fields in a from b FROM z
show full fields in a from b IN z LIKE 'a'
show full fields in a from b LIMIT 1
show full fields in a from b ORDER BY a
show full fields in a from b ORDER BY a LIMIT 2, 1
show full fields in a from b z
show extended columns from a
show extended columns from a LIKE 'a'
show extended columns from a WHERE a = 1
show extended columns from a LIKE 'a' WHERE b
show extended columns from a LIKE 'a' LIMIT 1
show extended columns from a FROM z
show extended columns from a IN z LIKE 'a'
show extended columns from a LIMIT 1
show extended columns from a ORDER BY a
show extended columns from a ORDER BY a LIMIT 2, 1
show extended columns from a z
show open tables
show open tables LIKE 'a'
show open tables WHERE a = 1
show open tables LIKE 'a' WHERE b
show open tables LIKE 'a' LIMIT 1
show open tables FROM z
show open tables IN z LIKE 'a'
show open tables LIMIT 1
show open tables ORDER BY a
show open tables ORDER BY a LIMIT 2, 1
show open tables z
show warnings
show warnings LIKE 'a'
show warnings WHERE a = 1
show warnings LIKE 'a' WHERE b
show warnings LIKE 'a' LIMIT 1
show warnings FROM z
show warnings IN z LIKE 'a'
show warnings LIMIT 1
show warnings ORDER BY a
show warnings ORDER BY a LIMIT 2, 1
show warnings z
show count(*) warnings
show count(*) warnings LIKE 'a'
show count(*) warnings WHERE a = 1
show count(*) warnings LIKE 'a' WHERE b
show count(*) warnings LIKE 'a' LIMIT 1
show count(*) warnings FROM z
show count(*) warnings IN z LIKE 'a'
show count(*) warnings LIMIT 1
show count(*) warnings ORDER BY a
show count(*) warnings ORDER BY a LIMIT 2, 1
show count(*) warnings z
show errors
show errors LIKE 'a'
show errors WHERE a = 1
show errors LIKE 'a' WHERE b
show errors LIKE 'a' LIMIT 1
show errors FROM z
show errors IN z LIKE 'a'
show errors LIMIT 1
show errors ORDER BY a
show errors ORDER BY a LIMIT 2, 1
show errors z
show count(*) errors
show count(*) errors LIKE 'a'
show count(*) errors WHERE a = 1
show count(*) errors LIKE 'a' WHERE b
show count(*) errors LIKE 'a' LIMIT 1
show count(*) errors FROM z
show count(*) errors IN z LIKE 'a'
show count(*) errors LIMIT 1
show count(*) errors ORDER BY a
show count(*) errors ORDER BY a LIMIT 2, 1
show count(*) errors z
show global variables
show global variables LIKE 'a'
show global variables WHERE a = 1
show global variables LIKE 'a' WHERE b
show global variables LIKE 'a' LIMIT 1
show global variables FROM z
show global variables IN z LIKE 'a'
show global variables LIMIT 1
show global variables ORDER BY a
show global variables ORDER BY a LIMIT 2, 1
show global variables z
show session variables
show session variables LIKE 'a'
show session variables WHERE a = 1
show session variables LIKE 'a' WHERE b
show session variables LIKE 'a' LIMIT 1
show session variables FROM z
show session variables IN z LIKE 'a'
show session variables LIMIT 1
show session variables ORDER BY a
show session variables ORDER BY a LIMIT 2, 1
show session variables z
show variables
show variables LIKE 'a'
show variables WHERE a = 1
show variables LIKE 'a' WHERE b
show variables LIKE 'a' LIMIT 1
show variables FROM z
show variables IN z LIKE 'a'
show variables LIMIT 1
show variables ORDER BY a
show variables ORDER BY a LIMIT 2, 1
show variables z
show global status
show global status LIKE 'a'
show global status WHERE a = 1
show global status LIKE 'a' WHERE b
show global status LIKE 'a' LIMIT 1
show global status FROM z
show global status IN z LIKE 'a'
show global status LIMIT 1
show global status ORDER BY a
show global status ORDER BY a LIMIT 2, 1
show global status z
show status
show status LIKE 'a'
show status WHERE a = 1
show status LIKE 'a' WHERE b
show status LIKE 'a' LIMIT 1
show status FROM z
show status IN z LIKE 'a'
show status LIMIT 1
show status ORDER BY a
show status ORDER BY a LIMIT 2, 1
show status z
show global bindings
show global bindings LIKE 'a'
show global bindings WHERE a = 1
show global bindings LIKE 'a' WHERE b
show global bindings LIKE 'a' LIMIT 1
show global bindings FROM z
show global bindings IN z LIKE 'a'
show global bindings LIMIT 1
show global bindings ORDER BY a
show global bindings ORDER BY a LIMIT 2, 1
show global bindings z
show bindings
show bindings LIKE 'a'
show bindings WHERE a = 1
show bindings LIKE 'a' WHERE b
show bindings LIKE 'a' LIMIT 1
show bindings FROM z
show bindings IN z LIKE 'a'
show bindings LIMIT 1
show bindings ORDER BY a
show bindings ORDER BY a LIMIT 2, 1
show bindings z
show collation
show collation LIKE 'a'
show collation WHERE a = 1
show collation LIKE 'a' WHERE b
show collation LIKE 'a' LIMIT 1
show collation FROM z
show collation IN z LIKE 'a'
show collation LIMIT 1
show collation ORDER BY a
show collation ORDER BY a LIMIT 2, 1
show collation z
show triggers
show triggers LIKE 'a'
show triggers WHERE a = 1
show triggers LIKE 'a' WHERE b
show triggers LIKE 'a' LIMIT 1
show triggers FROM z
show triggers IN z LIKE 'a'
show triggers LIMIT 1
show triggers ORDER BY a
show triggers ORDER BY a LIMIT 2, 1
show triggers z
show triggers from a
show triggers from a LIKE 'a'
show triggers from a WHERE a = 1
show triggers from a LIKE 'a' WHERE b
show triggers from a LIKE 'a' LIMIT 1
show triggers from a FROM z
show triggers from a IN z LIKE 'a'
show triggers from a LIMIT 1
show triggers from a ORDER BY a
show triggers from a ORDER BY a LIMIT 2, 1
show triggers from a z
show binding_cache status
show binding_cache status LIKE 'a'
show binding_cache status WHERE a = 1
show binding_cache status LIKE 'a' WHERE b
show binding_cache status LIKE 'a' LIMIT 1
show binding_cache status FROM z
show binding_cache status IN z LIKE 'a'
show binding_cache status LIMIT 1
show binding_cache status ORDER BY a
show binding_cache status ORDER BY a LIMIT 2, 1
show binding_cache status z
show procedure status
show procedure status LIKE 'a'
show procedure status WHERE a = 1
show procedure status LIKE 'a' WHERE b
show procedure status LIKE 'a' LIMIT 1
show procedure status FROM z
show procedure status IN z LIKE 'a'
show procedure status LIMIT 1
show procedure status ORDER BY a
show procedure status ORDER BY a LIMIT 2, 1
show procedure status z
show pump status
show pump status LIKE 'a'
show pump status WHERE a = 1
show pump status LIKE 'a' WHERE b
show pump status LIKE 'a' LIMIT 1
show pump status FROM z
show pump status IN z LIKE 'a'
show pump status LIMIT 1
show pump status ORDER BY a
show pump status ORDER BY a LIMIT 2, 1
show pump status z
show drainer status
show drainer status LIKE 'a'
show drainer status WHERE a = 1
show drainer status LIKE 'a' WHERE b
show drainer status LIKE 'a' LIMIT 1
show drainer status FROM z
show drainer status IN z LIKE 'a'
show drainer status LIMIT 1
show drainer status ORDER BY a
show drainer status ORDER BY a LIMIT 2, 1
show drainer status z
show function status
show function status LIKE 'a'
show function status WHERE a = 1
show function status LIKE 'a' WHERE b
show function status LIKE 'a' LIMIT 1
show function status FROM z
show function status IN z LIKE 'a'
show function status LIMIT 1
show function status ORDER BY a
show function status ORDER BY a LIMIT 2, 1
show function status z
show events
show events LIKE 'a'
show events WHERE a = 1
show events LIKE 'a' WHERE b
show events LIKE 'a' LIMIT 1
show events FROM z
show events IN z LIKE 'a'
show events LIMIT 1
show events ORDER BY a
show events ORDER BY a LIMIT 2, 1
show events z
show events from a
show events from a LIKE 'a'
show events from a WHERE a = 1
show events from a LIKE 'a' WHERE b
show events from a LIKE 'a' LIMIT 1
show events from a FROM z
show events from a IN z LIKE 'a'
show events from a LIMIT 1
show events from a ORDER BY a
show events from a ORDER BY a LIMIT 2, 1
show events from a z
show plugins
show plugins LIKE 'a'
show plugins WHERE a = 1
show plugins LIKE 'a' WHERE b
show plugins LIKE 'a' LIMIT 1
show plugins FROM z
show plugins IN z LIKE 'a'
show plugins LIMIT 1
show plugins ORDER BY a
show plugins ORDER BY a LIMIT 2, 1
show plugins z
show session_states LIKE 'a'
show session_states WHERE a = 1
show session_states LIKE 'a' WHERE b
show session_states LIKE 'a' LIMIT 1
show session_states FROM z
show session_states IN z LIKE 'a'
show session_states LIMIT 1
show session_states ORDER BY a
show session_states ORDER BY a LIMIT 2, 1
show session_states z
show placement labels
show placement labels LIKE 'a'
show placement labels WHERE a = 1
show placement labels LIKE 'a' WHERE b
show placement labels LIKE 'a' LIMIT 1
show placement labels FROM z
show placement labels IN z LIKE 'a'
show placement labels LIMIT 1
show placement labels ORDER BY a
show placement labels ORDER BY a LIMIT 2, 1
show placement labels z
show placement
show placement LIKE 'a'
show placement WHERE a = 1
show placement LIKE 'a' WHERE b
show placement LIKE 'a' LIMIT 1
show placement FROM z
show placement IN z LIKE 'a'
show placement LIMIT 1
show placement ORDER BY a
show placement ORDER BY a LIMIT 2, 1
show placement z
show placement for database a
show placement for database a LIKE 'a'
show placement for database a WHERE a = 1
show placement for database a LIKE 'a' WHERE b
show placement for database a LIKE 'a' LIMIT 1
show placement for database a FROM z
show placement for database a IN z LIKE 'a'
show placement for database a LIMIT 1
show placement for database a ORDER BY a
show placement for database a ORDER BY a LIMIT 2, 1
show placement for database a z
show placement for table a
show placement for table a LIKE 'a'
show placement for table a WHERE a = 1
show placement for table a LIKE 'a' WHERE b
show placement for table a LIKE 'a' LIMIT 1
show placement for table a FROM z
show placement for table a IN z LIKE 'a'
show placement for table a LIMIT 1
show placement for table a ORDER BY a
show placement for table a ORDER BY a LIMIT 2, 1
show placement for table a z
show placement for table a partition p
show placement for table a partition p LIKE 'a'
show placement for table a partition p WHERE a = 1
show placement for table a partition p LIKE 'a' WHERE b
show placement for table a partition p LIKE 'a' LIMIT 1
show placement for table a partition p FROM z
show placement for table a partition p IN z LIKE 'a'
show placement for table a partition p LIMIT 1
show placement for table a partition p ORDER BY a
show placement for table a partition p ORDER BY a LIMIT 2, 1
show placement for table a partition p z
show masking policies for a
show masking policies for a LIKE 'a'
show masking policies for a WHERE a = 1
show masking policies for a LIKE 'a' WHERE b
show masking policies for a LIKE 'a' LIMIT 1
show masking policies for a FROM z
show masking policies for a IN z LIKE 'a'
show masking policies for a LIMIT 1
show masking policies for a ORDER BY a
show masking policies for a ORDER BY a LIMIT 2, 1
show masking policies for a z
show stats_extended
show stats_extended LIKE 'a'
show stats_extended WHERE a = 1
show stats_extended LIKE 'a' WHERE b
show stats_extended LIKE 'a' LIMIT 1
show stats_extended FROM z
show stats_extended IN z LIKE 'a'
show stats_extended LIMIT 1
show stats_extended ORDER BY a
show stats_extended ORDER BY a LIMIT 2, 1
show stats_extended z
show stats_meta
show stats_meta LIKE 'a'
show stats_meta WHERE a = 1
show stats_meta LIKE 'a' WHERE b
show stats_meta LIKE 'a' LIMIT 1
show stats_meta FROM z
show stats_meta IN z LIKE 'a'
show stats_meta LIMIT 1
show stats_meta ORDER BY a
show stats_meta ORDER BY a LIMIT 2, 1
show stats_meta z
show stats_histograms
show stats_histograms LIKE 'a'
show stats_histograms WHERE a = 1
show stats_histograms LIKE 'a' WHERE b
show stats_histograms LIKE 'a' LIMIT 1
show stats_histograms FROM z
show stats_histograms IN z LIKE 'a'
show stats_histograms LIMIT 1
show stats_histograms ORDER BY a
show stats_histograms ORDER BY a LIMIT 2, 1
show stats_histograms z
show stats_topn
show stats_topn LIKE 'a'
show stats_topn WHERE a = 1
show stats_topn LIKE 'a' WHERE b
show stats_topn LIKE 'a' LIMIT 1
show stats_topn FROM z
show stats_topn IN z LIKE 'a'
show stats_topn LIMIT 1
show stats_topn ORDER BY a
show stats_topn ORDER BY a LIMIT 2, 1
show stats_topn z
show stats_buckets
show stats_buckets LIKE 'a'
show stats_buckets WHERE a = 1
show stats_buckets LIKE 'a' WHERE b
show stats_buckets LIKE 'a' LIMIT 1
show stats_buckets FROM z
show stats_buckets IN z LIKE 'a'
show stats_buckets LIMIT 1
show stats_buckets ORDER BY a
show stats_buckets ORDER BY a LIMIT 2, 1
show stats_buckets z
show stats_healthy
show stats_healthy LIKE 'a'
show stats_healthy WHERE a = 1
show stats_healthy LIKE 'a' WHERE b
show stats_healthy LIKE 'a' LIMIT 1
show stats_healthy FROM z
show stats_healthy IN z LIKE 'a'
show stats_healthy LIMIT 1
show stats_healthy ORDER BY a
show stats_healthy ORDER BY a LIMIT 2, 1
show stats_healthy z
show stats_locked
show stats_locked LIKE 'a'
show stats_locked WHERE a = 1
show stats_locked LIKE 'a' WHERE b
show stats_locked LIKE 'a' LIMIT 1
show stats_locked FROM z
show stats_locked IN z LIKE 'a'
show stats_locked LIMIT 1
show stats_locked ORDER BY a
show stats_locked ORDER BY a LIMIT 2, 1
show stats_locked z
show histograms_in_flight
show histograms_in_flight LIKE 'a'
show histograms_in_flight WHERE a = 1
show histograms_in_flight LIKE 'a' WHERE b
show histograms_in_flight LIKE 'a' LIMIT 1
show histograms_in_flight FROM z
show histograms_in_flight IN z LIKE 'a'
show histograms_in_flight LIMIT 1
show histograms_in_flight ORDER BY a
show histograms_in_flight ORDER BY a LIMIT 2, 1
show histograms_in_flight z
show column_stats_usage
show column_stats_usage LIKE 'a'
show column_stats_usage WHERE a = 1
show column_stats_usage LIKE 'a' WHERE b
show column_stats_usage LIKE 'a' LIMIT 1
show column_stats_usage FROM z
show column_stats_usage IN z LIKE 'a'
show column_stats_usage LIMIT 1
show column_stats_usage ORDER BY a
show column_stats_usage ORDER BY a LIMIT 2, 1
show column_stats_usage z
show analyze status
show analyze status LIKE 'a'
show analyze status WHERE a = 1
show analyze status LIKE 'a' WHERE b
show analyze status LIKE 'a' LIMIT 1
show analyze status FROM z
show analyze status IN z LIKE 'a'
show analyze status LIMIT 1
show analyze status ORDER BY a
show analyze status ORDER BY a LIMIT 2, 1
show analyze status z
show backups
show backups LIKE 'a'
show backups WHERE a = 1
show backups LIKE 'a' WHERE b
show backups LIKE 'a' LIMIT 1
show backups FROM z
show backups IN z LIKE 'a'
show backups LIMIT 1
show backups ORDER BY a
show backups ORDER BY a LIMIT 2, 1
show backups z
show restores
show restores LIKE 'a'
show restores WHERE a = 1
show restores LIKE 'a' WHERE b
show restores LIKE 'a' LIMIT 1
show restores FROM z
show restores IN z LIKE 'a'
show restores LIMIT 1
show restores ORDER BY a
show restores ORDER BY a LIMIT 2, 1
show restores z
show imports
show imports LIKE 'a'
show imports WHERE a = 1
show imports LIKE 'a' WHERE b
show imports LIKE 'a' LIMIT 1
show imports FROM z
show imports IN z LIKE 'a'
show imports LIMIT 1
show imports ORDER BY a
show imports ORDER BY a LIMIT 2, 1
show imports z
show import jobs
show import jobs LIKE 'a'
show import jobs WHERE a = 1
show import jobs LIKE 'a' WHERE b
show import jobs LIKE 'a' LIMIT 1
show import jobs FROM z
show import jobs IN z LIKE 'a'
show import jobs LIMIT 1
show import jobs ORDER BY a
show import jobs ORDER BY a LIMIT 2, 1
show import jobs z
show import job 1
show import job 1 LIKE 'a'
show import job 1 WHERE a = 1
show import job 1 LIKE 'a' WHERE b
show import job 1 LIKE 'a' LIMIT 1
show import job 1 FROM z
show import job 1 IN z LIKE 'a'
show import job 1 LIMIT 1
show import job 1 ORDER BY a
show import job 1 ORDER BY a LIMIT 2, 1
show import job 1 z
show import groups
show import groups LIKE 'a'
show import groups WHERE a = 1
show import groups LIKE 'a' WHERE b
show import groups LIKE 'a' LIMIT 1
show import groups FROM z
show import groups IN z LIKE 'a'
show import groups LIMIT 1
show import groups ORDER BY a
show import groups ORDER BY a LIMIT 2, 1
show import groups z
show import group 'a'
show import group 'a' LIKE 'a'
show import group 'a' WHERE a = 1
show import group 'a' LIKE 'a' WHERE b
show import group 'a' LIKE 'a' LIMIT 1
show import group 'a' FROM z
show import group 'a' IN z LIKE 'a'
show import group 'a' LIMIT 1
show import group 'a' ORDER BY a
show import group 'a' ORDER BY a LIMIT 2, 1
show import group 'a' z
show raw import job 1
show raw import job 1 LIKE 'a'
show raw import job 1 WHERE a = 1
show raw import job 1 LIKE 'a' WHERE b
show raw import job 1 LIKE 'a' LIMIT 1
show raw import job 1 FROM z
show raw import job 1 IN z LIKE 'a'
show raw import job 1 LIMIT 1
show raw import job 1 ORDER BY a
show raw import job 1 ORDER BY a LIMIT 2, 1
show raw import job 1 z
show raw import jobs
show raw import jobs LIKE 'a'
show raw import jobs WHERE a = 1
show raw import jobs LIKE 'a' WHERE b
show raw import jobs LIKE 'a' LIMIT 1
show raw import jobs FROM z
show raw import jobs IN z LIKE 'a'
show raw import jobs LIMIT 1
show raw import jobs ORDER BY a
show raw import jobs ORDER BY a LIMIT 2, 1
show raw import jobs z
show create table a
show create table a LIKE 'a'
show create table a WHERE a = 1
show create table a LIKE 'a' WHERE b
show create table a LIKE 'a' LIMIT 1
show create table a FROM z
show create table a IN z LIKE 'a'
show create table a LIMIT 1
show create table a ORDER BY a
show create table a ORDER BY a LIMIT 2, 1
show create table a z
show create view a
show create view a LIKE 'a'
show create view a WHERE a = 1
show create view a LIKE 'a' WHERE b
show create view a LIKE 'a' LIMIT 1
show create view a FROM z
show create view a IN z LIKE 'a'
show create view a LIMIT 1
show create view a ORDER BY a
show create view a ORDER BY a LIMIT 2, 1
show create view a z
show create database a
show create database a LIKE 'a'
show create database a WHERE a = 1
show create database a LIKE 'a' WHERE b
show create database a LIKE 'a' LIMIT 1
show create database a FROM z
show create database a IN z LIKE 'a'
show create database a LIMIT 1
show create database a ORDER BY a
show create database a ORDER BY a LIMIT 2, 1
show create database a z
show create user a
show create user a LIKE 'a'
show create user a WHERE a = 1
show create user a LIKE 'a' WHERE b
show create user a LIKE 'a' LIMIT 1
show create user a FROM z
show create user a IN z LIKE 'a'
show create user a LIMIT 1
show create user a ORDER BY a
show create user a ORDER BY a LIMIT 2, 1
show create user a z
show create sequence a
show create sequence a LIKE 'a'
show create sequence a WHERE a = 1
show create sequence a LIKE 'a' WHERE b
show create sequence a LIKE 'a' LIMIT 1
show create sequence a FROM z
show create sequence a IN z LIKE 'a'
show create sequence a LIMIT 1
show create sequence a ORDER BY a
show create sequence a ORDER BY a LIMIT 2, 1
show create sequence a z
show create placement policy a
show create placement policy a LIKE 'a'
show create placement policy a WHERE a = 1
show create placement policy a LIKE 'a' WHERE b
show create placement policy a LIKE 'a' LIMIT 1
show create placement policy a FROM z
show create placement policy a IN z LIKE 'a'
show create placement policy a LIMIT 1
show create placement policy a ORDER BY a
show create placement policy a ORDER BY a LIMIT 2, 1
show create placement policy a z
show create resource group a
show create resource group a LIKE 'a'
show create resource group a WHERE a = 1
show create resource group a LIKE 'a' WHERE b
show create resource group a LIKE 'a' LIMIT 1
show create resource group a FROM z
show create resource group a IN z LIKE 'a'
show create resource group a LIMIT 1
show create resource group a ORDER BY a
show create resource group a ORDER BY a LIMIT 2, 1
show create resource group a z
show create procedure a
show create procedure a LIKE 'a'
show create procedure a WHERE a = 1
show create procedure a LIKE 'a' WHERE b
show create procedure a LIKE 'a' LIMIT 1
show create procedure a FROM z
show create procedure a IN z LIKE 'a'
show create procedure a LIMIT 1
show create procedure a ORDER BY a
show create procedure a ORDER BY a LIMIT 2, 1
show create procedure a z
show create import 'a'
show create import 'a' LIKE 'a'
show create import 'a' WHERE a = 1
show create import 'a' LIKE 'a' WHERE b
show create import 'a' LIKE 'a' LIMIT 1
show create import 'a' FROM z
show create import 'a' IN z LIKE 'a'
show create import 'a' LIMIT 1
show create import 'a' ORDER BY a
show create import 'a' ORDER BY a LIMIT 2, 1
show create import 'a' z
show create materialized view a
show create materialized view a LIKE 'a'
show create materialized view a WHERE a = 1
show create materialized view a LIKE 'a' WHERE b
show create materialized view a LIKE 'a' LIMIT 1
show create materialized view a FROM z
show create materialized view a IN z LIKE 'a'
show create materialized view a LIMIT 1
show create materialized view a ORDER BY a
show create materialized view a ORDER BY a LIMIT 2, 1
show create materialized view a z
show create materialized view log on a
show create materialized view log on a LIKE 'a'
show create materialized view log on a WHERE a = 1
show create materialized view log on a LIKE 'a' WHERE b
show create materialized view log on a LIKE 'a' LIMIT 1
show create materialized view log on a FROM z
show create materialized view log on a IN z LIKE 'a'
show create materialized view log on a LIMIT 1
show create materialized view log on a ORDER BY a
show create materialized view log on a ORDER BY a LIMIT 2, 1
show create materialized view log on a z
show materialized views
show materialized views LIKE 'a'
show materialized views WHERE a = 1
show materialized views LIKE 'a' WHERE b
show materialized views LIKE 'a' LIMIT 1
show materialized views FROM z
show materialized views IN z LIKE 'a'
show materialized views LIMIT 1
show materialized views ORDER BY a
show materialized views ORDER BY a LIMIT 2, 1
show materialized views z
show materialized views from a
show materialized views from a LIKE 'a'
show materialized views from a WHERE a = 1
show materialized views from a LIKE 'a' WHERE b
show materialized views from a LIKE 'a' LIMIT 1
show materialized views from a FROM z
show materialized views from a IN z LIKE 'a'
show materialized views from a LIMIT 1
show materialized views from a ORDER BY a
show materialized views from a ORDER BY a LIMIT 2, 1
show materialized views from a z
show materialized view logs
show materialized view logs LIKE 'a'
show materialized view logs WHERE a = 1
show materialized view logs LIKE 'a' WHERE b
show materialized view logs LIKE 'a' LIMIT 1
show materialized view logs FROM z
show materialized view logs IN z LIKE 'a'
show materialized view logs LIMIT 1
show materialized view logs ORDER BY a
show materialized view logs ORDER BY a LIMIT 2, 1
show materialized view logs z
show materialized view logs from a
show materialized view logs from a LIKE 'a'
show materialized view logs from a WHERE a = 1
show materialized view logs from a LIKE 'a' WHERE b
show materialized view logs from a LIKE 'a' LIMIT 1
show materialized view logs from a FROM z
show materialized view logs from a IN z LIKE 'a'
show materialized view logs from a LIMIT 1
show materialized view logs from a ORDER BY a
show materialized view logs from a ORDER BY a LIMIT 2, 1
show materialized view logs from a z
show materialized view a remain_logs
show materialized view a remain_logs LIKE 'a'
show materialized view a remain_logs WHERE a = 1
show materialized view a remain_logs LIKE 'a' WHERE b
show materialized view a remain_logs LIKE 'a' LIMIT 1
show materialized view a remain_logs FROM z
show materialized view a remain_logs IN z LIKE 'a'
show materialized view a remain_logs LIMIT 1
show materialized view a remain_logs ORDER BY a
show materialized view a remain_logs ORDER BY a LIMIT 2, 1
show materialized view a remain_logs z
show table a regions
show table a regions LIKE 'a'
show table a regions WHERE a = 1
show table a regions LIKE 'a' WHERE b
show table a regions LIKE 'a' LIMIT 1
show table a regions FROM z
show table a regions IN z LIKE 'a'
show table a regions LIMIT 1
show table a regions ORDER BY a
show table a regions ORDER BY a LIMIT 2, 1
show table a regions z
show table a index b regions
show table a index b regions LIKE 'a'
show table a index b regions WHERE a = 1
show table a index b regions LIKE 'a' WHERE b
show table a index b regions LIKE 'a' LIMIT 1
show table a index b regions FROM z
show table a index b regions IN z LIKE 'a'
show table a index b regions LIMIT 1
show table a index b regions ORDER BY a
show table a index b regions ORDER BY a LIMIT 2, 1
show table a index b regions z
show table a partition (p) regions
show table a partition (p) regions LIKE 'a'
show table a partition (p) regions WHERE a = 1
show table a partition (p) regions LIKE 'a' WHERE b
show table a partition (p) regions LIKE 'a' LIMIT 1
show table a partition (p) regions FROM z
show table a partition (p) regions IN z LIKE 'a'
show table a partition (p) regions LIMIT 1
show table a partition (p) regions ORDER BY a
show table a partition (p) regions ORDER BY a LIMIT 2, 1
show table a partition (p) regions z
show table a distributions
show table a distributions LIKE 'a'
show table a distributions WHERE a = 1
show table a distributions LIKE 'a' WHERE b
show table a distributions LIKE 'a' LIMIT 1
show table a distributions FROM z
show table a distributions IN z LIKE 'a'
show table a distributions LIMIT 1
show table a distributions ORDER BY a
show table a distributions ORDER BY a LIMIT 2, 1
show table a distributions z
show table a partition (p) distributions
show table a partition (p) distributions LIKE 'a'
show table a partition (p) distributions WHERE a = 1
show table a partition (p) distributions LIKE 'a' WHERE b
show table a partition (p) distributions LIKE 'a' LIMIT 1
show table a partition (p) distributions FROM z
show table a partition (p) distributions IN z LIKE 'a'
show table a partition (p) distributions LIMIT 1
show table a partition (p) distributions ORDER BY a
show table a partition (p) distributions ORDER BY a LIMIT 2, 1
show table a partition (p) distributions z
show table a next_row_id
show table a next_row_id LIKE 'a'
show table a next_row_id WHERE a = 1
show table a next_row_id LIKE 'a' WHERE b
show table a next_row_id LIKE 'a' LIMIT 1
show table a next_row_id FROM z
show table a next_row_id IN z LIKE 'a'
show table a next_row_id LIMIT 1
show table a next_row_id ORDER BY a
show table a next_row_id ORDER BY a LIMIT 2, 1
show table a next_row_id z
show distribution jobs
show distribution jobs LIKE 'a'
show distribution jobs WHERE a = 1
show distribution jobs LIKE 'a' WHERE b
show distribution jobs LIKE 'a' LIMIT 1
show distribution jobs FROM z
show distribution jobs IN z LIKE 'a'
show distribution jobs LIMIT 1
show distribution jobs ORDER BY a
show distribution jobs ORDER BY a LIMIT 2, 1
show distribution jobs z
show distribution job 1
show distribution job 1 LIKE 'a'
show distribution job 1 WHERE a = 1
show distribution job 1 LIKE 'a' WHERE b
show distribution job 1 LIKE 'a' LIMIT 1
show distribution job 1 FROM z
show distribution job 1 IN z LIKE 'a'
show distribution job 1 LIMIT 1
show distribution job 1 ORDER BY a
show distribution job 1 ORDER BY a LIMIT 2, 1
show distribution job 1 z
show grants
show grants LIKE 'a'
show grants WHERE a = 1
show grants LIKE 'a' WHERE b
show grants LIKE 'a' LIMIT 1
show grants FROM z
show grants IN z LIKE 'a'
show grants LIMIT 1
show grants ORDER BY a
show grants ORDER BY a LIMIT 2, 1
show grants z
show grants for a
show grants for a LIKE 'a'
show grants for a WHERE a = 1
show grants for a LIKE 'a' WHERE b
show grants for a LIKE 'a' LIMIT 1
show grants for a FROM z
show grants for a IN z LIKE 'a'
show grants for a LIMIT 1
show grants for a ORDER BY a
show grants for a ORDER BY a LIMIT 2, 1
show grants for a z
show master status
show master status LIKE 'a'
show master status WHERE a = 1
show master status LIKE 'a' WHERE b
show master status LIKE 'a' LIMIT 1
show master status FROM z
show master status IN z LIKE 'a'
show master status LIMIT 1
show master status ORDER BY a
show master status ORDER BY a LIMIT 2, 1
show master status z
show binary log status
show binary log status LIKE 'a'
show binary log status WHERE a = 1
show binary log status LIKE 'a' WHERE b
show binary log status LIKE 'a' LIMIT 1
show binary log status FROM z
show binary log status IN z LIKE 'a'
show binary log status LIMIT 1
show binary log status ORDER BY a
show binary log status ORDER BY a LIMIT 2, 1
show binary log status z
show replica status
show replica status LIKE 'a'
show replica status WHERE a = 1
show replica status LIKE 'a' WHERE b
show replica status LIKE 'a' LIMIT 1
show replica status FROM z
show replica status IN z LIKE 'a'
show replica status LIMIT 1
show replica status ORDER BY a
show replica status ORDER BY a LIMIT 2, 1
show replica status z
show processlist
show processlist LIKE 'a'
show processlist WHERE a = 1
show processlist LIKE 'a' WHERE b
show processlist LIKE 'a' LIMIT 1
show processlist FROM z
show processlist IN z LIKE 'a'
show processlist LIMIT 1
show processlist ORDER BY a
show processlist ORDER BY a LIMIT 2, 1
show processlist z
show full processlist
show full processlist LIKE 'a'
show full processlist WHERE a = 1
show full processlist LIKE 'a' WHERE b
show full processlist LIKE 'a' LIMIT 1
show full processlist FROM z
show full processlist IN z LIKE 'a'
show full processlist LIMIT 1
show full processlist ORDER BY a
show full processlist ORDER BY a LIMIT 2, 1
show full processlist z
show profiles
show profiles LIKE 'a'
show profiles WHERE a = 1
show profiles LIKE 'a' WHERE b
show profiles LIKE 'a' LIMIT 1
show profiles FROM z
show profiles IN z LIKE 'a'
show profiles LIMIT 1
show profiles ORDER BY a
show profiles ORDER BY a LIMIT 2, 1
show profiles z
show profile
show profile LIKE 'a'
show profile WHERE a = 1
show profile LIKE 'a' WHERE b
show profile LIKE 'a' LIMIT 1
show profile FROM z
show profile IN z LIKE 'a'
show profile LIMIT 1
show profile ORDER BY a
show profile ORDER BY a LIMIT 2, 1
show profile z
show profile cpu
show profile cpu LIKE 'a'
show profile cpu WHERE a = 1
show profile cpu LIKE 'a' WHERE b
show profile cpu LIKE 'a' LIMIT 1
show profile cpu FROM z
show profile cpu IN z LIKE 'a'
show profile cpu LIMIT 1
show profile cpu ORDER BY a
show profile cpu ORDER BY a LIMIT 2, 1
show profile cpu z
show profile cpu for query 1
show profile cpu for query 1 LIKE 'a'
show profile cpu for query 1 WHERE a = 1
show profile cpu for query 1 LIKE 'a' WHERE b
show profile cpu for query 1 LIKE 'a' LIMIT 1
show profile cpu for query 1 FROM z
show profile cpu for query 1 IN z LIKE 'a'
show profile cpu for query 1 LIMIT 1
show profile cpu for query 1 ORDER BY a
show profile cpu for query 1 ORDER BY a LIMIT 2, 1
show profile cpu for query 1 z
show privileges
show privileges LIKE 'a'
show privileges WHERE a = 1
show privileges LIKE 'a' WHERE b
show privileges LIKE 'a' LIMIT 1
show privileges FROM z
show privileges IN z LIKE 'a'
show privileges LIMIT 1
show privileges ORDER BY a
show privileges ORDER BY a LIMIT 2, 1
show privileges z
show builtins
show builtins LIKE 'a'
show builtins WHERE a = 1
show builtins LIKE 'a' WHERE b
show builtins LIKE 'a' LIMIT 1
show builtins FROM z
show builtins IN z LIKE 'a'
show builtins LIMIT 1
show builtins ORDER BY a
show builtins ORDER BY a LIMIT 2, 1
show builtins z
show charset
show charset LIKE 'a'
show charset WHERE a = 1
show charset LIKE 'a' WHERE b
show charset LIKE 'a' LIMIT 1
show charset FROM z
show charset IN z LIKE 'a'
show charset LIMIT 1
show charset ORDER BY a
show charset ORDER BY a LIMIT 2, 1
show charset z
show character set
show character set LIKE 'a'
show character set WHERE a = 1
show character set LIKE 'a' WHERE b
show character set LIKE 'a' LIMIT 1
show character set FROM z
show character set IN z LIKE 'a'
show character set LIMIT 1
show character set ORDER BY a
show character set ORDER BY a LIMIT 2, 1
show character set z
show char set
show char set LIKE 'a'
show char set WHERE a = 1
show char set LIKE 'a' WHERE b
show char set LIKE 'a' LIMIT 1
show char set FROM z
show char set IN z LIKE 'a'
show char set LIMIT 1
show char set ORDER BY a
show char set ORDER BY a LIMIT 2, 1
show char set z
show index from a
show index from a LIKE 'a'
show index from a WHERE a = 1
show index from a LIKE 'a' WHERE b
show index from a LIKE 'a' LIMIT 1
show index from a FROM z
show index from a IN z LIKE 'a'
show index from a LIMIT 1
show index from a ORDER BY a
show index from a ORDER BY a LIMIT 2, 1
show index from a z
show keys from a
show keys from a LIKE 'a'
show keys from a WHERE a = 1
show keys from a LIKE 'a' WHERE b
show keys from a LIKE 'a' LIMIT 1
show keys from a FROM z
show keys from a IN z LIKE 'a'
show keys from a LIMIT 1
show keys from a ORDER BY a
show keys from a ORDER BY a LIMIT 2, 1
show keys from a z
show indexes in a from b
show indexes in a from b LIKE 'a'
show indexes in a from b WHERE a = 1
show indexes in a from b LIKE 'a' WHERE b
show indexes in a from b LIKE 'a' LIMIT 1
show indexes in a from b FROM z
show indexes in a from b IN z LIKE 'a'
show indexes in a from b LIMIT 1
show indexes in a from b ORDER BY a
show indexes in a from b ORDER BY a LIMIT 2, 1
show indexes in a from b z
show affinity LIKE 'a' WHERE b
show affinity LIKE 'a' LIMIT 1
show affinity FROM z
show affinity IN z LIKE 'a'
show affinity LIMIT 1
show affinity ORDER BY a
show affinity ORDER BY a LIMIT 2, 1
show affinity z
show backup logs status
show backup logs status LIKE 'a'
show backup logs status WHERE a = 1
show backup logs status LIKE 'a' WHERE b
show backup logs status LIKE 'a' LIMIT 1
show backup logs status FROM z
show backup logs status IN z LIKE 'a'
show backup logs status LIMIT 1
show backup logs status ORDER BY a
show backup logs status ORDER BY a LIMIT 2, 1
show backup logs status z
show backup logs metadata from 'a'
show backup logs metadata from 'a' LIKE 'a'
show backup logs metadata from 'a' WHERE a = 1
show backup logs metadata from 'a' LIKE 'a' WHERE b
show backup logs metadata from 'a' LIKE 'a' LIMIT 1
show backup logs metadata from 'a' FROM z
show backup logs metadata from 'a' IN z LIKE 'a'
show backup logs metadata from 'a' LIMIT 1
show backup logs metadata from 'a' ORDER BY a
show backup logs metadata from 'a' ORDER BY a LIMIT 2, 1
show backup logs metadata from 'a' z
show backup metadata from 'a'
show backup metadata from 'a' LIKE 'a'
show backup metadata from 'a' WHERE a = 1
show backup metadata from 'a' LIKE 'a' WHERE b
show backup metadata from 'a' LIKE 'a' LIMIT 1
show backup metadata from 'a' FROM z
show backup metadata from 'a' IN z LIKE 'a'
show backup metadata from 'a' LIMIT 1
show backup metadata from 'a' ORDER BY a
show backup metadata from 'a' ORDER BY a LIMIT 2, 1
show backup metadata from 'a' z
show br job 1
show br job 1 LIKE 'a'
show br job 1 WHERE a = 1
show br job 1 LIKE 'a' WHERE b
show br job 1 LIKE 'a' LIMIT 1
show br job 1 FROM z
show br job 1 IN z LIKE 'a'
show br job 1 LIMIT 1
show br job 1 ORDER BY a
show br job 1 ORDER BY a LIMIT 2, 1
show br job 1 z
show br job query 1
show br job query 1 LIKE 'a'
show br job query 1 WHERE a = 1
show br job query 1 LIKE 'a' WHERE b
show br job query 1 LIKE 'a' LIMIT 1
show br job query 1 FROM z
show br job query 1 IN z LIKE 'a'
show br job query 1 LIMIT 1
show br job query 1 ORDER BY a
show br job query 1 ORDER BY a LIMIT 2, 1
show br job query 1 z
show telemetry
show telemetry LIKE 'a'
show telemetry WHERE a = 1
show telemetry LIKE 'a' WHERE b
show telemetry LIKE 'a' LIMIT 1
show telemetry FROM z
show telemetry IN z LIKE 'a'
show telemetry LIMIT 1
show telemetry ORDER BY a
show telemetry ORDER BY a LIMIT 2, 1
show telemetry z
drop stats a, b partition (x1)
drop stats a partition (x1)
drop stats a partition x1
drop stats a partition x1, x2
drop stats a, b
drop stats a global
drop stats a, b global
drop stats *.x partition (a)
drop stats *.x global
drop stats a partition
drop stats a, b partition
drop stats *.x
admin show ddl . t next_row_id
replace into t values (1) as a
replace into t values (1) as ``
lock table _utf8 read
lock table t _utf8 read
CREATE TABLE a (id INT PRIMARY KEY) PAGE_CHECKSUM=1, ENGINE=InnoDB
CREATE TABLE a (id INT PRIMARY KEY) ENCRYPTION='Y' STATS_AUTO_RECALC=1 STATS_SAMPLE_PAGES=DEFAULT
CREATE TABLE a (id INT PRIMARY KEY) SECONDARY_ENGINE=NULL STORAGE DISK UNION=(t1,t2) SEQUENCE=1 IETF_QUOTES=YES TRANSACTIONAL=1
CREATE TABLE c (a INT, FOREIGN KEY (a) REFERENCES p(a) MATCH FULL ON DELETE SET DEFAULT)
CREATE TABLE d (a INT, FULLTEXT INDEX i (a) WITH PARSER ngram)
create index i on t(a) with parser p
create fulltext index i on t(a) with parser ngram
create table t(a int, foreign key(a) references x on delete set default)
SELECT * FROM ((SELECT * FROM ((SELECT 1) 'in''ner' JOIN t ON 1)) 'ou''ter' JOIN u ON 1)
SELECT * FROM (SELECT 1) 'x'
SELECT * FROM (SELECT 1) as 'x'
SELECT * FROM t 'x'
replace into t values (1) as `` (a)
ALTER TABLE t ADD PARTITION NO_WRITE_TO_BINLOG
ALTER TABLE t COALESCE PARTITION LOCAL 1
ALTER TABLE t LAST PARTITION LESS THAN (10) LOCAL
ALTER TABLE t CHECK PARTITION ALL
ALTER TABLE t IMPORT TABLESPACE
ALTER TABLE t DISCARD PARTITION ALL TABLESPACE
ALTER TABLE t SECONDARY_LOAD
ALTER TABLE t SECONDARY_UNLOAD
CREATE TABLE a (id INT PRIMARY KEY) AUTOEXTEND_SIZE=4M
CREATE TABLE a (id INT PRIMARY KEY)  ENCRYPTION='Y' STATS_AUTO_RECALC=1 STATS_SAMPLE_PAGES=DEFAULT
create table t(a int, foreign key(a) references x match full)
create table t (a Geometry, b point, c LineString, d POLYGON, e MultiPoint, f multilinestring, g MULTIPOLYGON, h GeometryCollection, i GeomCollection)
alter table t add column p point, modify column l linestring, change column a b geomcollection
create table t (p point(10))
create table t (p point unsigned)
create table t (p point binary)
create table t (p point character set utf8mb4)
create table t (p point charset binary)
create table t (p point srid 4326)
create table t (p point SRID 4326 not null, q point not null srid 0)
create table t (p point default null srid 0 comment 'c' srid 4326)
create table t (p point as (point(1, 2)) stored srid 0)
alter table t add column p point srid 4326, modify column q geometry srid 0, change column r s polygon srid 4326
create table t (a int srid 4326)
create table t (p point not null /*!80003 SRID 4326 */)
create table t (p point srid 04326)
create table t (p point srid 4294967295)
create table t (p point srid 0x10E6, q point srid 0x10e6)
create table t (p point srid X'10E6', q point srid x'10e6')
create table t (p point srid 0x0000000000000000000010E6, q point srid 0xFFFFFFFF)
create table t (p point srid X'', q point srid 0x00)
create table t (p point srid)
create table t (p point srid 4326.0)
create table t (p point srid 4.326e3)
create table t (p point srid 18446744073709551616)
create table t (p point srid b'1000011100110')
create table t (p point srid 0b1000011100110)
create table t (p point srid -1)
create table t (p point srid +4326)
create table t (p point srid '4326')
create table t (p point srid (4326))
create table t (p point srid 0 + 4326)
create table t (p point srid (0 + 4326))
create table t (p point srid cast(4326 as unsigned))
create table t (p point srid @v)
create table geometry (geometry geometry, point point, linestring linestring, polygon polygon, multipoint multipoint, multilinestring multilinestring, multipolygon multipolygon, geometrycollection geometrycollection, geomcollection geomcollection, srid int srid 0)
select geometry, srid, geomcollection as geometrycollection from srid as linestring
select Point(1, 2), LineString(Point(0, 0), Point(1, 1)), Polygon(LineString(Point(0, 0), Point(1, 0), Point(0, 1), Point(0, 0)))
select MultiPoint(p), MultiLineString(l), MultiPolygon(y), GeometryCollection(p, l), GeomCollection(p, l)
select Geometry(p)
select SRID(p)
create table t (g point not null srid 4326, spatial key sk (g))
create table t (g geometry not null, spatial index (g), spatial (g) comment 'c' invisible)
alter table t add spatial index ai (g), add spatial key (g)
create spatial index si on t (g)
create table t (g point not null spatial)
select cast(g as point), cast(g as LineString), convert(g, polygon), cast(g as multipoint), cast(g as multilinestring), cast(g as multipolygon), cast(g as geometrycollection), cast(g as geomcollection) from t
select cast(0x00000000010100000000000000000000000000000000000000 as point)
select cast(g as point array) from t
select cast(g as geometry) from t
select cast(g as point srid 4326) from t
create table t (p point srid 4294967296)
create table t (p point srid 18446744073709551615)
create table t (p point srid 0x100000000)
create table t (p point srid X'010000000000000000')
alter table t add column p point srid 4294967296
analyze table t with default buckets
analyze table t with default topn
analyze table t with default samples
analyze table t with default samplerate
analyze table t with default samples, 0.1 samplerate
analyze table t with default buckets, default topn, default samples, default samplerate
analyze table t with default cmsketch depth
analyze table t with default ndvrate
create table t (p point srid 0X10E6)
select 0X10E6
select 0x10E6
select 0xg
select 0Xg
select 0x
select 0X
select 0X1G
select 0B01
select 0b01
select 0b2
select 0b
select 0B
select 0b012
select X'10'
select x'1'
select X'zz'
select B'01'
select b'2'
select B'012'
select 1 + 0X10
select a.0X10 from a
select 0X10 a
insert into t values (0XFF)
create table t (a int default 0XFF)
select 0X10; select 1
select _utf8mb4 0X4142
select _utf8mb4 0x4142
load data infile 'a' into table t fields terminated by 0X2c
load data infile 'a' into table t fields terminated by 0x2c enclosed by 0X22
load data infile 'a' into table t lines terminated by 0X0a
load data infile 'a' into table t fields defined null by 0X0a
create table t (p point srid 0X10E6 not null)
alter table t add column (p point srid 0X1)
create table t (a enum(0X41))
create table t (a enum(0x41, 0X42))
create table t (a set(0X41))
create user a identified by 0X41
create user a identified with 'mysql_native_password' as 0X41
create user a identified with 'mysql_native_password' as 0x41
alter table t default collate utf8 comment 0X41
split table t between (0X10) and (0X20) regions 4
select interval 0X10 day + 1
load data infile 'a' into table t fields terminated by x''
load data infile 'a' into table t fields terminated by b''
load data infile 'a' into table t fields terminated by 0x2c
load data infile 'a' into table t lines terminated by b'1'
create user a identified with 'mysql_native_password' as 0x1
create user a identified with 'mysql_native_password' as x''
create user a identified with 'mysql_native_password' as 0x41c3a9
create table t (p point srid x'')
create table t (p point srid x'1')
create table t (p point srid 0x000000000000000001)
update t set a.``.b = 1
update t set ``.a.b = 1
update t set ``.``.b = 1
select ``.a.b from t
select default(a.``.b) from t
insert into t (a.``.b) values (1)
insert into t set a.``.b = 1
create table t (a.``.b int)
select a.``.b + 1 from t group by a.``.b
load data infile 'a' into table t (a.``.b)
create index i on t (a.``.b)
alter table t drop column a.``.b
alter table t add column c int after a.``.b
select * from t using (a.``.b)
select * from t join s using (a.``.b)
insert into t values (1) on duplicate key update a.``.b = 1
grant select (a.``.b) on t to u
create binding from history using plan digest @@x
create binding from history using plan digest @x
create binding from history using plan digest @@x, @y
create binding from history using plan digest @@global.x
create binding from history using plan digest @'x'
create global binding from history using plan digest 'a', @x
drop binding for sql digest @@x
drop binding for sql digest @x
set binding enabled for sql digest @@x
set binding enabled for sql digest @x
create binding from history using plan digest @
call full outer join . a
call full
call full outer
call full outer join
call full outer join ()
call a.full outer join
create user @@x
execute p using @@x
execute p using @x, @@y
prepare p from @@x
prepare p from @x
set role @@x
kill @@x
set password for @@x = 'a'
create user a@@x
create user a@x
create user a@@x identified by 'x'
grant select on t to a@@x
recommend index run for @@x
call p(@@x)
select @@x into @@y
load data infile 'a' into table t (@@x)
load data infile 'a' into table t (@x)
import into t (@@x) from 'a'
kill @x
set @@x = 1
fetch c into @@x
split table t between (@@x) and (2) regions 3
limit @@x
select 1 limit @@x
plan replayer dump explain @@x
create binding for @x using select 1
drop binding for sql digest 'a', @@x
query watch add sql digest @@x
query watch add sql digest @x
query watch add sql digest 'a'
query watch add sql text exact to @@x
show grants for a@@x
drop user a@@x
rename user a@@x to b@@y
alter user a@@x account lock
drop role r@@x
set role r@@x
