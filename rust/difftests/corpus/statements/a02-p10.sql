create table t3_1 (a int not null, b int not null, c int, d varchar(20), primary key (d, a) clustered, key i0 (d(2), b))
insert into t3_1 with recursive q as (select 1 n union all select n+1 from q where n<100) select n,n%7,n%11,concat(elt(1+n%8,'aa','xb','zc','ba','qa','qb','qc','qd'),n) from q
analyze table t3_1
explain format='verbose' select /*+ use_index_merge(x) */ x.a, x.d, x.b, x.c from t3_1 x where x.d = 'aa8' or x.d = 'ba11' order by x.b
explain format='verbose' select /*+ use_index_merge(x) */ x.a, x.d, x.b, x.c from t3_1 x where x.d = 'aa8' or x.d = 'ba11'
explain format='verbose' select /*+ use_index_merge(x) */ x.a, x.d, x.b, x.c from t3_1 x where x.d = 'aa8' or x.d = 'ba11' order by x.b limit 10
set tidb_opt_scan_factor=1
set tidb_opt_sort_factor=100
set tidb_opt_table_range_scan_cost_factor=1000
set tidb_opt_sort_cost_factor=1000
explain format='verbose' select /*+ use_index_merge(x) */ x.a, x.d, x.b, x.c from t3_1 x where x.d = 'aa8' or x.d = 'ba11' order by x.b
