create table c1(tm3 time(3), t6 time(6), dt datetime(6), en enum('5','10'), v varbinary(9), ti tinyint, tu tinyint unsigned, bi bigint, bu bigint unsigned, d decimal(20,4), dd decimal(65,30), f float, db double, y year, s varchar(20), j json, bt bit(10), st set('a','b'), ts timestamp)
create table v1 as select ti div dd a1, ti div d a2, dd div ti a3, ti mod d a4, d mod ti a5, tu div db a6, y div s a7, s div s a8, j div j a9, bu div ti b1, f mod d b2, d/ti b3, ti/d b4, dd/dd b5, d*dd b6, dd+d b7, db div d b8 from c1
desc v1
create table v2 as select round(d,1) a1, round(d,ti) a2, truncate(d,1) a3, truncate(dd,40) a4, round(dd) a5, ceil(dd) a6, floor(d) a7, abs(ti) a8, round(ti,1) a9, truncate(bu,ti) b1, mod(d,dd) b2, greatest(d,ti) b3, least(tu,bi) b4, greatest(tm3,dt) b5, coalesce(d,ti) b6, coalesce(en,ti) b7, ifnull(tu,bi) b8, if(ti,tm3,t6) b9, nullif(d,ti) c1, case when ti then en else st end c2, round(d,-3) c3 from c1
desc v2
