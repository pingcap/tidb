create table h(a int,b int,c int)
insert into h values(1,2,1)
set @u=18446744073709551615,@n=null,@o=2,@w=3,@z=0
prepare p from 'select a from h where c + ? = ? and b in (?,?)'
execute p using @z,@n,@o,@w
select plan from information_schema.statements_summary where digest_text like 'select `a` from `h` where `c` + ? = ?%' limit 1
prepare p4 from 'select a from h where c + ? = ? and b + ? = 4'
execute p4 using @z,@n,@o
select plan from information_schema.statements_summary where digest_text like 'select `a` from `h` where `c` + ? = ? and `b` + ?%' limit 1
prepare p7 from 'select a from h where c = ? and b in (?,?)'
execute p7 using @n,@o,@w
select plan from information_schema.statements_summary where digest_text like 'select `a` from `h` where `c` = ? and `b` in%' limit 1
