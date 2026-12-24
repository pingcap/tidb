create table r(id int primary key, l varchar(20) charset latin1, s varchar(20), p varchar(20), n int, u bigint unsigned, b varbinary(20), out1 varchar(50), out2 varbinary(50))
insert into r values(1,x'e941e9','abcabc','b',1,18446744073709551615,x'ff4142',null,null),(2,'','','x',1,1,'',null,null),(3,null,null,null,null,null,null,null,null)
select id,hex(regexp_replace(l,'A','B')) from r where id=1
select id,hex(regexp_replace(l,'[A]','B')) from r where id=1
select id,hex(regexp_substr(l,'A.')) from r where id=1
select id,hex(regexp_substr(l,'.A')) from r where id=1
select id,regexp_instr(l,'A') from r where id=1
select id,regexp_instr(l,'A',2) from r where id=1
select id,hex(regexp_replace(l,'A','B',2)) from r where id=1
update r set out2=regexp_replace(l,'A','B') where id=1
select hex(out2) from r where id=1
update r set l=regexp_replace(l,'A','B') where id=1
select hex(l) from r where id=1
update r set l=x'e941e9' where id=1
select l regexp '.A.',l regexp '^.A',l rlike 'é',b regexp 'A',b regexp '^.A',b regexp '\\xff' from r where id=1
select regexp_like(b,'a','i'),regexp_like(b,'AB$') from r where id=1
select regexp_substr(b,'A') from r where id=1
-- expect-diff: open audit finding
select regexp_substr(s,'b',1,u) from r where id=1
-- expect-diff: open audit finding
select regexp_replace(s,'b','X',1,u) from r where id=1
-- expect-diff: open audit finding
select regexp_instr(s,'b',1,u) from r where id=1
-- expect-diff: open audit finding
select regexp_substr(s,'b',u) from r where id=1
-- expect-diff: open audit finding
select regexp_replace(s,'(x)?b','[\\1]') from r where id=1
-- expect-diff: open audit finding
select regexp_replace('abc','(x)?b','[\\1]')
-- expect-diff: open audit finding
select regexp_replace(s,'b','[\\1]') from r where id=1
-- expect-diff: open audit finding
select regexp_replace('abc','b','[\\1]')
-- expect-diff: open audit finding
select regexp_instr(s,'b',1,1,5) from r where id=1
-- expect-diff: open audit finding
select regexp_instr('abc','b',1,1,5)
-- expect-diff: open audit finding
select regexp_instr(s,'x') from r where id=2
select regexp_instr('','x')
-- expect-diff: open audit finding
select regexp_instr('','x',5)
select regexp_instr('','',1)
-- expect-diff: open audit finding
select regexp_instr('','x*',5)
select regexp_instr(s,'x*',5) from r where id=2
-- expect-diff: open audit finding
update r set out1=regexp_instr(s,'x') where id=2
-- expect-diff: open audit finding
update r set out1=regexp_instr(s,'x*',7) where id=2
-- expect-diff: open audit finding
select out1 from r where id=2
select regexp_substr(s,'x*') from r where id=2
select regexp_substr(s,'x*',2) from r where id=2
select regexp_substr('','x*',2)
select regexp_replace(s,'x*','q') from r where id=2
select regexp_replace(s,'x*','q',2) from r where id=2
-- expect-diff: open audit finding
select regexp_like(s,'(') from r where id=3
select regexp_like(s,p) from r where id=3
-- expect-diff: open audit finding
select regexp_substr(s,'(') from r where id=3
select regexp_like(null,'(')
-- expect-diff: open audit finding
select regexp_like(s,'') from r where id=3
-- expect-diff: open audit finding
select regexp_substr(s,'') from r where id=3
select regexp_substr(s,'',null) from r where id=1
select regexp_substr('a','',null)
select regexp_like('a','',null)
select regexp_like('a','(',null)
select regexp_like('a','a','q')
select regexp_like(null,'a','q')
-- expect-diff: open audit finding
select regexp_like(s,'a','q') from r where id=3
select regexp_like(s,'a','Q') from r
select regexp_replace('abcabc','b','X',3),regexp_replace('abcabc','b','X',1,2),regexp_replace('abcabc','b','X',1,3),regexp_replace('abcabc','b','X',1,-3),regexp_replace('abcabc','B','X',1,0,'i')
select regexp_replace('abcabc','','X')
select regexp_replace('abc','x*','-'),regexp_replace('abc','x*','-',1,2),regexp_replace('你好','x*','-'),regexp_replace('abc','b*','-'),regexp_replace('baac','a*','-')
-- expect-diff: open audit finding
select regexp_replace('abc','(b)(c)','\\2\\1\\0\\\\x\\'),regexp_replace('abc','b','$1\\$'),regexp_replace('a.b','.','\\.')
select regexp_instr('你好好','好',1,1,1),regexp_instr('你好好','好',1,2,0),regexp_instr('你好好','好',3),regexp_instr('你好好','好',4)
select regexp_substr('abc','b',0)
select regexp_substr('abc','b',-1)
select regexp_substr('abc','b',4)
select regexp_substr('abc' collate utf8mb4_general_ci,'B'),regexp_substr('abc' collate utf8mb4_0900_ai_ci,'B',1,1,'c'),regexp_substr('abc' collate utf8mb4_unicode_ci,'B',1,1,'ci')
select 'K' collate utf8mb4_general_ci regexp 'k','ſ' collate utf8mb4_general_ci regexp 's','É' collate utf8mb4_general_ci regexp 'é','e' collate utf8mb4_general_ci regexp 'é'
select 'a\nb' regexp 'a.b',regexp_like('a\nb','a.b','s'),regexp_like('a\nb','a$','m'),regexp_like('a\nb','a$'),regexp_like('a\n','a$'),regexp_like('a\nb','^b','m'),regexp_like('A\nb','a$','mic')
select 'é' regexp '\\w','٣' regexp '\\d','\u00a0' regexp '\\s',char(11) regexp '\\s','aé' regexp 'a\\b','é' regexp '[[:alpha:]]','_' regexp '[[:word:]]','é' regexp '\\pL','é' regexp '\\p{Lu}','é' regexp '\\PL'
select 'aa' regexp 'a{2}','aa' regexp 'a{,2}','a{,2}' regexp 'a{,2}','x' regexp '[^\\n]','a]' regexp '[]a]]','-' regexp '[a-]','a' regexp '(?P<n>a)','a' regexp '(?<n>a)','a' regexp '\\Qa\\E','aa' regexp '(?U)a+','a' regexp '\\Aa\\z'
-- expect-diff: open audit finding
select 'a' regexp 'a{1001}'
select 'a' regexp 'a{1000}'
-- expect-diff: open audit finding
select 'a' regexp 'a**'
-- expect-diff: open audit finding
select 'a' regexp '*a'
-- expect-diff: open audit finding
select 'a' regexp '\\1'
select 'a' regexp '(?=a)'
select 'a' regexp '[b-a]'
select 'a' regexp '[a'
select 'a' regexp '(a'
select 'a' regexp 'a)'
select 'a' regexp 'a\\'
-- expect-diff: open audit finding
select 'a' regexp '\\pX'
select 'a' regexp '[[:foo:]]'
-- expect-diff: open audit finding
select 'a' regexp '\\8'
select 'a' regexp '(?i'
select 'a' regexp '(?z)a'
select 'a' regexp '(?x)a b'
-- expect-diff: open audit finding
select 'a' regexp 'a{2,1}'
-- expect-diff: open audit finding
select 'a' regexp '\\Ca'
-- expect-diff: open audit finding
select 'a' regexp '\\Z'
select 'a' regexp '[a&&b]','&' regexp '[a&&b]','~' regexp '[a~~b]','[' regexp '[a[b]','a' regexp '#a',' a' regexp ' a','a' regexp '\\x61','a' regexp '\\x{61}','a' regexp '\\141'
-- expect-diff: open audit finding
select 'a' regexp '\\u0061'
select 'a' regexp '\\<a'
-- expect-diff: open audit finding
select 'a' regexp '\\h'
-- expect-diff: open audit finding
select 'a' regexp '\\e'
-- expect-diff: open audit finding
select 'a' regexp '\\G'
-- expect-diff: open audit finding
select 'a' regexp '\\R'
-- expect-diff: open audit finding
select 'a' regexp '\\N'
-- expect-diff: open audit finding
select 'a' regexp 'a++'
-- expect-diff: open audit finding
select 'a' regexp '[\\b]'
select 'ab' regexp 'a(|b)',regexp_substr('ab','a(|b)'),regexp_substr('ab','a|ab'),regexp_substr('abcd','(?:a|ab)(?:c|bcd)'),regexp_substr('foobar','(?i)O+'),regexp_substr('foo.bar','\\.b')
select 'a' regexp '(?P=n)'
select 'a' regexp '(?#x)a'
-- expect-diff: open audit finding
select '' regexp '^$','a' regexp '|','a' regexp '()','a' regexp 'a|*'
select 'a' regexp '(?i)(?-i)A','a' regexp '(?i:A)','aA' regexp '(?i:a)A','é' regexp '\\pLl'
select 'é' regexp '\\p{L}\\b'
