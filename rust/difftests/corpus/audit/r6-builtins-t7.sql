select 'a' regexp '\\<a','<a' regexp '\\<a','a>' regexp 'a\\>','a' regexp 'a\\>'
select 'a' regexp '\\b{start}a','ab{start}' regexp '\\b{start}'
select 'a' regexp '\\b{2}'
select 'a' regexp '[[:^alpha:]]','1' regexp '[[:^alpha:]]','-' regexp '[\\w-z]'
select '-' regexp '[[:alpha:]-z]'
select 'α' regexp '\\p{Greek}'
-- expect-diff: open audit finding
select 'α' regexp '\\p{script=Greek}'
-- expect-diff: open audit finding
select 'α' regexp '\\p{sc=Greek}'
select 'α' regexp '\\p{Letter}'
-- expect-diff: open audit finding
select 'α' regexp '\\p{Alphabetic}'
select 'α' regexp '\\p{greek}'
select 'α' regexp '\\p{Any}','α' regexp '\\p{^Greek}','α' regexp '\\P{^Greek}','1' regexp '\\p{Nd}','a' regexp '\\p{^L}'
-- expect-diff: open audit finding
select 'α' regexp '\\p{Lowercase}'
-- expect-diff: open audit finding
select 'a' regexp '\\p{White_Space}'
select 'a' regexp '\\p{ASCII}'
-- expect-diff: open audit finding
select 'a' regexp '\\p{IsGreek}'
select 'a' regexp '(?u)a'
select 'a' regexp '(?-u)a'
select 'a' regexp '(?R)a'
-- expect-diff: open audit finding
select 'a' regexp '\\x{110000}'
-- expect-diff: open audit finding
select 'a' regexp '\\x{}'
-- expect-diff: open audit finding
select 'a' regexp '\\x6'
select 'a+' regexp '\\Qa+','a+b' regexp '\\Qa+\\Eb','a\\' regexp '\\Qa\\'
-- expect-diff: open audit finding
select 'a' regexp '[\\Qa\\E]'
select 'ſ' regexp '(?i)s','s' regexp '(?i)ſ','K' regexp '(?i)k','İ' regexp '(?i)i','ß' regexp '(?i)ẞ','ς' regexp '(?i)Σ','Σ' regexp '(?i)ς'
select 'a' regexp '[\\d-x]','x' regexp '[\\d-x]','-' regexp '[\\d-x]'
-- expect-diff: open audit finding
select 'a' regexp '[a-\\d]'
select ']' regexp '[]]',']' regexp '[^]]','^' regexp '[a^]','[' regexp '[[]',':' regexp '[[:]','a' regexp '[[:alpha:]'
select 'a' regexp '[]'
select 'a' regexp '[^]'
select 'a' regexp '(?i)[^A]','ſ' regexp '(?i)[^s]','k' regexp '(?i)[^K]'
-- expect-diff: open audit finding
select 'a' regexp 'x{0}a','a' regexp '(a{0,1000}){0,2}'
-- expect-diff: open audit finding
select 'a' regexp '((a{100}){100}){100}'
-- expect-diff: open audit finding
select 'a' regexp '(a{500}){3}'
-- expect-diff: open audit finding
select 'a' regexp '(?:a{1000}){2}'
select 'a{' regexp 'a{','a{1' regexp 'a{1','a{1,' regexp 'a{1,','a{b}' regexp 'a{b}','a{ 1}' regexp 'a{ 1}','a}' regexp 'a}'
select 'a' regexp '{'
-- expect-diff: open audit finding
select 'a' regexp '{1}'
select 'a' regexp '^*'
select 'a' regexp '^+a','a' regexp '$*'
select 'a' regexp '(|a)*','a' regexp '(|a)+',regexp_substr('aa','(|a)*'),regexp_substr('aa','(|a)+'),regexp_replace('aa','(|a)*','x'),regexp_replace('aa','(a|)*','x')
select regexp_replace('baaac','(a*)+','<\\1>')
select regexp_replace('baaac','(a*)*','<\\1>')
select regexp_replace('abab','(a|b)*','<\\1>')
select regexp_replace('abc','(?U)b*','-'),regexp_substr('aaa','(?U)a+'),regexp_substr('aaa','(?U)a+?'),regexp_substr('aaa','a+?')
select 'a\r\n' regexp 'a$',regexp_like('a\r\nb','a$','m'),regexp_like('a\r\nb','a\r$','m')
select 'a' regexp '\\B','' regexp '\\B','é' regexp '\\b','aé' regexp 'a\\b'
select 'a' regexp '\\a',char(7) regexp '\\a',char(12) regexp '\\f',char(11) regexp '\\v',char(9) regexp '\\t','\n' regexp '\\n',char(0) regexp '\\0',char(10) regexp '\\012'
select '\0a' regexp '\\0a'
-- expect-diff: open audit finding
select 'a' regexp '\\_','_' regexp '\\_','-' regexp '\\-',' ' regexp '\\ ','é' regexp '\\é'
select '~' regexp '\\~','@' regexp '\\@','"' regexp '\\"','%' regexp '\\%'
select 'a' regexp '(?P<n>a)(?P<n>b)?'
select 'a' regexp '(?P<1n>a)'
select 'a' regexp '(?P<n.x>a)'
select 'a' regexp '(?P<é>a)'
select 'a' regexp '(?P<>a)'
select "a" regexp "(?'n'a)"
select 'a' regexp '(?<=b)a'
select 'a' regexp '(?>a)'
select 'a' regexp '(?|a)'
select 'a' regexp '(?i-i)A'
select 'a' regexp '(?-)a'
select 'a' regexp '(?)a'
select 'a' regexp '(?i-)a'
select 'a' regexp '(?--i)a'
select 'a' regexp '(?ii)A'
-- expect-diff: open audit finding
select 'a' regexp '\\p'
-- expect-diff: open audit finding
select 'a' regexp '\\p{'
-- expect-diff: open audit finding
select 'a' regexp '\\pé'
-- expect-diff: open audit finding
select 'a' regexp '\\p{Foo}'
-- expect-diff: open audit finding
select 'a' regexp '[\\p{Foo}]'
select 'a' regexp '[z-a]'
select 'b' regexp '[a-c-e]','-' regexp '[a-c-e]','d' regexp '[a-c-e]'
select '-' regexp '[a-c-e]'
select 'a' regexp '[--a]','.' regexp '[+--]'
select '&' regexp '[&&]','-' regexp '[a--b]','a' regexp '[^a--b]'
select '-' regexp '[a--b]'
select '~' regexp '[~~]','a' regexp '[a~~a]'
select 'a' regexp '[[a]]','a]' regexp '[[a]]','[]' regexp '[[a]]'
select 'x' regexp '[^\\S]',' ' regexp '[^\\S]','a' regexp '[^\\W\\d]','1' regexp '[^\\W\\d]'
select 'a' regexp '[[:alpha:][:digit:]]','1' regexp '[^[:alpha:]]','a' regexp '[[:ALPHA:]]'
select 'a' regexp '[:alpha:]','x' regexp '[:alpha:]'
select 'a' regexp '[[.a.]]','a' regexp '[[=a=]]'
select 'a' regexp '[[:alpha]]'
select 'a' regexp '[[:<:]]a'
select 'a' regexp '\\d+','12' regexp '^\\d{2,}$','١٢' regexp '^\\d+$','é' regexp '^\\W$','é' regexp '^[\\W]$'
-- expect-diff: open audit finding
select 'a' regexp '\\Q\\E*'
select 'ab' regexp '\\Qab\\E*','a' regexp '\\Qab\\E*'
select 'a' regexp '\\Q\\E'
select 'x\U0001F600' regexp 'x.$','x😀' regexp '^x.$','x😀' regexp 'x[😀-😂]'
select 'a' regexp 'a # c','a' regexp '#'
select 'ab' regexp '(?s)a.b','a' regexp '(?m)^a$','a' regexp '(?ims)A'
select 'a' regexp '\\A*a'
select 'a' regexp '\\b*a'
select 'a' regexp '\\b+'
select 'a' regexp '(?i)\\QA\\E'
-- expect-diff: open audit finding
select 'a' regexp '\\C'
select 'ǆ' regexp '(?i)ǅ','ǆ' regexp '(?i)Ǆ','ᲀ' regexp '(?i)в','Ꙋ' regexp '(?i)ᲈ','ꭰ' regexp '(?i)Ꭰ','θ' regexp '(?i)ϴ'
select '\U00011F00' regexp '\\p{Kawi}'
-- expect-diff: open audit finding
select 'α' regexp '\\p{L&}'
-- expect-diff: open audit finding
select 'α' regexp '\\p{Script_Extensions=Greek}'
-- expect-diff: open audit finding
select 'α' regexp '\\p{gc=Ll}'
select 'α' regexp '\\p{LC}'
-- expect-diff: open audit finding
select 'a' regexp '\\p{Latin}','a' regexp '\\p{Common}','a' regexp '\\p{Zyyy}'
select 'a' regexp '\\p{Cn}'
select 'a' regexp '\\p{Cs}'
select 'a' regexp '\\p{Co}','a' regexp '\\p{C}','a' regexp '\\pZ'
