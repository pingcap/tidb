select j->'$.a'
select j->>'$.a'
select 5.
select .5
select 1.e3
select a.b.c
select a.1b
select a.5
select t.*
select a :: b
select a:b
select a := b
select @@a.b
select 1 != 2, 1 <> 2
select a <=> b, a >= b, a << 1, a >> 1, a && b, a || b
select {x 1}
select a @ b
select a @@ b
select ~a, !a
-- expect-diff: open audit finding
select \N, a\b
select a . b
select a. 1.5
select 1..2
select 1.2.3
select 1e
select 1e+
select 0x
select 0xz
select 0b12
select x'1
select 'a
select "a
select `a
select /*
select /*!
select /*+
select /*+ a
select /*T![
select */ 1
select -- a
select --a
select #
-- expect-diff: open audit finding
select 'a\
select $
select $$
select a%b
select é, ß, İ, Ⅷ, ǅ
SELECT 'İ', `İ`, "Ⅷ"
select _utf8, _foo, _binary, _utf8mb4'a'
select _utf8 'a', _utf8 'b', 'c'
select (_utf8 'a', _utf8 'b')
select n'a', N 'a', n
select 1a, 1_a, 1$
select a in (1)
select a in (?)
select a in (-1), a in (- 1), a in(+1)
select a in (1.0, -1)
select a > -1 , b < - 1, c <> -1, d != -1, e like -1, f and -1
select a -1, (a) -1
select * -1
-- expect-diff: open audit finding
select index a use index (a) b force index () c ignore index for join (`)`) d
-- expect-diff: open audit finding
select use index
select a straight_join b
select STRAIGHT_JOIN 1
select group by 1, 2, (3)
select order by (1), 2
select order by (1, 2)
select order by 1 desc, 2
select group by a, 1
-- expect-diff: open audit finding
select "order" by 1
-- expect-diff: open audit finding
select row(1), (1), ((1)), row((1))
select (1,2),(3,4)
select (a,1),(1,2)
select ('a', 'b'), ('c')
select f(*), f( * ), a * b, ( * ), 2 * 3
-- expect-diff: open audit finding
select 1 ; select 2
select 1
select 1
select a from t;-- x
select date, time, timestamp, date'1'
-- expect-diff: open audit finding
select next, over, window, rank, lead
select row_number() over (partition by a order by 1 rows 1 preceding)
select @'a b', @`a``b`, @"x", @, @ a
select @a:=1
select a'b', a"b"
select 'a' 'b' 'c'
select 1/2, 1 /2, a/b
select a->b
select a - > b
select a->>1
