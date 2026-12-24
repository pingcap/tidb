//! SHOW CREATE for generated columns: STORED prints
//! `GENERATED ALWAYS AS (...) STORED` and VIRTUAL prints
//! `GENERATED ALWAYS AS (...) VIRTUAL`.

use tidb_session::Session;

use crate::support::byte_lines as strings;

#[test]
fn stored_and_virtual_generated_show_create() {
    let mut session = Session::new();
    session
        .run("create table st (a int primary key, b int as (a * 3) stored)")
        .unwrap();
    let stored = strings(&mut session, "show create table st");
    assert!(stored.contains("GENERATED ALWAYS AS (`a` * 3) STORED"), "{stored}");

    session
        .run("create table vt (a int primary key, b int as (a * 3) virtual)")
        .unwrap();
    let virt = strings(&mut session, "show create table vt");
    assert!(virt.contains("GENERATED ALWAYS AS (`a` * 3) VIRTUAL"), "{virt}");
}

/// Go restores a generated column with `RestoreKeyWordLowercase`, which every
/// keyword of the expression follows. The texts are Go master's.
#[test]
fn generated_expression_keywords_are_lowercase() {
    let mut session = Session::new();
    session
        .run(
            "create table k (a varchar(20), d datetime, n int, \
             x int as (((n is null) or (n not in (1,2))) and (not (n is true))), \
             y varchar(20) as (trim(leading 'x' from a)), z int as (extract(year from d)), \
             w int as (a not like 'b%' escape '!'), v int as (a regexp 'b'), \
             s int as (n div 2), r int as (timestampdiff(day, d, d)), \
             q varchar(20) as (binary a), p int as (position('a' in a)))",
        )
        .unwrap();
    let text = strings(&mut session, "show create table k");
    for expr in [
        "((`n` is null) or (`n` not in (1,2))) and (not (`n` is true))",
        "trim(leading _utf8mb4'x' from `a`)",
        "extract(year from `d`)",
        "`a` not like _utf8mb4'b%' escape '!'",
        "`a` regexp _utf8mb4'b'",
        "`n` div 2",
        "timestampdiff(day, `d`, `d`)",
        "binary `a`",
        "position(_utf8mb4'a' in `a`)",
    ] {
        assert!(text.contains(&format!("GENERATED ALWAYS AS ({expr}) VIRTUAL")), "{expr}: {text}");
    }
}
