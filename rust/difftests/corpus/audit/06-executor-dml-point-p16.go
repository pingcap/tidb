-- gorun 2d5f0e4a879e
OK
OK
RS:1|1|1|a
RS:1|1|1|a;2|2|2|b
RS:1|1|1|a;2|2|2|b
ERR: 1815 Internal : Can't find a proper physical plan for this query
ERR: 1815 Internal : Can't find a proper physical plan for this query
RS:1|1|1|a
RS:1|1|1|a
ERR: 1815 Internal : Can't find a proper physical plan for this query
RS:1|1|1|a
RS:1|1|1|a;2|2|2|b
ERR: 1815 Internal : Can't find a proper physical plan for this query
RS:1|1|1|a
RS:1
RS:1|1|1|a;2|2|2|b
RS:1|1|1|a;2|2|2|b
RS:
RS:1|1|1|a;2|2|2|b
RS:Selection|1.00|root||eq(test.t1.a, 1);└─Batch_Point_Get|2.00|root|table:t1, index:us(s)|keep order:false, desc:false
RS:Selection|1.00|root||eq(test.t1.a, 1);└─Point_Get|1.00|root|table:t1, index:us(s)|
RS:Selection|1.00|root||eq(test.t1.s, "a");└─Point_Get|1.00|root|table:t1, index:uab(a, b)|
RS:
