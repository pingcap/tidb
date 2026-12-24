-- gorun 2d5f0e4a879e
OK
OK
RS:2|18446744073709551486|18446744073709551614|-129|-1|1|129
RS:1|-1|-1|0;2|1|1|18446744073709551614
ERR: 1690 BIGINT value is out of range in '-18446744073709551615'
ERR: 1105 try to commit with invalid txnStartTS: 18446744073709551615
RS:1|<nil>;2|<nil>
OK
RS:1|0;2|18446744073709551614
OK
RS:1|-1;2|-129
ERR: 1690 BIGINT value is out of range in '-18446744073709551615'
RS:1|-1;2|-129
OK
RS:1|-1;2|1
OK
RS:1|-1;2|<nil>
OK
RS:1|-1;2|<nil>
OK
RS:2
OK
RS:2|<nil>;5|7
OK
RS:2|8|8;5|7|7
RS:7|<nil>|<nil>;7|<nil>|<nil>
OK
OK
RS:18446744073709551612|3
OK
OK
RS:2|2.5;5|<nil>
OK
RS:2|2.5;5|<nil>
ERR: 1690 DOUBLE value is out of range in 'exp(1000)'
ERR: 1690 DOUBLE value is out of range in 'exp(1000)'
ERR: 1690 DOUBLE value is out of range in 'exp(cast(mul(test.g.u, 1000), double UNSIGNED BINARY))'
