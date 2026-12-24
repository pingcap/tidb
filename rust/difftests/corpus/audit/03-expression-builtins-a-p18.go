-- gorun 2d5f0e4a879e
OK
OK
RS:TableReader_8|10000.00|root||data:Projection_4;└─Projection_4|10000.00|cop[tikv]||json_type(cast(test.e.s, json BINARY))->Column#5;└─TableFullScan_7|10000.00|cop[tikv]|table:e|keep order:false, stats:pseudo
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 1690 DOUBLE value is out of range in 'exp(sig_*expression.builtincastintasrealsig(sig_*expression.builtinarithmeticmultiplyintsig(Column#0, 10000)))'
ERR: 1139 Got error 'error parsing regexp: missing closing ): `(`' from regexp
