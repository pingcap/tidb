-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:hash_agg(@`sel_2`), use_index(@`sel_2` `test`.`t1` `ib`), no_order_index(@`sel_2` `test`.`t1` `ib`)
RS:inl_hash_join(`test`.`t1`@`sel_4`), use_index(@`sel_4` `test`.`t1` ), no_order_index(@`sel_4` `test`.`t1` `primary`)
RS:use_index(@`sel_1` `test`.`p` `ib`), no_order_index(@`sel_1` `test`.`p` `ib`)
RS:use_index(@`sel_1` `test`.`p` )
OK
RS:use_index(@`sel_1` `test`.`p` `ib`), no_order_index(@`sel_1` `test`.`p` `ib`)
RS:use_index(@`sel_1` `test`.`p` )
RS:use_index(@`sel_1` `test`.`pk` ), no_order_index(@`sel_1` `test`.`pk` `primary`)
RS:
RS:hash_join_build(`test`.`t1`), use_index(@`sel_1` `test`.`t1` ), no_order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_1` `test`.`p` )
OK
RS:use_index(@`sel_1` `test`.`pk` ), no_order_index(@`sel_1` `test`.`pk` `primary`)
RS:use_index_merge(@`sel_1` `t1` `primary`, `ib`), use_index_merge(`t1` )
RS:hash_join(`test`.`t1`), use_index(@`sel_1` `test`.`t1` ), no_order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_2` `test`.`t2` ), no_order_index(@`sel_2` `test`.`t2` `primary`)
RS:no_decorrelate(@`sel_2`), use_index(@`sel_1` `test`.`t1` ), no_order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_2` `test`.`t2` ), no_order_index(@`sel_2` `test`.`t2` `primary`), limit_to_cop(@`sel_2`)
RS:merge_join(`test`.`t2`), use_index(@`upd_1` `test`.`t2` `ib`), order_index(@`upd_1` `test`.`t2` `ib`), use_index(@`upd_1` `test`.`t1` ), order_index(@`upd_1` `test`.`t1` `primary`)
RS:hash_join_build(`test`.`t1`), use_index(@`del_1` `test`.`t2` ), no_order_index(@`del_1` `test`.`t2` `primary`), use_index(@`del_1` `test`.`t1` `ib`), no_order_index(@`del_1` `test`.`t1` `ib`)
RS:use_index(@`sel_1` `test`.`t2` `ib`), no_order_index(@`sel_1` `test`.`t2` `ib`)
RS:merge_join(`test`.`p`), use_index(@`sel_1` `test`.`p` `ib`), order_index(@`sel_1` `test`.`p` `ib`), use_index(@`sel_1` `test`.`t2` ), order_index(@`sel_1` `test`.`t2` `primary`)
RS:hash_join_build(`test`.`pk`), leading(`test`.`p`, `test`.`t1`, `test`.`t2`, `test`.`pk`), hash_join_build(`test`.`t2`), hash_join_build(`test`.`p`), use_index(@`sel_1` `test`.`p` ), use_index(@`sel_1` `test`.`t1` ), no_order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_1` `test`.`t2` ), no_order_index(@`sel_1` `test`.`t2` `primary`), use_index(@`sel_1` `test`.`pk` ), no_order_index(@`sel_1` `test`.`pk` `primary`)
RS:use_index(@`sel_2` `test`.`t1` ), no_order_index(@`sel_2` `test`.`t1` `primary`), limit_to_cop(@`sel_2`), stream_agg(@`sel_3`), use_index(@`sel_3` `test`.`t2` `ib`), order_index(@`sel_3` `test`.`t2` `ib`), use_index(@`sel_1` `test`.`p` )
RS:leading(`test`.`t1`, `test`.`t2`, `test`.`p`@`sel_2`), merge_join(`test`.`t1`), use_index(@`sel_1` `test`.`t1` ), order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_1` `test`.`t2` ), order_index(@`sel_1` `test`.`t2` `primary`), stream_agg(@`sel_2`), use_index(@`sel_2` `test`.`p` `ib`), order_index(@`sel_2` `test`.`p` `ib`), agg_to_cop(@`sel_2`), merge_join(`t1`)
RS:hash_join_build(`test`.`t1`), use_index(@`sel_1` `test`.`t1` ), no_order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_1` `test`.`t2` ), no_order_index(@`sel_1` `test`.`t2` `primary`), inl_merge_join(`t2`)
RS:inl_hash_join(`test`.`t2`), use_index(@`sel_1` `test`.`t1` ), no_order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_1` `test`.`t2` ), no_order_index(@`sel_1` `test`.`t2` `primary`), inl_hash_join(`t2`)
RS:hash_agg(@`sel_-1`), use_index(@`sel_1` `test`.`t1` ), no_order_index(@`sel_1` `test`.`t1` `primary`), use_index(@`sel_2` `test`.`t2` ), no_order_index(@`sel_2` `test`.`t2` `primary`), use_index(@`sel_-1` `test`.`p` ), limit_to_cop(@`sel_-1`)
RS:
RS:hash_agg(@`sel_2`), hash_join_build(`test`.`t1`), use_index(@`sel_1` `test`.`t1` `ib`), no_order_index(@`sel_1` `test`.`t1` `ib`), use_index(@`sel_2` `test`.`t2` `ib`), no_order_index(@`sel_2` `test`.`t2` `ib`)
RS:use_index(@`sel_1` `test`.`t1` `ib`), no_order_index(@`sel_1` `test`.`t1` `ib`), use_index(@`sel_2` `test`.`t2` ), no_order_index(@`sel_2` `test`.`t2` `primary`)
OK
RS:hash_join_build(`test`.`t1`), leading(`test`.`t2`, `test`.`t1`, `test`.`t1`), merge_join(`test`.`t2`), use_index(@`sel_1` `test`.`t2` `ib`), order_index(@`sel_1` `test`.`t2` `ib`), use_index(@`sel_1` `test`.`t1` ), order_index(@`sel_1` `test`.`t1` `primary`), no_order_index(@`sel_1` `test`.`t1` `primary`)
RS:hash_join_probe(`test`.`t2`), leading(`test`.`a`, `test`.`b`, `test`.`t2`), hash_join_build(`test`.`a`), use_index(@`sel_1` `test`.`a` ), no_order_index(@`sel_1` `test`.`a` `primary`), use_index(@`sel_1` `test`.`b` ), no_order_index(@`sel_1` `test`.`b` `primary`), use_index(@`sel_1` `test`.`t2` ), no_order_index(@`sel_1` `test`.`t2` `primary`)
RS:use_index(@`sel_1` `test`.`x` `ib`), order_index(@`sel_1` `test`.`x` `ib`)
