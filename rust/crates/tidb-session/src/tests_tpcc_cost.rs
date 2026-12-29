//! What each TPC-C statement costs the session, over the in-process store.

use tidb_param::PreparedValue::{self, SignedLongLong as Int, String as Str};

use crate::{tests_allocation_budget::statement_cost, Session};

/// go-tpc's tables.
const TABLES: [&str; 9] = [
    "create table warehouse (w_id int not null, w_name varchar(10), w_street_1 varchar(20), w_street_2 varchar(20), w_city varchar(20), w_state char(2), w_zip char(9), w_tax decimal(4,4), w_ytd decimal(12,2), primary key (w_id))",
    "create table district (d_id int not null, d_w_id int not null, d_name varchar(10), d_street_1 varchar(20), d_street_2 varchar(20), d_city varchar(20), d_state char(2), d_zip char(9), d_tax decimal(4,4), d_ytd decimal(12,2), d_next_o_id int, primary key (d_w_id,d_id))",
    "create table customer (c_id int not null, c_d_id int not null, c_w_id int not null, c_first varchar(16), c_middle char(2), c_last varchar(16), c_street_1 varchar(20), c_street_2 varchar(20), c_city varchar(20), c_state char(2), c_zip char(9), c_phone char(16), c_since datetime, c_credit char(2), c_credit_lim decimal(12,2), c_discount decimal(4,4), c_balance decimal(12,2), c_ytd_payment decimal(12,2), c_payment_cnt int, c_delivery_cnt int, c_data varchar(500), primary key (c_w_id,c_d_id,c_id), key idx_customer (c_w_id,c_d_id,c_last,c_first))",
    "create table history (h_c_id int not null, h_c_d_id int not null, h_c_w_id int not null, h_d_id int not null, h_w_id int not null, h_date datetime, h_amount decimal(6,2), h_data varchar(24), key idx_h_w_id (h_w_id), key idx_h_c_w_id (h_c_w_id))",
    "create table new_order (no_o_id int not null, no_d_id int not null, no_w_id int not null, primary key (no_w_id,no_d_id,no_o_id))",
    "create table orders (o_id int not null, o_d_id int not null, o_w_id int not null, o_c_id int, o_entry_d datetime, o_carrier_id int, o_ol_cnt int, o_all_local int, primary key (o_w_id,o_d_id,o_id), key idx_order (o_w_id,o_d_id,o_c_id,o_id))",
    "create table order_line (ol_o_id int not null, ol_d_id int not null, ol_w_id int not null, ol_number int not null, ol_i_id int not null, ol_supply_w_id int, ol_delivery_d datetime, ol_quantity int, ol_amount decimal(6,2), ol_dist_info char(24), primary key (ol_w_id,ol_d_id,ol_o_id,ol_number))",
    "create table stock (s_i_id int not null, s_w_id int not null, s_quantity int, s_dist_01 char(24), s_dist_02 char(24), s_dist_03 char(24), s_dist_04 char(24), s_dist_05 char(24), s_dist_06 char(24), s_dist_07 char(24), s_dist_08 char(24), s_dist_09 char(24), s_dist_10 char(24), s_ytd int, s_order_cnt int, s_remote_cnt int, s_data varchar(50), primary key (s_w_id,s_i_id))",
    "create table item (i_id int not null, i_im_id int, i_name varchar(24), i_price decimal(5,2), i_data varchar(50), primary key (i_id))",
];

/// Items of an order, orders of a delivery, rows of a district.
const ITEMS: i64 = 10;
const DISTRICTS: i64 = 10;
const ROWS: i64 = 300;

fn text(value: &str) -> PreparedValue {
    Str(value.as_bytes().to_vec())
}

/// go-tpc's amounts have more digits than the columns keep, so storing one
/// raises a truncation note.
fn amount() -> PreparedValue {
    PreparedValue::Double(12.3456)
}

fn tuples(tuple: &str, count: i64) -> String {
    vec![tuple; count as usize].join(", ")
}

/// Time, instructions and allocations of go-tpc's statements, prepared, each in
/// its own transaction, and whether the plan came from the plan cache
/// (`STMT_LOOPS` iterations, default 2000; `STMT_ONLY=name,name` for some; run
/// it with the `bench` profile, which optimizes as a release build does).
#[test]
#[ignore = "benchmark: prints microseconds per TPC-C statement"]
fn tpcc_statement_shapes_cost() {
    tidb_goruntime::go::spawn(shapes_cost).join().unwrap();
}

fn load(session: &mut Session) {
    TABLES.iter().for_each(|table| drop(session.run(table).unwrap()));
    let mut rows = |table: &str, count: i64, row: &dyn Fn(i64) -> String| {
        let rows: Vec<String> = (0..count).map(|i| format!("({})", row(i))).collect();
        session.run(&format!("insert into {table} values {}", rows.join(","))).unwrap();
    };
    let dist = vec!["'abcdefghijklmnopqrstuvwx'"; 10].join(",");
    rows("warehouse", 1, &|_| "1,'w','s','s','c','ca','123456789',0.1,300000".to_owned());
    rows("district", DISTRICTS, &|d| format!("{},1,'d','s','s','c','ca','123456789',0.1,30000,{}", d + 1, ROWS + 1));
    rows("item", ROWS, &|i| format!("{i},{i},'item name of {i}',{}.5,'the data of this item'", i % 90 + 1));
    rows("stock", ROWS, &|i| format!("{i},1,{},{dist},0,0,0,'the data of this stock row'", i % 90 + 10));
    for d in 1..=DISTRICTS {
        rows("customer", ROWS, &|c| {
            let data = "x".repeat(400);
            format!("{c},{d},1,'first{c}','oe','last{}','s','s','c','ca','123456789','0123456789012345','2026-01-01 00:00:00','gc',50000,0.1,-10,10,1,0,'{data}'", c % 100)
        });
        rows("orders", ROWS, &|o| format!("{o},{d},1,{o},'2026-01-01 00:00:00',null,{ITEMS},1"));
        rows("new_order", ROWS, &|o| format!("{o},{d},1"));
        rows("order_line", ROWS * ITEMS, &|l| {
            format!("{},{d},1,{},{},1,null,5,12.5,'abcdefghijklmnopqrstuvwx'", l / ITEMS, l % ITEMS + 1, l % ROWS)
        });
    }
    TABLES.iter().for_each(|table| {
        drop(session.run(&format!("analyze table {}", table.split(' ').nth(2).unwrap())).unwrap());
    });
}

fn shapes_cost() {
    tidb_logutil::set_level("info").unwrap();
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
    load(&mut session);
    let d = |i: i64| Int(i % DISTRICTS + 1);
    let row = |i: i64| Int(i * 37 % ROWS);
    // The next order's id: past the loaded ones, new for every execution.
    let next = |i: i64| Int(ROWS + 1 + i);
    let orders = |i: i64| (1..=DISTRICTS).flat_map(move |d| [Int(1), Int(d), Int(i * 37 % ROWS)]);
    let items = |i: i64| (0..ITEMS).map(move |item| (i * 37 + item * 29) % ROWS);
    type Params<'a> = Box<dyn Fn(i64) -> Vec<PreparedValue> + 'a>;
    let shapes: Vec<(&str, String, Params)> = vec![
        ("no customer join", "select c_discount, c_last, c_credit, w_tax from customer, warehouse where w_id = ? and c_w_id = w_id and c_d_id = ? and c_id = ?".into(), Box::new(|i| vec![Int(1), d(i), row(i)])),
        ("no district lock", "select d_next_o_id, d_tax from district where d_id = ? and d_w_id = ? for update".into(), Box::new(|i| vec![d(i), Int(1)])),
        ("no district update", "update district set d_next_o_id = ? + 1 where d_id = ? and d_w_id = ?".into(), Box::new(|i| vec![next(i), d(i), Int(1)])),
        ("no insert orders", "insert into orders (o_id, o_d_id, o_w_id, o_c_id, o_entry_d, o_ol_cnt, o_all_local) values (?, ?, ?, ?, ?, ?, ?)".into(), Box::new(|i| vec![next(i), d(i), Int(1), row(i), text("2026-12-29 21:00:00"), Int(ITEMS), Int(1)])),
        ("no insert new_order", "insert into new_order (no_o_id, no_d_id, no_w_id) values (?, ?, ?)".into(), Box::new(|i| vec![next(i), d(i), Int(1)])),
        ("no items", format!("select i_price, i_name, i_data, i_id from item where i_id in ({})", tuples("?", ITEMS)), Box::new(|i| items(i).map(Int).collect())),
        ("no stock lock", format!("select s_i_id, s_quantity, s_data, s_dist_01, s_dist_02, s_dist_03, s_dist_04, s_dist_05, s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10 from stock where (s_w_id, s_i_id) in ({}) for update", tuples("(?, ?)", ITEMS)), Box::new(|i| items(i).flat_map(|item| [Int(1), Int(item)]).collect())),
        ("no stock update", "update stock set s_quantity = ?, s_ytd = s_ytd + ?, s_order_cnt = s_order_cnt + 1, s_remote_cnt = s_remote_cnt + ? where s_i_id = ? and s_w_id = ?".into(), Box::new(|i| vec![Int(i % 90 + 10), Int(5), Int(0), row(i), Int(1)])),
        ("no insert order_line", format!("insert into order_line (ol_o_id, ol_d_id, ol_w_id, ol_number, ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_dist_info) values {}", tuples("(?, ?, ?, ?, ?, ?, ?, ?, ?)", ITEMS)), Box::new(|i| {
            items(i).enumerate().flat_map(|(n, item)| [next(i), d(i), Int(1), Int(n as i64 + 1), Int(item), Int(1), Int(5), amount(), text("abcdefghijklmnopqrstuvwx")]).collect()
        })),
        ("pay district update", "update district set d_ytd = d_ytd + ? where d_w_id = ? and d_id = ?".into(), Box::new(|i| vec![amount(), Int(1), d(i)])),
        ("pay warehouse", "select w_street_1, w_street_2, w_city, w_state, w_zip, w_name from warehouse where w_id = ?".into(), Box::new(|_| vec![Int(1)])),
        ("pay customers by name", "select c_id from customer where c_w_id = ? and c_d_id = ? and c_last = ? order by c_first".into(), Box::new(|i| vec![Int(1), d(i), text(&format!("last{}", i % 100))])),
        ("pay customer lock", "select c_first, c_middle, c_last, c_street_1, c_street_2, c_city, c_state, c_zip, c_phone, c_credit, c_credit_lim, c_discount, c_balance, c_since from customer where c_w_id = ? and c_d_id = ? and c_id = ? for update".into(), Box::new(|i| vec![Int(1), d(i), row(i)])),
        ("pay customer update", "update customer set c_balance = c_balance - ?, c_ytd_payment = c_ytd_payment + ?, c_payment_cnt = c_payment_cnt + 1 where c_w_id = ? and c_d_id = ? and c_id = ?".into(), Box::new(|i| vec![amount(), amount(), Int(1), d(i), row(i)])),
        ("pay insert history", "insert into history (h_c_d_id, h_c_w_id, h_c_id, h_d_id, h_w_id, h_date, h_amount, h_data) values (?, ?, ?, ?, ?, ?, ?, ?)".into(), Box::new(|i| vec![d(i), Int(1), row(i), d(i), Int(1), text("2026-12-29 21:00:00"), amount(), text("w    d")])),
        ("os customers by name", "select c_balance, c_first, c_middle, c_id from customer where c_w_id = ? and c_d_id = ? and c_last = ? order by c_first".into(), Box::new(|i| vec![Int(1), d(i), text(&format!("last{}", i % 100))])),
        ("os last order", "select o_id, o_carrier_id, o_entry_d from orders where o_w_id = ? and o_d_id = ? and o_c_id = ? order by o_id desc limit 1".into(), Box::new(|i| vec![Int(1), d(i), row(i)])),
        ("os order lines", "select ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_delivery_d from order_line where ol_w_id = ? and ol_d_id = ? and ol_o_id = ?".into(), Box::new(|i| vec![Int(1), d(i), row(i)])),
        ("del oldest new_order", "select no_o_id from new_order where no_w_id = ? and no_d_id = ? order by no_o_id asc limit 1 for update".into(), Box::new(|i| vec![Int(1), d(i)])),
        ("del delete new_order", format!("delete from new_order where (no_w_id, no_d_id, no_o_id) in ({})", tuples("(?, ?, ?)", DISTRICTS)), Box::new(|i| orders(i).collect())),
        ("del orders update", format!("update orders set o_carrier_id = ? where (o_w_id, o_d_id, o_id) in ({})", tuples("(?, ?, ?)", DISTRICTS)), Box::new(|i| std::iter::once(Int(i % 10 + 1)).chain(orders(i)).collect())),
        ("del orders", format!("select o_d_id, o_c_id from orders where (o_w_id, o_d_id, o_id) in ({})", tuples("(?, ?, ?)", DISTRICTS)), Box::new(|i| orders(i).collect())),
        ("del order_line update", format!("update order_line set ol_delivery_d = ? where (ol_w_id, ol_d_id, ol_o_id) in ({})", tuples("(?, ?, ?)", DISTRICTS)), Box::new(|i| std::iter::once(text(&format!("2026-12-29 21:00:{:02}", i % 60))).chain(orders(i)).collect())),
        ("del order_line sum", format!("select ol_d_id, sum(ol_amount) from order_line where (ol_w_id, ol_d_id, ol_o_id) in ({}) group by ol_d_id", tuples("(?, ?, ?)", DISTRICTS)), Box::new(|i| orders(i).collect())),
        ("sl stock join", "select /*+ tidb_inlj(order_line,stock) */ count(distinct (s_i_id)) stock_count from order_line, stock where ol_w_id = ? and ol_d_id = ? and ol_o_id < ? and ol_o_id >= ? - 20 and s_w_id = ? and s_i_id = ol_i_id and s_quantity < ?".into(), Box::new(|i| vec![Int(1), d(i), Int(ROWS), Int(ROWS), Int(1), Int(15)])),
    ];
    let loops: usize = std::env::var("STMT_LOOPS").ok().and_then(|loops| loops.parse().ok()).unwrap_or(2000);
    let only = std::env::var("STMT_ONLY").ok();
    let mut report = String::new();
    for (name, sql, params) in &shapes {
        if only.as_ref().is_some_and(|only| !only.split(',').any(|only| only == *name)) {
            continue;
        }
        let prepared = session.prepare_stmt(sql).unwrap();
        let mut run = |i: usize| drop(session.execute_prepared_stmt(&prepared, &params(i as i64)).unwrap());
        // The warm-up's keys are its own, so that the inserts stay new.
        (loops..loops + loops / 10).for_each(&mut run);
        let cost = statement_cost(loops, &mut run);
        let cached = session.run("select @@last_plan_from_cache").unwrap();
        report.push_str(&format!("{cost}  {name}  {cached:?}\n"));
    }
    eprint!("{report}");
}
