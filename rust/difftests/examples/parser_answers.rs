//! The Rust half of `parserdiff`: answers for the Rust parser in the format of
//! `parserdiff/main.go`.

use std::io::{Read, Write};

use tidb_jemalloc as _;

#[path = "../tests/parser_answer.rs"]
mod parser_answer;

fn hex(text: &str) -> String {
    text.bytes().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(line: &str) -> String {
    let bytes = (0..line.len() / 2)
        .map(|i| u8::from_str_radix(&line[2 * i..2 * i + 2], 16).expect("hex input"))
        .collect();
    String::from_utf8(bytes).expect("UTF-8 input")
}

fn answer(sql: &str) -> String {
    let (kind, texts) = parser_answer::answer(sql);
    let texts: Vec<_> = texts.iter().map(|text| hex(text)).collect();
    format!("{kind} {}", texts.join(" "))
}

fn main() {
    std::panic::set_hook(Box::new(|_| {}));
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).expect("read the statements");
    let lines: Vec<_> = input.lines().map(unhex).collect();
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get());
    let answers: Vec<_> = std::thread::scope(|scope| {
        let chunks = lines.chunks(lines.len().div_ceil(workers).max(1));
        let handles: Vec<_> = chunks
            .map(|chunk| {
                let run = move || {
                    let answer = |sql: &String| {
                        std::panic::catch_unwind(|| answer(sql)).unwrap_or_else(|panic| {
                            let text = panic.downcast_ref::<String>().map_or("panic", |text| text);
                            format!("X {}", hex(text))
                        })
                    };
                    chunk.iter().map(answer).collect::<Vec<_>>()
                };
                // As deep as Go's stacks may grow.
                let builder = std::thread::Builder::new().stack_size(64 << 20);
                builder.spawn_scoped(scope, run).expect("spawn a worker")
            })
            .collect();
        handles.into_iter().flat_map(|handle| handle.join().expect("worker")).collect()
    });
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    for answer in answers {
        writeln!(out, "{answer}").expect("write the answers");
    }
}
