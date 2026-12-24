//! `testdata/jsonschema_go.jsonl` holds what qri-io/jsonschema v0.2.1 itself
//! answers (Go 1.27.3), printed by a throwaway program: for the test suites the
//! library ships, for every keyword with values of every kind, and for
//! references, evaluated members and formats. Its first line has the documents
//! a line without its own is validated against. A line has the parse error, or
//! one letter per document: valid, invalid, a panic, a crash of the process.
//! The program's own printer writes `1e+30` where TiDB's writes `1e30`.
//! `mail` lines are `net/mail.ParseAddress`.

use serde_json::Value as Json;

use crate::{mail, JsonSchema, ParseError, RuntimeError};

/// The documents the recorded `file:` references name.
const FILES: [(&str, &str); 4] = [
    ("a.json", r#"{"type":"integer","$defs":{"x":{"type":"string"}}}"#),
    ("b.json", r##"{"$ref":"a.json#/$defs/x"}"##),
    ("bad.json", "{"),
    ("c.json", r##"{"items":{"$ref":"#"},"maxItems":2}"##),
];

#[test]
fn answers_match_the_go_library() {
    let folder = std::env::temp_dir().join(format!("tidb-go-jsonschema-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    for (name, text) in FILES {
        std::fs::write(folder.join(name), text).unwrap();
    }
    let recorded = include_str!("../testdata/jsonschema_go.jsonl")
        .replace("/tmp/zzjs", folder.to_str().unwrap())
        .replace("number 1e+30", "number 1e30");
    let mut lines = recorded.lines().map(|line| serde_json::from_str::<Json>(line).unwrap());
    let common = lines.next().unwrap()["documents"].clone();
    let mut differences = Vec::new();
    for line in lines {
        if let Some(address) = line["mail"].as_str() {
            if mail::is_address(address) != line["valid"].as_bool().unwrap() {
                differences.push(line.to_string());
            }
            continue;
        }
        let schema = match JsonSchema::parse(&line["schema"]) {
            Ok(schema) => schema,
            Err(error) => {
                let error = match error {
                    ParseError::Type(text) => format!("type: {text}"),
                    ParseError::Keyword(text) => format!("error: {text}"),
                };
                if line["parse"] != error {
                    differences.push(format!("{line}\n    rust: {error}"));
                }
                continue;
            }
        };
        let mut panic = Json::Null;
        let answers = line.get("documents").unwrap_or(&common).as_array().unwrap().iter();
        let answers: String = answers
            .map(|document| match schema.is_valid(document) {
                Ok(true) => '1',
                Ok(false) => '0',
                Err(RuntimeError(text)) if text.ends_with("leads back to itself") => 'c',
                Err(RuntimeError(text)) => {
                    panic = Json::from(format!("panic: {text}"));
                    'p'
                }
            })
            .collect();
        if line["valid"] != answers || line["panic"] != panic {
            differences.push(format!("{line}\n    rust: {answers} {panic}"));
        }
    }
    std::fs::remove_dir_all(&folder).unwrap();
    assert!(differences.is_empty(), "{} differences\n{}", differences.len(), differences.join("\n"));
}

/// A document is fetched once for its schema, and a failure is tried again.
#[test]
fn a_fetched_document_is_kept() {
    let path = std::env::temp_dir().join(format!("tidb-go-jsonschema-{}.json", std::process::id()));
    let schema = serde_json::json!({"$ref": format!("file://{}", path.display())});
    let schema = JsonSchema::parse(&schema).unwrap();
    assert_eq!(schema.is_valid(&Json::from(1)), Ok(false));
    std::fs::write(&path, r#"{"type":"integer"}"#).unwrap();
    assert_eq!(schema.is_valid(&Json::from(1)), Ok(true));
    std::fs::remove_file(&path).unwrap();
    assert_eq!(schema.is_valid(&Json::from(1)), Ok(true));
    assert_eq!(schema.is_valid(&Json::from("a")), Ok(false));
}

/// Mutual references recurse with the document, on the stack of the caller.
#[test]
fn references_follow_a_deep_document() {
    let schema = serde_json::json!({"items": {"$ref": "#"}, "type": "array"});
    let schema = JsonSchema::parse(&schema).unwrap();
    let mut document = Json::Array(Vec::new());
    for _ in 0..90 {
        document = Json::Array(vec![document]);
    }
    let valid = std::thread::Builder::new()
        .stack_size(128 << 10)
        .spawn(move || schema.is_valid(&document))
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(valid, Ok(true));
}
