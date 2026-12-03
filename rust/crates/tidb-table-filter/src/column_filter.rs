// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Transcreation of Go `pkg/util/table-filter/column_filter.go`.

use hashbrown::HashMap;
use std::cell::OnceCell;

use super::matchers::{ColumnRule, Matcher};
use super::parser::{ColumnRulesParser, MatcherParser, RuleParser};
use super::{lowercase_name, same_name, FilterError, MIN_INDEXED_LITERAL_RULES, PRIORITY_PROBES};

/// Checks if a column should be included for processing.
///
/// Parsed filters are immutable and may be moved or shared across workers.
pub trait ColumnFilter: Send + Sync {
    /// Checks if a column can be processed after applying the column filter.
    fn match_column(&self, column: &str) -> bool;
}

/// A parsed column-filter rule list.
pub struct ColumnFilterRules {
    rules: Vec<ColumnRule>,
    index: Option<ColumnIndex>,
}

struct ColumnIndex {
    literals: HashMap<String, (usize, bool)>,
    patterns: Vec<(usize, ColumnRule)>,
    longest_literal: usize,
}

impl ColumnFilterRules {
    /// Checks if a column can be processed after applying the parsed rules.
    pub fn match_column(&self, column: &str) -> bool {
        self.match_column_impl(column)
    }

    fn match_column_impl(&self, column: &str) -> bool {
        // Column names and aliases are not case-sensitive on any platform, so
        // always match in lowercase.
        // See https://dev.mysql.com/doc/refman/5.7/en/identifier-case-sensitivity.html
        let Some((first, rest)) = self.rules.split_first() else {
            return false;
        };
        let (lowercase_column, rules) = match &first.column {
            Matcher::True => return first.positive,
            Matcher::Str(name) => {
                // Parsed literals already have their Go lowercase spelling.
                if same_name(name, column) {
                    return first.positive;
                }
                let lower = lowercase_name(column);
                if matches!(lower, std::borrow::Cow::Owned(_)) && same_name(name, &lower) {
                    return first.positive;
                }
                (lower, rest)
            }
            _ => (lowercase_name(column), self.rules.as_slice()),
        };
        let folded = OnceCell::new();
        for rule in rules {
            if rule
                .column
                .match_lowercase_column(&lowercase_column, &folded)
            {
                return rule.positive;
            }
        }
        if let Some(index) = &self.index {
            let name = lowercase_column.as_ref();
            let literal = if name.len() <= index.longest_literal {
                index.literals.get(name).copied()
            } else {
                None
            };
            // Only patterns preceding the first matching literal can override it.
            let (rank, positive) = literal.unwrap_or((usize::MAX, false));
            for (i, rule) in &index.patterns {
                if *i >= rank {
                    break;
                }
                if rule.column.match_lowercase_column(name, &folded) {
                    return rule.positive;
                }
            }
            return positive;
        }
        false
    }
}

impl ColumnFilter for ColumnFilterRules {
    fn match_column(&self, column: &str) -> bool {
        self.match_column_impl(column)
    }
}

/// Parses a column filter from a list of serialized column-filter rules. The
/// parsed column filter is case-insensitive.
pub fn parse_column_filter(args: &[&str]) -> Result<Box<dyn ColumnFilter>, FilterError> {
    Ok(Box::new(parse_column_filter_rules(args)?))
}

/// Parses a column-filter rule list into its concrete source-shaped type.
pub fn parse_column_filter_rules(args: &[&str]) -> Result<ColumnFilterRules, FilterError> {
    let mut p = ColumnRulesParser {
        rules: Vec::with_capacity(args.len()),
        mp: MatcherParser::new(),
    };

    for arg in args {
        p.parse(arg, true)?;
    }

    p.rules.reverse();

    let literals = p
        .rules
        .iter()
        .filter(|rule| rule.column.literal().is_some())
        .count();
    if literals < MIN_INDEXED_LITERAL_RULES {
        return Ok(ColumnFilterRules {
            rules: p.rules,
            index: None,
        });
    }
    // Keep the most recent rules in precedence order for inexpensive early hits.
    let mut iter = p.rules.into_iter();
    let rules = iter.by_ref().take(PRIORITY_PROBES).collect();
    let mut index = ColumnIndex {
        literals: HashMap::with_capacity(literals),
        patterns: Vec::new(),
        longest_literal: 0,
    };
    for (i, rule) in iter.enumerate() {
        match rule.column {
            Matcher::Str(name) => {
                index.longest_literal = index.longest_literal.max(name.len());
                index.literals.entry(name).or_insert((i, rule.positive));
            }
            _ => index.patterns.push((i, rule)),
        }
    }
    Ok(ColumnFilterRules {
        rules,
        index: Some(index),
    })
}

#[cfg(test)]
mod tests {
    use super::{parse_column_filter, parse_column_filter_rules};
    use crate::testutil::TempDir;

    #[test]
    fn case_insensitive_regexp_retains_go_octal_escapes() {
        let filter = parse_column_filter_rules(&[r"/^\141$/"]).unwrap();
        assert!(filter.match_column("a"));
        assert!(filter.match_column("A"));
        assert!(!filter.match_column("b"));
    }

    #[test]
    fn interleaved_patterns_keep_literal_priority() {
        let filter = parse_column_filter_rules(&[
            "*", "key", "!k*", "keep", "!keep", "k01", "!s*", "safe", "col_a", "col_b", "col_c",
            "col_d",
        ])
        .unwrap();
        for (name, expected) in [
            ("KEY", false),
            ("KEEP", false),
            ("K01", true),
            ("ſuffix", false),
            ("SAFE", true),
            ("unlisted", true),
            ("COL_C", true),
        ] {
            assert_eq!(filter.match_column(name), expected, "{name}");
        }
    }

    #[test]
    fn folded_stars_use_the_folded_literal_boundaries() {
        let filter = parse_column_filter_rules(&["K**ſ*雪", "!k*stop*"]).unwrap();
        assert!(filter.match_column("Kſ雪"));
        assert!(filter.match_column("K middle S 雪"));
        assert!(!filter.match_column("KstopS雪"));
        assert!(!filter.match_column("k雪s"));
    }

    // Go `TestMatchColumns`.
    #[test]
    fn match_columns() {
        struct Case {
            args: &'static [&'static str],
            columns: &'static [&'static str],
            accepted: &'static [bool],
        }
        let cases = [
            Case {
                args: &[],
                columns: &["foo"],
                accepted: &[false],
            },
            Case {
                args: &["*"],
                columns: &["foo"],
                accepted: &[true],
            },
            Case {
                args: &["foo*"],
                columns: &["foo", "foo1", "foo2"],
                accepted: &[true, true, true],
            },
            Case {
                args: &["*", "!foo1*"],
                columns: &["foo", "foo1", "foo2"],
                accepted: &[true, false, true],
            },
            Case {
                args: &["/^foo/"],
                columns: &["foo", "foo1", "fff"],
                accepted: &[true, true, false],
            },
            Case {
                args: &["*", "!foo[bar]", "!bar?", r"!special\\"],
                columns: &[
                    "food",
                    "foor",
                    "foo[bar]",
                    "ba",
                    "bar?",
                    r"special\",
                    r"special\\",
                    "bazzz",
                    r"special\$",
                    "afooa",
                ],
                accepted: &[
                    true, false, true, true, false, false, true, true, true, true,
                ],
            },
            Case {
                args: &["*", "!/a?b?f[0-9]/"],
                columns: &["abbdf1", "aaaaf2", "55", "abbcfa"],
                accepted: &[false, false, true, true],
            },
            Case {
                args: &["BAR"],
                columns: &["bar", "BAR"],
                accepted: &[true, true],
            },
            Case {
                args: &["# comment", "x", "   \t"],
                columns: &["x", "y"],
                accepted: &[true, false],
            },
            Case {
                args: &["p_123$", "中文"],
                columns: &["p_123", "p_123$", "英文", "中文"],
                accepted: &[false, true, false, true],
            },
            Case {
                args: &[r"\\\."],
                columns: &[r"\.", r"\\\.", r"\a"],
                accepted: &[true, false, false],
            },
            Case {
                args: &["[!a-z]"],
                columns: &["!", "a", "1"],
                accepted: &[true, false, true],
            },
            Case {
                args: &["\"some \"\"quoted\"\"\""],
                columns: &[
                    r#"some "quoted""#,
                    r#"some ""quoted"""#,
                    r#"SOME "QUOTED""#,
                    "some\t\"quoted\"",
                ],
                accepted: &[true, false, true, false],
            },
            Case {
                args: &["db*", "!cfg*", "cfgsample", r"a\.b\.c"],
                columns: &["irrelevant", "db1", "cfg1", "cfgsample", "a.b.c"],
                accepted: &[false, true, false, true, true],
            },
            Case {
                args: &["*", "!D[!a-d]"],
                columns: &["S", "Da", "Db", "Daa", "dD", "de"],
                accepted: &[true, true, true, true, true, false],
            },
            Case {
                args: &[r"?\.?"],
                columns: &["a", "a.b", "中文.英文", "我.你"],
                accepted: &[false, true, false, true],
            },
            Case {
                args: &["*", r"!?\.?"],
                columns: &["a", ".b", ".英文", "我.你", "我.你.他"],
                accepted: &[true, true, true, false, true],
            },
        ];

        for tc in cases {
            let f = parse_column_filter(tc.args).unwrap();
            for (col, &want) in tc.columns.iter().zip(tc.accepted) {
                assert_eq!(f.match_column(col), want, "args={:?} col={col}", tc.args);
            }
        }
    }

    #[test]
    fn parse_column_filter_rules_returns_concrete_rules() {
        let rules = parse_column_filter_rules(&["*", "!secret"]).unwrap();
        assert!(rules.match_column("visible"));
        assert!(!rules.match_column("secret"));
        assert!(rules.match_column("VISIBLE"));
    }

    // Go `TestParseFailures`.
    #[test]
    fn parse_failures() {
        // (arg, expected error substring). Go asserts the exact `regexp` error
        // text for the compile-failure cases; Rust's `regex` rejects the same
        // patterns with different wording, so those two cases assert the shared
        // `error parsing regexp:` prefix instead.
        let cases: &[(&str, &str)] = &[
            (
                "/^t[0-9]+((?!_copy))*$/",
                "invalid pattern: error parsing regexp:",
            ),
            (r"a%b\.c", "unexpected special character '%'"),
            (
                r"a\tb\.c",
                r"cannot escape a letter or number (\t), it is reserved for future extension",
            ),
            (r"[]\.*", "syntax error: failed to parse character class"),
            (r"[!]\.*", "invalid pattern: error parsing regexp:"),
            ("[.*", "syntax error: failed to parse character class"),
            (r"[\d\D].*", "syntax error: failed to parse character class"),
            ("db.", "unexpected special character '.'"),
            (r"/db\.*", "syntax error: incomplete regexp"),
            (r"`db\.*", "syntax error: incomplete quoted identifier"),
            (r#""db\.*"#, "syntax error: incomplete quoted identifier"),
            (r"db\", r"syntax error: cannot place \ at end of line"),
            (r"db\.tbl#not comment", "unexpected special character '#'"),
        ];
        for (arg, want) in cases {
            let err = parse_column_filter(&[arg]).err().unwrap();
            assert!(err.to_string().contains(want), "arg={arg:?} err={err}");
        }
    }

    // Go `TestImport`.
    #[test]
    fn import() {
        let dir = TempDir::new();
        let path1 = dir.write(
            "1.txt",
            "\n\t\tcol?tql?\n\t\tcol?\\.tql?\n\t\tcol02\\.tql02\n\t",
        );
        let path2 = dir.write("2.txt", "\n\t\tcol03\\.tql03\n\t\t!col4\\.tql4\n\t");

        let f = parse_column_filter(&[&format!("@{path1}"), &format!("@{path2}"), r"col04\.tql04"])
            .unwrap();

        assert!(f.match_column("col1tql1"));
        assert!(f.match_column("col2.tql2"));
        assert!(f.match_column("col3.tql3"));
        assert!(!f.match_column("col4.tql4"));
        assert!(!f.match_column("col01tql01"));
        assert!(!f.match_column("col01.tql01"));
        assert!(f.match_column("col02.tql02"));
        assert!(f.match_column("col03.tql03"));
        assert!(f.match_column("col04.tql04"));
    }

    // Go `TestRecursiveImport`.
    #[test]
    fn recursive_import() {
        let dir = TempDir::new();
        let path3 = dir.write("3.txt", "col1");
        let path4 = dir.write("4.txt", &format!("# comment\n\n@{path3}"));

        let err = parse_column_filter(&[&format!("@{path4}")]).err().unwrap();
        assert!(
            err.to_string()
                .contains("4.txt:3: importing filter files recursively is not allowed"),
            "err={err}"
        );

        let missing = dir.path("5.txt");
        let err = parse_column_filter(&[&format!("@{missing}")])
            .err()
            .unwrap();
        let msg = err.to_string();
        assert!(
            msg.contains("cannot open filter file: open") && msg.contains("5.txt"),
            "err={msg}"
        );
    }
}
