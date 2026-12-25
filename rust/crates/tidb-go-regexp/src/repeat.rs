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

//! Which repetition Go's `regexp/syntax` parser refuses, and the part of the
//! pattern it names in the error.

/// Go `maxRepeat`.
const MAX_REPEAT: u64 = 1000;

/// What stands on the parser's stack: a pseudo operator (the start, `(` or
/// `|`), or an expression with the largest product of the counts nested in it.
#[derive(Clone, Copy)]
enum Top {
    Pseudo,
    Expression(u64),
}

struct Group {
    /// The largest product of the group's finished branches and expressions.
    product: u64,
    top: Top,
}

impl Group {
    fn new() -> Self {
        Self {
            product: 1,
            top: Top::Pseudo,
        }
    }

    fn push(&mut self, product: u64) {
        self.finish_top();
        self.top = Top::Expression(product);
    }

    fn finish_top(&mut self) {
        if let Top::Expression(product) = self.top {
            self.product = self.product.max(product);
        }
    }
}

/// Go `(*parser).repeat` over a whole pattern: the code and the fragment of
/// the first repetition that is refused.
pub(crate) fn repeat_error(pattern: &str) -> Option<String> {
    let error = |code: &str, before: &str, after: &str| {
        Some(format!(
            "{code}: `{}`",
            &before[..before.len() - after.len()]
        ))
    };
    let mut groups = vec![Group::new()];
    let mut rest = pattern;
    let mut last_repeat = "";
    while let Some(first) = rest.chars().next() {
        let before = rest;
        let group = groups.last_mut()?;
        let mut repeat = "";
        let counts = match first {
            '*' | '+' | '?' => Some((None, &rest[1..])),
            '{' => counted(&rest[1..]).map(|(min, max, after)| (Some((min, max)), after)),
            _ => None,
        };
        if let Some((counts, mut after)) = counts {
            if let Some((min, max)) = counts {
                let max_or_min = max.unwrap_or(min);
                if min > MAX_REPEAT || max_or_min > MAX_REPEAT || max_or_min < min {
                    return error("invalid repeat count", before, after);
                }
            }
            after = after.strip_prefix('?').unwrap_or(after);
            if !last_repeat.is_empty() {
                return error("invalid nested repetition operator", last_repeat, after);
            }
            let Top::Expression(inner) = group.top else {
                return error("missing argument to repetition operator", before, after);
            };
            if let Some((min, max)) = counts {
                // Go `repeatIsValid`: nothing below a zero count is counted.
                let product = match max.unwrap_or(min) {
                    0 if max.is_some() => 1,
                    0 => inner,
                    count => count * inner,
                };
                if (min >= 2 || max.is_some_and(|max| max >= 2)) && product > MAX_REPEAT {
                    return error("invalid repeat count", before, after);
                }
                group.top = Top::Expression(product);
            }
            repeat = before;
            rest = after;
        } else {
            rest = match first {
                '(' => match flags_end(rest) {
                    Some(end) => &rest[end..],
                    None => {
                        groups.push(Group::new());
                        group_body(rest)
                    }
                },
                ')' => {
                    let mut closed = groups.pop()?;
                    closed.finish_top();
                    groups.last_mut()?.push(closed.product);
                    &rest[1..]
                }
                '|' => {
                    group.finish_top();
                    group.top = Top::Pseudo;
                    &rest[1..]
                }
                '[' => {
                    group.push(1);
                    after_class(rest)?
                }
                '\\' => {
                    let (after, pushes) = after_escape(rest)?;
                    if pushes {
                        group.push(1);
                    }
                    after
                }
                _ => {
                    group.push(1);
                    &rest[first.len_utf8()..]
                }
            };
        }
        last_repeat = repeat;
    }
    None
}

/// Go `(*parser).repeat` of the text after `{`: `n}`, `n,}` or `n,m}`, with
/// the text after it. Anything else is a literal brace.
fn counted(text: &str) -> Option<(u64, Option<u64>, &str)> {
    let (min, text) = integer(text)?;
    let Some(text) = text.strip_prefix(',') else {
        return Some((min, Some(min), text.strip_prefix('}')?));
    };
    if let Some(after) = text.strip_prefix('}') {
        return Some((min, None, after));
    }
    let (max, text) = integer(text)?;
    Some((min, Some(max), text.strip_prefix('}')?))
}

/// Go `(*parser).parseInt`: digits without a leading zero.
fn integer(text: &str) -> Option<(u64, &str)> {
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 || (digits > 1 && text.starts_with('0')) {
        return None;
    }
    let (number, rest) = text.split_at(digits);
    Some((
        number
            .parse()
            .unwrap_or(u64::from(u32::MAX))
            .min(u64::from(u32::MAX)),
        rest,
    ))
}

/// The length of a `(?flags)` that sets flags for the rest of its group.
fn flags_end(text: &str) -> Option<usize> {
    let flags = text.strip_prefix("(?")?;
    let end = flags.find(|ch: char| !matches!(ch, 'i' | 'm' | 's' | 'U' | '-'))?;
    flags[end..].starts_with(')').then_some(end + 3)
}

/// The text of a group after its `(`, `(?flags:` or `(?P<name>`.
fn group_body(text: &str) -> &str {
    let end = if text.starts_with("(?P<") || text.starts_with("(?<") {
        text.find('>')
    } else if text.starts_with("(?") {
        text.find(':')
    } else {
        Some(0)
    };
    &text[end.unwrap_or(0) + 1..]
}

/// The text after a `[...]` class.
fn after_class(text: &str) -> Option<&str> {
    let body = &text[1..];
    let mut rest = body.strip_prefix('^').unwrap_or(body);
    let mut first = true;
    loop {
        rest = match rest.chars().next()? {
            ']' if !first => return Some(&rest[1..]),
            '\\' => after_escape(rest)?.0,
            '[' if rest.starts_with("[:") => match rest.find(":]") {
                Some(end) => &rest[end + 2..],
                None => &rest[1..],
            },
            ch => &rest[ch.len_utf8()..],
        };
        first = false;
    }
}

/// The text after a backslash escape, and whether the escape is an expression:
/// an empty `\Q\E` is not.
fn after_escape(text: &str) -> Option<(&str, bool)> {
    if let Some(quoted) = text.strip_prefix("\\Q") {
        let (literal, after) = quoted.split_once("\\E").unwrap_or((quoted, ""));
        return Some((after, !literal.is_empty()));
    }
    let escaped = text[1..].chars().next()?;
    let after = &text[1 + escaped.len_utf8()..];
    let after = match escaped {
        'p' | 'P' | 'x' if after.starts_with('{') => &after[after.find('}')? + 1..],
        'x' => after.get(2..)?,
        'p' | 'P' => &after[after.chars().next()?.len_utf8()..],
        _ => after,
    };
    Some((after, true))
}

#[cfg(test)]
mod tests {
    use super::repeat_error;

    /// The errors Go's `regexp/syntax` answers (`TestParseInvalidRegexps`
    /// refuses the same shapes); each text is `regexp.Compile`'s.
    #[test]
    fn a_refused_repetition_is_named_as_go_names_it() {
        for (pattern, error) in [
            ("a{3,1}", "invalid repeat count: `{3,1}`"),
            ("a{1001}", "invalid repeat count: `{1001}`"),
            ("a{1,1001}", "invalid repeat count: `{1,1001}`"),
            ("a{1001,}", "invalid repeat count: `{1001,}`"),
            ("(a{500}){500}", "invalid repeat count: `{500}`"),
            ("a**", "invalid nested repetition operator: `**`"),
            ("a*+", "invalid nested repetition operator: `*+`"),
            ("a+*?", "invalid nested repetition operator: `+*?`"),
            ("a{2}{3}", "invalid nested repetition operator: `{2}{3}`"),
            ("*", "missing argument to repetition operator: `*`"),
            ("(*)", "missing argument to repetition operator: `*`"),
            ("a|*", "missing argument to repetition operator: `*`"),
            ("+?b", "missing argument to repetition operator: `+?`"),
            (
                r"[\]*]\Q**\E(?i)|{2}",
                "missing argument to repetition operator: `{2}`",
            ),
        ] {
            assert_eq!(repeat_error(pattern).as_deref(), Some(error), "{pattern}");
        }
        for pattern in [
            "a*?b+",
            "(a{30}|b{40}){20}",
            "a{01}",
            "(a{1000}){0}",
            r"\p{Greek}*\x{61}+",
            "[]*]*",
            "a{,2}",
        ] {
            assert_eq!(repeat_error(pattern), None, "{pattern}");
        }
    }
}
