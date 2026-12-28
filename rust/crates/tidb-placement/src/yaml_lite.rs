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

//! The two shapes Go `pkg/ddl/placement` decodes with `gopkg.in/yaml.v2`'s
//! `UnmarshalStrict`: `[]string` for array constraints and survival
//! preferences, and `map[string]int` for dict constraints. The error text is
//! go-yaml's: the statement answers it inside `ErrInvalidConstraintsFormat`.
//!
//! No YAML crate is vendored in this offline workspace. Not read here, none
//! of which a placement constraint uses: anchors, aliases, tags, block
//! scalars (`|`, `>`) and directives.

use tidb_go_strconv as strconv;
use std::fmt;

/// A `gopkg.in/yaml.v2` error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct YamlError(String);

impl YamlError {
    /// Go `failf`.
    fn fail(message: impl fmt::Display) -> Self {
        Self(format!("yaml: {message}"))
    }

    /// Go `parser.fail`: line 0 is not named.
    fn at(line: usize, message: &str) -> Self {
        match line {
            0 => Self::fail(message),
            line => Self::fail(format_args!("line {line}: {message}")),
        }
    }
}

impl fmt::Display for YamlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

type Result<T> = std::result::Result<T, YamlError>;

/// Go `node`.
#[derive(Clone, Debug)]
struct Node {
    /// The line it starts on, from 0.
    line: usize,
    kind: Kind,
}

#[derive(Clone, Debug)]
enum Kind {
    Scalar { value: String, quoted: bool },
    Sequence(Vec<Node>),
    Mapping(Vec<(Node, Node)>),
}

/// Go `yaml.UnmarshalStrict(input, &[]string{})`.
pub(crate) fn unmarshal_strict_string_slice(input: &[u8]) -> Result<Vec<String>> {
    let Some(node) = Parser::parse(input)? else {
        return Ok(Vec::new());
    };
    let mut decoder = Decoder::default();
    let mut out = Vec::new();
    match &node.kind {
        Kind::Sequence(items) => out.extend(items.iter().filter_map(|item| decoder.string(item))),
        _ => decoder.wrong_kind(&node, "[]string"),
    }
    decoder.finish(out)
}

/// Go `yaml.UnmarshalStrict(input, &map[string]int{})`, keeping the source
/// order of the mapping's keys where Go's map randomizes it.
pub(crate) fn unmarshal_strict_string_int_map(input: &[u8]) -> Result<Vec<(String, i64)>> {
    let Some(node) = Parser::parse(input)? else {
        return Ok(Vec::new());
    };
    let mut decoder = Decoder::default();
    let mut out = Vec::new();
    decoder.string_int_map(&node, &mut out)?;
    decoder.finish(out)
}

/// Go `resolve`'s value of a plain scalar.
enum Resolved {
    Null,
    Bool,
    Int(i64),
    Uint,
    Float(f64),
    Timestamp,
    Str,
}

/// Go `resolve` for a scalar without a tag.
fn resolve(value: &str) -> Resolved {
    match value {
        "" | "~" | "null" | "Null" | "NULL" => return Resolved::Null,
        "y" | "Y" | "yes" | "Yes" | "YES" | "true" | "True" | "TRUE" | "on" | "On" | "ON" | "n" | "N" | "no" | "No"
        | "NO" | "false" | "False" | "FALSE" | "off" | "Off" | "OFF" => return Resolved::Bool,
        ".nan" | ".NaN" | ".NAN" => return Resolved::Float(f64::NAN),
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => return Resolved::Float(f64::INFINITY),
        "-.inf" | "-.Inf" | "-.INF" => return Resolved::Float(f64::NEG_INFINITY),
        _ => {}
    }
    match value.as_bytes()[0] {
        b'.' => strconv::parse_float(value).map_or(Resolved::Str, Resolved::Float),
        b'0'..=b'9' | b'+' | b'-' => {
            if is_timestamp(value) {
                return Resolved::Timestamp;
            }
            let plain = value.replace('_', "");
            if let Ok(int) = strconv::parse_int(&plain, 0, 64) {
                return Resolved::Int(int);
            }
            // Beyond an int64, so an int of the document but not of the target.
            if strconv::parse_uint(&plain, 0, 64).is_ok() {
                return Resolved::Uint;
            }
            if is_yaml_style_float(&plain) {
                if let Ok(float) = strconv::parse_float(&plain) {
                    return Resolved::Float(float);
                }
            }
            Resolved::Str
        }
        _ => Resolved::Str,
    }
}

/// Go `yamlStyleFloat`.
fn is_yaml_style_float(value: &str) -> bool {
    static STYLE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$").expect("a valid pattern")
    });
    STYLE.is_match(value)
}

/// Go `parseTimestamp`.
fn is_timestamp(value: &str) -> bool {
    let digits = value.bytes().take_while(u8::is_ascii_digit).count();
    digits == 4
        && value.as_bytes().get(4) == Some(&b'-')
        && [
            "2006-1-2T15:4:5.999999999Z07:00",
            "2006-1-2t15:4:5.999999999Z07:00",
            "2006-1-2 15:4:5.999999999",
            "2006-1-2",
        ]
        .iter()
        .any(|layout| tidb_go_zoneinfo::format::parse(layout, value).is_ok())
}

/// Go `decoder`: what does not fit the target is collected, and the rest
/// decoded.
#[derive(Default)]
struct Decoder {
    terrors: Vec<String>,
}

impl Decoder {
    /// Go `TypeError`.
    fn finish<T>(self, out: T) -> Result<T> {
        if self.terrors.is_empty() {
            return Ok(out);
        }
        Err(YamlError::fail(format_args!("unmarshal errors:\n  {}", self.terrors.join("\n  "))))
    }

    /// Go `decoder.terror`.
    fn terror(&mut self, node: &Node, out: &str) {
        let (tag, value) = match &node.kind {
            Kind::Sequence(_) => ("!!seq", String::new()),
            Kind::Mapping(_) => ("!!map", String::new()),
            Kind::Scalar { value, quoted } => {
                let tag = match resolve(value) {
                    _ if *quoted => "!!str",
                    Resolved::Null => "!!null",
                    Resolved::Bool => "!!bool",
                    Resolved::Int(_) | Resolved::Uint => "!!int",
                    Resolved::Float(_) => "!!float",
                    Resolved::Timestamp => "!!timestamp",
                    Resolved::Str => "!!str",
                };
                let value = if value.len() > 10 {
                    format!(" `{}...`", String::from_utf8_lossy(&value.as_bytes()[..7]))
                } else {
                    format!(" `{value}`")
                };
                (tag, value)
            }
        };
        self.terrors
            .push(format!("line {}: cannot unmarshal {tag}{value} into {out}", node.line + 1));
    }

    /// A node that is not of the target's kind; a null leaves the target
    /// empty.
    fn wrong_kind(&mut self, node: &Node, out: &str) {
        if !matches!(&node.kind, Kind::Scalar { value, quoted: false } if matches!(resolve(value), Resolved::Null)) {
            self.terror(node, out);
        }
    }

    /// Go `decoder.unmarshal` into a `string`.
    fn string(&mut self, node: &Node) -> Option<String> {
        match &node.kind {
            Kind::Scalar { value, quoted } if !quoted && matches!(resolve(value), Resolved::Null) => {
                Some(String::new())
            }
            Kind::Scalar { value, .. } => Some(value.clone()),
            _ => {
                self.terror(node, "string");
                None
            }
        }
    }

    /// Go `decoder.unmarshal` into an `int`.
    fn int(&mut self, node: &Node) -> Option<i64> {
        let int = match &node.kind {
            Kind::Scalar { value, quoted: false } => match resolve(value) {
                Resolved::Null => Some(0),
                Resolved::Int(int) => Some(int),
                // Go: `resolved <= math.MaxInt64`, compared as a float64.
                Resolved::Float(float) if float <= i64::MAX as f64 => Some(float as i64),
                _ => None,
            },
            _ => None,
        };
        if int.is_none() {
            self.terror(node, "int");
        }
        int
    }

    /// Go `decoder.mapping` into a `map[string]int`.
    fn string_int_map(&mut self, node: &Node, out: &mut Vec<(String, i64)>) -> Result<()> {
        let Kind::Mapping(entries) = &node.kind else {
            self.wrong_kind(node, "map[string]int");
            return Ok(());
        };
        for (key, value) in entries {
            if matches!(&key.kind, Kind::Scalar { value, quoted: false } if value == "<<") {
                self.merge(value, out)?;
                continue;
            }
            let Some(key) = self.string(key) else { continue };
            let Some(int) = self.int(value) else { continue };
            // Go `decoder.setMapIndex`.
            if out.iter().any(|(existing, _)| *existing == key) {
                self.terrors.push(format!(
                    "line {}: key {} already set in map",
                    value.line + 1,
                    strconv::quote_bytes(key.as_bytes())
                ));
                continue;
            }
            out.push((key, int));
        }
        Ok(())
    }

    /// Go `decoder.merge`.
    fn merge(&mut self, node: &Node, out: &mut Vec<(String, i64)>) -> Result<()> {
        match &node.kind {
            Kind::Mapping(_) => return self.string_int_map(node, out),
            // Step backwards as earlier nodes take precedence.
            Kind::Sequence(items) if items.iter().all(|item| matches!(item.kind, Kind::Mapping(_))) => {
                return items.iter().rev().try_for_each(|item| self.string_int_map(item, out));
            }
            _ => {}
        }
        Err(YamlError::fail("map merge requires map or sequence of maps as the value"))
    }
}

const fn is_blank(byte: u8) -> bool {
    byte == b' ' || byte == b'\t'
}

const fn is_break(byte: u8) -> bool {
    byte == b'\n' || byte == b'\r'
}

const fn is_flow_indicator(byte: u8) -> bool {
    matches!(byte, b',' | b'?' | b'[' | b']' | b'{' | b'}')
}

const NODE_CONTENT: &str = "did not find expected node content";
const NO_COLON: &str = "could not find expected ':'";
const NO_MAPPING_VALUE: &str = "mapping values are not allowed in this context";
const NO_TOKEN: &str = "found character that cannot start any token";

/// Go `parser` over go-yaml's scanner: the first document's node.
struct Parser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    /// How far the innermost block collection is indented, -1 outside any.
    indent: isize,
}

impl<'a> Parser<'a> {
    /// The document's node, `None` for an input without one. go-yaml's
    /// document-end state accepts whatever token follows it.
    fn parse(input: &'a [u8]) -> Result<Option<Node>> {
        let input = std::str::from_utf8(input).map_err(|_| YamlError::fail("invalid UTF-8"))?;
        let mut parser = Parser { input, bytes: input.as_bytes(), pos: 0, indent: -1 };
        parser.skip_to_next_line_token();
        if parser.at_document_indicator("---") {
            parser.pos += 3;
            parser.skip_ignorable();
        }
        if parser.at_end() {
            return Ok(None);
        }
        parser.parse_block_node().map(Some)
    }

    fn at_end(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    /// Whether a blank, a line break or the end is `offset` bytes ahead.
    fn blank_at(&self, offset: usize) -> bool {
        self.bytes
            .get(self.pos + offset)
            .is_none_or(|&byte| is_blank(byte) || is_break(byte))
    }

    fn at_indicator(&self, byte: u8) -> bool {
        self.peek() == Some(byte) && self.blank_at(1)
    }

    fn at_document_indicator(&self, indicator: &str) -> bool {
        self.column() == 0 && self.input[self.pos..].starts_with(indicator) && self.blank_at(3)
    }

    /// The current line, from 0.
    fn line(&self) -> usize {
        self.bytes[..self.pos].iter().filter(|&&byte| byte == b'\n').count()
    }

    /// The zero-based column of the current position on its line.
    fn column(&self) -> usize {
        self.pos - self.bytes[..self.pos].iter().rposition(|&byte| is_break(byte)).map_or(0, |index| index + 1)
    }

    /// The line of the token here: the end of the stream is on a line of its
    /// own.
    fn token_line(&self) -> usize {
        self.line() + usize::from(self.at_end() && self.column() != 0)
    }

    /// Go `yaml_parser_set_parser_error_context`, where `context` is the line
    /// of the collection being read.
    fn parser_error<T>(&self, context: usize, problem: &str) -> Result<T> {
        let line = self.token_line();
        Err(YamlError::at(if line == 0 { context } else { line }, problem))
    }

    /// Go `yaml_parser_set_scanner_error`: "Scanner errors don't iterate line
    /// before returning error".
    fn scanner_error<T>(&self, line: usize, problem: &str) -> Result<T> {
        Err(YamlError::at(if line == 0 { 0 } else { line + 1 }, problem))
    }

    fn skip_comment(&mut self) {
        while self.peek().is_some_and(|byte| !is_break(byte)) {
            self.pos += 1;
        }
    }

    /// Blanks, line breaks, and `#` comments, as between any two tokens of a
    /// flow collection.
    fn skip_ignorable(&mut self) {
        while let Some(byte) = self.peek() {
            match byte {
                b'#' => self.skip_comment(),
                _ if is_blank(byte) || is_break(byte) => self.pos += 1,
                _ => return,
            }
        }
    }

    fn skip_blanks(&mut self) {
        while self.peek().is_some_and(is_blank) {
            self.pos += 1;
        }
    }

    /// To the next token of a block context, where a tab may not start a
    /// line.
    fn skip_to_next_line_token(&mut self) {
        while let Some(byte) = self.peek() {
            match byte {
                b'#' => self.skip_comment(),
                b' ' => self.pos += 1,
                _ if is_break(byte) => self.pos += 1,
                _ => return,
            }
        }
    }

    fn empty_scalar(&self) -> Node {
        Node { line: self.line(), kind: Kind::Scalar { value: String::new(), quoted: false } }
    }

    /// A node of a block context that starts here.
    fn parse_block_node(&mut self) -> Result<Node> {
        match self.peek() {
            Some(b'[' | b'{') => self.parse_flow_node(self.line()),
            Some(b'-') if self.blank_at(1) => self.parse_block_sequence(),
            Some(b':') if self.blank_at(1) => self.parser_error(self.line(), "did not find expected key"),
            Some(b'\t' | b'@' | b'`') => self.scanner_error(self.line(), NO_TOKEN),
            Some(b'%') if self.column() == 0 => self.scanner_error(self.line(), "found unknown directive name"),
            Some(b'&' | b'*' | b'!' | b'|' | b'>') => {
                Err(YamlError::fail("unsupported YAML construct in a placement option"))
            }
            Some(byte) if is_flow_indicator(byte) => self.parser_error(self.line(), NODE_CONTENT),
            Some(_) if self.at_document_indicator("...") || self.at_document_indicator("---") => {
                self.parser_error(self.line(), NODE_CONTENT)
            }
            Some(_) => self.parse_block_scalar_or_mapping(),
            None => Ok(self.empty_scalar()),
        }
    }

    /// Runs `parse` one block collection deeper, indented to here.
    fn at_indent<T>(&mut self, parse: impl FnOnce(&mut Self, usize) -> Result<T>) -> Result<T> {
        let indent = self.column();
        let outer = std::mem::replace(&mut self.indent, indent as isize);
        let parsed = parse(self, indent);
        self.indent = outer;
        parsed
    }

    fn parse_block_sequence(&mut self) -> Result<Node> {
        let line = self.line();
        let items = self.at_indent(|parser, indent| {
            let mut items = Vec::new();
            loop {
                parser.pos += 1; // the '-' indicator
                items.push(parser.parse_block_entry(indent, false)?);
                parser.skip_to_next_line_token();
                if parser.at_end() || parser.column() < indent {
                    return Ok(items);
                }
                if !parser.at_indicator(b'-') {
                    // A key where the next entry belongs.
                    parser.scan_block_key()?;
                    return parser.parser_error(line, "did not find expected '-' indicator");
                }
            }
        })?;
        Ok(Node { line, kind: Kind::Sequence(items) })
    }

    fn parse_block_scalar_or_mapping(&mut self) -> Result<Node> {
        let (start, line) = (self.pos, self.line());
        let mut key = self.scan_scalar(false)?;
        self.skip_blanks();
        if !self.at_indicator(b':') {
            return Ok(key);
        }
        if self.line() != line {
            // The scalar ended the line it started on.
            return self.scanner_error(self.line(), NO_MAPPING_VALUE);
        }
        let end = std::mem::replace(&mut self.pos, start);
        let entries = self.at_indent(|parser, indent| {
            parser.pos = end;
            let mut entries = Vec::new();
            loop {
                parser.pos += 1; // the ':' indicator
                let value = parser.parse_block_entry(indent, true)?;
                entries.push((std::mem::replace(&mut key, parser.empty_scalar()), value));
                parser.skip_to_next_line_token();
                if parser.at_end() || parser.column() < indent {
                    return Ok(entries);
                }
                if parser.at_indicator(b'-') {
                    return parser.parser_error(line, "did not find expected key");
                }
                key = parser.scan_block_key()?;
            }
        })?;
        Ok(Node { line, kind: Kind::Mapping(entries) })
    }

    /// A scalar where only a key may stand.
    fn scan_block_key(&mut self) -> Result<Node> {
        let key = self.scan_scalar(false)?;
        self.skip_blanks();
        if self.line() != key.line || !self.at_indicator(b':') {
            if !self.at_indicator(b':') {
                self.skip_ignorable();
            }
            return self.scanner_error(self.token_line(), NO_COLON);
        }
        Ok(key)
    }

    /// The node after a `-` or `:` indicator of a collection indented to
    /// `indent`, or an empty one.
    fn parse_block_entry(&mut self, indent: usize, of_mapping: bool) -> Result<Node> {
        let line = self.line();
        self.skip_blanks();
        if self.peek().is_none_or(|byte| is_break(byte) || byte == b'#') {
            let empty = self.empty_scalar();
            self.skip_to_next_line_token();
            let deeper = self.column() > indent
                || of_mapping && self.column() == indent && self.at_indicator(b'-');
            if self.at_end() || !deeper {
                return Ok(empty);
            }
            return self.parse_block_node();
        }
        if !of_mapping {
            return self.parse_block_node();
        }
        if self.at_indicator(b'-') {
            return self.scanner_error(line, "block sequence entries are not allowed in this context");
        }
        let node = match self.peek() {
            Some(b'"' | b'\'') => self.scan_scalar(false)?,
            Some(byte) if is_flow_indicator(byte) => self.parse_flow_node(line)?,
            Some(b'@' | b'`' | b'&' | b'*' | b'!' | b'|' | b'>') => self.parse_block_node()?,
            _ => self.scan_scalar(false)?,
        };
        self.skip_blanks();
        if self.at_indicator(b':') {
            return self.scanner_error(self.line(), NO_MAPPING_VALUE);
        }
        Ok(node)
    }

    /// A node inside, or itself, a flow collection; `context` is the line of
    /// the collection around it.
    fn parse_flow_node(&mut self, context: usize) -> Result<Node> {
        self.skip_ignorable();
        match self.peek() {
            Some(b'[') => self.parse_flow_sequence(),
            Some(b'{') => self.parse_flow_mapping(),
            None | Some(b',' | b'?' | b']' | b'}' | b':') => self.parser_error(context, NODE_CONTENT),
            Some(b'-') if self.blank_at(1) => self.parser_error(context, NODE_CONTENT),
            Some(b'@' | b'`') => self.scanner_error(self.line(), NO_TOKEN),
            Some(b'&' | b'*' | b'!') => Err(YamlError::fail("unsupported YAML construct in a placement option")),
            Some(_) => self.scan_scalar(true),
        }
    }

    /// The value after a flow collection's key: an empty one unless a `:`
    /// follows on the key's line.
    fn parse_flow_value(&mut self, key_line: usize, context: usize) -> Result<Node> {
        self.skip_ignorable();
        if self.peek() != Some(b':') || self.line() != key_line {
            return Ok(self.empty_scalar());
        }
        self.pos += 1;
        self.skip_ignorable();
        match self.peek() {
            Some(b',' | b'}' | b']') => Ok(self.empty_scalar()),
            _ => self.parse_flow_node(context),
        }
    }

    /// A key and its value; the key may be empty after `?`.
    fn parse_flow_pair(&mut self, context: usize) -> Result<(Node, Node)> {
        let explicit = self.peek() == Some(b'?');
        if explicit {
            self.pos += 1;
            self.skip_ignorable();
        }
        let key = match self.peek() {
            Some(b':' | b',' | b'}' | b']') if explicit => self.empty_scalar(),
            _ => self.parse_flow_node(context)?,
        };
        let line = self.line();
        let value = self.parse_flow_value(line, context)?;
        Ok((key, value))
    }

    fn parse_flow_sequence(&mut self) -> Result<Node> {
        let line = self.line();
        self.pos += 1; // '['
        let mut items = Vec::new();
        loop {
            self.skip_ignorable();
            if self.peek() == Some(b']') {
                break;
            }
            let explicit = self.peek() == Some(b'?');
            let item = if explicit { self.empty_scalar() } else { self.parse_flow_node(line)? };
            let (end, item_line) = (self.pos, self.line());
            self.skip_ignorable();
            let pair = if explicit {
                Some(self.parse_flow_pair(line)?)
            } else if self.peek() == Some(b':') && self.line() == item_line {
                self.pos = end;
                let value = self.parse_flow_value(item_line, line)?;
                Some((item.clone(), value))
            } else {
                None
            };
            items.push(match pair {
                Some(pair) => Node { line: pair.0.line, kind: Kind::Mapping(vec![pair]) },
                None => item,
            });
            self.skip_ignorable();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => break,
                _ => return self.parser_error(line, "did not find expected ',' or ']'"),
            }
        }
        self.pos += 1; // ']'
        Ok(Node { line, kind: Kind::Sequence(items) })
    }

    fn parse_flow_mapping(&mut self) -> Result<Node> {
        let line = self.line();
        self.pos += 1; // '{'
        let mut entries = Vec::new();
        loop {
            self.skip_ignorable();
            if self.peek() == Some(b'}') {
                break;
            }
            entries.push(self.parse_flow_pair(line)?);
            self.skip_ignorable();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => break,
                _ => return self.parser_error(line, "did not find expected ',' or '}'"),
            }
        }
        self.pos += 1; // '}'
        Ok(Node { line, kind: Kind::Mapping(entries) })
    }

    fn scan_scalar(&mut self, flow: bool) -> Result<Node> {
        let line = self.line();
        let kind = match self.peek() {
            Some(b'"') => Kind::Scalar { value: self.scan_double_quoted()?, quoted: true },
            Some(b'\'') => Kind::Scalar { value: self.scan_single_quoted()?, quoted: true },
            _ => Kind::Scalar { value: self.scan_plain(flow), quoted: false },
        };
        Ok(Node { line, kind })
    }

    /// The white space after a word of a scalar, folded: blanks within a
    /// line stay, one line break is a space, and each further one a newline.
    fn scan_folded_space(&mut self) -> String {
        let start = self.pos;
        self.skip_blanks();
        let blanks = self.pos;
        let mut breaks = 0;
        while let Some(byte) = self.peek() {
            match byte {
                b'\r' if self.bytes.get(self.pos + 1) == Some(&b'\n') => {}
                _ if is_break(byte) => breaks += 1,
                _ if is_blank(byte) => {}
                _ => break,
            }
            self.pos += 1;
        }
        match breaks {
            0 => self.input[start..blanks].to_owned(),
            1 => " ".to_owned(),
            _ => "\n".repeat(breaks - 1),
        }
    }

    /// Go `yaml_parser_scan_plain_scalar`.
    fn scan_plain(&mut self, flow: bool) -> String {
        let mut value = String::new();
        let mut space = String::new();
        let mut end = self.pos;
        loop {
            if self.peek() == Some(b'#') && !value.is_empty()
                || self.at_document_indicator("---")
                || self.at_document_indicator("...")
            {
                break;
            }
            let start = self.pos;
            while let Some(byte) = self.peek() {
                if self.blank_at(0) || byte == b':' && self.blank_at(1) || flow && is_flow_indicator(byte) {
                    break;
                }
                self.pos += 1;
            }
            if self.pos == start {
                break;
            }
            value.push_str(&std::mem::take(&mut space));
            value.push_str(&self.input[start..self.pos]);
            end = self.pos;
            let line = self.line();
            space = self.scan_folded_space();
            let folded = self.line() != line;
            if self.at_end() || folded && !flow && self.column() as isize <= self.indent {
                break;
            }
        }
        self.pos = end;
        value
    }

    fn scan_single_quoted(&mut self) -> Result<String> {
        self.pos += 1; // the opening quote
        let mut value = String::new();
        loop {
            match self.peek() {
                None => return self.unended_scalar(),
                Some(b'\'') if self.bytes.get(self.pos + 1) == Some(&b'\'') => {
                    value.push('\'');
                    self.pos += 2;
                }
                Some(b'\'') => {
                    self.pos += 1;
                    return Ok(value);
                }
                Some(byte) if is_blank(byte) || is_break(byte) => value.push_str(&self.scan_folded_space()),
                Some(_) => value.push(self.next_char()),
            }
        }
    }

    fn scan_double_quoted(&mut self) -> Result<String> {
        self.pos += 1; // the opening quote
        let mut value = String::new();
        loop {
            match self.peek() {
                None => return self.unended_scalar(),
                Some(b'"') => {
                    self.pos += 1;
                    return Ok(value);
                }
                Some(b'\\') => {
                    self.pos += 1;
                    if self.peek().is_some_and(is_break) {
                        self.scan_folded_space();
                    } else {
                        value.push(self.scan_escape()?);
                    }
                }
                Some(byte) if is_blank(byte) || is_break(byte) => value.push_str(&self.scan_folded_space()),
                Some(_) => value.push(self.next_char()),
            }
        }
    }

    fn unended_scalar<T>(&self) -> Result<T> {
        self.scanner_error(self.line(), "found unexpected end of stream")
    }

    /// The character an escape sequence after `\` names.
    fn scan_escape(&mut self) -> Result<char> {
        if self.at_end() {
            return self.scanner_error(self.line(), "found unknown escape character");
        }
        let digits = match self.next_char() {
            '0' => return Ok('\0'),
            'a' => return Ok('\u{7}'),
            'b' => return Ok('\u{8}'),
            't' | '\t' => return Ok('\t'),
            'n' => return Ok('\n'),
            'v' => return Ok('\u{b}'),
            'f' => return Ok('\u{c}'),
            'r' => return Ok('\r'),
            'e' => return Ok('\u{1b}'),
            'N' => return Ok('\u{85}'),
            '_' => return Ok('\u{a0}'),
            'L' => return Ok('\u{2028}'),
            'P' => return Ok('\u{2029}'),
            same @ (' ' | '"' | '\'' | '\\') => return Ok(same),
            'x' => 2,
            'u' => 4,
            'U' => 8,
            _ => return self.scanner_error(self.line(), "found unknown escape character"),
        };
        let hex = self.input.get(self.pos..self.pos + digits);
        let Some(code) = hex.and_then(|hex| u32::from_str_radix(hex, 16).ok()) else {
            return self.scanner_error(self.line(), "did not find expected hexdecimal number");
        };
        let Some(character) = char::from_u32(code) else {
            return self.scanner_error(self.line(), "found invalid Unicode character escape code");
        };
        self.pos += digits;
        Ok(character)
    }

    /// Consumes one whole UTF-8 character, keeping `pos` on a char boundary.
    fn next_char(&mut self) -> char {
        let next = self.input[self.pos..]
            .chars()
            .next()
            .expect("caller checked for a remaining byte");
        self.pos += next.len_utf8();
        next
    }
}

#[cfg(test)]
mod tests {
    use super::{unmarshal_strict_string_int_map, unmarshal_strict_string_slice};

    /// What go-yaml v2.4.0 answered for each input of `testdata/yaml_go.tsv`
    /// (the input, then the `[]string` and the `map[string]int`), values and
    /// error text.
    #[test]
    fn constraints_decode_as_go_yaml_does() {
        let unquote = |text: &str| -> String { serde_json::from_str(text).expect("a quoted string") };
        let expected = |text: &str| match text.strip_prefix("ok ") {
            Some(value) => value.to_owned(),
            None => unquote(text),
        };
        let mut wrong = Vec::new();
        for line in include_str!("../testdata/yaml_go.tsv").lines() {
            let mut fields = line.split('\t');
            let input = unquote(fields.next().expect("the input"));
            let slice = unmarshal_strict_string_slice(input.as_bytes()).map_or_else(
                |error| error.to_string(),
                |items| format!("[{}]", items.iter().map(|item| format!("{item:?}")).collect::<Vec<_>>().join(" ")),
            );
            let map = unmarshal_strict_string_int_map(input.as_bytes()).map_or_else(
                |error| error.to_string(),
                |mut items| {
                    items.sort();
                    let items = items.iter().map(|(key, value)| format!("{key:?}:{value}"));
                    format!("[{}]", items.collect::<Vec<_>>().join(" "))
                },
            );
            for (got, go) in [(slice, fields.next()), (map, fields.next())] {
                let go = expected(go.expect("Go's answer"));
                if got != go {
                    wrong.push(format!("{input:?}\n  go:   {go:?}\n  rust: {got:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
