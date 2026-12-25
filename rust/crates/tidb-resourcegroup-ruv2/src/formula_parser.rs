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

//! The part of Go's `go/parser.ParseExpr` the RU formulas use: Go's tokens,
//! operator precedence and automatic semicolons. What Go parses and the
//! formulas refuse is told apart from a syntax error for operators, literals,
//! calls, selectors and indexes; Go's other expression forms (types, function
//! and composite literals, slices, assertions) are syntax errors here, and
//! both are refused.

/// Go `ast.Expr`.
#[derive(Debug)]
pub(crate) enum Expr<'a> {
    /// Go `*ast.ParenExpr`.
    Paren(Box<Expr<'a>>),
    /// Go `*ast.BasicLit` of kind `INT` or `FLOAT`.
    Number(&'a str),
    /// Go `*ast.BasicLit` of another kind.
    OtherLiteral,
    /// Go `*ast.Ident`.
    Ident(&'a str),
    /// Go `*ast.UnaryExpr`.
    Unary(UnaryOp, Box<Expr<'a>>),
    /// Go `*ast.BinaryExpr`.
    Binary(BinaryOp, Box<(Expr<'a>, Expr<'a>)>),
    /// Any other expression.
    Other,
}

/// The unary operators the formulas tell apart.
#[derive(Clone, Copy, Debug)]
pub(crate) enum UnaryOp {
    Add,
    Sub,
    Other,
}

/// The binary operators the formulas tell apart.
#[derive(Clone, Copy, Debug)]
pub(crate) enum BinaryOp {
    Add,
    Sub,
    Mul,
    Other,
}

/// Why [`parse_expr`] refused its text.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ParseError {
    /// Not a Go expression.
    Syntax,
    /// Nested beyond [`MAX_NESTING`].
    TooDeep,
}

/// Go's parser takes any nesting a formula's size allows, and the compiler
/// then refuses one of 128 levels; the parser stops well above that, before
/// its own stack becomes a concern.
const MAX_NESTING: usize = 1000;

/// Go `parser.ParseExpr`.
pub(crate) fn parse_expr(text: &str) -> Result<Expr<'_>, ParseError> {
    let mut parser = Parser { rest: text, token: Token::End, insert_semicolon: false, nesting: 0 };
    parser.next()?;
    let expression = parser.binary_expr(1)?;
    if parser.token == Token::Newline {
        parser.next()?;
    }
    if parser.token == Token::End {
        Ok(expression)
    } else {
        Err(ParseError::Syntax)
    }
}

/// Go `token.Token` with its literal.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Token<'a> {
    End,
    /// The semicolon Go inserts at a line's end.
    Newline,
    Ident(&'a str),
    Number(&'a str),
    OtherLiteral,
    /// An operator or a delimiter.
    Symbol(&'a str),
}

struct Parser<'a> {
    rest: &'a str,
    token: Token<'a>,
    insert_semicolon: bool,
    nesting: usize,
}

/// Go's operators and delimiters, longest first.
const SYMBOLS: [&str; 47] = [
    "<<=", ">>=", "&^=", "...", "&^", "<<", ">>", "&&", "||", "<-", "++", "--", "==", "!=", "<=", ">=", ":=", "+=",
    "-=", "*=", "/=", "%=", "&=", "|=", "^=", "+", "-", "*", "/", "%", "&", "|", "^", "<", ">", "=", "!", "(", ")",
    "[", "]", "{", "}", ",", ".", ":", "~",
];

const KEYWORDS: [&str; 25] = [
    "break", "case", "chan", "const", "continue", "default", "defer", "else", "fallthrough", "for", "func", "go",
    "goto", "if", "import", "interface", "map", "package", "range", "return", "select", "struct", "switch", "type",
    "var",
];

/// Go `token.Token.Precedence`; 0 for what is not a binary operator.
fn precedence(token: Token<'_>) -> u8 {
    let Token::Symbol(symbol) = token else { return 0 };
    match symbol {
        "||" => 1,
        "&&" => 2,
        "==" | "!=" | "<" | "<=" | ">" | ">=" => 3,
        "+" | "-" | "|" | "^" => 4,
        "*" | "/" | "%" | "<<" | ">>" | "&" | "&^" => 5,
        _ => 0,
    }
}

impl<'a> Parser<'a> {
    /// Takes `length` bytes of the text.
    fn take(&mut self, length: usize) -> &'a str {
        let (taken, rest) = self.rest.split_at(length);
        self.rest = rest;
        taken
    }

    /// Go `Scanner.Scan`.
    fn next(&mut self) -> Result<(), ParseError> {
        let blanks: &[char] = if self.insert_semicolon { &[' ', '\t', '\r'] } else { &[' ', '\t', '\r', '\n'] };
        self.rest = self.rest.trim_start_matches(blanks);
        let Some(first) = self.rest.chars().next() else {
            self.token = if std::mem::take(&mut self.insert_semicolon) { Token::Newline } else { Token::End };
            return Ok(());
        };
        self.token = match first {
            '\n' => {
                self.take(1);
                Token::Newline
            }
            '0'..='9' => self.number()?,
            '.' if self.rest[1..].starts_with(|next: char| next.is_ascii_digit()) => self.number()?,
            '"' | '\'' | '`' => self.quoted(first)?,
            '_' => self.identifier()?,
            letter if letter.is_alphabetic() => self.identifier()?,
            _ => {
                let symbol = SYMBOLS.iter().find(|symbol| self.rest.starts_with(**symbol)).ok_or(ParseError::Syntax)?;
                Token::Symbol(self.take(symbol.len()))
            }
        };
        self.insert_semicolon = matches!(
            self.token,
            Token::Ident(_) | Token::Number(_) | Token::OtherLiteral | Token::Symbol(")" | "]" | "}" | "++" | "--")
        );
        Ok(())
    }

    fn identifier(&mut self) -> Result<Token<'a>, ParseError> {
        let end = self.rest.find(|c: char| c != '_' && !c.is_alphanumeric()).unwrap_or(self.rest.len());
        let name = self.take(end);
        if KEYWORDS.contains(&name) {
            return Err(ParseError::Syntax);
        }
        Ok(Token::Ident(name))
    }

    /// Go `scanString`, `scanRawString` and `scanRune`.
    fn quoted(&mut self, quote: char) -> Result<Token<'a>, ParseError> {
        let mut escaped = false;
        let mut length = 0;
        for (index, c) in self.rest.char_indices().skip(1) {
            if c == '\n' && quote != '`' {
                break;
            }
            if escaped {
                escaped = false;
            } else if c == '\\' && quote != '`' {
                escaped = true;
            } else if c == quote {
                if quote == '\'' && length != 1 && !self.rest[1..].starts_with('\\') {
                    break;
                }
                self.take(index + 1);
                return Ok(Token::OtherLiteral);
            }
            length += 1;
        }
        Err(ParseError::Syntax)
    }

    /// Go `Scanner.scanNumber`.
    fn number(&mut self) -> Result<Token<'a>, ParseError> {
        let bytes = self.rest.as_bytes();
        let mut end = 0;
        // Go `Scanner.digits`: whether it saw a digit.
        let digits = |end: &mut usize, hex: bool| {
            let start = *end;
            while bytes.get(*end).is_some_and(|c| *c == b'_' || c.is_ascii_digit() || hex && c.is_ascii_hexdigit()) {
                *end += 1;
            }
            bytes[start..*end].iter().any(|c| *c != b'_')
        };
        let (mut base, mut any_digit, mut float) = (10, false, false);
        if bytes[0] == b'0' {
            base = match bytes.get(1).map(u8::to_ascii_lowercase) {
                Some(b'x') => 16,
                Some(b'o') => 8,
                Some(b'b') => 2,
                _ => 10,
            };
            if base != 10 {
                end = 2;
            }
        }
        if bytes[end..].first() != Some(&b'.') {
            any_digit = digits(&mut end, base == 16);
        }
        let integer = &bytes[..end];
        if bytes.get(end) == Some(&b'.') {
            if matches!(base, 2 | 8) {
                return Err(ParseError::Syntax);
            }
            float = true;
            end += 1;
            any_digit |= digits(&mut end, base == 16);
        }
        let mut valid = any_digit;
        match bytes.get(end).map(u8::to_ascii_lowercase) {
            Some(exponent @ (b'e' | b'p')) => {
                valid &= if exponent == b'e' { base == 10 } else { base == 16 };
                float = true;
                end += 1;
                if matches!(bytes.get(end), Some(b'+' | b'-')) {
                    end += 1;
                }
                valid &= digits(&mut end, false);
            }
            _ => valid &= !(base == 16 && float),
        }
        let imaginary = bytes.get(end) == Some(&b'i');
        if !float && !imaginary {
            // A digit beyond the base; a leading 0 makes a decimal octal.
            let digit_base = if base == 10 && integer[0] == b'0' { 8 } else { base };
            let start = if base == 10 { 0 } else { 2 };
            valid &= integer[start..].iter().all(|c| *c == b'_' || char::from(*c).is_digit(digit_base));
        }
        valid &= separators_are_between_digits(&bytes[..end], base);
        if !valid {
            return Err(ParseError::Syntax);
        }
        let literal = self.take(end);
        Ok(if imaginary {
            self.take(1);
            Token::OtherLiteral
        } else {
            Token::Number(literal)
        })
    }

    fn eat(&mut self, symbol: &str) -> Result<bool, ParseError> {
        let found = self.token == Token::Symbol(symbol);
        if found {
            self.next()?;
        }
        Ok(found)
    }

    fn expect(&mut self, symbol: &str) -> Result<(), ParseError> {
        if self.eat(symbol)? {
            Ok(())
        } else {
            Err(ParseError::Syntax)
        }
    }

    /// Go `parser.parseBinaryExpr`.
    fn binary_expr(&mut self, lowest: u8) -> Result<Expr<'a>, ParseError> {
        let mut left = self.unary_expr()?;
        loop {
            let level = precedence(self.token);
            if level < lowest || level == 0 {
                return Ok(left);
            }
            let op = match self.token {
                Token::Symbol("+") => BinaryOp::Add,
                Token::Symbol("-") => BinaryOp::Sub,
                Token::Symbol("*") => BinaryOp::Mul,
                _ => BinaryOp::Other,
            };
            self.next()?;
            let right = self.binary_expr(level + 1)?;
            left = Expr::Binary(op, Box::new((left, right)));
        }
    }

    /// Go `parser.parseUnaryExpr`.
    fn unary_expr(&mut self) -> Result<Expr<'a>, ParseError> {
        self.nesting += 1;
        if self.nesting > MAX_NESTING {
            return Err(ParseError::TooDeep);
        }
        let expression = match self.token {
            Token::Symbol(symbol @ ("+" | "-" | "!" | "^" | "&" | "~" | "<-" | "*")) => {
                self.next()?;
                let operand = self.unary_expr()?;
                match symbol {
                    "+" => Expr::Unary(UnaryOp::Add, Box::new(operand)),
                    "-" => Expr::Unary(UnaryOp::Sub, Box::new(operand)),
                    // Go `*ast.StarExpr`.
                    "*" => Expr::Other,
                    _ => Expr::Unary(UnaryOp::Other, Box::new(operand)),
                }
            }
            _ => self.primary_expr()?,
        };
        self.nesting -= 1;
        Ok(expression)
    }

    /// Go `parser.parsePrimaryExpr`.
    fn primary_expr(&mut self) -> Result<Expr<'a>, ParseError> {
        let mut expression = match self.token {
            Token::Ident(name) => Expr::Ident(name),
            Token::Number(literal) => Expr::Number(literal),
            Token::OtherLiteral => Expr::OtherLiteral,
            Token::Symbol("(") => {
                self.next()?;
                let inner = self.binary_expr(1)?;
                if self.token != Token::Symbol(")") {
                    return Err(ParseError::Syntax);
                }
                Expr::Paren(Box::new(inner))
            }
            _ => return Err(ParseError::Syntax),
        };
        self.next()?;
        loop {
            if self.eat("(")? {
                self.expr_list(")")?;
            } else if self.eat("[")? {
                if self.token == Token::Symbol("]") {
                    return Err(ParseError::Syntax);
                }
                self.expr_list("]")?;
            } else if self.eat(".")? {
                if !matches!(self.token, Token::Ident(_)) {
                    return Err(ParseError::Syntax);
                }
                self.next()?;
            } else {
                return Ok(expression);
            }
            expression = Expr::Other;
        }
    }

    /// Expressions separated by commas, up to `close`.
    fn expr_list(&mut self, close: &str) -> Result<(), ParseError> {
        while self.token != Token::Symbol(close) {
            self.binary_expr(1)?;
            if !self.eat(",")? {
                break;
            }
        }
        self.expect(close)
    }
}

/// Go `invalidSep`: each `_` separates digits, or a base prefix and a digit.
fn separators_are_between_digits(literal: &[u8], base: u32) -> bool {
    let is_digit = |c: Option<&u8>| c.is_some_and(|c| c.is_ascii_digit() || base == 16 && c.is_ascii_hexdigit());
    literal.iter().enumerate().filter(|(_, c)| **c == b'_').all(|(index, _)| {
        let after_prefix = base != 10 && index == 2;
        (after_prefix || index > 0 && is_digit(literal.get(index - 1))) && is_digit(literal.get(index + 1))
    })
}
