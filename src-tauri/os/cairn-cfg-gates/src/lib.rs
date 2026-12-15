//! The Rust source a crate compiles only on one operating system, found from
//! its module tree rather than kept by hand.
//!
//! A module, test or item whose `cfg` requires one OS builds on that platform
//! alone, so the Linux lanes that judge a branch never compile it. Two
//! consumers ask about it. Main's `macos-tests` lane runs the gated modules and
//! `#[test]` functions of `cairn-core` (`--os-gated macos:cairn-core`, expanded
//! by `scripts/lib/os-gated-tests.ts` through this crate's binary into a
//! nextest filterset). The orchestrator names a branch's changes that fall
//! inside a gated span, in the handoff notice and an agent's merge reply, so a
//! change no branch lane compiled is said to be one.
//!
//! The walk starts at a crate root and follows `mod` declarations the way rustc
//! resolves them: `name.rs` or `name/mod.rs` beside a mod-rs file (`lib.rs`,
//! `main.rs`, `mod.rs`, or one a `#[path]` named), under a directory named for
//! any other file, and a `#[path]` relative to the declaring file's directory.
//! Inline `mod name { ... }` blocks are walked in place, and an inner
//! `#![cfg(...)]` gates the module it opens. A gated module is one span; the
//! walk continues inside it only to learn which files it holds and whether it
//! holds tests. Items inside function bodies and macro invocations are not
//! examined, so a gate there is not found.
//!
//! A `cfg` requires an OS when it can be true only on that OS: the key-value
//! `target_os = "<os>"` (and, for Windows, the bare `windows` and
//! `target_family = "windows"`), an `all(...)` with any argument that requires
//! it, an `any(...)` whose every argument does. `not(...)` and `unix` never do.
//! So `any(target_os = "macos", all(test, target_os = "linux"))` is not
//! macOS-only, and that module's tests run on Linux.
//!
//! What this does not see: a type or alias that differs by platform used from
//! ungated code, `cfg_attr`, and gates written inside macros or function
//! bodies. An absent span is therefore not a claim that code is the same on
//! every platform.
//!
//! [`changes_touch_os`] answers a narrower question about one file's change,
//! for the merge queue's platform lanes: whether it edits code gated to an OS
//! (here `cfg_attr` counts), or adds, removes or edits a `cfg`, `cfg!` or
//! `cfg_attr` predicate that mentions the OS anywhere in the file, including
//! inside macros and function bodies.

use serde::{Deserialize, Serialize};

/// Where the walk reads a source file. `None` means the file does not exist;
/// paths are `/`-separated, relative or absolute as the root was given.
pub trait ReadSource {
    fn read(&self, path: &str) -> Option<String>;
}

impl<F: Fn(&str) -> Option<String>> ReadSource for F {
    fn read(&self, path: &str) -> Option<String> {
        self(path)
    }
}

/// Reads from the filesystem.
pub struct FsSource;

impl ReadSource for FsSource {
    fn read(&self, path: &str) -> Option<String> {
        std::fs::read_to_string(path).ok()
    }
}

/// What a gated span is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SpanKind {
    /// A gated module: selected whole, by test-path prefix.
    Module,
    /// A gated `#[test]` function, selected by its full name.
    Test,
    /// Any other gated item: a function, type, impl, `use` or constant, at
    /// module scope or inside an `impl` or `trait` block.
    Item,
}

/// One stretch of source that compiles only on `os`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GatedSpan {
    pub os: String,
    pub kind: SpanKind,
    /// The module path (`rebuilds::consumer`), a test's full name, or an
    /// item's module path and name.
    pub path: String,
    /// The file holding the declaration (the `mod` item, the inner
    /// `#![cfg]`, the `fn`).
    pub file: String,
    /// The declaration's own line: the item after its outer attributes, or an
    /// inner `#![cfg]`.
    pub line: u32,
    /// The span in `file`, attributes included.
    pub start_line: u32,
    pub end_line: u32,
    /// Whether a `#[test]` function lies inside it.
    pub contains_tests: bool,
    /// Files that lie wholly inside a gated module: the module's own file
    /// when it is declared `mod name;` or gated by an inner `#![cfg]`, and
    /// every file beneath it.
    pub files: Vec<String>,
}

impl GatedSpan {
    /// Whether the macOS test lane selects it: a gated module or test.
    pub fn selects_tests(&self) -> bool {
        matches!(self.kind, SpanKind::Module | SpanKind::Test)
    }

    /// Whether `line` of `file` lies inside this span.
    pub fn covers(&self, file: &str, line: u32) -> bool {
        self.files.iter().any(|whole| whole == file)
            || (self.file == file && (self.start_line..=self.end_line).contains(&line))
    }
}

// ---------------------------------------------------------------------------
// Tokens
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenKind {
    Ident,
    Str,
    Num,
    Punct,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokenKind,
    text: String,
    line: u32,
}

fn newlines(bytes: &[u8], from: usize, to: usize) -> u32 {
    bytes[from..to.min(bytes.len())]
        .iter()
        .filter(|byte| **byte == b'\n')
        .count() as u32
}

fn is_ident_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_ident_continue(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// `[bc]?r(#*)"` at `at`: the number of hashes and the opener's length.
fn raw_string_open(bytes: &[u8], at: usize) -> Option<(usize, usize)> {
    let mut k = at;
    if matches!(bytes.get(k), Some(b'b' | b'c')) {
        k += 1;
    }
    if bytes.get(k) != Some(&b'r') {
        return None;
    }
    k += 1;
    let hashes_start = k;
    while bytes.get(k) == Some(&b'#') {
        k += 1;
    }
    (bytes.get(k) == Some(&b'"')).then_some((k - hashes_start, k + 1 - at))
}

/// `[bc]?"` at `at`: the opener's length.
fn string_open(bytes: &[u8], at: usize) -> Option<usize> {
    let mut k = at;
    if matches!(bytes.get(k), Some(b'b' | b'c')) {
        k += 1;
    }
    (bytes.get(k) == Some(&b'"')).then_some(k + 1 - at)
}

/// A char or byte literal at `at` (`'a'`, `b'\n'`, `'\u{1F600}'`): its length.
/// A lifetime has no closing quote and is not one.
fn char_literal(src: &str, at: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let hex = |byte: Option<&u8>| byte.is_some_and(u8::is_ascii_hexdigit);
    let mut k = at;
    if bytes.get(k) == Some(&b'b') {
        k += 1;
    }
    if bytes.get(k) != Some(&b'\'') {
        return None;
    }
    k += 1;
    let any_char = |k: usize| -> Option<usize> {
        let ch = src.get(k..)?.chars().next()?;
        (ch != '\n').then_some(k + ch.len_utf8())
    };
    match bytes.get(k)? {
        b'\\' => {
            k += 1;
            k = match bytes.get(k)? {
                b'x' if hex(bytes.get(k + 1)) && hex(bytes.get(k + 2)) => k + 3,
                b'u' if bytes.get(k + 1) == Some(&b'{') => {
                    let mut j = k + 2;
                    while bytes
                        .get(j)
                        .is_some_and(|byte| byte.is_ascii_hexdigit() || *byte == b'_')
                    {
                        j += 1;
                    }
                    if j > k + 2 && bytes.get(j) == Some(&b'}') {
                        j + 1
                    } else {
                        k + 1
                    }
                }
                _ => any_char(k)?,
            };
        }
        b'\'' => return None,
        _ => k = any_char(k)?,
    }
    (bytes.get(k) == Some(&b'\'')).then_some(k + 1 - at)
}

/// Rust source as identifiers, string literals (their contents), numbers and
/// single punctuation characters; comments dropped.
fn tokenize(src: &str) -> Vec<Token> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut tokens = Vec::new();
    let mut i = 0;
    let mut line = 1u32;
    let push = |tokens: &mut Vec<Token>, kind, text: &str, line| {
        tokens.push(Token {
            kind,
            text: text.to_string(),
            line,
        })
    };
    while i < n {
        let Some(ch) = src[i..].chars().next() else {
            break;
        };
        if ch.is_whitespace() {
            line += u32::from(ch == '\n');
            i += ch.len_utf8();
            continue;
        }
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'/') {
            i = src[i..].find('\n').map_or(n, |eol| i + eol);
            continue;
        }
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let mut depth = 1;
            let mut k = i + 2;
            while k < n && depth > 0 {
                if bytes[k] == b'/' && bytes.get(k + 1) == Some(&b'*') {
                    depth += 1;
                    k += 2;
                } else if bytes[k] == b'*' && bytes.get(k + 1) == Some(&b'/') {
                    depth -= 1;
                    k += 2;
                } else {
                    k += 1;
                }
            }
            let k = k.min(n);
            line += newlines(bytes, i, k);
            i = k;
            continue;
        }
        let start_line = line;
        if let Some((hashes, open)) = raw_string_open(bytes, i) {
            let close = format!("\"{}", "#".repeat(hashes));
            let body = i + open;
            let end = src[body..].find(&close).map(|at| body + at);
            push(
                &mut tokens,
                TokenKind::Str,
                &src[body..end.unwrap_or(n)],
                start_line,
            );
            let to = end.map_or(n, |end| end + close.len());
            line += newlines(bytes, i, to);
            i = to;
            continue;
        }
        if let Some(open) = string_open(bytes, i) {
            let mut k = i + open;
            while k < n && bytes[k] != b'"' {
                k += if bytes[k] == b'\\' { 2 } else { 1 };
            }
            let k = k.min(n);
            let text = src.get(i + open..k).unwrap_or_default();
            push(&mut tokens, TokenKind::Str, text, start_line);
            let to = (k + 1).min(n);
            line += newlines(bytes, i, to);
            i = to;
            continue;
        }
        if let Some(len) = char_literal(src, i) {
            push(&mut tokens, TokenKind::Str, &src[i..i + len], start_line);
            i += len;
            continue;
        }
        let raw_ident = bytes[i] == b'r'
            && bytes.get(i + 1) == Some(&b'#')
            && bytes.get(i + 2).is_some_and(|byte| is_ident_start(*byte));
        if raw_ident || is_ident_start(bytes[i]) {
            let start = if raw_ident { i + 2 } else { i };
            let mut k = start + 1;
            while k < n && is_ident_continue(bytes[k]) {
                k += 1;
            }
            push(&mut tokens, TokenKind::Ident, &src[start..k], start_line);
            i = k;
            continue;
        }
        if bytes[i].is_ascii_digit() {
            let mut k = i + 1;
            while k < n && is_ident_continue(bytes[k]) {
                k += 1;
            }
            push(&mut tokens, TokenKind::Num, &src[i..k], start_line);
            i = k;
            continue;
        }
        let end = i + ch.len_utf8();
        push(&mut tokens, TokenKind::Punct, &src[i..end], start_line);
        i = end;
    }
    tokens
}

fn is_punct(tokens: &[Token], at: usize, text: &str) -> bool {
    tokens
        .get(at)
        .is_some_and(|token| token.kind == TokenKind::Punct && token.text == text)
}

fn is_ident(tokens: &[Token], at: usize) -> bool {
    tokens
        .get(at)
        .is_some_and(|token| token.kind == TokenKind::Ident)
}

fn is_ident_named(tokens: &[Token], at: usize, text: &str) -> bool {
    is_ident(tokens, at) && tokens[at].text == text
}

/// The index of the token closing the bracket opened at `open`, or the token
/// count when it never closes.
fn matching(tokens: &[Token], open: usize) -> usize {
    let opener = tokens[open].text.as_str();
    let closer = match opener {
        "{" => "}",
        "(" => ")",
        "[" => "]",
        _ => return tokens.len(),
    };
    let mut depth = 0usize;
    for (k, token) in tokens.iter().enumerate().skip(open) {
        if token.kind != TokenKind::Punct {
            continue;
        }
        if token.text == opener {
            depth += 1;
        } else if token.text == closer {
            depth -= 1;
            if depth == 0 {
                return k;
            }
        }
    }
    tokens.len()
}

// ---------------------------------------------------------------------------
// cfg predicates
// ---------------------------------------------------------------------------

enum Predicate {
    Atom(String),
    KeyValue(String, String),
    Call(String, Vec<Predicate>),
}

fn parse_predicate(tokens: &[Token], at: usize) -> (Option<Predicate>, usize) {
    if !is_ident(tokens, at) {
        return (None, at + 1);
    }
    let head = tokens[at].text.clone();
    if is_punct(tokens, at + 1, "=")
        && tokens
            .get(at + 2)
            .is_some_and(|token| token.kind == TokenKind::Str)
    {
        let value = tokens[at + 2].text.clone();
        return (Some(Predicate::KeyValue(head, value)), at + 3);
    }
    if is_punct(tokens, at + 1, "(") {
        let close = matching(tokens, at + 1);
        let mut args = Vec::new();
        let mut k = at + 2;
        while k < close {
            let (arg, next) = parse_predicate(tokens, k);
            args.extend(arg);
            k = next;
            while k < close && !is_punct(tokens, k, ",") {
                k += 1;
            }
            k += 1;
        }
        return (Some(Predicate::Call(head, args)), close + 1);
    }
    (Some(Predicate::Atom(head)), at + 1)
}

fn predicate_requires_os(predicate: &Predicate, os: &str) -> bool {
    match predicate {
        Predicate::KeyValue(key, value) => {
            (key == "target_os" && value == os)
                || (os == "windows" && key == "target_family" && value == "windows")
        }
        Predicate::Atom(name) => os == "windows" && name == "windows",
        Predicate::Call(name, args) if name == "all" => {
            args.iter().any(|arg| predicate_requires_os(arg, os))
        }
        Predicate::Call(name, args) if name == "any" => {
            !args.is_empty() && args.iter().all(|arg| predicate_requires_os(arg, os))
        }
        Predicate::Call(..) => false,
    }
}

/// Whether one attribute's tokens (the contents of `#[...]`) are a `cfg` that
/// holds only on `os`.
fn attribute_requires_os(attr: &[Token], os: &str) -> bool {
    if !is_ident_named(attr, 0, "cfg") || !is_punct(attr, 1, "(") {
        return false;
    }
    let (predicate, _) = parse_predicate(attr, 2);
    predicate.is_some_and(|predicate| predicate_requires_os(&predicate, os))
}

/// Whether a predicate names `os` in any polarity: `target_os = "<os>"`, or a
/// platform family (`windows`, `unix`, `target_family`), which divides every
/// OS. `not(windows)` mentions Windows as much as `windows` does.
fn predicate_mentions_os(predicate: &Predicate, os: &str) -> bool {
    match predicate {
        Predicate::KeyValue(key, value) => {
            (key == "target_os" && value == os)
                || key == "target_family"
                || (key == "target_vendor" && value == "apple" && os == "macos")
        }
        Predicate::Atom(name) => name == "windows" || name == "unix",
        Predicate::Call(_, args) => args.iter().any(|arg| predicate_mentions_os(arg, os)),
    }
}

/// Whether one attribute's tokens are a `cfg_attr` whose condition mentions
/// `os`.
fn cfg_attr_mentions_os(attr: &[Token], os: &str) -> bool {
    if !is_ident_named(attr, 0, "cfg_attr") || !is_punct(attr, 1, "(") {
        return false;
    }
    let (predicate, _) = parse_predicate(attr, 2);
    predicate.is_some_and(|predicate| predicate_mentions_os(&predicate, os))
}

/// Whether `cfg` source text (`target_os = "macos"`, `all(test, ...)`) holds
/// only on `os`.
pub fn cfg_requires_os(cfg: &str, os: &str) -> bool {
    attribute_requires_os(&tokenize(&format!("cfg({cfg})")), os)
}

/// `#[test]`, `#[tokio::test]`, `#[tokio::test(flavor = ...)]`: a path ending
/// in `test`.
fn is_test_attribute(attr: &[Token]) -> bool {
    let mut k = 0;
    let mut last = "";
    while is_ident(attr, k) {
        last = &attr[k].text;
        if is_punct(attr, k + 1, ":") && is_punct(attr, k + 2, ":") {
            k += 3;
        } else {
            k += 1;
            break;
        }
    }
    last == "test" && (k == attr.len() || is_punct(attr, k, "("))
}

fn path_attribute(attrs: &[Vec<Token>]) -> Option<String> {
    attrs.iter().find_map(|attr| {
        (is_ident_named(attr, 0, "path")
            && is_punct(attr, 1, "=")
            && attr
                .get(2)
                .is_some_and(|token| token.kind == TokenKind::Str))
        .then(|| attr[2].text.clone())
    })
}

// ---------------------------------------------------------------------------
// Paths (always `/`-separated)
// ---------------------------------------------------------------------------

/// `rel` joined onto `dir`, with `.` and `..` segments resolved.
fn join(dir: &str, rel: &str) -> String {
    let absolute = dir.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in dir.split('/').chain(rel.split('/')) {
        match part {
            "" | "." => {}
            ".." if parts.last().is_some_and(|last| *last != "..") => {
                parts.pop();
            }
            ".." if absolute => {}
            part => parts.push(part),
        }
    }
    let joined = parts.join("/");
    match (absolute, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_string(),
        (false, false) => joined,
    }
}

fn dirname(path: &str) -> String {
    match path.rsplit_once('/') {
        Some(("", _)) => "/".to_string(),
        Some((dir, _)) => dir.to_string(),
        None => ".".to_string(),
    }
}

fn basename(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

// ---------------------------------------------------------------------------
// Module walk
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct ModuleContext {
    path: Vec<String>,
    file: String,
    /// Where `mod name;` looks for `name.rs` and `name/mod.rs`.
    child_dir: String,
    /// Where a `#[path]` on a child is resolved from.
    path_attr_dir: String,
}

impl ModuleContext {
    fn joined(&self, name: Option<&str>) -> String {
        self.path
            .iter()
            .map(String::as_str)
            .chain(name)
            .collect::<Vec<_>>()
            .join("::")
    }
}

const ITEM_QUALIFIERS: &[&str] = &["const", "async", "unsafe", "extern", "default"];

/// Past one item that is neither `mod` nor examined further: to its `;` or
/// the end of its block.
fn skip_item(tokens: &[Token], at: usize) -> usize {
    let mut depth = 0i32;
    let mut k = at;
    while k < tokens.len() {
        let token = &tokens[k];
        if token.kind == TokenKind::Punct {
            match token.text.as_str() {
                "(" | "[" => depth += 1,
                ")" | "]" => depth -= 1,
                "{" if depth == 0 => {
                    let close = matching(tokens, k);
                    return if is_punct(tokens, close + 1, ";") {
                        close + 2
                    } else {
                        close + 1
                    };
                }
                ";" if depth == 0 => return k + 1,
                "}" if depth == 0 => return k,
                _ => {}
            }
        }
        k += 1;
    }
    tokens.len()
}

/// The `{` opening an `impl` or `trait` body that starts at `at`, if it has
/// one before the item ends.
fn block_open(tokens: &[Token], at: usize) -> Option<usize> {
    let mut depth = 0i32;
    for (k, token) in tokens.iter().enumerate().skip(at) {
        if token.kind != TokenKind::Punct {
            continue;
        }
        match token.text.as_str() {
            "(" | "[" => depth += 1,
            ")" | "]" => depth -= 1,
            "{" if depth == 0 => return Some(k),
            ";" | "}" if depth == 0 => return None,
            _ => {}
        }
    }
    None
}

/// The line of the last token of an item that ends before `next`.
fn last_line(tokens: &[Token], next: usize, fallback: u32) -> u32 {
    next.checked_sub(1)
        .and_then(|last| tokens.get(last))
        .map_or(fallback, |token| token.line)
}

/// The name an item declares, when its keyword names one.
fn item_name(tokens: &[Token], at: usize) -> Option<&str> {
    const NAMED: &[&str] = &[
        "fn", "struct", "enum", "const", "static", "type", "trait", "union",
    ];
    if !is_ident(tokens, at) || !NAMED.contains(&tokens[at].text.as_str()) {
        return None;
    }
    let at = if is_ident_named(tokens, at + 1, "mut") {
        at + 2
    } else {
        at + 1
    };
    is_ident(tokens, at).then(|| tokens[at].text.as_str())
}

struct Attributes {
    outer: Vec<Vec<Token>>,
    inner: Vec<Vec<Token>>,
    next: usize,
    /// The line of the last inner attribute, or of the first token.
    line: u32,
}

/// The attributes at `at` (outer `#[...]` or inner `#![...]`) and the index
/// past them.
fn read_attributes(tokens: &[Token], at: usize) -> Attributes {
    let mut attrs = Attributes {
        outer: Vec::new(),
        inner: Vec::new(),
        next: at,
        line: tokens.get(at).map_or(0, |token| token.line),
    };
    let mut k = at;
    while is_punct(tokens, k, "#") {
        let inner = is_punct(tokens, k + 1, "!");
        let open = if inner { k + 2 } else { k + 1 };
        if !is_punct(tokens, open, "[") {
            break;
        }
        let close = matching(tokens, open);
        let body = tokens[open + 1..close.min(tokens.len())].to_vec();
        if inner {
            attrs.line = tokens[k].line;
            attrs.inner.push(body);
        } else {
            attrs.outer.push(body);
        }
        k = close + 1;
    }
    attrs.next = k;
    attrs
}

struct GatedWalk<'a> {
    os: &'a str,
    read: &'a dyn ReadSource,
    found: Vec<GatedSpan>,
    /// Whether `mod name;` is followed into its file.
    follow_modules: bool,
    /// Whether an item whose `cfg_attr` condition mentions the OS is a span.
    cfg_attr: bool,
}

impl GatedWalk<'_> {
    fn requires_os(&self, attrs: &[Vec<Token>]) -> bool {
        attrs.iter().any(|attr| {
            attribute_requires_os(attr, self.os)
                || (self.cfg_attr && cfg_attr_mentions_os(attr, self.os))
        })
    }

    fn span(&mut self, kind: SpanKind, path: String, file: &str, lines: (u32, u32, u32)) -> usize {
        let (line, start_line, end_line) = lines;
        self.found.push(GatedSpan {
            os: self.os.to_string(),
            kind,
            path,
            file: file.to_string(),
            line,
            start_line,
            end_line,
            contains_tests: kind == SpanKind::Test,
            files: Vec::new(),
        });
        self.found.len() - 1
    }

    /// Walk one file. `inside` is the gated span the file lies in, if any.
    fn file(
        &mut self,
        file: &str,
        source: &str,
        ctx: &ModuleContext,
        inside: Option<usize>,
    ) -> Result<(), String> {
        if let Some(span) = inside {
            self.found[span].files.push(file.to_string());
        }
        let tokens = tokenize(source);
        self.body(&tokens, 0, ctx, false, inside)?;
        Ok(())
    }

    /// Walk one module body from `at`; returns the index past its closing
    /// brace (or the end of the file).
    fn body(
        &mut self,
        tokens: &[Token],
        at: usize,
        ctx: &ModuleContext,
        inline: bool,
        mut inside: Option<usize>,
    ) -> Result<usize, String> {
        let mut k = at;
        while k < tokens.len() {
            if is_punct(tokens, k, "}") {
                return Ok(k + 1);
            }
            let start_line = tokens[k].line;
            let attrs = read_attributes(tokens, k);
            if inside.is_none() && self.requires_os(&attrs.inner) {
                let end_line = if inline {
                    let close = close_of_block(tokens, attrs.next);
                    last_line(tokens, close, attrs.line)
                } else {
                    tokens.last().map_or(attrs.line, |token| token.line)
                };
                let span = self.span(
                    SpanKind::Module,
                    ctx.joined(None),
                    &ctx.file,
                    (attrs.line, attrs.line, end_line),
                );
                if !inline {
                    self.found[span].files.push(ctx.file.clone());
                }
                inside = Some(span);
            }
            if let Some(span) = inside {
                if attrs.outer.iter().any(|attr| is_test_attribute(attr)) {
                    self.found[span].contains_tests = true;
                }
            }
            k = attrs.next;
            if k >= tokens.len() {
                break;
            }
            if is_punct(tokens, k, "}") {
                return Ok(k + 1);
            }
            let item_line = tokens[k].line;
            let mut j = k;
            if is_ident_named(tokens, j, "pub") {
                j += 1;
                if is_punct(tokens, j, "(") {
                    j = matching(tokens, j) + 1;
                }
            }
            while is_ident(tokens, j) && ITEM_QUALIFIERS.contains(&tokens[j].text.as_str()) {
                j += 1;
                if tokens
                    .get(j)
                    .is_some_and(|token| token.kind == TokenKind::Str)
                {
                    j += 1;
                }
            }
            let gated = inside.is_none() && self.requires_os(&attrs.outer);
            if is_ident_named(tokens, j, "mod") && is_ident(tokens, j + 1) {
                k = self.module(
                    tokens,
                    j,
                    ctx,
                    &attrs.outer,
                    gated,
                    (item_line, start_line),
                    inside,
                )?;
                continue;
            }
            let next = skip_item(tokens, k);
            let next = if next > k { next } else { k + 1 };
            if gated {
                let lines = (item_line, start_line, last_line(tokens, next, item_line));
                let name = item_name(tokens, j);
                let test = is_ident_named(tokens, j, "fn")
                    && name.is_some()
                    && attrs.outer.iter().any(|attr| is_test_attribute(attr));
                let kind = if test { SpanKind::Test } else { SpanKind::Item };
                self.span(kind, ctx.joined(name), &ctx.file, lines);
            } else if inside.is_none()
                && (is_ident_named(tokens, j, "impl") || is_ident_named(tokens, j, "trait"))
            {
                if let Some(open) = block_open(tokens, j) {
                    self.associated(tokens, open + 1, matching(tokens, open), ctx);
                }
            }
            k = next;
        }
        Ok(tokens.len())
    }

    /// The gated items of an `impl` or `trait` body between `from` and the
    /// `}` at `close`.
    fn associated(&mut self, tokens: &[Token], from: usize, close: usize, ctx: &ModuleContext) {
        let mut k = from;
        while k < close {
            let start_line = tokens[k].line;
            let attrs = read_attributes(tokens, k);
            k = attrs.next;
            if k >= close {
                break;
            }
            let item_line = tokens[k].line;
            let mut j = k;
            if is_ident_named(tokens, j, "pub") {
                j += 1;
                if is_punct(tokens, j, "(") {
                    j = matching(tokens, j) + 1;
                }
            }
            while is_ident(tokens, j) && ITEM_QUALIFIERS.contains(&tokens[j].text.as_str()) {
                j += 1;
            }
            let next = skip_item(tokens, k);
            let next = if next > k { next } else { k + 1 };
            if self.requires_os(&attrs.outer) {
                let lines = (item_line, start_line, last_line(tokens, next, item_line));
                let name = item_name(tokens, j);
                self.span(SpanKind::Item, ctx.joined(name), &ctx.file, lines);
            }
            k = next;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn module(
        &mut self,
        tokens: &[Token],
        at: usize,
        ctx: &ModuleContext,
        attrs: &[Vec<Token>],
        gated: bool,
        (line, start_line): (u32, u32),
        inside: Option<usize>,
    ) -> Result<usize, String> {
        let name = tokens[at + 1].text.clone();
        let mut module_path = ctx.path.clone();
        module_path.push(name.clone());
        let is_inline = is_punct(tokens, at + 2, "{");
        let end = if is_inline {
            matching(tokens, at + 2)
        } else {
            at + 2
        };
        let inside = if gated {
            let end_line = last_line(tokens, end + 1, line);
            Some(self.span(
                SpanKind::Module,
                module_path.join("::"),
                &ctx.file,
                (line, start_line, end_line),
            ))
        } else {
            inside
        };
        let explicit = path_attribute(attrs);
        if is_inline {
            let dir = join(&ctx.child_dir, &name);
            let child_dir = explicit
                .as_deref()
                .map_or(dir, |explicit| join(&ctx.path_attr_dir, explicit));
            let inner = ModuleContext {
                path: module_path,
                file: ctx.file.clone(),
                child_dir: child_dir.clone(),
                path_attr_dir: child_dir,
            };
            self.body(tokens, at + 3, &inner, true, inside)?;
            return Ok(end + 1);
        }
        if !self.follow_modules {
            return Ok(at + 3);
        }
        let candidates = match &explicit {
            Some(explicit) => vec![join(&ctx.path_attr_dir, explicit)],
            None => vec![
                join(&ctx.child_dir, &format!("{name}.rs")),
                join(&join(&ctx.child_dir, &name), "mod.rs"),
            ],
        };
        let found = candidates
            .iter()
            .find_map(|candidate| Some((candidate.clone(), self.read.read(candidate)?)));
        let Some((file, source)) = found else {
            // A module cfg'd to another configuration may name a file this
            // tree lacks, and one inside a gated module is never compiled
            // here; an unconditional one names a file rustc would fail to find.
            if inside.is_some() || attrs.iter().any(|attr| is_ident_named(attr, 0, "cfg")) {
                return Ok(at + 3);
            }
            return Err(format!(
                "{}:{line}: `mod {name};` names none of {}",
                ctx.file,
                candidates.join(", ")
            ));
        };
        let mod_rs = explicit.is_some() || basename(&file) == "mod.rs";
        let dir = if mod_rs {
            dirname(&file)
        } else {
            join(&dirname(&file), &name)
        };
        let child = ModuleContext {
            path: module_path,
            file: file.clone(),
            child_dir: dir,
            path_attr_dir: dirname(&file),
        };
        self.file(&file, &source, &child, inside)?;
        Ok(at + 3)
    }
}

/// The `}` closing a block whose contents start at `at`.
fn close_of_block(tokens: &[Token], at: usize) -> usize {
    let mut depth = 1usize;
    for (k, token) in tokens.iter().enumerate().skip(at) {
        if token.kind != TokenKind::Punct {
            continue;
        }
        if token.text == "{" {
            depth += 1;
        } else if token.text == "}" {
            depth -= 1;
            if depth == 0 {
                return k + 1;
            }
        }
    }
    tokens.len()
}

/// Every span of the crate rooted at `root` whose `cfg` requires `os`, in
/// declaration order. `root` is a crate root (`src/lib.rs`, `src/main.rs`, a
/// `tests/*.rs` file); a `\`-separated path is read as `/`-separated.
///
/// An unreadable root, or an unconditional `mod name;` whose file is missing,
/// is an error naming it.
pub fn gated_spans(root: &str, os: &str, read: &dyn ReadSource) -> Result<Vec<GatedSpan>, String> {
    let root = root.replace('\\', "/");
    let source = read
        .read(&root)
        .ok_or_else(|| format!("{root} could not be read"))?;
    let dir = dirname(&root);
    let mut walk = GatedWalk {
        os,
        read,
        found: Vec::new(),
        follow_modules: true,
        cfg_attr: false,
    };
    let ctx = ModuleContext {
        path: Vec::new(),
        file: root.clone(),
        child_dir: dir.clone(),
        path_attr_dir: dir,
    };
    walk.file(&root, &source, &ctx, None)?;
    Ok(walk.found)
}

// ---------------------------------------------------------------------------
// One file's change
// ---------------------------------------------------------------------------

/// A middle region larger than this many line pairs is not diffed line by
/// line; every line in it counts as changed.
const DIFF_CELL_LIMIT: usize = 4_000_000;

/// The 1-based lines of `old` and of `new` that a line diff does not match.
fn changed_lines(old: &str, new: &str) -> (Vec<u32>, Vec<u32>) {
    let a: Vec<&str> = old.lines().collect();
    let b: Vec<&str> = new.lines().collect();
    let prefix = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let suffix = a[prefix..]
        .iter()
        .rev()
        .zip(b[prefix..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let (a_mid, b_mid) = (&a[prefix..a.len() - suffix], &b[prefix..b.len() - suffix]);
    let line = |index: usize| (prefix + index + 1) as u32;
    let (n, m) = (a_mid.len(), b_mid.len());
    if n.saturating_mul(m) > DIFF_CELL_LIMIT {
        return ((0..n).map(line).collect(), (0..m).map(line).collect());
    }
    // Longest common subsequence, filled from the end so the walk runs forward.
    let width = m + 1;
    let mut table = vec![0u32; (n + 1) * width];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            table[i * width + j] = if a_mid[i] == b_mid[j] {
                table[(i + 1) * width + j + 1] + 1
            } else {
                table[(i + 1) * width + j].max(table[i * width + j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    let (mut old_changed, mut new_changed) = (Vec::new(), Vec::new());
    while i < n && j < m {
        if a_mid[i] == b_mid[j] {
            i += 1;
            j += 1;
        } else if table[(i + 1) * width + j] >= table[i * width + j + 1] {
            old_changed.push(line(i));
            i += 1;
        } else {
            new_changed.push(line(j));
            j += 1;
        }
    }
    old_changed.extend((i..n).map(line));
    new_changed.extend((j..m).map(line));
    (old_changed, new_changed)
}

/// Every bracket closes, in order. The tokenizer reads anything, so this is
/// what an unreadable file looks like to it.
fn balanced(tokens: &[Token]) -> Result<(), String> {
    let mut open: Vec<(&str, u32)> = Vec::new();
    for token in tokens.iter().filter(|token| token.kind == TokenKind::Punct) {
        let closes = match token.text.as_str() {
            "(" | "[" | "{" => {
                open.push((token.text.as_str(), token.line));
                continue;
            }
            ")" => "(",
            "]" => "[",
            "}" => "{",
            _ => continue,
        };
        match open.pop() {
            Some((opener, _)) if opener == closes => {}
            _ => {
                return Err(format!(
                    "line {}: `{}` closes nothing it opened",
                    token.line, token.text
                ))
            }
        }
    }
    match open.last() {
        Some((opener, line)) => Err(format!("line {line}: `{opener}` never closes")),
        None => Ok(()),
    }
}

/// The line ranges of every `cfg(..)`, `cfg!(..)` and `cfg_attr(..)` in
/// `tokens` whose condition mentions `os`, wherever it is written.
fn predicates_mentioning(tokens: &[Token], os: &str) -> Vec<(u32, u32)> {
    let mut ranges = Vec::new();
    for k in 0..tokens.len() {
        let open = if is_ident_named(tokens, k, "cfg") || is_ident_named(tokens, k, "cfg_attr") {
            if is_punct(tokens, k + 1, "(") {
                k + 1
            } else if is_ident_named(tokens, k, "cfg")
                && is_punct(tokens, k + 1, "!")
                && is_punct(tokens, k + 2, "(")
            {
                k + 2
            } else {
                continue;
            }
        } else {
            continue;
        };
        let (predicate, _) = parse_predicate(tokens, open + 1);
        if predicate.is_some_and(|predicate| predicate_mentions_os(&predicate, os)) {
            let close = matching(tokens, open).min(tokens.len() - 1);
            ranges.push((tokens[k].line, tokens[close].line));
        }
    }
    ranges
}

/// Whether one side of a change touches code that differs on `os`: a changed
/// line inside a span gated to it, or inside a `cfg` predicate mentioning it.
fn side_touches_os(source: &str, changed: &[u32], os: &str) -> Result<bool, String> {
    let tokens = tokenize(source);
    balanced(&tokens)?;
    if changed.is_empty() {
        return Ok(false);
    }
    let hit = |start: u32, end: u32| changed.iter().any(|line| (start..=end).contains(line));
    if predicates_mentioning(&tokens, os)
        .iter()
        .any(|(start, end)| hit(*start, *end))
    {
        return Ok(true);
    }
    const FILE: &str = "changed.rs";
    let mut walk = GatedWalk {
        os,
        read: &|_: &str| -> Option<String> { None },
        found: Vec::new(),
        follow_modules: false,
        cfg_attr: true,
    };
    let ctx = ModuleContext {
        path: Vec::new(),
        file: FILE.to_string(),
        child_dir: ".".to_string(),
        path_attr_dir: ".".to_string(),
    };
    walk.body(&tokens, 0, &ctx, false, None)?;
    Ok(walk
        .found
        .iter()
        .any(|span| changed.iter().any(|line| span.covers(FILE, *line))))
}

/// Whether changing one Rust file from `old` to `new` (`None` where the file
/// is absent) touches code that compiles differently on `os`, on either side:
/// a changed line inside an item, module or test gated to `os` by `cfg` or
/// conditioned on it by `cfg_attr`, or inside any `cfg`, `cfg!` or `cfg_attr`
/// predicate that mentions `os` in any polarity (so removing a gate counts),
/// including one written in a function body or a macro.
///
/// Only this file is read: a file gated whole by its parent's `mod`
/// declaration is not seen here. A side whose brackets do not balance is an
/// error, which a caller deciding whether to run a platform's lane reads as
/// yes.
pub fn changes_touch_os(old: Option<&str>, new: Option<&str>, os: &str) -> Result<bool, String> {
    if old == new {
        return Ok(false);
    }
    let (old_changed, new_changed) =
        changed_lines(old.unwrap_or_default(), new.unwrap_or_default());
    for (side, changed) in [(old, old_changed), (new, new_changed)] {
        if let Some(source) = side {
            if side_touches_os(source, &changed, os)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// The nextest filterset selecting the test-bearing spans of `spans`: each
/// gated module's tests by prefix, each gated test by name. Empty when none
/// selects tests.
pub fn nextest_filterset(spans: &[GatedSpan]) -> String {
    spans
        .iter()
        .filter(|span| span.selects_tests())
        .map(|span| match span.kind {
            SpanKind::Module => format!("test(/^{}::/)", span.path),
            _ => format!("test(={})", span.path),
        })
        .collect::<Vec<_>>()
        .join(" | ")
}

#[cfg(test)]
mod tests;
