#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Syntax {
    Neutral,
    Rust,
    Script,
    Python,
    Toml,
    Ruby,
    Shell,
    Yaml,
}

impl Syntax {
    pub fn for_path(path: &str) -> Self {
        match cairn_domain::detect_language(path).as_deref() {
            Some("rust") => Self::Rust,
            Some("javascript" | "jsx" | "typescript" | "tsx") => Self::Script,
            Some("python") => Self::Python,
            Some("toml") => Self::Toml,
            Some("ruby") => Self::Ruby,
            Some("bash") => Self::Shell,
            Some("yaml") => Self::Yaml,
            _ => Self::Neutral,
        }
    }

    pub(super) fn balanced_closer(
        self,
        text: &str,
        start: usize,
        opener: u8,
        closer: u8,
    ) -> Option<usize> {
        let bytes = text.as_bytes();
        let mut depth = 1usize;
        let mut i = start;
        while i < bytes.len() {
            if let Some(end) = self.opaque_end(text, i) {
                i = end;
                continue;
            }
            if bytes[i] == opener {
                depth += 1;
            } else if bytes[i] == closer {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            i += 1;
        }
        None
    }

    fn opaque_end(self, text: &str, i: usize) -> Option<usize> {
        let bytes = text.as_bytes();
        match bytes[i] {
            b'/' if self.has_slash_comments() => match bytes.get(i + 1) {
                Some(b'/') => Some(line_end(bytes, i)),
                Some(b'*') => Some(block_comment_end(bytes, i, self == Self::Rust)),
                _ => None,
            },
            b'#' if self.hash_opens_comment(bytes, i) => Some(line_end(bytes, i)),
            b'\\' if self == Self::Shell => Some((i + 2).min(bytes.len())),
            b'/' if self == Self::Ruby => ruby_regex_end(bytes, i),
            quote if self.interpolates_in(quote) => Some(self.interpolated_end(text, i)),
            b'r' if self == Self::Rust => raw_string_end(bytes, i),
            b'\'' if self == Self::Rust => char_literal_end(text, i),
            quote @ (b'"' | b'\'') => self.string_end(bytes, i, quote),
            _ => None,
        }
    }

    fn interpolates_in(self, quote: u8) -> bool {
        match self {
            Self::Script => quote == b'`',
            Self::Ruby => matches!(quote, b'"' | b'`'),
            _ => false,
        }
    }

    fn has_slash_comments(self) -> bool {
        matches!(self, Self::Neutral | Self::Rust | Self::Script)
    }

    fn hash_opens_comment(self, bytes: &[u8], i: usize) -> bool {
        let previous = i.checked_sub(1).map(|at| bytes[at]);
        let after_space = previous.is_none_or(|byte| byte.is_ascii_whitespace());
        match self {
            Self::Neutral | Self::Rust | Self::Script => false,
            Self::Python | Self::Toml | Self::Ruby => true,
            Self::Shell => {
                after_space || matches!(previous, Some(b';' | b'&' | b'|' | b'(' | b')'))
            }
            Self::Yaml => after_space,
        }
    }

    fn string_end(self, bytes: &[u8], i: usize, quote: u8) -> Option<usize> {
        // WHY: a YAML plain scalar may hold an apostrophe or inch mark, which quotes nothing.
        if self == Self::Yaml
            && i > 0
            && !bytes[i - 1].is_ascii_whitespace()
            && bytes[i - 1] != quote
            && !matches!(bytes[i - 1], b'[' | b'{' | b',' | b':')
        {
            return None;
        }
        let escapes = quote == b'"' || !matches!(self, Self::Toml | Self::Shell | Self::Yaml);
        if matches!(self, Self::Python | Self::Toml) && bytes[i..].starts_with(&[quote; 3]) {
            let end = quoted_end(bytes, i, &[quote; 3], escapes, true);
            // WHY: TOML lets a value end in one or two of its own quotes before the closing three.
            let trailing = match self {
                Self::Toml => bytes[end..]
                    .iter()
                    .take(2)
                    .take_while(|&&byte| byte == quote)
                    .count(),
                _ => 0,
            };
            return Some(end + trailing);
        }
        let multiline = matches!(self, Self::Rust | Self::Shell);
        Some(quoted_end(bytes, i, &[quote], escapes, multiline))
    }

    // WHY: nesting is tracked on the heap because file content sets its depth, and recursion
    // would let a deeply nested template overflow the daemon's stack.
    fn interpolated_end(self, text: &str, start: usize) -> usize {
        let bytes = text.as_bytes();
        let marker = if self == Self::Ruby { b'#' } else { b'$' };
        let mut quotes = vec![bytes[start]];
        let mut interpolations: Vec<usize> = Vec::new();
        let mut in_literal_text = true;
        let mut i = start + 1;
        while i < bytes.len() {
            if in_literal_text {
                match bytes[i] {
                    b'\\' => i += 2,
                    byte if quotes.last() == Some(&byte) => {
                        i += 1;
                        quotes.pop();
                        if quotes.is_empty() {
                            return i;
                        }
                        in_literal_text = false;
                    }
                    byte if byte == marker && bytes.get(i + 1) == Some(&b'{') => {
                        interpolations.push(0);
                        in_literal_text = false;
                        i += 2;
                    }
                    _ => i += 1,
                }
                continue;
            }
            if self.interpolates_in(bytes[i]) {
                quotes.push(bytes[i]);
                in_literal_text = true;
            } else if let Some(end) = self.opaque_end(text, i) {
                i = end;
                continue;
            } else if let Some(depth) = interpolations.last_mut() {
                match bytes[i] {
                    b'{' => *depth += 1,
                    b'}' if *depth == 0 => {
                        interpolations.pop();
                        in_literal_text = true;
                    }
                    b'}' => *depth -= 1,
                    _ => {}
                }
            }
            i += 1;
        }
        bytes.len()
    }
}

fn line_end(bytes: &[u8], i: usize) -> usize {
    bytes[i..]
        .iter()
        .position(|&byte| byte == b'\n')
        .map_or(bytes.len(), |offset| i + offset)
}

fn block_comment_end(bytes: &[u8], start: usize, nests: bool) -> usize {
    let mut depth = 1usize;
    let mut i = start + 2;
    while i < bytes.len() {
        if bytes[i..].starts_with(b"*/") {
            depth -= 1;
            i += 2;
            if depth == 0 {
                return i;
            }
        } else if nests && bytes[i..].starts_with(b"/*") {
            depth += 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    bytes.len()
}

fn quoted_end(
    bytes: &[u8],
    start: usize,
    delimiter: &[u8],
    escapes: bool,
    multiline: bool,
) -> usize {
    let mut i = start + delimiter.len();
    while i < bytes.len() {
        if escapes && bytes[i] == b'\\' {
            i += 2;
        } else if bytes[i..].starts_with(delimiter) {
            return i + delimiter.len();
        } else if !multiline && bytes[i] == b'\n' {
            return i;
        } else {
            i += 1;
        }
    }
    bytes.len()
}

fn ruby_regex_end(bytes: &[u8], slash: usize) -> Option<usize> {
    let spaces = bytes[..slash]
        .iter()
        .rev()
        .take_while(|&&byte| matches!(byte, b' ' | b'\t'))
        .count();
    if !ruby_expects_value(&bytes[..slash - spaces], spaces > 0) {
        return None;
    }
    let end = quoted_end(bytes, slash, b"/", true, false);
    (end > slash + 1 && bytes[end - 1] == b'/').then_some(end)
}

// WHY: after a name, `/` divides or opens a regex argument depending on what the name is
// bound to. Reading it as division leaves a following `#` comment visible.
fn ruby_expects_value(before: &[u8], spaced: bool) -> bool {
    let is_name = |byte: &u8| *byte == b'_' || byte.is_ascii_alphanumeric() || !byte.is_ascii();
    let Some((&last, rest)) = before.split_last() else {
        return true;
    };
    match last {
        b'?' | b'!' if rest.last().is_some_and(is_name) => false,
        b'?' | b':' => spaced,
        _ if is_name(&last) => {
            let length = before.iter().rev().take_while(|byte| is_name(byte)).count();
            let (prefix, word) = before.split_at(before.len() - length);
            let is_bare = !matches!(prefix.last(), Some(b'.' | b'@' | b'$' | b':'));
            is_bare
                && matches!(
                    word,
                    b"and"
                        | b"case"
                        | b"do"
                        | b"else"
                        | b"elsif"
                        | b"if"
                        | b"in"
                        | b"not"
                        | b"or"
                        | b"return"
                        | b"then"
                        | b"unless"
                        | b"until"
                        | b"when"
                        | b"while"
                )
        }
        _ => b"\r\n([{,;=~!&|<>+-*%".contains(&last),
    }
}

fn raw_string_end(bytes: &[u8], r: usize) -> Option<usize> {
    let continues_identifier = |end: usize| {
        bytes[..end]
            .last()
            .is_some_and(|&byte| byte == b'_' || byte.is_ascii_alphanumeric() || !byte.is_ascii())
    };
    let prefix = match bytes[..r].last() {
        Some(b'b' | b'c') => r - 1,
        _ => r,
    };
    if continues_identifier(prefix) {
        return None;
    }
    let hashes = bytes[r + 1..]
        .iter()
        .take_while(|&&byte| byte == b'#')
        .count();
    let quote = r + 1 + hashes;
    if bytes.get(quote) != Some(&b'"') {
        return None;
    }
    let mut delimiter = vec![b'"'];
    delimiter.resize(hashes + 1, b'#');
    let body = quote + 1;
    Some(
        bytes[body..]
            .windows(delimiter.len())
            .position(|window| window == delimiter)
            .map_or(bytes.len(), |offset| body + offset + delimiter.len()),
    )
}

fn char_literal_end(text: &str, quote: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let first = text[quote + 1..].chars().next()?;
    if first == '\\' {
        return Some(quoted_end(bytes, quote, b"'", true, false));
    }
    let close = quote + 1 + first.len_utf8();
    (first != '\'' && bytes.get(close) == Some(&b'\'')).then_some(close + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_body(syntax: Syntax, body: &str) {
        for (opener, closer) in [('{', '}'), ('[', ']'), ('(', ')')] {
            let body = body.replace('{', &opener.to_string());
            let body = body.replace('}', &closer.to_string());
            assert_closes_after(syntax, &body, opener, closer);
        }
    }

    fn assert_closes_after(syntax: Syntax, body: &str, opener: char, closer: char) {
        let text = format!("{opener}{body}{closer}\nafter {closer}");
        assert_eq!(
            syntax.balanced_closer(&text, 1, opener as u8, closer as u8),
            Some(1 + body.len()),
            "{syntax:?}: {text}"
        );
    }

    fn assert_braces(syntax: Syntax, body: &str) {
        assert_closes_after(syntax, body, '{', '}');
    }

    #[test]
    fn paths_choose_their_syntax_and_unknown_ones_are_neutral() {
        for (path, syntax) in [
            ("file:src/lib.rs", Syntax::Rust),
            ("file:/abs/a.test.ts", Syntax::Script),
            ("a.tsx", Syntax::Script),
            ("a.jsx", Syntax::Script),
            ("a.mjs", Syntax::Script),
            ("a.mts", Syntax::Script),
            ("a.cts", Syntax::Script),
            ("a.pyi", Syntax::Python),
            ("Cargo.toml", Syntax::Toml),
            ("a.rb", Syntax::Ruby),
            ("a.sh", Syntax::Shell),
            ("a.yml", Syntax::Yaml),
            ("a.c", Syntax::Neutral),
            ("a.css", Syntax::Neutral),
            ("Makefile", Syntax::Neutral),
        ] {
            assert_eq!(Syntax::for_path(path), syntax, "{path}");
        }
    }

    #[test]
    fn rust_lifetimes_and_labels_open_no_literal() {
        for body in [
            "fn g<'a>(x: &'a str, y: &'a str) {\n x\n}",
            "fn g(x: &'static str) { x }",
            "impl T for S<'_> { }",
            "'outer: { break 'outer; }",
            "fn g<'a>() { let c = '}'; }",
        ] {
            assert_braces(Syntax::Rust, body);
        }
    }

    #[test]
    fn rust_literals_hide_their_delimiters() {
        for body in [
            "'}'",
            "b'}'",
            r"'\'' '}'",
            r"'\\' '}'",
            "'é' '}'",
            "\"line\n}\"",
            "r\"\\\" '}'",
            "r#\"}\" } \"#",
            "br##\"}\"# }\"##",
            "cr#\"}\"#",
            "/* /* } */ } */",
            "// don't }\n",
        ] {
            assert_body(Syntax::Rust, body);
        }
        assert_braces(Syntax::Rust, r"'\u{7d}' '}'");
    }

    #[test]
    fn rust_attributes_and_raw_identifiers_are_code() {
        for body in [
            "#[attr] fn f() { }",
            "#![attr] mod m { }",
            "let r#type = S { };",
            "for\"}\"",
        ] {
            assert_braces(Syntax::Rust, body);
        }
        assert_closes_after(Syntax::Rust, "#[cfg(test)]", '[', ']');
    }

    #[test]
    fn script_templates_hide_text_and_balance_interpolations() {
        for body in [
            "`}`",
            "`{`",
            r"`\`}`",
            r"`\${ } {`",
            "`$}`",
            "`line\n}`",
            "`${a}}`",
            "`${ f({ a: { b: 1 } }) }}`",
            "`${ '}' + \"}\" /* } */ }}`",
            "`${ `}${ { a: `}` } }}` }}`",
            "// ` }\n",
            "'`}' + \"`}\"",
        ] {
            assert_braces(Syntax::Script, body);
        }
        for body in ["`)${f(1)})`", "`(${`)`}`"] {
            assert_closes_after(Syntax::Script, body, '(', ')');
        }
    }

    #[test]
    fn a_deeply_nested_template_does_not_recurse() {
        let depth = 200_000;
        let body = format!("{}{}", "`${".repeat(depth), "}`".repeat(depth));
        assert_braces(Syntax::Script, &body);
    }

    #[test]
    fn script_private_fields_are_code() {
        assert_braces(Syntax::Script, "#count = 0; get() { return this.#count; }");
    }

    #[test]
    fn python_comments_and_strings_hide_their_delimiters() {
        for body in [
            "# } don't\n",
            "1,# }\n",
            "'#' ",
            "\"#\" ",
            r"'\'}'",
            "\"\"\"doc \"}\"\n}\"\"\"",
            "'''it's\n}'''",
            "a // b",
        ] {
            assert_body(Syntax::Python, body);
        }
    }

    #[test]
    fn toml_and_ruby_comments_hide_their_delimiters() {
        for body in [
            "# }\n",
            r"'C:\' ",
            "'''\n}'''",
            "'#' ",
            "\"\"\"}\"\"\"",
            "\"\"\"}\"\"\"\"",
            "\"\"\"}\"\"\"\"\"",
            "''''}'''''",
            "\"\"\"\"\"\"",
        ] {
            assert_body(Syntax::Toml, body);
        }
        for body in ["# }\n", r"'\'}'", "\"}\"", "`}`"] {
            assert_body(Syntax::Ruby, body);
        }
    }

    #[test]
    fn ruby_interpolates_only_inside_literals() {
        for body in ["#{} ]\n  1,\n", "\n  #{} ]\n  1,\n", "1,#{ ]\n"] {
            assert_closes_after(Syntax::Ruby, body, '[', ']');
        }
        for body in [
            "\"#{a}\"",
            "\"}#{h[\"}\"]}}\"",
            "\"#{`}#{b}`}}\"",
            r#""\#{ }""#,
            "x =~ /#{a}\"}/; ",
            "x if /}'/",
            "a ? /}'/ : /}/",
            " a / b # }\n",
            " a/b # }/\n",
            " 8 /2 # / }\n",
            " a /b # / }\n",
            " f(a) /2 # / }\n",
            " a.size! /2 # / }\n",
            " a.if /2 # / }\n",
            " @in /2 # / }\n",
            " a.reduce(:/) # / }\n",
            " ?/ # / }\n",
        ] {
            assert_braces(Syntax::Ruby, body);
        }
    }

    #[test]
    fn shell_and_yaml_comments_start_a_word() {
        for body in [
            "\n  # don't }\n",
            "true;# }\n",
            " echo ${#items} ${name#pre} a#b ",
            " ls src/*; curl http://host ",
            r" echo '\' ",
            r" echo \} \' ",
            " awk '{\n  print }\n}' ",
        ] {
            assert_braces(Syntax::Shell, body);
        }
        for body in [
            " a: 1, # }\n",
            " url: http://host/a#b ",
            " a: don't ",
            " a: '}' ",
            " a: 'it''s }' ",
            " glob: src/* ",
        ] {
            assert_braces(Syntax::Yaml, body);
        }
    }

    #[test]
    fn neutral_text_keeps_c_comments_and_never_reads_hash_as_one() {
        for body in [
            "'}' \"}\" /* } */ // }\n",
            "\n#define X(a) { a }",
            " a { color: #fff } ",
        ] {
            assert_braces(Syntax::Neutral, body);
        }
    }

    #[test]
    fn unterminated_text_closes_nothing() {
        for (syntax, text) in [
            (Syntax::Rust, "r#\"}\""),
            (Syntax::Rust, "/* }"),
            (Syntax::Rust, "'"),
            (Syntax::Script, "`}\\"),
            (Syntax::Script, "`${ }"),
            (Syntax::Python, "'''}"),
            (Syntax::Shell, "\\"),
            (Syntax::Neutral, "\"\\"),
        ] {
            assert_eq!(
                syntax.balanced_closer(text, 0, b'{', b'}'),
                None,
                "{syntax:?}: {text}"
            );
        }
    }
}
