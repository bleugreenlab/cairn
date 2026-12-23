use std::borrow::Cow;

#[derive(Debug)]
pub struct Word {
    pub text: String,
    pub plain: bool,
    pub substituted: bool,
    pub literal: bool,
    pub(crate) assignment: bool,
}

#[derive(Debug)]
pub enum Piece {
    Command(Vec<Word>),
    Open,
    Close,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operator {
    Pipe,
    PipeAll,
    And,
    Or,
    Sequence,
    Background,
}

#[derive(Debug)]
pub enum Element {
    Piece(Piece),
    Operator(Operator),
}

const RESERVED_PREFIXES: &[&str] = &[
    "if", "then", "elif", "else", "while", "until", "do", "!", "{", "time",
];

pub fn is_reserved_prefix(word: &Word) -> bool {
    word.plain && RESERVED_PREFIXES.contains(&word.text.as_str())
}

pub fn is_assignment(word: &Word) -> bool {
    word.assignment
}

const LAUNCHERS: &[&str] = &["bash", "sh", "zsh", "/bin/bash", "/bin/sh", "/bin/zsh"];

pub fn launcher_inner(command: &str) -> Option<String> {
    let mut pieces = strict_simple_commands(command)?;
    let [Piece::Command(words)] = pieces.as_mut_slice() else {
        return None;
    };
    let [program, flag, script] = words.as_mut_slice() else {
        return None;
    };
    let is_launcher = program.plain && LAUNCHERS.contains(&program.text.as_str());
    let is_command_flag = flag.plain && matches!(flag.text.as_str(), "-c" | "-lc");
    (is_launcher && is_command_flag && script.literal).then(|| std::mem::take(&mut script.text))
}

pub fn command_for_classification(command: &str) -> Cow<'_, str> {
    launcher_inner(command).map_or(Cow::Borrowed(command), Cow::Owned)
}

pub fn normalize_command(cmd: &str) -> String {
    command_for_classification(cmd)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn literal_argv(command: &str) -> Option<Vec<String>> {
    if command.contains(['\0', '#'])
        || command
            .chars()
            .any(|c| c.is_whitespace() && !matches!(c, ' ' | '\t'))
    {
        return None;
    }
    let mut elements = command_line(command)?;
    let [Element::Piece(Piece::Command(words))] = elements.as_mut_slice() else {
        return None;
    };
    let program = &words.first()?.text;
    if program.is_empty()
        || program.contains('=')
        || SHELL_PROGRAMS.contains(&program.as_str())
        || words.iter().any(|word| !word.literal)
    {
        return None;
    }
    Some(words.drain(..).map(|word| word.text).collect())
}

const SHELL_PROGRAMS: &[&str] = &[
    ".",
    ":",
    "[",
    "alias",
    "bg",
    "bind",
    "break",
    "builtin",
    "caller",
    "cd",
    "command",
    "compgen",
    "complete",
    "compopt",
    "continue",
    "declare",
    "dirs",
    "disown",
    "echo",
    "enable",
    "eval",
    "exec",
    "exit",
    "export",
    "false",
    "fc",
    "fg",
    "getopts",
    "hash",
    "help",
    "history",
    "jobs",
    "kill",
    "let",
    "local",
    "logout",
    "mapfile",
    "popd",
    "printf",
    "pushd",
    "pwd",
    "read",
    "readarray",
    "readonly",
    "return",
    "set",
    "shift",
    "shopt",
    "source",
    "suspend",
    "test",
    "times",
    "trap",
    "true",
    "type",
    "typeset",
    "ulimit",
    "umask",
    "unalias",
    "unset",
    "wait",
    "if",
    "then",
    "else",
    "elif",
    "fi",
    "case",
    "esac",
    "for",
    "select",
    "while",
    "until",
    "do",
    "done",
    "in",
    "function",
    "time",
    "coproc",
    "!",
    "{",
    "}",
    "[[",
    "]]",
];

fn word_at(word: &mut Option<Word>) -> &mut Word {
    word.get_or_insert_with(|| Word {
        text: String::new(),
        plain: true,
        substituted: false,
        literal: true,
        assignment: false,
    })
}

fn rewrites_unquoted(c: char) -> bool {
    matches!(c, '$' | '*' | '?' | '[' | '{' | '~' | '<' | '>')
}

type Chars<'a> = std::iter::Peekable<std::str::Chars<'a>>;

pub fn simple_commands(command: &str) -> Option<Vec<Piece>> {
    Some(command_pieces(
        read_command_line(command, Heredocs::Skip)?.elements,
    ))
}

pub fn strict_simple_commands(command: &str) -> Option<Vec<Piece>> {
    Some(command_pieces(command_line(command)?))
}

fn command_pieces(elements: Vec<Element>) -> Vec<Piece> {
    elements
        .into_iter()
        .filter_map(|element| match element {
            Element::Piece(piece) => Some(piece),
            Element::Operator(_) => None,
        })
        .collect()
}

pub fn command_line_without_redirects(command: &str) -> Option<Vec<Element>> {
    Some(read_command_line(command, Heredocs::StripRedirects)?.elements)
}

pub fn command_line(command: &str) -> Option<Vec<Element>> {
    Some(read_command_line(command, Heredocs::Reject)?.elements)
}

pub(crate) fn commands_with_stdin(command: &str) -> Option<Vec<(Vec<Word>, Option<String>)>> {
    let CommandLine {
        elements,
        mut stdin,
    } = read_command_line(command, Heredocs::Capture)?;
    Some(
        elements
            .into_iter()
            .enumerate()
            .filter_map(|(index, element)| match element {
                Element::Piece(Piece::Command(words)) => Some((words, stdin.remove(&index))),
                _ => None,
            })
            .collect(),
    )
}

struct CommandLine {
    elements: Vec<Element>,
    stdin: std::collections::HashMap<usize, String>,
}

enum Heredocs {
    Reject,
    Skip,
    Capture,
    StripRedirects,
}

fn read_command_line(command: &str, heredoc_mode: Heredocs) -> Option<CommandLine> {
    let mut stdin = std::collections::HashMap::new();
    let mut heredocs = Vec::new();
    let mut pieces = Vec::new();
    let mut words: Vec<Word> = Vec::new();
    let mut word: Option<Word> = None;
    let mut depth = 0usize;
    let mut chars = command.chars().peekable();

    let strip_redirects = matches!(heredoc_mode, Heredocs::StripRedirects);
    let mut redirect = false;
    let end_word = |words: &mut Vec<Word>, word: &mut Option<Word>, redirect: &mut bool| {
        if let Some(word) = word.take() {
            if !std::mem::take(redirect) || word.substituted {
                words.push(word);
            }
        }
    };
    let end_command = |pieces: &mut Vec<Element>, words: &mut Vec<Word>| {
        if !words.is_empty() {
            pieces.push(Element::Piece(Piece::Command(std::mem::take(words))));
        }
    };

    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                let word = word_at(&mut word);
                word.plain = false;
                loop {
                    match chars.next()? {
                        '\'' => break,
                        ch => word.text.push(ch),
                    }
                }
            }
            '"' => {
                let word = word_at(&mut word);
                word.plain = false;
                double_quoted(&mut chars, word)?;
            }
            '\\' => match chars.next()? {
                '\n' => {}
                escaped => {
                    let word = word_at(&mut word);
                    word.plain = false;
                    word.text.push(escaped);
                }
            },
            '`' => backquoted(&mut chars, word_at(&mut word))?,
            '$' if chars.peek() == Some(&'(') => {
                chars.next();
                substitution(&mut chars, word_at(&mut word))?;
            }
            '<' | '>' if chars.peek() == Some(&'(') => return None,
            '<' if chars.peek() == Some(&'<') => {
                if matches!(heredoc_mode, Heredocs::Reject | Heredocs::StripRedirects) {
                    return None;
                }
                let mut reads_stdin = true;
                if word.as_ref().is_some_and(|word| {
                    word.plain && word.text.bytes().all(|byte| byte.is_ascii_digit())
                }) {
                    reads_stdin = word.take()?.text.bytes().all(|byte| byte == b'0');
                }
                end_word(&mut words, &mut word, &mut redirect);
                chars.next();
                heredocs.push((
                    read_heredoc(&mut chars)?,
                    (reads_stdin && matches!(heredoc_mode, Heredocs::Capture))
                        .then_some(pieces.len()),
                ));
            }
            '<' | '>' if strip_redirects => {
                if redirect && word.is_none() {
                    return None;
                }
                let descriptor = !redirect
                    && word.as_ref().is_some_and(|word| {
                        word.plain && word.text.bytes().all(|byte| byte.is_ascii_digit())
                    });
                if descriptor {
                    word = None;
                } else {
                    end_word(&mut words, &mut word, &mut redirect);
                }
                if chars.peek().is_some_and(|next| {
                    matches!((c, *next), ('>', '>' | '&' | '|') | ('<', '&' | '>'))
                }) {
                    chars.next();
                }
                redirect = true;
            }
            '&' if strip_redirects && chars.peek() == Some(&'>') => {
                end_word(&mut words, &mut word, &mut redirect);
                chars.next();
                if chars.peek() == Some(&'>') {
                    chars.next();
                }
                redirect = true;
            }
            '#' if word.is_none() => {
                while chars.peek().is_some_and(|&next| next != '\n') {
                    chars.next();
                }
            }
            '&' if !strip_redirects
                && (word
                    .as_ref()
                    .is_some_and(|word| word.text.ends_with(['>', '<']))
                    || chars.peek() == Some(&'>')) =>
            {
                let word = word_at(&mut word);
                word.literal = false;
                word.text.push(c);
            }
            '(' => {
                if redirect || word.is_some() || !words.iter().all(is_reserved_prefix) {
                    return None;
                }
                end_command(&mut pieces, &mut words);
                pieces.push(Element::Piece(Piece::Open));
                depth += 1;
            }
            ')' => {
                end_word(&mut words, &mut word, &mut redirect);
                end_command(&mut pieces, &mut words);
                depth = depth.checked_sub(1)?;
                pieces.push(Element::Piece(Piece::Close));
            }
            ';' | '&' | '|' | '\n' => {
                end_word(&mut words, &mut word, &mut redirect);
                if redirect {
                    return None;
                }
                end_command(&mut pieces, &mut words);
                let operator = match (c, chars.peek()) {
                    ('&', Some('&')) => {
                        chars.next();
                        Operator::And
                    }
                    ('&', _) => Operator::Background,
                    ('|', Some('|')) => {
                        chars.next();
                        Operator::Or
                    }
                    ('|', Some('&')) => {
                        chars.next();
                        Operator::PipeAll
                    }
                    ('|', _) => Operator::Pipe,
                    _ => Operator::Sequence,
                };
                pieces.push(Element::Operator(operator));
                if c == '\n' {
                    for (heredoc, index) in heredocs.drain(..) {
                        let body = heredoc.read_body(&mut chars, index.is_some())?;
                        if let Some(index) = index {
                            stdin.insert(index, body);
                        }
                    }
                }
            }
            c if c.is_whitespace() => end_word(&mut words, &mut word, &mut redirect),
            c => {
                let word = word_at(&mut word);
                if c == '=' && word.plain && !word.text.is_empty() {
                    word.assignment |= word.text.bytes().enumerate().all(|(i, byte)| {
                        byte == b'_'
                            || byte.is_ascii_alphabetic()
                            || (i > 0 && byte.is_ascii_digit())
                    });
                }
                if rewrites_unquoted(c) {
                    word.literal = false;
                }
                word.text.push(c);
            }
        }
    }
    end_word(&mut words, &mut word, &mut redirect);
    end_command(&mut pieces, &mut words);
    (depth == 0 && heredocs.is_empty() && !redirect).then_some(CommandLine {
        elements: pieces,
        stdin,
    })
}

struct Heredoc {
    delimiter: String,
    strip_tabs: bool,
    quoted: bool,
}

impl Heredoc {
    fn read_body(self, chars: &mut Chars<'_>, capture: bool) -> Option<String> {
        let mut body = String::new();
        let mut line = String::new();
        loop {
            match chars.next() {
                Some('\\') if !self.quoted => match chars.peek() {
                    Some('\n') => {
                        chars.next();
                    }
                    Some('\\') => {
                        line.push('\\');
                        line.push(chars.next()?);
                    }
                    _ => line.push('\\'),
                },
                end @ (Some('\n') | None) => {
                    let candidate = if self.strip_tabs {
                        line.trim_start_matches('\t')
                    } else {
                        &line
                    };
                    if candidate == self.delimiter {
                        return Some(body);
                    }
                    end?;
                    if capture {
                        body.push_str(candidate);
                        body.push('\n');
                    }
                    line.clear();
                }
                Some(ch) => line.push(ch),
            }
        }
    }
}

fn read_heredoc(chars: &mut Chars<'_>) -> Option<Heredoc> {
    let strip_tabs = chars.next_if_eq(&'-').is_some();
    while chars.next_if(|ch| matches!(ch, ' ' | '\t')).is_some() {}
    if matches!(chars.peek(), None | Some('#' | '<')) {
        return None;
    }
    let mut delimiter = String::new();
    let mut quoted = false;
    while let Some(ch) = chars.next_if(|ch| {
        !matches!(
            ch,
            ' ' | '\t' | '\n' | ';' | '&' | '|' | '(' | ')' | '<' | '>'
        )
    }) {
        match ch {
            '\\' => {
                let escaped = chars.next()?;
                if escaped != '\n' {
                    quoted = true;
                    delimiter.push(escaped);
                }
            }
            quote @ ('\'' | '"') => {
                quoted = true;
                loop {
                    match chars.next()? {
                        ch if ch == quote => break,
                        '\\' if quote == '"' => match chars.next()? {
                            '\n' => {}
                            ch @ ('"' | '\\' | '$' | '`') => delimiter.push(ch),
                            ch => {
                                delimiter.push('\\');
                                delimiter.push(ch);
                            }
                        },
                        ch => delimiter.push(ch),
                    }
                }
            }
            ch => delimiter.push(ch),
        }
    }
    (quoted || !delimiter.is_empty()).then_some(Heredoc {
        delimiter,
        strip_tabs,
        quoted,
    })
}

fn double_quoted(chars: &mut Chars<'_>, word: &mut Word) -> Option<()> {
    loop {
        match chars.next()? {
            '"' => return Some(()),
            '`' => backquoted(chars, word)?,
            '$' if chars.peek() == Some(&'(') => {
                chars.next();
                substitution(chars, word)?;
            }
            '\\' => match chars.next()? {
                '\n' => {}
                escaped @ ('"' | '\\' | '$' | '`') => word.text.push(escaped),
                other => {
                    word.text.push('\\');
                    word.text.push(other);
                }
            },
            ch => {
                if ch == '$' {
                    word.literal = false;
                }
                word.text.push(ch);
            }
        }
    }
}

fn substitution(chars: &mut Chars<'_>, word: &mut Word) -> Option<()> {
    word.plain = false;
    word.substituted = true;
    word.literal = false;
    word.text.push_str("$(");
    let mut depth = 1usize;
    while depth > 0 {
        let c = chars.next()?;
        match c {
            '\'' => {
                word.text.push(c);
                loop {
                    let ch = chars.next()?;
                    word.text.push(ch);
                    if ch == '\'' {
                        break;
                    }
                }
                continue;
            }
            '"' => {
                word.text.push(c);
                double_quoted(chars, word)?;
                word.text.push(c);
                continue;
            }
            '`' => {
                backquoted(chars, word)?;
                continue;
            }
            '\\' => {
                word.text.push(c);
                word.text.push(chars.next()?);
                continue;
            }
            '<' if matches!(chars.peek(), Some('<' | '(')) => return None,
            '>' if chars.peek() == Some(&'(') => return None,
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
        word.text.push(c);
    }
    Some(())
}

fn backquoted(chars: &mut Chars<'_>, word: &mut Word) -> Option<()> {
    word.plain = false;
    word.substituted = true;
    word.literal = false;
    word.text.push('`');
    loop {
        match chars.next()? {
            '`' => break,
            '\\' => {
                word.text.push('\\');
                word.text.push(chars.next()?);
            }
            '<' if matches!(chars.peek(), Some('<' | '(')) => return None,
            '>' if chars.peek() == Some(&'(') => return None,
            ch => word.text.push(ch),
        }
    }
    word.text.push('`');
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_whole_line_launcher_has_its_literal_script_as_inner_command() {
        assert_eq!(
            launcher_inner("bash -lc 'git status --short'").as_deref(),
            Some("git status --short")
        );
        assert_eq!(
            launcher_inner(r#"/bin/zsh -lc "sed -n '120,520p' src/app.tsx""#).as_deref(),
            Some("sed -n '120,520p' src/app.tsx")
        );
        assert_eq!(
            launcher_inner(r#"  sh -c "echo \"quoted\" \$HOME"  "#).as_deref(),
            Some(r#"echo "quoted" $HOME"#)
        );
        assert_eq!(launcher_inner("bash -c ls").as_deref(), Some("ls"));
    }

    #[test]
    fn anything_but_one_launcher_invocation_has_no_inner_command() {
        for command in [
            "bash -c 'echo a' && echo 'b   c'",
            "bash -c 'echo \"$1\"' _ a",
            "bash -c \"echo $HOME\"",
            "bash -c \"echo $(date)\"",
            "bash -c \"echo `date`\"",
            "bash -c ls*",
            "bash -c 'x' > out",
            "bash -c 'x'>out",
            "FOO=1 bash -c 'x'",
            "bash -c 'unterminated",
            "bashx -c 'x'",
            "'bash' -c 'x'",
            "bash -e 'x'",
        ] {
            assert_eq!(launcher_inner(command), None, "{command}");
            assert_eq!(command_for_classification(command), command, "{command}");
        }
    }

    #[test]
    fn a_command_line_keeps_the_operators_between_its_commands() {
        let shape = |command: &str| -> Vec<String> {
            command_line(command)
                .expect("parses")
                .into_iter()
                .map(|element| match element {
                    Element::Piece(Piece::Command(words)) => words
                        .iter()
                        .map(|word| word.text.as_str())
                        .collect::<Vec<_>>()
                        .join(" "),
                    Element::Piece(Piece::Open) => "(".to_string(),
                    Element::Piece(Piece::Close) => ")".to_string(),
                    Element::Operator(operator) => format!("{operator:?}"),
                })
                .collect()
        };
        assert_eq!(
            shape("cd src && rg -n 'a|b' | head -5"),
            ["cd src", "And", "rg -n a|b", "Pipe", "head -5"]
        );
        assert_eq!(
            shape("a || b; c & d |& e"),
            [
                "a",
                "Or",
                "b",
                "Sequence",
                "c",
                "Background",
                "d",
                "PipeAll",
                "e"
            ]
        );
        assert_eq!(shape("rg x 2>&1 | wc -l"), ["rg x 2>&1", "Pipe", "wc -l"]);
    }

    #[test]
    fn literal_argv_preserves_arguments() {
        for (command, expected) in [
            ("cargo check", vec!["cargo", "check"]),
            (" \tcargo\tcheck ", vec!["cargo", "check"]),
            (
                "\"my program\" 'two words' \"\" ''",
                vec!["my program", "two words", "", ""],
            ),
            (
                "cargo a\\ b \"c\\qd\" 'a*b?$HOME' \"\\$HOME\"",
                vec!["cargo", "a b", "c\\qd", "a*b?$HOME", "$HOME"],
            ),
            ("cargo --config=x=y", vec!["cargo", "--config=x=y"]),
        ] {
            assert_eq!(
                literal_argv(command),
                Some(expected.into_iter().map(String::from).collect()),
                "{command}"
            );
        }
    }

    #[test]
    fn literal_argv_refuses_shell_behavior() {
        for command in [
            "",
            "'' x",
            "X=y cargo",
            "'X=y' cargo",
            "cargo $HOME",
            "cargo $(date)",
            "cargo `date`",
            "cargo *.rs",
            "cargo a?b",
            "cargo [ab]",
            "cargo {a,b}",
            "cargo ~/src",
            "cargo >out",
            "cargo 2>&1",
            "cargo &>out",
            "cargo <in",
            "cargo <<EOF",
            "cargo <(ls)",
            "cargo &",
            "(cargo)",
            "cargo ()",
            "cargo 'oops",
            "cargo \"oops",
            "cargo \\",
            "cargo # comment",
            "cargo\0check",
            "cargo check",
            "cargo 'a\nb'",
            "cargo '>'&",
        ] {
            assert_eq!(literal_argv(command), None, "{command:?}");
        }
        for program in SHELL_PROGRAMS {
            for command in [
                format!("{program} x"),
                format!("'{program}' x"),
                format!("\"{program}\" x"),
            ] {
                assert_eq!(literal_argv(&command), None, "{command}");
            }
        }
        assert_eq!(literal_argv(r"e\cho x"), None);
    }
}

#[cfg(test)]
mod command_normalization_tests {
    use super::normalize_command;

    #[test]
    fn normalize_command_reads_through_only_a_whole_line_launcher() {
        assert_eq!(
            normalize_command("bash -lc 'git status --short'"),
            normalize_command("git status --short")
        );
        let chained = "bash -c 'echo a' && echo 'b   c'";
        assert_eq!(
            normalize_command(chained),
            chained.split_whitespace().collect::<Vec<_>>().join(" ")
        );
    }
}
