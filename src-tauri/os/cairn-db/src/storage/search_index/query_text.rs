use tantivy::tokenizer::{Language, RawTokenizer, Stemmer, TextAnalyzer, TokenStream};

const IDENTIFIER_JOINERS: &[char] = &['_', ':', '.', '/', '#', '$', '-'];

const UNITS: &[&str] = &[
    "b", "kb", "mb", "gb", "tb", "kib", "mib", "gib", "tib", "ms", "s", "ghz", "mhz", "hz", "k",
    "m", "x", "px", "w",
];

pub(super) fn split_quoted(query: &str) -> (Vec<&str>, String) {
    let mut spans = Vec::new();
    let mut loose = String::with_capacity(query.len());
    let mut rest = query;
    let mut after_word = false;
    while let Some(mark) = rest.chars().next() {
        let inside = &rest[mark.len_utf8()..];
        let closing = match mark {
            '"' => Some('"'),
            '\u{201c}' => Some('\u{201d}'),
            _ => None,
        };
        let end = closing
            .filter(|_| !after_word)
            .and_then(|closing| Some((inside.find(closing)?, closing.len_utf8())));
        if let Some((end, width)) = end {
            spans.push(&inside[..end]);
            loose.push(' ');
            rest = &inside[end + width..];
            after_word = false;
        } else {
            loose.push(mark);
            rest = inside;
            after_word = mark.is_alphanumeric();
        }
    }
    (spans, loose)
}

pub fn quotes_phrase(query: &str) -> bool {
    split_quoted(query)
        .0
        .iter()
        .any(|span| span.contains(char::is_alphanumeric))
}

pub fn without_quotes(query: &str) -> String {
    query.replace(['"', '\u{201c}', '\u{201d}'], " ")
}

pub(super) fn identifier(chunk: &str) -> Option<&str> {
    let outside = |c: char| !c.is_alphanumeric();
    let chunk = chunk.trim_matches(outside);
    let chunk = chunk
        .strip_suffix("'s")
        .or_else(|| chunk.strip_suffix("\u{2019}s"))
        .unwrap_or(chunk)
        .trim_matches(outside);
    if !chunk
        .chars()
        .all(|c| c.is_alphanumeric() || IDENTIFIER_JOINERS.contains(&c))
    {
        return None;
    }
    let words: Vec<&str> = chunk
        .split(outside)
        .filter(|word| !word.is_empty())
        .collect();
    (words.len() >= 2 && words.iter().any(|word| word.chars().count() >= 3)).then_some(chunk)
}

pub(super) fn commit_id(token: &str) -> bool {
    (7..=40).contains(&token.len())
        && token.bytes().all(|byte| byte.is_ascii_hexdigit())
        && token.bytes().any(|byte| byte.is_ascii_digit())
}

fn is_unit(word: &str) -> bool {
    UNITS.contains(&word)
}

fn number_parts(number: &str) -> Option<Vec<&str>> {
    let parts: Vec<&str> = number.split('.').collect();
    (parts.len() <= 2
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit())))
    .then_some(parts)
}

pub(super) fn unit_forms(query: &str) -> Vec<(Vec<String>, String)> {
    let chunks: Vec<String> = query
        .split_whitespace()
        .map(|chunk| {
            chunk
                .trim_matches(|c: char| !c.is_alphanumeric())
                .to_lowercase()
        })
        .collect();
    let mut out = Vec::new();
    for (index, chunk) in chunks.iter().enumerate() {
        match chunk.find(|c: char| !c.is_ascii_digit() && c != '.') {
            Some(split) => {
                let (number, unit) = chunk.split_at(split);
                let Some(parts) = number_parts(number) else {
                    continue;
                };
                if is_unit(unit) {
                    let last = parts[parts.len() - 1];
                    out.push((
                        vec![format!("{last}{unit}")],
                        format!("{} {unit}", parts.join(" ")),
                    ));
                }
            }
            None => {
                let Some(parts) = number_parts(chunk) else {
                    continue;
                };
                let Some(unit) = chunks.get(index + 1).filter(|unit| is_unit(unit)) else {
                    continue;
                };
                let last = parts[parts.len() - 1];
                let mut joined: Vec<String> = parts[..parts.len() - 1]
                    .iter()
                    .map(|part| part.to_string())
                    .collect();
                joined.push(format!("{last}{unit}"));
                out.push((vec![last.to_string(), unit.clone()], joined.join(" ")));
            }
        }
    }
    out
}

pub(super) struct Stems(TextAnalyzer);

impl Stems {
    pub(super) fn new() -> Self {
        Self(
            TextAnalyzer::builder(RawTokenizer::default())
                .filter(Stemmer::new(Language::English))
                .build(),
        )
    }

    pub(super) fn of(&mut self, word: &str) -> String {
        let mut stream = self.0.token_stream(word);
        let stem = if stream.advance() {
            stream.token().text.clone()
        } else {
            word.to_string()
        };
        underived(stem)
    }
}

pub(super) fn underived(stem: String) -> String {
    for ending in ["abl", "ibl"] {
        let Some(rest) = stem.strip_suffix(ending) else {
            continue;
        };
        if rest.chars().count() < 3 {
            break;
        }
        let bytes = rest.as_bytes();
        let last = bytes[bytes.len() - 1];
        let doubled = bytes.len() >= 2
            && last == bytes[bytes.len() - 2]
            && last.is_ascii_alphabetic()
            && !b"aeiou".contains(&last);
        return if doubled {
            rest[..rest.len() - 1].to_string()
        } else {
            rest.to_string()
        };
    }
    stem
}
