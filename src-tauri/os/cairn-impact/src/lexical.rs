use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::facts::FileFacts;

const MAX_INDEXED_BYTES: usize = 256 * 1024;
const MAX_NAME_MATCHES: usize = 3;
const TITLE_WEIGHT: f64 = 3.0;
const PATH_WEIGHT: f64 = 3.0;
const TEST_PRIOR: f64 = 0.85;
const UNDECLARED_PRIOR: f64 = 0.5;
const EXPLAINED_WORDS: usize = 3;

pub(crate) fn words(text: &str, mut visit: impl FnMut(&str)) {
    let mut word = String::new();
    let mut lower = false;
    for ch in text.chars() {
        let boundary = !ch.is_ascii_alphanumeric() || (lower && ch.is_ascii_uppercase());
        if boundary && !word.is_empty() {
            visit(&word);
            word.clear();
        }
        lower = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        if ch.is_ascii_alphanumeric() {
            word.push(ch.to_ascii_lowercase());
        }
    }
    if !word.is_empty() {
        visit(&word);
    }
}

fn distinct(text: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    words(text, |word| {
        if !out.contains(word) {
            out.insert(word.to_owned());
        }
    });
    out
}

pub(crate) fn is_generated(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    path.starts_with("dist/")
        || path.starts_with(".github/")
        || name.contains(".min.")
        || [
            ".map",
            ".lock",
            ".lockb",
            "-lock.json",
            "-lock.yml",
            "-lock.yaml",
        ]
        .iter()
        .any(|suffix| name.ends_with(suffix))
        || matches!(name.as_str(), "npm-shrinkwrap.json" | "go.sum")
}

fn is_rankable_code(path: &str) -> bool {
    crate::is_code(path) && !is_generated(path)
}

pub(crate) fn is_indexed(path: &str) -> bool {
    is_rankable_code(path) || crate::context::is_document(path)
}

pub(crate) fn file_words(bytes: &[u8]) -> String {
    if bytes.len() > MAX_INDEXED_BYTES || bytes.contains(&0) {
        return String::new();
    }
    distinct(&String::from_utf8_lossy(bytes))
        .into_iter()
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_test(path: &str) -> bool {
    let (dirs, name) = path.rsplit_once('/').unwrap_or(("", path));
    let in_test_dir = dirs.split('/').any(|dir| {
        matches!(
            dir,
            "test"
                | "tests"
                | "__tests__"
                | "testing"
                | "spec"
                | "specs"
                | "e2e"
                | "testdata"
                | "fixture"
                | "fixtures"
                | "example"
                | "examples"
                | "benches"
                | "benchmark"
                | "benchmarks"
        )
    });
    in_test_dir
        || name.rsplit_once('.').is_some_and(|(stem, _)| {
            name.starts_with("test_")
                || ["_test", "_spec", ".test", ".spec", "Test", "Tests"]
                    .iter()
                    .any(|suffix| stem.ends_with(suffix))
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Emphasis {
    FirstLine,
    Everything,
    Nothing,
}

#[derive(Debug, Clone)]
pub struct QueryText {
    pub text: String,
    pub emphasis: Emphasis,
}

#[derive(Debug, Clone, Default)]
pub struct WordQuery(BTreeMap<String, f64>);

impl WordQuery {
    pub fn new(texts: &[QueryText]) -> Self {
        let mut wanted = BTreeMap::<String, f64>::new();
        for QueryText { text, emphasis } in texts {
            let title = match emphasis {
                Emphasis::FirstLine => text.trim().lines().next().unwrap_or_default(),
                Emphasis::Everything => text,
                Emphasis::Nothing => "",
            };
            for (part, weight) in [(text.as_str(), 1.0), (title, TITLE_WEIGHT)] {
                words(part, |word| match wanted.get_mut(word) {
                    Some(old) => *old = old.max(weight),
                    None => drop(wanted.insert(word.to_owned(), weight)),
                });
            }
        }
        Self(wanted)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

type Postings = HashMap<Box<str>, Vec<u32>>;

#[derive(Clone, Default)]
pub struct Corpus {
    keys: Vec<String>,
    priors: Vec<f64>,
    body: Postings,
    strong: Postings,
    names: Postings,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WordHit {
    pub key: String,
    pub score: f64,
    pub words: Vec<String>,
}

fn post<'a>(postings: &mut Postings, words: impl Iterator<Item = &'a str>, id: u32) {
    for word in words {
        match postings.get_mut(word) {
            Some(ids) => ids.push(id),
            None => drop(postings.insert(word.into(), vec![id])),
        }
    }
}

impl Corpus {
    pub fn add(&mut self, key: &str, title: &str, body: &str) {
        let body = distinct(body);
        self.insert(key, title, body.iter().map(String::as_str), "", 1.0);
    }

    fn insert<'a>(
        &mut self,
        key: &str,
        strong: &str,
        body: impl Iterator<Item = &'a str>,
        names: &str,
        prior: f64,
    ) {
        let id = u32::try_from(self.keys.len()).expect("a corpus holds fewer than 2^32 entries");
        self.keys.push(key.to_owned());
        self.priors.push(prior);
        let (strong, names) = (distinct(strong), distinct(names));
        let mut everything: BTreeSet<&str> =
            strong.iter().chain(&names).map(String::as_str).collect();
        for word in body {
            everything.insert(word);
        }
        post(&mut self.body, everything.into_iter(), id);
        for (postings, words) in [(&mut self.strong, &strong), (&mut self.names, &names)] {
            post(postings, words.iter().map(String::as_str), id);
        }
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    fn fields(&self) -> [(&Postings, f64); 3] {
        [
            (&self.body, 1.0),
            (&self.strong, PATH_WEIGHT),
            (&self.names, 1.0),
        ]
    }

    fn contribution(&self, postings: usize, weight: f64) -> f64 {
        let (count, found) = (self.len() as f64, postings as f64);
        weight * (1.0 + (count - found + 0.5) / (found + 0.5)).ln()
    }

    pub(crate) fn scores(&self, query: &WordQuery) -> Vec<f64> {
        let mut scores = vec![0.0; self.len()];
        for (word, emphasis) in &query.0 {
            for (postings, weight) in self.fields() {
                if let Some(ids) = postings.get(word.as_str()) {
                    let gain = self.contribution(ids.len(), weight * emphasis);
                    for id in ids {
                        scores[*id as usize] += gain;
                    }
                }
            }
        }
        let best = scores.iter().copied().fold(0.0, f64::max);
        if best > 0.0 {
            for (score, prior) in scores.iter_mut().zip(&self.priors) {
                *score *= prior / best;
            }
        }
        scores
    }

    pub(crate) fn explain(&self, query: &WordQuery, id: usize) -> Vec<String> {
        let mut found: Vec<(f64, &str)> = query
            .0
            .iter()
            .filter_map(|(word, emphasis)| {
                let gain: f64 = self
                    .fields()
                    .into_iter()
                    .filter_map(|(postings, weight)| {
                        let ids = postings.get(word.as_str())?;
                        ids.binary_search(&(id as u32)).ok()?;
                        Some(self.contribution(ids.len(), weight * emphasis))
                    })
                    .sum();
                (gain > 0.0).then_some((gain, word.as_str()))
            })
            .collect();
        found.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)));
        found
            .into_iter()
            .take(EXPLAINED_WORDS)
            .map(|(_, word)| word.to_owned())
            .collect()
    }

    pub fn rank(
        &self,
        query: &WordQuery,
        limit: usize,
        keep: &dyn Fn(&str) -> bool,
    ) -> Vec<WordHit> {
        let mut ranked: Vec<(usize, f64)> = self
            .scores(query)
            .into_iter()
            .enumerate()
            .filter(|(_, score)| *score > 0.0)
            .collect();
        ranked.sort_by(|a, b| {
            b.1.total_cmp(&a.1)
                .then_with(|| self.keys[a.0].cmp(&self.keys[b.0]))
        });
        ranked
            .into_iter()
            .filter(|(id, _)| keep(&self.keys[*id]))
            .take(limit)
            .map(|(id, score)| WordHit {
                key: self.keys[id].clone(),
                score,
                words: self.explain(query, id),
            })
            .collect()
    }
}

#[derive(Default)]
pub(crate) struct FileCorpus {
    pub(crate) code: Corpus,
    pub(crate) documents: Corpus,
    ids: HashMap<String, u32>,
    by_name: HashMap<String, Vec<u32>>,
    declared: HashMap<String, Vec<u32>>,
    stems: HashMap<String, Vec<u32>>,
}

fn joined(text: &str) -> String {
    let mut out = String::new();
    words(text, |word| out.push_str(word));
    out
}

fn is_generic_stem(name: &str) -> bool {
    matches!(
        name,
        "index" | "main" | "mod" | "lib" | "test" | "types" | "util" | "utils"
    )
}

fn is_code_like(name: &str) -> bool {
    let bytes = name.as_bytes();
    bytes.windows(2).any(|pair| {
        (pair[0].is_ascii_lowercase() || pair[0].is_ascii_digit()) && pair[1].is_ascii_uppercase()
    }) || name
        .trim_matches('_')
        .split('_')
        .filter(|part| part.bytes().any(|byte| byte.is_ascii_alphanumeric()))
        .count()
        > 1
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct Named {
    pub(crate) paths: BTreeSet<String>,
    pub(crate) symbols: Vec<String>,
}

fn path_runs(text: &str) -> impl Iterator<Item = (usize, &str)> {
    let inside = |ch: char| {
        ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$' | '@' | '.' | '+' | '/' | '-')
    };
    let mut rest = 0;
    std::iter::from_fn(move || {
        let start = rest + text[rest..].find(inside)?;
        let end = text[start..]
            .find(|ch| !inside(ch))
            .map_or(text.len(), |at| start + at);
        rest = end;
        let run = text[start..end].trim_end_matches(['@', '.', '+', '/', '-']);
        Some((start, run))
    })
}

fn qualified_names(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let starts = |at: usize| {
        bytes
            .get(at)
            .is_some_and(|byte| byte.is_ascii_alphabetic() || matches!(byte, b'_' | b'$'))
    };
    let continues = |at: usize| {
        bytes
            .get(at)
            .is_some_and(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$'))
    };
    let mut names = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        if !starts(at) {
            at += 1;
            while continues(at) && !starts(at) {
                at += 1;
            }
            continue;
        }
        let start = at;
        loop {
            while continues(at) {
                at += 1;
            }
            let next = if bytes[at..].starts_with(b"::") {
                at + 2
            } else if bytes.get(at) == Some(&b'.') {
                at + 1
            } else {
                break;
            };
            if !starts(next) {
                break;
            }
            at = next;
        }
        names.push(&text[start..at]);
    }
    names
}

impl FileCorpus {
    pub(crate) fn new(files: &BTreeMap<String, FileFacts>) -> Self {
        let mut out = Self::default();
        for (path, facts) in files {
            if crate::context::is_document(path) {
                out.documents
                    .insert(path, path, facts.words.split_whitespace(), "", 1.0);
            } else if is_rankable_code(path) && !facts.words.is_empty() {
                let id = out.code.len() as u32;
                let prior = if is_test(path) { TEST_PRIOR } else { 1.0 }
                    * if facts.symbols.is_empty() {
                        UNDECLARED_PRIOR
                    } else {
                        1.0
                    };
                out.code.insert(
                    path,
                    path,
                    facts.words.split_whitespace(),
                    &facts.symbols.join(" "),
                    prior,
                );
                let name = path.rsplit('/').next().unwrap_or(path);
                let stem = name.rsplit_once('.').map_or(name, |(stem, _)| stem);
                out.ids.insert(path.clone(), id);
                out.by_name.entry(name.to_owned()).or_default().push(id);
                out.stems.entry(joined(stem)).or_default().push(id);
                for symbol in facts.symbols.iter().collect::<BTreeSet<_>>() {
                    out.declared.entry(symbol.clone()).or_default().push(id);
                }
            }
        }
        out
    }

    pub(crate) fn id(&self, path: &str) -> Option<usize> {
        self.ids.get(path).map(|id| *id as usize)
    }

    pub(crate) fn path(&self, id: usize) -> &str {
        &self.code.keys[id]
    }

    pub(crate) fn prior(&self, id: usize) -> f64 {
        self.code.priors[id]
    }

    fn exact(&self, token: &str) -> Option<&str> {
        let mut tail = token;
        loop {
            if let Some((path, _)) = self.ids.get_key_value(tail) {
                if tail.len() == token.len() || path.contains('/') {
                    return Some(path);
                }
            }
            tail = tail.split_once('/')?.1;
        }
    }

    fn few<'a>(&'a self, ids: impl Iterator<Item = &'a u32>, into: &mut BTreeSet<String>) -> bool {
        let ids: Vec<_> = ids.collect();
        if (1..=MAX_NAME_MATCHES).contains(&ids.len()) {
            into.extend(ids.iter().map(|id| self.path(**id as usize).to_owned()));
        }
        !ids.is_empty()
    }

    pub(crate) fn named(&self, text: &str) -> Named {
        let mut paths = BTreeSet::new();
        let mut resolved = BTreeSet::new();
        let mut prose = text.as_bytes().to_vec();
        for (start, run) in path_runs(text) {
            if !run.contains(['.', '/']) {
                continue;
            }
            let mut token = run;
            while let Some(rest) = token.strip_prefix("./") {
                token = rest;
            }
            let exact = self.exact(token);
            if let Some(path) = exact {
                paths.insert(path.to_owned());
            }
            if exact.is_none() || !token.contains('/') {
                let name = token.rsplit('/').next().unwrap_or(token);
                let suffix = format!("/{token}");
                let found = self.by_name.get(name).into_iter().flatten().filter(|id| {
                    let path = self.path(**id as usize);
                    path == token || path.ends_with(&suffix)
                });
                if self.few(found, &mut paths) {
                    resolved.insert(token);
                }
            }
            if exact.is_some() || token.contains('/') {
                prose[start..start + run.len()].fill(b' ');
            }
        }
        let prose = String::from_utf8(prose).expect("only whole ASCII runs are blanked");
        let quoted: BTreeSet<&str> = prose
            .lines()
            .flat_map(|line| line.split('`').skip(1).step_by(2))
            .map(|span| span.strip_suffix("()").unwrap_or(span))
            .collect();
        let (mut strong, mut weak) = (Vec::new(), Vec::new());
        for name in qualified_names(&prose) {
            if resolved.contains(name) {
                continue;
            }
            let parts: Vec<&str> = name.split("::").flat_map(|part| part.split('.')).collect();
            let explicit = quoted.contains(name) || name.contains("::");
            for part in parts.iter().skip(parts.len().saturating_sub(2)) {
                if part.len() < 3 {
                    continue;
                }
                if explicit || is_code_like(part) {
                    strong.push(*part);
                } else if parts.len() > 1 {
                    weak.push(*part);
                }
            }
        }
        for name in strong.iter().collect::<BTreeSet<_>>() {
            self.few(self.declared.get(*name).into_iter().flatten(), &mut paths);
            if !is_generic_stem(name) {
                self.few(
                    self.stems.get(&joined(name)).into_iter().flatten(),
                    &mut paths,
                );
            }
        }
        let mut seen = BTreeSet::new();
        Named {
            paths,
            symbols: strong
                .into_iter()
                .chain(weak)
                .filter(|name| seen.insert(*name))
                .map(str::to_owned)
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(text: &str, symbols: &[&str]) -> FileFacts {
        FileFacts {
            words: file_words(text.as_bytes()),
            symbols: symbols.iter().map(ToString::to_string).collect(),
            ..FileFacts::default()
        }
    }

    fn corpus(files: &[(&str, &str, &[&str])]) -> FileCorpus {
        FileCorpus::new(
            &files
                .iter()
                .map(|(path, text, symbols)| (path.to_string(), facts(text, symbols)))
                .collect(),
        )
    }

    fn query(text: &str, emphasis: Emphasis) -> WordQuery {
        WordQuery::new(&[QueryText {
            text: text.into(),
            emphasis,
        }])
    }

    #[test]
    fn words_split_on_case_and_punctuation() {
        assert_eq!(
            distinct("readHTTPBody2X snake_case é-b")
                .into_iter()
                .collect::<Vec<_>>(),
            ["b", "case", "httpbody2", "read", "snake", "x"]
        );
        assert_eq!(file_words(b"a\0b"), "");
    }

    #[test]
    fn paths_and_first_lines_outweigh_bodies_and_tests_rank_lower() {
        let files = corpus(&[
            ("src/billing.rs", "fn a() {}", &["a"]),
            ("src/other.rs", "billing", &["b"]),
            ("tests/billing.rs", "fn a() {}", &["a"]),
            ("src/billing.yaml", "fn a() {}", &[]),
        ]);
        let ranked: Vec<_> = files
            .code
            .rank(&query("billing", Emphasis::Nothing), 9, &|_| true)
            .into_iter()
            .map(|hit| hit.key)
            .collect();
        assert_eq!(
            ranked,
            [
                "src/billing.rs",
                "tests/billing.rs",
                "src/billing.yaml",
                "src/other.rs"
            ]
        );
        let files = corpus(&[("a.rs", "alpha", &["x"]), ("b.rs", "beta", &["y"])]);
        let hits = files
            .code
            .rank(&query("beta\nalpha", Emphasis::FirstLine), 9, &|_| true);
        assert_eq!(hits[0].key, "b.rs");
        assert_eq!(hits[0].words, ["beta"]);
    }

    #[test]
    fn prompts_name_files_by_path_suffix_symbol_and_stem() {
        let files = corpus(&[
            ("app/src/engine.rs", "x", &["run_engine"]),
            ("app/src/util.rs", "x", &["help"]),
            ("web/NavBar.tsx", "x", &["other"]),
            ("a/index.js", "x", &["common"]),
            ("b/index.js", "x", &["common"]),
            ("c/index.js", "x", &["common"]),
            ("d/index.js", "x", &["common"]),
        ]);
        let named = |text: &str| files.named(text).paths.into_iter().collect::<Vec<_>>();
        assert_eq!(
            named("See /home/me/app/src/util.rs:12."),
            ["app/src/util.rs"]
        );
        assert_eq!(named("fix src/engine.rs"), ["app/src/engine.rs"]);
        assert_eq!(named("call `run_engine()` first"), ["app/src/engine.rs"]);
        assert_eq!(named("the navBar is wrong"), ["web/NavBar.tsx"]);
        assert!(named("index.js and `common` are ambiguous").is_empty());
        assert_eq!(
            files
                .named("é `help` engine::start and plain words")
                .symbols,
            ["help", "engine", "start"]
        );
    }
}
