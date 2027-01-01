use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, OnceLock};

use cairn_codec::objects::ObjectStore;
use serde::Serialize;

use crate::facts::{read_source, FileFacts};
use crate::graph::ImpactGraph;
use crate::identifiers::{useful, MAX_POSTINGS};

const MAX_DOCS: usize = 768;
const MAX_PATH_TERMS: usize = 1024;
const MAX_MARKED_TERMS: usize = 512;
const MAX_OTHER_TERMS: usize = 1024;
const MAX_POSTINGS_PER_TERM: usize = 12;
pub const MAX_CONTEXT_FILES: usize = 24;
const MAX_FILE_SYMBOLS: usize = 12;

pub(crate) type Documents = BTreeMap<String, Vec<String>>;
pub(crate) type DocumentIndex = HashMap<String, Option<Vec<Arc<str>>>>;

pub fn skill_path_prefix() -> &'static str {
    static PREFIX: OnceLock<String> = OnceLock::new();
    PREFIX.get_or_init(|| cairn_config::project_source::tree_rel("skills/"))
}

pub(crate) fn is_document(path: &str) -> bool {
    (path.starts_with("docs/") || path.starts_with(crate::context::skill_path_prefix()))
        && path.ends_with(".md")
}

pub(crate) fn refresh_documents(
    store: &ObjectStore,
    files: &BTreeMap<String, FileFacts>,
    old: Option<&crate::graph::Stored>,
) -> Result<Documents, String> {
    let mut documents = Documents::new();
    for (path, facts) in [crate::context::skill_path_prefix(), "docs/"]
        .into_iter()
        .flat_map(|prefix| {
            files
                .range(prefix.to_owned()..)
                .take_while(move |(path, _)| path.starts_with(prefix))
        })
        .filter(|(path, _)| is_document(path) && path.len() <= 1024)
        .take(MAX_DOCS)
    {
        let previous = old
            .filter(|old| old.files.get(path).is_some_and(|old| old.oid == facts.oid))
            .and_then(|old| old.documents.get(path));
        let passage = match previous {
            Some(terms) => terms.clone(),
            None => read_source(store, &facts.oid)?
                .map(|bytes| document_terms(&String::from_utf8_lossy(&bytes)))
                .unwrap_or_default(),
        };
        documents.insert(path.clone(), passage);
    }
    Ok(documents)
}

fn terms(text: &str) -> impl Iterator<Item = &str> {
    text.split_whitespace()
        .filter(|word| !word.contains("://"))
        .flat_map(|word| {
            word.split(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '-' | '/' | '.')))
        })
        .map(|term| term.trim_end_matches('.').trim_start_matches("./"))
        .filter(|term| (3..=240).contains(&term.len()))
}

fn document_terms(text: &str) -> Vec<String> {
    let mut paths = BTreeSet::new();
    let mut marked = BTreeSet::new();
    let mut other = BTreeSet::new();
    for (index, passage) in text.split('`').enumerate() {
        for term in terms(passage) {
            if paths.len() < MAX_PATH_TERMS && term.contains(['/', '.']) {
                paths.insert(term);
            } else if marked.len() < MAX_MARKED_TERMS
                && (index % 2 == 1
                    || term.contains(['/', '_', '-'])
                    || term.chars().any(char::is_uppercase))
            {
                marked.insert(term);
            } else if other.len() < MAX_OTHER_TERMS {
                other.insert(term);
            }
        }
    }
    paths.extend(marked);
    paths.extend(other);
    paths.into_iter().map(str::to_owned).collect()
}

pub(crate) fn index(documents: &Documents) -> DocumentIndex {
    let mut index: DocumentIndex = HashMap::new();
    for (path, terms) in documents {
        let path: Arc<str> = Arc::from(path.as_str());
        for term in terms {
            let posting = index
                .entry(term.clone())
                .or_insert_with(|| Some(Vec::new()));
            if let Some(paths) = posting {
                if paths.len() == MAX_POSTINGS_PER_TERM {
                    *posting = None;
                } else {
                    paths.push(path.clone());
                }
            }
        }
    }
    index
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContextMatch {
    pub from: String,
    pub via: String,
    pub weight: f64,
}

#[derive(Clone, Default)]
pub struct TermIndex(HashMap<Box<str>, Vec<Arc<str>>>);

impl TermIndex {
    pub fn add(&mut self, key: &str, text: &str) {
        let key: Arc<str> = key.into();
        for term in terms(text).collect::<BTreeSet<_>>() {
            self.0.entry(term.into()).or_default().push(key.clone());
        }
    }

    pub fn matches<'a>(
        &'a self,
        context: &'a ContextTerms,
    ) -> impl Iterator<Item = (&'a ContextMatch, &'a [Arc<str>])> {
        context
            .matched
            .iter()
            .filter_map(|(term, hit)| Some((hit, self.0.get(term.as_str())?.as_slice())))
    }
}

#[derive(Debug, Clone)]
pub struct ContextTerms {
    matched: BTreeMap<String, ContextMatch>,
}

impl ContextTerms {
    pub fn matches<'a>(&'a self, text: &'a str) -> impl Iterator<Item = &'a ContextMatch> + 'a {
        let mut seen = BTreeSet::new();
        terms(text).filter_map(move |term| self.matched.get(term).filter(|_| seen.insert(term)))
    }

    pub fn match_text(&self, text: &str) -> Option<ContextMatch> {
        self.matches(text)
            .max_by(|a, b| {
                a.weight
                    .total_cmp(&b.weight)
                    .then_with(|| b.via.cmp(&a.via))
            })
            .cloned()
    }
}

fn record(matches: &mut BTreeMap<String, ContextMatch>, key: &str, path: &str, weight: f64) {
    if key.len() > 240 || matches.get(key).is_some_and(|hit| hit.weight >= weight) {
        return;
    }
    matches.insert(
        key.into(),
        ContextMatch {
            from: path.into(),
            via: key.into(),
            weight,
        },
    );
}

impl ImpactGraph {
    pub fn context_terms(&self, paths: &[String], symbols: &[String]) -> ContextTerms {
        let names: BTreeSet<_> = symbols
            .iter()
            .filter(|name| useful(name))
            .take(32)
            .collect();
        let mut matched = BTreeMap::new();
        for (i, path) in paths.iter().take(MAX_CONTEXT_FILES).enumerate() {
            let weight = 1.0 / (1.0 + i as f64 / 8.0);
            record(&mut matched, path, path, 3.0 * weight);
            if let Some(name) = self.layout.crate_name(path) {
                record(&mut matched, &name, path, weight);
                record(&mut matched, &name.replace('-', "_"), path, weight);
            }
            if let Some(facts) = self.stored.files.get(path) {
                for symbol in facts
                    .exported
                    .iter()
                    .chain(&facts.symbols)
                    .filter(|name| {
                        useful(name)
                            && self
                                .identifiers
                                .postings(name)
                                .is_some_and(|postings| postings.len() <= MAX_POSTINGS)
                    })
                    .take(MAX_FILE_SYMBOLS)
                {
                    record(&mut matched, symbol, path, 1.5 * weight);
                }
                for &symbol in &names {
                    if facts.symbols.contains(symbol) || facts.references.contains(symbol) {
                        record(&mut matched, symbol, path, 2.0 * weight);
                    }
                }
            }
        }
        matched.retain(|term, hit| {
            hit.via == hit.from || !matches!(self.documents.get(term), Some(None))
        });
        ContextTerms { matched }
    }

    pub fn linked_documents(
        &self,
        context: &ContextTerms,
        visible: &dyn Fn(&str) -> bool,
    ) -> Vec<(String, ContextMatch)> {
        let mut matches = BTreeMap::<&str, ContextMatch>::new();
        for (term, hit) in &context.matched {
            for path in self
                .documents
                .get(term)
                .and_then(Option::as_ref)
                .into_iter()
                .flatten()
                .map(AsRef::as_ref)
            {
                if matches.get(path).is_none_or(|old| old.weight < hit.weight) {
                    matches.insert(path, hit.clone());
                }
            }
        }
        let mut matches: Vec<_> = matches.into_iter().collect();
        matches.sort_by(|a, b| b.1.weight.total_cmp(&a.1.weight).then_with(|| a.0.cmp(b.0)));
        matches
            .into_iter()
            .filter(|(path, _)| visible(path))
            .take(MAX_CONTEXT_FILES)
            .map(|(path, hit)| (path.to_owned(), hit))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_references_outlast_plain_words_and_broad_postings_are_suppressed() {
        let prose = (0..1_200).map(|i| format!("word{i} ")).collect::<String>();
        let terms = document_terms(&format!(
            "{prose} src-tauri/os/file.rs `lowercase` cairn://p/p/1"
        ));
        assert!(terms.iter().any(|term| term == "src-tauri/os/file.rs"));
        assert!(terms.iter().any(|term| term == "lowercase"));
        assert!(!terms.iter().any(|term| term == "cairn"));

        let docs = (0..=MAX_POSTINGS_PER_TERM)
            .map(|i| {
                (
                    format!("docs/{i}.md"),
                    vec!["generic".into(), format!("specific{i}")],
                )
            })
            .collect();
        let index = index(&docs);
        assert!(matches!(index.get("generic"), Some(None)));
        assert_eq!(index["specific0"].as_ref().unwrap().len(), 1);
    }
}
