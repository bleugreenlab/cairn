use std::collections::HashSet;

use tantivy::collector::Count;
use tantivy::query::{Bm25StatisticsProvider, PhraseQuery};
use tantivy::schema::Field;
use tantivy::tokenizer::TokenStream;
use tantivy::{Searcher, Term};

use super::group::{Group, GroupStatistics};
use super::query_text::{commit_id, identifier, split_quoted, unit_forms, Stems};
use super::SearchIndex;
use crate::models::{SearchFilters, SearchOrder};
use crate::storage::{DbError, DbResult};

const DISTINCTIVE_SHARE: f64 = 0.001;

// WHY: measured on bench/search-ranking subsamples of 300 to 10,000 documents: 15
// recovered the accuracy the share alone lost, and a larger floor lost top-ten hits.
const DISTINCTIVE_FLOOR: f64 = 15.0;

const EXACT_SHARE: f64 = 0.01;

const MAX_FORMS: usize = 32;

const FORM_SCAN_LIMIT: usize = 4096;

pub const MAX_QUERY_TERMS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryTerm {
    pub text: String,
    pub prefix: bool,
    pub in_corpus: bool,
    pub doc_freq: u64,
    pub distinctive: bool,
    pub forms: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPhrase {
    pub text: String,
    pub tokens: Vec<String>,
    pub bit: u32,
    pub doc_freq: u64,
    pub in_corpus: bool,
    pub counted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotedPhrase {
    pub text: String,
    pub tokens: Vec<(usize, String)>,
    pub in_corpus: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryTerms {
    pub terms: Vec<QueryTerm>,
    pub phrases: Vec<QueryPhrase>,
    pub quoted: Vec<QuotedPhrase>,
    pub num_docs: u64,
}

impl QueryTerms {
    pub fn counted_mask(&self) -> u64 {
        self.terms
            .iter()
            .enumerate()
            .filter(|(_, term)| term.distinctive)
            .fold(0, |mask, (bit, _)| mask | 1 << bit)
    }

    pub fn exact_mask(&self) -> u64 {
        self.phrases
            .iter()
            .filter(|phrase| phrase.counted)
            .fold(0, |mask, phrase| mask | 1 << phrase.bit)
    }

    pub fn counted(&self) -> Vec<&str> {
        self.terms
            .iter()
            .filter(|term| term.distinctive)
            .map(|term| term.text.as_str())
            .collect()
    }

    pub(super) fn sought(&self) -> Sought {
        let quoted = |phrase: &QuotedPhrase| {
            phrase
                .tokens
                .iter()
                .map(|(_, token)| token.clone())
                .collect::<Vec<_>>()
        };
        Sought {
            quoted: self
                .quoted
                .iter()
                .map(|phrase| quoted(phrase).join(" "))
                .collect(),
            words: self
                .terms
                .iter()
                .filter(|term| term.in_corpus)
                .flat_map(|term| {
                    std::iter::once(term.text.clone()).chain(
                        term.forms
                            .iter()
                            .filter(|form| !form.contains(' '))
                            .cloned(),
                    )
                })
                .chain(self.quoted.iter().flat_map(quoted))
                .collect(),
        }
    }

    pub fn dead(&self) -> Vec<&str> {
        self.terms
            .iter()
            .filter(|term| !term.in_corpus)
            .map(|term| term.text.as_str())
            .chain(
                self.quoted
                    .iter()
                    .filter(|phrase| !phrase.in_corpus)
                    .map(|phrase| phrase.text.as_str()),
            )
            .collect()
    }
}

#[derive(Default)]
pub(super) struct Sought {
    pub(super) quoted: Vec<String>,
    pub(super) words: Vec<String>,
}

impl SearchIndex {
    fn query_fields(&self, title_only: bool) -> Vec<Field> {
        if title_only {
            vec![self.fields.title]
        } else {
            vec![self.fields.title, self.fields.body]
        }
    }

    pub(super) fn snippet_field(
        &self,
        authored: Option<cairn_common::contract::AuthoredSearch>,
    ) -> DbResult<Field> {
        match authored {
            Some(cairn_common::contract::AuthoredSearch::Operator) => {
                self.fields.operator_authored.ok_or_else(|| {
                    DbError::Search(
                        "Verified operator search requires the pending search index upgrade".into(),
                    )
                })
            }
            None => Ok(self.fields.body),
        }
    }

    pub(super) fn filtered_query_fields(
        &self,
        title_only: bool,
        authored: Option<cairn_common::contract::AuthoredSearch>,
    ) -> DbResult<Vec<Field>> {
        if authored.is_some() {
            Ok(vec![self.snippet_field(authored)?])
        } else {
            Ok(self.query_fields(title_only))
        }
    }

    pub fn query_terms_for_filters(
        &self,
        query: &str,
        filters: &SearchFilters,
    ) -> DbResult<QueryTerms> {
        let searcher = self.reader.searcher();
        let statistics = GroupStatistics::new(self, &searcher, Group::of(filters))?;
        self.terms_in(
            &searcher,
            &statistics,
            query,
            &self.filtered_query_fields(filters.title_only, filters.authored)?,
            filters.order,
        )
    }

    pub fn analyze(&self, text: &str) -> DbResult<Vec<String>> {
        self.tokenize(text)
    }

    pub fn query_terms(&self, query: &str, title_only: bool) -> DbResult<QueryTerms> {
        let searcher = self.reader.searcher();
        let statistics = GroupStatistics::new(self, &searcher, Group::Records)?;
        self.terms_in(
            &searcher,
            &statistics,
            query,
            &self.query_fields(title_only),
            SearchOrder::Relevance,
        )
    }

    pub(super) fn terms_in(
        &self,
        searcher: &Searcher,
        statistics: &GroupStatistics<'_>,
        query: &str,
        fields: &[Field],
        order: SearchOrder,
    ) -> DbResult<QueryTerms> {
        let num_docs = statistics.total_num_docs()?;
        let floor = |share: f64| (share * num_docs as f64).max(DISTINCTIVE_FLOOR);

        let (spans, loose) = split_quoted(query);
        let query = loose.as_str();
        let mut quoted: Vec<QuotedPhrase> = Vec::new();
        for span in spans {
            let tokens = self.positioned_tokens(span)?;
            if tokens.is_empty() || quoted.iter().any(|phrase| phrase.tokens == tokens) {
                continue;
            }
            let mut in_corpus = true;
            for (_, token) in &tokens {
                in_corpus &= statistics.doc_freq_in(token, fields)? > 0;
            }
            quoted.push(QuotedPhrase {
                text: format!("\"{}\"", span.trim()),
                tokens,
                in_corpus,
            });
        }

        let mut phrases: Vec<QueryPhrase> = Vec::new();
        let mut identifier_words: HashSet<String> = HashSet::new();
        for chunk in query.split_whitespace() {
            let Some(text) = identifier(chunk) else {
                continue;
            };
            let tokens = self.tokenize(text)?;
            if tokens.len() < 2
                || phrases.len() >= MAX_QUERY_TERMS / 2
                || phrases.iter().any(|phrase| phrase.tokens == tokens)
            {
                continue;
            }
            identifier_words.extend(tokens.iter().cloned());
            phrases.push(QueryPhrase {
                text: text.to_string(),
                tokens,
                bit: 0,
                doc_freq: 0,
                in_corpus: false,
                counted: false,
            });
        }

        let tokens = self.tokenize(query)?;
        let last = tokens.len().saturating_sub(1);
        let mut terms: Vec<QueryTerm> = Vec::new();
        for (index, token) in tokens.iter().enumerate() {
            let prefix = (index == last && !order.is_dated()) || commit_id(token);
            if let Some(term) = terms.iter_mut().find(|term| term.text == *token) {
                term.prefix |= prefix;
            } else if terms.len() + phrases.len() < MAX_QUERY_TERMS {
                terms.push(QueryTerm {
                    text: token.clone(),
                    prefix,
                    in_corpus: false,
                    doc_freq: 0,
                    distinctive: false,
                    forms: Vec::new(),
                });
            }
        }

        let mut stems = Stems::new();
        for term in &mut terms {
            let expands = term.text.chars().count() >= 4
                && !term.text.chars().any(|c| c.is_ascii_digit())
                && !identifier_words.contains(&term.text);
            if expands {
                term.forms = self.stem_forms(searcher, &mut stems, &term.text, fields)?;
            }
        }
        for (carriers, form) in unit_forms(query) {
            for term in terms
                .iter_mut()
                .filter(|term| carriers.contains(&term.text))
            {
                if !term.forms.contains(&form) {
                    term.forms.push(form.clone());
                }
            }
        }

        let threshold = floor(DISTINCTIVE_SHARE);
        for term in &mut terms {
            let mut freq = statistics.doc_freq_in(&term.text, fields)?;
            for form in &term.forms {
                let words: Vec<&str> = form.split(' ').collect();
                freq += if words.len() > 1 {
                    self.phrase_freq(searcher, &words, fields)?
                } else {
                    statistics.doc_freq_in(form, fields)?
                };
            }
            term.doc_freq = freq;
            term.in_corpus = freq > 0 || self.prefix_in_corpus(searcher, term, fields)?;
            term.distinctive = freq > 0 && (freq as f64) < threshold;
        }

        let exact_threshold = floor(EXACT_SHARE);
        for (offset, phrase) in phrases.iter_mut().enumerate() {
            phrase.bit = (terms.len() + offset) as u32;
            let mut rarest = u64::MAX;
            for token in &phrase.tokens {
                rarest = rarest.min(statistics.doc_freq_in(token, fields)?);
            }
            phrase.doc_freq = rarest;
            phrase.in_corpus = rarest > 0;
            phrase.counted = phrase.in_corpus && (rarest as f64) < exact_threshold;
        }
        Ok(QueryTerms {
            terms,
            phrases,
            quoted,
            num_docs,
        })
    }

    fn phrase_freq(&self, searcher: &Searcher, words: &[&str], fields: &[Field]) -> DbResult<u64> {
        let mut freq = 0;
        for &field in fields {
            let phrase = PhraseQuery::new(
                words
                    .iter()
                    .map(|word| Term::from_field_text(field, word))
                    .collect(),
            );
            freq = freq.max(searcher.search(&phrase, &Count)? as u64);
        }
        Ok(freq)
    }

    fn stem_forms(
        &self,
        searcher: &Searcher,
        stems: &mut Stems,
        word: &str,
        fields: &[Field],
    ) -> DbResult<Vec<String>> {
        let stem = stems.of(word);
        let trimmed = stem.trim_end_matches(['e', 'i']);
        let start = if trimmed.chars().count() >= 3 {
            trimmed
        } else {
            stem.as_str()
        };
        let mut forms: Vec<String> = Vec::new();
        let mut read: HashSet<Vec<u8>> = HashSet::new();
        for segment in searcher.segment_readers() {
            for &field in fields {
                let index = segment.inverted_index(field)?;
                let mut stream = index.terms().range().ge(start.as_bytes()).into_stream()?;
                let mut scanned = 0;
                while scanned < FORM_SCAN_LIMIT && stream.advance() {
                    let key = stream.key();
                    if !key.starts_with(start.as_bytes()) {
                        break;
                    }
                    scanned += 1;
                    if !read.insert(key.to_vec()) {
                        continue;
                    }
                    let Ok(candidate) = std::str::from_utf8(key) else {
                        continue;
                    };
                    if candidate != word && stems.of(candidate) == stem {
                        forms.push(candidate.to_string());
                        if forms.len() >= MAX_FORMS {
                            return Ok(forms);
                        }
                    }
                }
            }
        }
        forms.sort();
        Ok(forms)
    }

    fn prefix_in_corpus(
        &self,
        searcher: &Searcher,
        term: &QueryTerm,
        fields: &[Field],
    ) -> DbResult<bool> {
        if !term.prefix {
            return Ok(false);
        }
        for segment in searcher.segment_readers() {
            for &field in fields {
                let index = segment.inverted_index(field)?;
                let mut stream = index
                    .terms()
                    .range()
                    .ge(term.text.as_bytes())
                    .into_stream()?;
                if stream.advance() && stream.key().starts_with(term.text.as_bytes()) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn tokenize(&self, query: &str) -> DbResult<Vec<String>> {
        Ok(self
            .positioned_tokens(query)?
            .into_iter()
            .map(|(_, token)| token)
            .collect())
    }

    fn positioned_tokens(&self, query: &str) -> DbResult<Vec<(usize, String)>> {
        let mut analyzer = self.index.tokenizers().get("default").ok_or_else(|| {
            DbError::Search("default search tokenizer not registered".to_string())
        })?;
        let mut stream = analyzer.token_stream(query);
        let mut tokens = Vec::new();
        while stream.advance() {
            let token = stream.token();
            if !token.text.is_empty() {
                tokens.push((token.position, token.text.clone()));
            }
        }
        Ok(tokens)
    }
}
