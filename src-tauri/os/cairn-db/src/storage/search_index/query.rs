use std::ops::Bound;
use std::sync::Arc;

use tantivy::query::{
    BooleanQuery, BoostQuery, ConstScoreQuery, EnableScoring, FuzzyTermQuery, Occur, PhraseQuery,
    Query, RangeQuery, TermQuery, Weight,
};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocAddress, DocSet, Score, Searcher, Term};

use super::group::{Group, GroupStatistics};
use super::terms::{QueryPhrase, QueryTerm, QueryTerms, QuotedPhrase, Sought};
use super::SearchIndex;
use crate::models::{SearchContentType, SearchFilters, SearchOrder};
use crate::storage::DbResult;

const TITLE_BOOST: tantivy::Score = 2.0;

const FORM_WEIGHT: Score = 0.5;

const TOKENS_PER_REQUIRED_MATCH: usize = 3;

pub(super) struct PreparedQuery {
    pub(super) snippet: Box<dyn Query>,
    pub(super) search: Box<dyn Query>,
    pub(super) coverage: Coverage,
    pub(super) held: Coverage,
    pub(super) exact: u64,
    pub(super) sought: Sought,
}

pub(super) struct Coverage(Vec<(u32, Box<dyn Query>)>);

pub(super) type WordWeights = Arc<Vec<(u32, Box<dyn Weight>)>>;

impl Coverage {
    pub(super) fn weights(&self, searcher: &Searcher) -> DbResult<WordWeights> {
        let weights = self
            .0
            .iter()
            .map(|(bit, clause)| {
                Ok((
                    *bit,
                    clause.weight(EnableScoring::disabled_from_searcher(searcher))?,
                ))
            })
            .collect::<DbResult<Vec<_>>>()?;
        Ok(Arc::new(weights))
    }

    pub(super) fn held_by(
        &self,
        searcher: &Searcher,
        addresses: &[DocAddress],
    ) -> DbResult<Vec<u64>> {
        let mut held = vec![0u64; addresses.len()];
        let mut order: Vec<usize> = (0..addresses.len()).collect();
        order
            .sort_by_key(|&position| (addresses[position].segment_ord, addresses[position].doc_id));
        for (bit, weight) in self.weights(searcher)?.iter() {
            let mut open: Option<(u32, Box<dyn tantivy::query::Scorer>)> = None;
            for &position in &order {
                let DocAddress {
                    segment_ord,
                    doc_id,
                } = addresses[position];
                if open
                    .as_ref()
                    .is_none_or(|(segment, _)| *segment != segment_ord)
                {
                    let scorer = weight.scorer(searcher.segment_reader(segment_ord), 1.0)?;
                    open = Some((segment_ord, scorer));
                }
                let Some((_, scorer)) = open.as_mut() else {
                    continue;
                };
                let at = if scorer.doc() < doc_id {
                    scorer.seek(doc_id)
                } else {
                    scorer.doc()
                };
                if at == doc_id {
                    held[position] |= 1 << bit;
                }
            }
        }
        Ok(held)
    }
}

impl SearchIndex {
    pub(super) fn prepared_query(
        &self,
        searcher: &Searcher,
        query: &str,
        filters: &SearchFilters,
        project_ids: Option<&[String]>,
    ) -> DbResult<Option<PreparedQuery>> {
        let query = query.trim();
        if query.is_empty()
            || filters
                .content_types
                .as_ref()
                .is_some_and(|content_types| content_types.is_empty())
        {
            return Ok(None);
        }
        let fields = self.filtered_query_fields(filters.title_only, filters.authored)?;
        let statistics = GroupStatistics::new(self, searcher, Group::of(filters))?;
        let terms = self.terms_in(searcher, &statistics, query, &fields, filters.order)?;
        let Some((text_query, coverage, held)) =
            self.build_text_query(&terms, &fields, filters.order)
        else {
            return Ok(None);
        };
        let snippet = text_query.box_clone();
        let search = self.filtered_query(text_query, filters, project_ids);
        Ok(Some(PreparedQuery {
            snippet,
            search,
            coverage,
            held,
            exact: terms.exact_mask(),
            sought: terms.sought(),
        }))
    }

    pub(super) fn build_text_query(
        &self,
        terms: &QueryTerms,
        fields: &[Field],
        order: SearchOrder,
    ) -> Option<(Box<dyn Query>, Coverage, Coverage)> {
        if terms.quoted.iter().any(|phrase| !phrase.in_corpus)
            || (order.is_dated() && terms.phrases.iter().any(|phrase| !phrase.in_corpus))
        {
            return None;
        }
        let live: Vec<(u32, Box<dyn Query>)> = terms
            .terms
            .iter()
            .enumerate()
            .filter(|(_, term)| term.in_corpus)
            .map(|(bit, term)| (bit as u32, self.word_clause(term, term.prefix, fields)))
            .collect();
        let phrases: Vec<&QueryPhrase> = terms
            .phrases
            .iter()
            .filter(|phrase| phrase.in_corpus)
            .collect();
        let words: Option<Box<dyn Query>> = match live.len() {
            0 => None,
            1 => Some(live[0].1.box_clone()),
            count => {
                let clauses: Vec<(Occur, Box<dyn Query>)> = live
                    .iter()
                    .map(|(_, clause)| (Occur::Should, clause.box_clone()))
                    .collect();
                Some(Box::new(BooleanQuery::with_minimum_required_clauses(
                    clauses,
                    if order.is_dated() {
                        count
                    } else if terms.quoted.is_empty() {
                        required_matches(count)
                    } else {
                        1
                    },
                )))
            }
        };
        let beside = if order.is_dated() {
            Occur::Must
        } else {
            Occur::Should
        };
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = words
            .into_iter()
            .chain(
                phrases
                    .iter()
                    .map(|phrase| self.phrase_clause(&phrase.tokens, fields, true)),
            )
            .map(|clause| (beside, clause))
            .collect();
        clauses.extend(
            terms
                .quoted
                .iter()
                .map(|phrase| (Occur::Must, self.quoted_clause(phrase, fields))),
        );
        let text_query: Box<dyn Query> = match clauses.len() {
            0 => return None,
            1 => clauses.remove(0).1,
            _ => Box::new(BooleanQuery::new(clauses)),
        };
        let clauses = |keep_word: fn(&QueryTerm) -> bool, keep_phrase: fn(&QueryPhrase) -> bool| {
            Coverage(
                terms
                    .terms
                    .iter()
                    .enumerate()
                    .filter(|(_, term)| keep_word(term))
                    .map(|(bit, term)| (bit as u32, self.word_clause(term, false, fields)))
                    .chain(
                        terms
                            .phrases
                            .iter()
                            .filter(|phrase| keep_phrase(phrase))
                            .map(|phrase| {
                                (
                                    phrase.bit,
                                    self.phrase_clause(&phrase.tokens, fields, false),
                                )
                            }),
                    )
                    .collect(),
            )
        };
        Some((
            text_query,
            clauses(|term| term.distinctive, |phrase| phrase.counted),
            clauses(|term| term.in_corpus, |phrase| phrase.in_corpus),
        ))
    }

    fn word_clause(&self, term: &QueryTerm, prefix: bool, fields: &[Field]) -> Box<dyn Query> {
        let typed = self.token_clause(&term.text, prefix, fields);
        if term.forms.is_empty() {
            return typed;
        }
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![(Occur::Should, typed)];
        for form in &term.forms {
            let words: Vec<&str> = form.split(' ').collect();
            let clause = if words.len() > 1 {
                self.phrase_clause(&words, fields, true)
            } else {
                self.token_clause(form, false, fields)
            };
            clauses.push((
                Occur::Should,
                Box::new(BoostQuery::new(clause, FORM_WEIGHT)),
            ));
        }
        Box::new(BooleanQuery::new(clauses))
    }

    fn quoted_clause(&self, phrase: &QuotedPhrase, fields: &[Field]) -> Box<dyn Query> {
        // WHY: tantivy's PhraseQuery panics on fewer than two terms.
        if let [(_, token)] = phrase.tokens.as_slice() {
            return self.token_clause(token, false, fields);
        }
        let inner: Vec<(Occur, Box<dyn Query>)> = fields
            .iter()
            .map(|&field| {
                let adjacent: Box<dyn Query> = Box::new(PhraseQuery::new_with_offset(
                    phrase
                        .tokens
                        .iter()
                        .map(|(position, token)| (*position, Term::from_field_text(field, token)))
                        .collect(),
                ));
                (
                    Occur::Should,
                    boost_if(adjacent, field == self.fields.title),
                )
            })
            .collect();
        Box::new(BooleanQuery::new(inner))
    }

    fn phrase_clause<S: AsRef<str>>(
        &self,
        words: &[S],
        fields: &[Field],
        boost: bool,
    ) -> Box<dyn Query> {
        let inner: Vec<(Occur, Box<dyn Query>)> = fields
            .iter()
            .map(|&field| {
                let phrase: Box<dyn Query> = Box::new(PhraseQuery::new(
                    words
                        .iter()
                        .map(|word| Term::from_field_text(field, word.as_ref()))
                        .collect(),
                ));
                (
                    Occur::Should,
                    boost_if(phrase, boost && field == self.fields.title),
                )
            })
            .collect();
        Box::new(BooleanQuery::new(inner))
    }

    fn token_clause(&self, token: &str, is_last: bool, fields: &[Field]) -> Box<dyn Query> {
        let mut inner: Vec<(Occur, Box<dyn Query>)> = Vec::new();
        for &field in fields {
            let boost_title = field == self.fields.title;
            let exact: Box<dyn Query> = Box::new(TermQuery::new(
                Term::from_field_text(field, token),
                IndexRecordOption::WithFreqs,
            ));
            inner.push((Occur::Should, boost_if(exact, boost_title)));

            if is_last {
                let prefix: Box<dyn Query> = Box::new(FuzzyTermQuery::new_prefix(
                    Term::from_field_text(field, token),
                    0,
                    true,
                ));
                inner.push((Occur::Should, boost_if(prefix, boost_title)));
            }
        }
        Box::new(BooleanQuery::new(inner))
    }

    fn filtered_query(
        &self,
        text_query: Box<dyn Query>,
        filters: &SearchFilters,
        project_ids: Option<&[String]>,
    ) -> Box<dyn Query> {
        let mut clauses = vec![(Occur::Must, text_query)];
        if let Some(project_ids) = project_ids {
            let allowed = project_ids
                .iter()
                .map(|id| {
                    (
                        Occur::Should,
                        self.exact_filter_query(self.fields.project_id, id),
                    )
                })
                .collect();
            clauses.push((Occur::Must, Box::new(BooleanQuery::new(allowed))));
        }

        if let Some(ref project_id) = filters.project_id {
            clauses.push((
                Occur::Must,
                self.exact_filter_query(self.fields.project_id, project_id),
            ));
        }

        let scoped = |field, value: &str| -> Box<dyn Query> {
            let own = self.exact_filter_query(field, value);
            if !filters.tables_beside_scope {
                return own;
            }
            let table = SearchContentType::DbTable.to_string();
            Box::new(BooleanQuery::new(vec![
                (Occur::Should, own),
                (
                    Occur::Should,
                    self.exact_filter_query(self.fields.content_type, &table),
                ),
            ]))
        };
        if let Some(ref issue_id) = filters.issue_id {
            clauses.push((Occur::Must, scoped(self.fields.issue_id, issue_id)));
        }

        if let Some(ref thread_id) = filters.thread_id {
            clauses.push((Occur::Must, scoped(self.fields.thread_id, thread_id)));
        }

        if let Some(ref content_types) = filters.content_types {
            let type_clauses = content_types
                .iter()
                .map(|content_type| {
                    (
                        Occur::Should,
                        self.exact_filter_query(self.fields.content_type, content_type),
                    )
                })
                .collect();
            clauses.push((Occur::Must, Box::new(BooleanQuery::new(type_clauses))));
        }

        if let Some(ref role) = filters.role {
            clauses.push((Occur::Must, self.exact_filter_query(self.fields.role, role)));
        }

        // WHY: external documents have no date and are indexed at 0.
        let since = filters.since.max(filters.order.is_dated().then_some(1));
        if let Some(since) = since {
            let since_query = RangeQuery::new(
                Bound::Included(Term::from_field_i64(self.fields.created_at, since)),
                Bound::Unbounded,
            );
            clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(Box::new(since_query), 0.0)),
            ));
        }

        if let Some(until) = filters.until {
            let until_query = RangeQuery::new(
                Bound::Unbounded,
                Bound::Included(Term::from_field_i64(self.fields.created_at, until)),
            );
            clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(Box::new(until_query), 0.0)),
            ));
        }

        // WHY: a tantivy must-not clause needs a positive sibling, which the text query is.
        for content_type in &filters.exclude_content_types {
            clauses.push((
                Occur::MustNot,
                self.exact_filter_query(self.fields.content_type, content_type),
            ));
        }
        for key in &filters.exclude_keys {
            clauses.push((
                Occur::MustNot,
                self.exact_filter_query(self.fields.source_key, key),
            ));
        }
        for prefix in &filters.exclude_key_prefixes {
            clauses.push((Occur::MustNot, self.key_prefix_query(prefix)));
        }
        if Group::of(filters) == Group::Records {
            for content_type in SearchContentType::ALL
                .iter()
                .filter(|content_type| content_type.is_external())
            {
                clauses.push((
                    Occur::MustNot,
                    self.exact_filter_query(self.fields.content_type, &content_type.to_string()),
                ));
            }
        }
        if let Some(scope) = &filters.library_project {
            let library = SearchContentType::LIBRARY
                .iter()
                .map(|content_type| {
                    (
                        Occur::Should,
                        self.exact_filter_query(
                            self.fields.content_type,
                            &content_type.to_string(),
                        ),
                    )
                })
                .collect();
            clauses.push((
                Occur::MustNot,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        Box::new(BooleanQuery::new(library)) as Box<dyn Query>,
                    ),
                    (
                        Occur::MustNot,
                        self.exact_filter_query(self.fields.project_id, scope),
                    ),
                ])),
            ));
        }
        if let Some(project) = &filters.file_project {
            clauses.push((
                Occur::MustNot,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        self.exact_filter_query(
                            self.fields.content_type,
                            &SearchContentType::File.to_string(),
                        ),
                    ),
                    (
                        Occur::MustNot,
                        self.exact_filter_query(self.fields.project_id, project),
                    ),
                ])),
            ));
        }

        if clauses.len() == 1 {
            clauses.pop().expect("text query must be present").1
        } else {
            Box::new(BooleanQuery::new(clauses))
        }
    }

    fn key_prefix_query(&self, prefix: &str) -> Box<dyn Query> {
        let term = |text: &str| Term::from_field_text(self.fields.source_key, text);
        let upper = prefix_successor(prefix)
            .map_or(Bound::Unbounded, |upper| Bound::Excluded(term(&upper)));
        Box::new(ConstScoreQuery::new(
            Box::new(RangeQuery::new(Bound::Included(term(prefix)), upper)),
            0.0,
        ))
    }

    pub(super) fn exact_filter_query(&self, field: Field, value: &str) -> Box<dyn Query> {
        Box::new(ConstScoreQuery::new(
            Box::new(TermQuery::new(
                Term::from_field_text(field, value),
                IndexRecordOption::Basic,
            )),
            0.0,
        ))
    }

    pub(super) fn job_events_query(&self, job_id: &str) -> Box<dyn Query> {
        let term = |field, value: &str| -> Box<dyn Query> {
            Box::new(TermQuery::new(
                Term::from_field_text(field, value),
                IndexRecordOption::Basic,
            ))
        };
        Box::new(BooleanQuery::new(vec![
            (
                Occur::Must,
                term(
                    self.fields.content_type,
                    &SearchContentType::Event.to_string(),
                ),
            ),
            (Occur::Must, term(self.fields.job_id, job_id)),
        ]))
    }
}

fn prefix_successor(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        if let Some(next) = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

pub(super) fn required_matches(token_count: usize) -> usize {
    if token_count == 0 {
        return 0;
    }
    (1 + (token_count - 1) / TOKENS_PER_REQUIRED_MATCH).min(token_count)
}

fn boost_if(query: Box<dyn Query>, apply: bool) -> Box<dyn Query> {
    if apply {
        Box::new(BoostQuery::new(query, TITLE_BOOST))
    } else {
        query
    }
}
