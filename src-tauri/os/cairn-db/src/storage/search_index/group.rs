use std::collections::HashMap;
use std::sync::Mutex;

use tantivy::collector::{Count, DocSetCollector};
use tantivy::query::{Bm25StatisticsProvider, BooleanQuery, Occur, Query, TermQuery};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{Searcher, Term};

use super::SearchIndex;
use crate::models::{SearchContentType, SearchFilters};
use crate::storage::DbResult;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Group {
    Records,
    Outside,
}

impl Group {
    pub fn of(filters: &SearchFilters) -> Self {
        match &filters.content_types {
            Some(types)
                if !types.is_empty()
                    && types.iter().all(|content_type| {
                        content_type
                            .parse::<SearchContentType>()
                            .is_ok_and(|content_type| content_type.is_external())
                    }) =>
            {
                Group::Outside
            }
            _ => Group::Records,
        }
    }
}

pub(super) struct GroupStatistics<'a> {
    searcher: &'a Searcher,
    group: Group,
    outside: Box<dyn Query>,
    outside_docs: u64,
    outside_tokens: Mutex<HashMap<Field, u64>>,
    generation: u64,
    cache: &'a Mutex<Option<OutsideTotals>>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct OutsideTotals {
    generation: u64,
    docs: u64,
    tokens: HashMap<Field, u64>,
}

impl<'a> GroupStatistics<'a> {
    pub(super) fn new(
        index: &'a SearchIndex,
        searcher: &'a Searcher,
        group: Group,
    ) -> DbResult<Self> {
        let generation = searcher.generation().generation_id();
        let cached = index
            .outside_totals
            .lock()
            .ok()
            .and_then(|cache| cache.clone())
            .filter(|totals| totals.generation == generation);
        let outside: Box<dyn Query> = Box::new(BooleanQuery::new(
            SearchContentType::ALL
                .iter()
                .filter(|content_type| content_type.is_external())
                .map(|content_type| {
                    (
                        Occur::Should,
                        index.exact_filter_query(
                            index.fields.content_type,
                            &content_type.to_string(),
                        ),
                    )
                })
                .collect(),
        ));
        let (outside_docs, tokens) = match cached {
            Some(totals) => (totals.docs, totals.tokens),
            None => (
                searcher.search(outside.as_ref(), &Count)? as u64,
                HashMap::new(),
            ),
        };
        Ok(Self {
            searcher,
            group,
            outside,
            outside_docs,
            outside_tokens: Mutex::new(tokens),
            generation,
            cache: &index.outside_totals,
        })
    }

    fn remember(&self) {
        let tokens = self
            .outside_tokens
            .lock()
            .map(|tokens| tokens.clone())
            .unwrap_or_default();
        if let Ok(mut cache) = self.cache.lock() {
            *cache = Some(OutsideTotals {
                generation: self.generation,
                docs: self.outside_docs,
                tokens,
            });
        }
    }

    fn outside_doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        if self.outside_docs == 0 {
            return Ok(0);
        }
        let query = BooleanQuery::new(vec![
            (
                Occur::Must,
                Box::new(TermQuery::new(term.clone(), IndexRecordOption::Basic)) as Box<dyn Query>,
            ),
            (Occur::Must, self.outside.box_clone()),
        ]);
        Ok(self.searcher.search(&query, &Count)? as u64)
    }

    fn outside_token_count(&self, field: Field) -> tantivy::Result<u64> {
        if let Some(tokens) = self
            .outside_tokens
            .lock()
            .ok()
            .and_then(|cache| cache.get(&field).copied())
        {
            return Ok(tokens);
        }
        let mut tokens = 0u64;
        if self.outside_docs > 0 {
            for address in self
                .searcher
                .search(self.outside.as_ref(), &DocSetCollector)?
            {
                tokens += u64::from(
                    self.searcher
                        .segment_reader(address.segment_ord)
                        .get_fieldnorms_reader(field)?
                        .fieldnorm(address.doc_id),
                );
            }
        }
        if let Ok(mut cache) = self.outside_tokens.lock() {
            cache.insert(field, tokens);
        }
        self.remember();
        Ok(tokens)
    }

    pub(super) fn doc_freq_in(&self, text: &str, fields: &[Field]) -> DbResult<u64> {
        let mut freq = 0;
        for &field in fields {
            freq = freq.max(Bm25StatisticsProvider::doc_freq(
                self,
                &Term::from_field_text(field, text),
            )?);
        }
        Ok(freq)
    }
}

impl Bm25StatisticsProvider for GroupStatistics<'_> {
    fn total_num_tokens(&self, field: Field) -> tantivy::Result<u64> {
        let outside = self.outside_token_count(field)?;
        Ok(match self.group {
            Group::Outside => outside,
            Group::Records => self
                .searcher
                .total_num_tokens(field)?
                .saturating_sub(outside),
        })
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(match self.group {
            Group::Outside => self.outside_docs,
            Group::Records => self
                .searcher
                .total_num_docs()?
                .saturating_sub(self.outside_docs),
        })
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        let outside = self.outside_doc_freq(term)?;
        Ok(match self.group {
            Group::Outside => outside,
            Group::Records => self.searcher.doc_freq(term)?.saturating_sub(outside),
        })
    }
}
