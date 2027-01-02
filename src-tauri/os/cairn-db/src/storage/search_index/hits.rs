use std::collections::HashMap;

use tantivy::collector::{Count, TopDocs};
use tantivy::query::TermQuery;
use tantivy::schema::{Field, IndexRecordOption, TantivyDocument, Value};
use tantivy::snippet::SnippetGenerator;
use tantivy::{DocAddress, Term};

use super::group::{Group, GroupStatistics};
use super::rank::{ranked, RankKey};
use super::search_document::{doc_i64, doc_text, doc_texts, empty_to_none, source_key};
use super::snippet::{snippet_text, SNIPPET_CHARS};
use super::terms::{QueryTerms, Sought};
use super::{dated, SearchIndex};
use crate::models::{Excerpt, SearchContentType, SearchFilters, SearchOrder};
use crate::storage::{DbError, DbResult};

#[derive(Debug, Clone)]
pub struct SearchIndexHit {
    pub key: String,
    pub id: String,
    pub content_type: SearchContentType,
    pub project_id: String,
    pub issue_id: Option<String>,
    pub job_id: Option<String>,
    pub thread_id: Option<String>,
    issue_ids: Vec<String>,
    thread_ids: Vec<String>,
    role: String,
    pub title: String,
    pub snippet: Excerpt,
    pub rank: f64,
    pub matched: u64,
    pub created_at: i64,
}

impl SearchIndexHit {
    #[allow(clippy::too_many_arguments)]
    pub fn transcript(
        id: String,
        project_id: String,
        issue_id: Option<String>,
        job_id: Option<String>,
        title: String,
        snippet: Excerpt,
        rank: f64,
        created_at: i64,
    ) -> Self {
        Self {
            key: source_key(&SearchContentType::Event, &id),
            id,
            content_type: SearchContentType::Event,
            project_id,
            issue_ids: issue_id.iter().cloned().collect(),
            issue_id,
            job_id,
            thread_id: None,
            thread_ids: Vec::new(),
            role: String::new(),
            title,
            snippet,
            rank,
            matched: 0,
            created_at,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SearchKeyHits {
    pub hits: Vec<(String, f64)>,
    pub matched: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoredBody {
    pub body: String,
    pub snippet: Option<Excerpt>,
}

impl SearchIndex {
    pub fn search(
        &self,
        query: &str,
        filters: Option<SearchFilters>,
    ) -> DbResult<Vec<SearchIndexHit>> {
        self.search_scoped(query, filters, None)
    }

    // WHY: restrict by project before TopDocs, not after truncation.
    pub fn search_in_projects(
        &self,
        query: &str,
        filters: Option<SearchFilters>,
        project_ids: &[String],
    ) -> DbResult<Vec<SearchIndexHit>> {
        if project_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.search_scoped(query, filters, Some(project_ids))
    }

    fn search_scoped(
        &self,
        query: &str,
        filters: Option<SearchFilters>,
        project_ids: Option<&[String]>,
    ) -> DbResult<Vec<SearchIndexHit>> {
        let filters = filters.unwrap_or_default();
        let limit = filters.limit;
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let searcher = self.reader.searcher();
        let Some(prepared) = self.prepared_query(&searcher, query, &filters, project_ids)? else {
            return Ok(Vec::new());
        };
        let snippet_field = self.snippet_field(filters.authored)?;
        let mut snippet_generator =
            SnippetGenerator::create(&searcher, prepared.snippet.as_ref(), snippet_field)?;
        snippet_generator.set_max_num_chars(SNIPPET_CHARS);

        let collect = match limit {
            Some(limit) => limit,
            None => searcher.search(prepared.search.as_ref(), &Count)?,
        };
        if collect == 0 {
            return Ok(Vec::new());
        }
        let top_docs: Vec<(RankKey, DocAddress)> = if filters.order.is_dated() {
            let first = dated::FirstByDate {
                limit: collect,
                order: filters.order,
            };
            searcher
                .search(prepared.search.as_ref(), &first)?
                .into_iter()
                .map(|address| (RankKey::default(), address))
                .collect()
        } else {
            let coverage = prepared.coverage.weights(&searcher)?;
            let statistics = GroupStatistics::new(self, &searcher, Group::of(&filters))?;
            searcher.search_with_statistics_provider(
                prepared.search.as_ref(),
                &ranked(collect, coverage, prepared.exact, filters.order),
                &statistics,
            )?
        };
        let addresses: Vec<DocAddress> = top_docs.iter().map(|(_, address)| *address).collect();
        let held = prepared.held.held_by(&searcher, &addresses)?;

        let mut hits = Vec::new();
        for ((mut key, address), held) in top_docs.into_iter().zip(held) {
            key.matched = held;
            let doc = searcher.doc::<TantivyDocument>(address)?;
            let hit = self.hit_from_doc(
                &doc,
                key,
                &snippet_generator,
                snippet_field,
                &prepared.sought,
            )?;
            if hit_matches_filters(&hit, &filters) {
                hits.push(hit);
                if limit.is_some_and(|limit| hits.len() >= limit) {
                    break;
                }
            }
        }

        Ok(hits)
    }

    pub fn search_keys(
        &self,
        query: &str,
        filters: &SearchFilters,
        project_ids: Option<&[String]>,
        cap: Option<usize>,
    ) -> DbResult<SearchKeyHits> {
        if cap == Some(0) || project_ids.is_some_and(<[String]>::is_empty) {
            return Ok(SearchKeyHits::default());
        }
        let searcher = self.reader.searcher();
        let Some(prepared) = self.prepared_query(&searcher, query, filters, project_ids)? else {
            return Ok(SearchKeyHits::default());
        };
        let search_query = prepared.search;
        let exact = prepared.exact;
        let coverage = prepared.coverage.weights(&searcher)?;
        let statistics = GroupStatistics::new(self, &searcher, Group::of(filters))?;
        let (top_docs, matched) = match cap {
            Some(cap) => searcher.search_with_statistics_provider(
                search_query.as_ref(),
                &(ranked(cap, coverage, exact, filters.order), Count),
                &statistics,
            )?,
            None => {
                let matched = searcher.search(search_query.as_ref(), &Count)?;
                if matched == 0 {
                    return Ok(SearchKeyHits::default());
                }
                let top_docs = searcher.search_with_statistics_provider(
                    search_query.as_ref(),
                    &ranked(matched, coverage, exact, filters.order),
                    &statistics,
                )?;
                (top_docs, matched)
            }
        };
        let mut columns: HashMap<u32, Option<tantivy::columnar::StrColumn>> = HashMap::new();
        let mut hits = Vec::with_capacity(top_docs.len());
        for (rank, address) in top_docs {
            let column = columns.entry(address.segment_ord).or_insert_with(|| {
                searcher
                    .segment_reader(address.segment_ord)
                    .fast_fields()
                    .str("source_key")
                    .ok()
                    .flatten()
            });
            let Some(column) = column else {
                continue;
            };
            let Some(ord) = column.term_ords(address.doc_id).next() else {
                continue;
            };
            let mut key = String::new();
            if column.ord_to_str(ord, &mut key)? {
                hits.push((key, f64::from(rank.score)));
            }
        }
        Ok(SearchKeyHits { hits, matched })
    }

    pub fn stored_documents(
        &self,
        keys: &[String],
        query: Option<&str>,
    ) -> DbResult<HashMap<String, StoredBody>> {
        self.stored_documents_with_projection(keys, query, None)
    }

    pub fn stored_documents_for_snippets(
        &self,
        keys: &[String],
        query: &str,
        authored: cairn_common::contract::AuthoredSearch,
    ) -> DbResult<HashMap<String, StoredBody>> {
        self.stored_documents_with_projection(keys, Some(query), Some(authored))
    }

    fn stored_documents_with_projection(
        &self,
        keys: &[String],
        query: Option<&str>,
        authored: Option<cairn_common::contract::AuthoredSearch>,
    ) -> DbResult<HashMap<String, StoredBody>> {
        let searcher = self.reader.searcher();
        let fields = self.filtered_query_fields(false, authored)?;
        let snippet_field = self.snippet_field(authored)?;
        let group = if !keys.is_empty()
            && keys.iter().all(|key| {
                key.split_once(':')
                    .and_then(|(content_type, _)| content_type.parse::<SearchContentType>().ok())
                    .is_some_and(|content_type| content_type.is_external())
            }) {
            Group::Outside
        } else {
            Group::Records
        };
        let statistics = GroupStatistics::new(self, &searcher, group)?;
        let terms = match query.map(str::trim).filter(|query| !query.is_empty()) {
            Some(query) => Some(self.terms_in(
                &searcher,
                &statistics,
                query,
                &fields,
                SearchOrder::Relevance,
            )?),
            None => None,
        };
        let sought = terms.as_ref().map(QueryTerms::sought).unwrap_or_default();
        let snippet_generator = match &terms {
            Some(terms) => self
                .build_text_query(terms, &fields, SearchOrder::Relevance)
                .map(|(text_query, _, _)| {
                    SnippetGenerator::create(&searcher, text_query.as_ref(), snippet_field).map(
                        |mut generator| {
                            generator.set_max_num_chars(SNIPPET_CHARS);
                            generator
                        },
                    )
                })
                .transpose()?,
            None => None,
        };
        let mut stored = HashMap::with_capacity(keys.len());
        for key in keys {
            if stored.contains_key(key) {
                continue;
            }
            let term = TermQuery::new(
                Term::from_field_text(self.fields.source_key, key),
                IndexRecordOption::Basic,
            );
            let Some((_, address)) = searcher
                .search(&term, &TopDocs::with_limit(1).order_by_score())?
                .into_iter()
                .next()
            else {
                continue;
            };
            let doc = searcher.doc::<TantivyDocument>(address)?;
            let body = doc_text(&doc, self.fields.body)?;
            let snippet_body = doc
                .get_first(snippet_field)
                .and_then(|value| value.as_str());
            let snippet = snippet_generator
                .as_ref()
                .zip(snippet_body)
                .map(|(generator, text)| snippet_text(generator, &doc, text, &sought));
            stored.insert(key.clone(), StoredBody { body, snippet });
        }
        Ok(stored)
    }

    fn hit_from_doc(
        &self,
        doc: &TantivyDocument,
        key: RankKey,
        snippet_generator: &SnippetGenerator,
        snippet_field: Field,
        sought: &Sought,
    ) -> DbResult<SearchIndexHit> {
        let content_type: SearchContentType = doc_text(doc, self.fields.content_type)?
            .parse::<SearchContentType>()
            .map_err(DbError::Search)?;
        let body = doc_text(doc, snippet_field)?;

        Ok(SearchIndexHit {
            key: doc_text(doc, self.fields.source_key)?,
            id: doc_text(doc, self.fields.source_id)?,
            content_type,
            project_id: doc_text(doc, self.fields.project_id)?,
            issue_id: empty_to_none(doc_text(doc, self.fields.issue_id)?),
            job_id: empty_to_none(doc_text(doc, self.fields.job_id)?),
            thread_id: empty_to_none(doc_text(doc, self.fields.thread_id)?),
            issue_ids: doc_texts(doc, self.fields.issue_id)
                .filter(|value| !value.is_empty())
                .collect(),
            thread_ids: doc_texts(doc, self.fields.thread_id)
                .filter(|value| !value.is_empty())
                .collect(),
            role: doc_text(doc, self.fields.role)?,
            title: doc_text(doc, self.fields.title)?,
            snippet: snippet_text(snippet_generator, doc, &body, sought),
            rank: f64::from(key.score),
            matched: key.matched,
            created_at: doc_i64(doc, self.fields.created_at)?,
        })
    }
}

fn hit_matches_filters(hit: &SearchIndexHit, filters: &SearchFilters) -> bool {
    let beside = filters.tables_beside_scope && hit.content_type == SearchContentType::DbTable;
    if let Some(ref project_id) = filters.project_id {
        if &hit.project_id != project_id {
            return false;
        }
    }

    if let Some(ref issue_id) = filters.issue_id {
        if !beside && !hit.issue_ids.contains(issue_id) {
            return false;
        }
    }

    if let Some(ref thread_id) = filters.thread_id {
        if !beside && !hit.thread_ids.contains(thread_id) {
            return false;
        }
    }

    if let Some(ref content_types) = filters.content_types {
        if !content_types.contains(&hit.content_type.to_string()) {
            return false;
        }
    }

    if let Some(ref role) = filters.role {
        if &hit.role != role {
            return false;
        }
    }

    if let Some(since) = filters.since {
        if hit.created_at < since {
            return false;
        }
    }

    if filters.until.is_some_and(|until| hit.created_at > until) {
        return false;
    }

    if filters
        .exclude_content_types
        .contains(&hit.content_type.to_string())
        || filters.exclude_keys.contains(&hit.key)
        || filters
            .exclude_key_prefixes
            .iter()
            .any(|prefix| hit.key.starts_with(prefix.as_str()))
    {
        return false;
    }
    if Group::of(filters) == Group::Records && hit.content_type.is_external() {
        return false;
    }
    if filters.file_project.as_ref().is_some_and(|project| {
        hit.content_type == SearchContentType::File && &hit.project_id != project
    }) {
        return false;
    }
    if filters
        .library_project
        .as_ref()
        .is_some_and(|scope| hit.content_type.is_library() && &hit.project_id != scope)
    {
        return false;
    }

    true
}
