use serde_json::Value as JsonValue;
use tantivy::schema::{Field, TantivyDocument, Value};

use super::SearchIndex;
use crate::models::SearchContentType;
use crate::storage::{DbError, DbResult};

#[derive(Debug, Clone)]
pub(super) struct SearchDocument {
    pub(super) source_id: String,
    pub(super) content_type: SearchContentType,
    pub(super) project_id: String,
    pub(super) issue_id: Option<String>,
    pub(super) job_id: Option<String>,
    pub(super) thread_id: Option<String>,
    pub(super) role: String,
    pub(super) title: String,
    pub(super) body: String,
    pub(super) operator_authored: Option<String>,
    pub(super) authored_event: Option<(String, i32)>,
    pub(super) created_at: i64,
    pub(super) turn_id: Option<String>,
    pub(super) party_threads: Vec<String>,
    pub(super) party_issues: Vec<String>,
    pub(super) recipient_jobs: Vec<String>,
}

impl SearchDocument {
    pub(super) fn push_party_thread(&mut self, thread_id: String) {
        if self.thread_id.as_ref() != Some(&thread_id) && !self.party_threads.contains(&thread_id) {
            self.party_threads.push(thread_id);
        }
    }

    pub(super) fn push_party_issue(&mut self, issue_id: String) {
        if self.issue_id.as_ref() != Some(&issue_id) && !self.party_issues.contains(&issue_id) {
            self.party_issues.push(issue_id);
        }
    }
}

const MILLISECONDS_FLOOR: i64 = 100_000_000_000;

pub(super) const MAX_FUTURE_SECS: i64 = 30 * 365 * 24 * 60 * 60;

pub fn epoch_seconds(raw: i64) -> i64 {
    if raw >= MILLISECONDS_FLOOR {
        raw / 1000
    } else {
        raw
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FutureTimestamp {
    pub key: String,
    pub created_at: i64,
}

impl std::fmt::Display for FutureTimestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "search document {} is dated {} (epoch seconds), more than 30 years ahead; not indexed",
            self.key, self.created_at
        )
    }
}

impl std::error::Error for FutureTimestamp {}

pub(super) fn admit_time(document: &SearchDocument, now: i64) -> Result<(), FutureTimestamp> {
    if document.created_at > now.saturating_add(MAX_FUTURE_SECS) {
        return Err(FutureTimestamp {
            key: source_key(&document.content_type, &document.source_id),
            created_at: document.created_at,
        });
    }
    Ok(())
}

pub fn source_key(content_type: &SearchContentType, source_id: &str) -> String {
    format!("{content_type}:{source_id}")
}

impl SearchIndex {
    pub(super) fn tantivy_document(&self, document: SearchDocument) -> TantivyDocument {
        let mut doc = TantivyDocument::new();
        doc.add_text(
            self.fields.source_key,
            source_key(&document.content_type, &document.source_id),
        );
        doc.add_text(self.fields.source_id, document.source_id);
        doc.add_text(self.fields.content_type, document.content_type.to_string());
        doc.add_text(self.fields.project_id, document.project_id);
        doc.add_text(self.fields.issue_id, document.issue_id.unwrap_or_default());
        for issue_id in document.party_issues {
            doc.add_text(self.fields.issue_id, issue_id);
        }
        doc.add_text(self.fields.job_id, document.job_id.unwrap_or_default());
        doc.add_text(
            self.fields.thread_id,
            document.thread_id.unwrap_or_default(),
        );
        for thread_id in document.party_threads {
            doc.add_text(self.fields.thread_id, thread_id);
        }
        doc.add_text(self.fields.role, document.role);
        doc.add_text(self.fields.title, document.title);
        doc.add_text(self.fields.body, document.body);
        if let (Some(field), Some(text)) =
            (self.fields.operator_authored, document.operator_authored)
        {
            doc.add_text(field, text);
        }
        doc.add_i64(self.fields.created_at, document.created_at);
        doc
    }

    pub(super) fn stored_document(&self, doc: &TantivyDocument) -> DbResult<SearchDocument> {
        Ok(SearchDocument {
            source_id: doc_text(doc, self.fields.source_id)?,
            content_type: doc_text(doc, self.fields.content_type)?
                .parse::<SearchContentType>()
                .map_err(DbError::Search)?,
            project_id: doc_text(doc, self.fields.project_id)?,
            issue_id: empty_to_none(doc_text(doc, self.fields.issue_id)?),
            job_id: empty_to_none(doc_text(doc, self.fields.job_id)?),
            thread_id: empty_to_none(doc_text(doc, self.fields.thread_id)?),
            role: doc_text(doc, self.fields.role)?,
            title: doc_text(doc, self.fields.title)?,
            body: doc_text(doc, self.fields.body)?,
            operator_authored: self
                .fields
                .operator_authored
                .and_then(|field| doc_texts(doc, field).next()),
            authored_event: None,
            created_at: doc_i64(doc, self.fields.created_at)?,
            turn_id: None,
            party_threads: doc_texts(doc, self.fields.thread_id).skip(1).collect(),
            party_issues: doc_texts(doc, self.fields.issue_id).skip(1).collect(),
            recipient_jobs: Vec::new(),
        })
    }
}

pub(super) fn normalize_search_body(body: &str) -> String {
    if let Ok(value) = serde_json::from_str::<JsonValue>(body) {
        if let Some(text) = value.as_str() {
            return text.to_string();
        }
    }
    body.to_string()
}

pub(super) fn derive_role(content_type: &SearchContentType, title: &str) -> String {
    match content_type {
        SearchContentType::Event => match title {
            "assistant" | "text" => "assistant",
            "user" => "user",
            "tool_result" => "tool",
            _ => "",
        },
        SearchContentType::Comment => match title {
            "User Comment" => "user",
            "Agent Comment" => "agent",
            _ => "",
        },
        _ => "",
    }
    .to_string()
}

pub(super) fn empty_to_none(value: String) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value)
    }
}

pub(super) fn doc_text(doc: &TantivyDocument, field: Field) -> DbResult<String> {
    doc.get_first(field)
        .and_then(|value| value.as_str().map(ToString::to_string))
        .ok_or_else(|| DbError::Search(format!("missing stored text field {field:?}")))
}

pub(super) fn doc_texts(doc: &TantivyDocument, field: Field) -> impl Iterator<Item = String> + '_ {
    doc.get_all(field)
        .filter_map(|value| value.as_str().map(ToString::to_string))
}

pub(super) fn doc_i64(doc: &TantivyDocument, field: Field) -> DbResult<i64> {
    doc.get_first(field)
        .and_then(|value| value.as_i64())
        .ok_or_else(|| DbError::Search(format!("missing stored i64 field {field:?}")))
}
