//! Full-text search types.

use serde::{Deserialize, Serialize};

/// Content type for search results
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum SearchContentType {
    Issue,
    Comment,
    Artifact,
    Event,
    Message,
    Post,
    #[serde(rename = "post_comment")]
    PostComment,
    Tenet,
    /// One row of a thread's own database.
    #[serde(rename = "thread_row")]
    ThreadRow,
    /// One `cairn://help` page: a resource kind's, or the general one.
    Help,
    /// One text file of a project's default-branch tree.
    File,
    /// Library definitions in force, one type per library kind.
    Skill,
    Agent,
    Recipe,
    Workflow,
    Response,
    Route,
}

impl SearchContentType {
    pub const ALL: [SearchContentType; 17] = [
        SearchContentType::Issue,
        SearchContentType::Comment,
        SearchContentType::Artifact,
        SearchContentType::Event,
        SearchContentType::Message,
        SearchContentType::Post,
        SearchContentType::PostComment,
        SearchContentType::Tenet,
        SearchContentType::ThreadRow,
        SearchContentType::Help,
        SearchContentType::File,
        SearchContentType::Skill,
        SearchContentType::Agent,
        SearchContentType::Recipe,
        SearchContentType::Workflow,
        SearchContentType::Response,
        SearchContentType::Route,
    ];

    /// The library definition types.
    pub const LIBRARY: [SearchContentType; 6] = [
        SearchContentType::Skill,
        SearchContentType::Agent,
        SearchContentType::Recipe,
        SearchContentType::Workflow,
        SearchContentType::Response,
        SearchContentType::Route,
    ];

    pub fn is_library(&self) -> bool {
        Self::LIBRARY.contains(self)
    }

    /// Types whose documents come from an external source (see
    /// `cairn_db::storage::ExternalSource`) rather than a database row.
    pub fn is_external(&self) -> bool {
        matches!(self, SearchContentType::Help | SearchContentType::File) || self.is_library()
    }

    /// The kind search presents to readers. Internal types that are one kind
    /// to a reader share it: a post comment is a `comment`, and an indexed
    /// transcript event is a `chat_turn`.
    pub fn public_kind(&self) -> &'static str {
        match self {
            SearchContentType::Issue => "issue",
            SearchContentType::Comment | SearchContentType::PostComment => "comment",
            SearchContentType::Artifact => "artifact",
            SearchContentType::Event => "chat_turn",
            SearchContentType::Message => "message",
            SearchContentType::Post => "post",
            SearchContentType::Tenet => "tenet",
            SearchContentType::ThreadRow => "thread_row",
            SearchContentType::Help => "help",
            SearchContentType::File => "file",
            SearchContentType::Skill => "skill",
            SearchContentType::Agent => "agent",
            SearchContentType::Recipe => "recipe",
            SearchContentType::Workflow => "workflow",
            SearchContentType::Response => "response",
            SearchContentType::Route => "route",
        }
    }

    /// The internal types one public kind covers; empty for an unknown kind.
    pub fn from_public_kinds(kind: &str) -> Vec<SearchContentType> {
        Self::ALL
            .into_iter()
            .filter(|content_type| content_type.public_kind() == kind)
            .collect()
    }
}

impl std::fmt::Display for SearchContentType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SearchContentType::Issue => write!(f, "issue"),
            SearchContentType::Comment => write!(f, "comment"),
            SearchContentType::Artifact => write!(f, "artifact"),
            SearchContentType::Event => write!(f, "event"),
            SearchContentType::Message => write!(f, "message"),
            SearchContentType::Post => write!(f, "post"),
            SearchContentType::PostComment => write!(f, "post_comment"),
            SearchContentType::Tenet => write!(f, "tenet"),
            SearchContentType::ThreadRow => write!(f, "thread_row"),
            SearchContentType::Help => write!(f, "help"),
            SearchContentType::File => write!(f, "file"),
            SearchContentType::Skill => write!(f, "skill"),
            SearchContentType::Agent => write!(f, "agent"),
            SearchContentType::Recipe => write!(f, "recipe"),
            SearchContentType::Workflow => write!(f, "workflow"),
            SearchContentType::Response => write!(f, "response"),
            SearchContentType::Route => write!(f, "route"),
        }
    }
}

impl std::str::FromStr for SearchContentType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "issue" => Ok(SearchContentType::Issue),
            "comment" => Ok(SearchContentType::Comment),
            "artifact" => Ok(SearchContentType::Artifact),
            "event" => Ok(SearchContentType::Event),
            "message" => Ok(SearchContentType::Message),
            "post" => Ok(SearchContentType::Post),
            "post_comment" => Ok(SearchContentType::PostComment),
            "tenet" => Ok(SearchContentType::Tenet),
            "thread_row" => Ok(SearchContentType::ThreadRow),
            "help" => Ok(SearchContentType::Help),
            "file" => Ok(SearchContentType::File),
            "skill" => Ok(SearchContentType::Skill),
            "agent" => Ok(SearchContentType::Agent),
            "recipe" => Ok(SearchContentType::Recipe),
            "workflow" => Ok(SearchContentType::Workflow),
            "response" => Ok(SearchContentType::Response),
            "route" => Ok(SearchContentType::Route),
            _ => Err(format!("Unknown content type: {}", s)),
        }
    }
}

/// A single search result.
///
/// Transcript (event) results are HOTSPOTS, not individual events: adjacent
/// matches within one node's conversation are merged into a span whose row
/// carries the peak hit's snippet, the number of matches merged (`hit_count`),
/// and the turn range the stretch covers. Every other content type produces one
/// row per document, with `hit_count` 1 and no turn range.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchResult {
    /// ID in the source table
    pub id: String,
    /// Type of content: 'issue', 'comment', 'artifact', 'event'
    pub content_type: SearchContentType,
    /// Project ID
    pub project_id: String,
    /// Issue ID (None for project-level chats)
    pub issue_id: Option<String>,
    /// Job ID (None for issues/comments)
    pub job_id: Option<String>,
    /// Title or label for the result
    pub title: String,
    /// Highlighted snippet with match context
    pub snippet: String,
    /// Relevance score, ordered descending — but NOT on a stable scale.
    ///
    /// When only the text index answers, this is its combined relevance and
    /// recency score (BM25-derived, single digits). When the semantic lane also
    /// answers, both lanes are fused by reciprocal rank and this becomes the
    /// fused score (around 0.016), because the lanes' own units are not
    /// comparable. So the magnitude depends on whether a lane happened to
    /// answer: order by it, never threshold on it.
    pub rank: f64,
    /// Creation timestamp
    pub created_at: i64,
    /// URI for direct navigation (e.g., cairn://PROJECT/123)
    pub uri: String,
    /// Issue number for context (None for issues themselves)
    pub issue_number: Option<i32>,
    /// Issue title for context (None for issues themselves)
    pub issue_title: Option<String>,
    /// Addressable node segment for navigation (`jobs.uri_segment` of the node
    /// job; the PARENT's segment when the hit belongs to a sub-agent task).
    /// This is the segment URIs and app routes address, not the display
    /// `jobs.node_name` — `builder`, never `Builder`.
    pub node_segment: Option<String>,
    /// Task segment when the hit belongs to a sub-agent task job
    /// (`jobs.uri_segment` of the task), else None.
    pub task_segment: Option<String>,
    /// Execution sequence for navigation (from executions.seq)
    pub exec_seq: Option<i32>,
    /// Matches merged into this row: >1 only for a transcript span.
    ///
    /// For a text span this counts matching EVENTS. For a span only the
    /// semantic lane found it counts matching TURNS, since that lane retrieves
    /// turns — so a semantic-only row reports how much of the conversation was
    /// on topic, not how many times the query's words appear (which is zero, or
    /// the text lane would have found it too).
    pub hit_count: usize,
    /// First turn of a transcript span (`turns.sequence` in the node's primary
    /// session). None when the hit is not an addressable transcript span.
    pub turn_start: Option<i32>,
    /// Last turn of a transcript span; equals `turn_start` for a single turn.
    pub turn_end: Option<i32>,
}

/// Search filters for narrowing results
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SearchFilters {
    /// Filter to specific project
    pub project_id: Option<String>,
    /// Filter to specific issue
    pub issue_id: Option<String>,
    /// Filter to everything under one thread, by thread id: its own chat, and
    /// the documents of its issues and their sub-issues.
    pub thread_id: Option<String>,
    /// Filter to specific content types
    pub content_types: Option<Vec<String>>,
    /// Filter to an author-role facet: `assistant`/`user`/`tool` for events,
    /// `user`/`agent` for comments. Empty for issues/artifacts/messages.
    pub role: Option<String>,
    /// Match the query against the title field only (the `in=title` axis).
    #[serde(default)]
    pub title_only: bool,
    /// Match only against the selected verified authored-text projection.
    #[serde(default)]
    pub authored: Option<cairn_common::contract::AuthoredSearch>,
    /// Only include results after this timestamp
    pub since: Option<i64>,
    /// Only include results created at or before this timestamp.
    pub until: Option<i64>,
    /// Content types (internal names) a result must not have. Applied as
    /// must-not terms inside the index query, before its limit.
    #[serde(default)]
    pub exclude_content_types: Vec<String>,
    /// Source keys (`{content_type}:{id}`) a result must not have, applied
    /// like `exclude_content_types`: the asking turn's own events.
    #[serde(default)]
    pub exclude_keys: Vec<String>,
    /// Source-key prefixes a result must not start with, applied like
    /// `exclude_keys`: everything under a path a read predicate refuses now.
    #[serde(default)]
    pub exclude_key_prefixes: Vec<String>,
    /// The one project whose `file` documents may match; files of every
    /// other project are must-not. `None` restricts nothing (a caller that
    /// may see no files excludes the type instead).
    #[serde(default)]
    pub file_project: Option<String>,
    /// The one scope whose library documents may match: a project id, or
    /// empty for the workspace's. A project search would otherwise also see
    /// the workspace scope, which it shares with workspace posts.
    #[serde(default)]
    pub library_project: Option<String>,
    /// Maximum results to return; `None` is every match. A model-facing
    /// search pages this itself (see `cairn_core::search::search_content`).
    pub limit: Option<usize>,
}
