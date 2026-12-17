//! Full-text search types.

use std::ops::Range;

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
    /// The passage that matched, as runs of plain text marked matched or not.
    pub snippet: Vec<ExcerptSpan>,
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

/// The passage of a document a hit shows: plain text with no markup or
/// entities, and the byte ranges in it that hold the query's words.
///
/// Where the passage starts or ends inside its document, it is cut at
/// whitespace and marked with `…`, so a word, identifier or address is shown
/// whole or not at all. Runs of whitespace are one space. Each reader renders
/// it: a text reply prints `text` unmarked, and the app highlights
/// `highlights` (as [`ExcerptSpan`]s).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Excerpt {
    pub text: String,
    pub highlights: Vec<Range<usize>>,
}

/// One run of an excerpt's text and whether it is a match: the excerpt as
/// the app receives it, so no reader converts byte offsets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcerptSpan {
    pub text: String,
    pub matched: bool,
}

const LEADING_CUT: &str = "\u{2026} ";
const TRAILING_CUT: &str = " \u{2026}";
/// The whole text of a passage that held no whole token: something was
/// there, and none of it could be shown unbroken.
const OMITTED: &str = "\u{2026}";

impl Excerpt {
    /// `body`'s first `max_chars` characters or fewer, cut at whitespace.
    pub fn head(body: &str, max_chars: usize) -> Self {
        let end = body
            .char_indices()
            .nth(max_chars)
            .map_or(body.len(), |(at, _)| at);
        Self::cut(body, 0, end, Vec::new())
    }

    /// `fragment`, a passage of `body`, with `highlights` as byte ranges into
    /// `fragment`. A fragment not found in `body` is shown as it is.
    pub fn of_fragment(body: &str, fragment: &str, highlights: &[Range<usize>]) -> Self {
        let Some(start) = body.find(fragment) else {
            return Self::cut(fragment, 0, fragment.len(), highlights.to_vec());
        };
        let highlights = highlights
            .iter()
            .map(|range| range.start + start..range.end + start)
            .collect();
        Self::cut(body, start, start + fragment.len(), highlights)
    }

    /// `body[start..end]` as an excerpt, `highlights` given as byte ranges
    /// into `body`. An end inside a token drops that partial token. A passage
    /// with no whole token left is [`OMITTED`]: a lone `…`, never a broken
    /// address or an empty line that hides the cut.
    fn cut(body: &str, mut start: usize, mut end: usize, highlights: Vec<Range<usize>>) -> Self {
        if splits_token(body, start) {
            start = body[start..end]
                .find(char::is_whitespace)
                .map_or(end, |space| start + space);
        }
        if splits_token(body, end) {
            end = body[start..end]
                .rfind(char::is_whitespace)
                .map_or(start, |space| start + space);
        }
        let kept = &body[start..end];
        let trimmed = kept.trim_start();
        start += kept.len() - trimmed.len();
        end = start + trimmed.trim_end().len();
        if start >= end {
            if body.trim().is_empty() {
                return Self::default();
            }
            return Self {
                text: OMITTED.to_string(),
                highlights: Vec::new(),
            };
        }

        let mut text = String::new();
        if !body[..start].trim().is_empty() {
            text.push_str(LEADING_CUT);
        }
        // Each byte offset of the kept passage, at a character start, mapped
        // to its offset in `text`; a whitespace run maps to its one space.
        let mut map = vec![0; end - start + 1];
        let mut in_space = false;
        for (at, ch) in body[start..end].char_indices() {
            if ch.is_whitespace() {
                if !in_space {
                    text.push(' ');
                    in_space = true;
                }
                map[at] = text.len() - 1;
            } else {
                in_space = false;
                map[at] = text.len();
                text.push(ch);
            }
        }
        map[end - start] = text.len();
        let mut highlights: Vec<Range<usize>> = highlights
            .into_iter()
            .filter_map(|range| {
                let (from, to) = (range.start.max(start), range.end.min(end));
                (from < to && body.is_char_boundary(from) && body.is_char_boundary(to))
                    .then(|| map[from - start]..map[to - start])
            })
            .filter(|range| range.start < range.end)
            .collect();
        highlights.sort_by_key(|range| range.start);
        if !body[end..].trim().is_empty() {
            text.push_str(TRAILING_CUT);
        }
        Self { text, highlights }
    }

    /// The text without its cut marks: what the passage itself says.
    pub fn passage(&self) -> &str {
        if self.text == OMITTED {
            return "";
        }
        let text = self.text.strip_prefix(LEADING_CUT).unwrap_or(&self.text);
        text.strip_suffix(TRAILING_CUT).unwrap_or(text)
    }

    /// The text as runs, each matched or not, in order.
    /// A passage with nothing to show has no runs.
    pub fn spans(&self) -> Vec<ExcerptSpan> {
        let mut spans = Vec::new();
        if self.passage().is_empty() {
            return spans;
        }
        let mut at = 0;
        let push = |range: Range<usize>, matched: bool, spans: &mut Vec<ExcerptSpan>| {
            if let Some(text) = self.text.get(range).filter(|text| !text.is_empty()) {
                spans.push(ExcerptSpan {
                    text: text.to_string(),
                    matched,
                });
            }
        };
        for range in &self.highlights {
            if range.start < at || range.end > self.text.len() {
                continue;
            }
            push(at..range.start, false, &mut spans);
            push(range.clone(), true, &mut spans);
            at = range.end;
        }
        push(at..self.text.len(), false, &mut spans);
        spans
    }
}

/// Whether a cut at byte `at` of `body` falls inside a token: between two
/// characters neither of which is whitespace.
fn splits_token(body: &str, at: usize) -> bool {
    let before = body[..at].chars().next_back();
    let after = body[at..].chars().next();
    matches!((before, after), (Some(before), Some(after)) if !before.is_whitespace() && !after.is_whitespace())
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

#[cfg(test)]
mod excerpt_tests {
    use super::*;

    /// `fragment` of `body` with `words` (each found in `fragment`) highlighted.
    fn excerpt(body: &str, fragment: &str, words: &[&str]) -> Excerpt {
        let highlights: Vec<Range<usize>> = words
            .iter()
            .map(|word| {
                let at = fragment.find(word).unwrap();
                at..at + word.len()
            })
            .collect();
        Excerpt::of_fragment(body, fragment, &highlights)
    }

    fn highlighted(excerpt: &Excerpt) -> Vec<&str> {
        excerpt
            .highlights
            .iter()
            .map(|range| &excerpt.text[range.clone()])
            .collect()
    }

    #[test]
    fn a_cut_inside_a_word_drops_the_partial_word_and_marks_the_cut() {
        let cut = excerpt(
            "alpha bravo charlie delta echo",
            "avo charlie del",
            &["charlie"],
        );
        assert_eq!(cut.text, "\u{2026} charlie \u{2026}");
        assert_eq!(highlighted(&cut), ["charlie"]);
        assert_eq!(cut.passage(), "charlie");
    }

    #[test]
    fn a_passage_at_the_body_start_has_no_leading_mark() {
        let cut = excerpt("alpha bravo charlie", "alpha bravo", &["bravo"]);
        assert_eq!(cut.text, "alpha bravo \u{2026}");
        assert_eq!(highlighted(&cut), ["bravo"]);
        let whole = excerpt("alpha bravo", "alpha bravo", &[]);
        assert_eq!(whole.text, "alpha bravo");
    }

    #[test]
    fn an_address_or_identifier_is_dropped_whole_never_split() {
        let body = "see cairn://p/cairn/library/chat/turn/138 for more context here";
        let cut = excerpt(body, "p/cairn/library/chat/turn/138 for more", &["more"]);
        assert_eq!(cut.text, "\u{2026} for more \u{2026}");
        assert_eq!(highlighted(&cut), ["more"]);
        let snake = excerpt(
            "call render_places_now then stop",
            "call render_pl",
            &["call"],
        );
        assert_eq!(snake.text, "call \u{2026}");
    }

    #[test]
    fn multibyte_text_keeps_its_highlights_on_character_boundaries() {
        let cut = excerpt("naïve café résumé über alles", "fé résumé üb", &["résumé"]);
        assert_eq!(cut.text, "\u{2026} résumé \u{2026}");
        assert_eq!(highlighted(&cut), ["résumé"]);
    }

    #[test]
    fn whitespace_runs_are_one_space_and_highlights_follow() {
        let body = "one\n\n  two   three";
        let cut = excerpt(body, body, &["three"]);
        assert_eq!(cut.text, "one two three");
        assert_eq!(highlighted(&cut), ["three"]);
    }

    #[test]
    fn a_head_cuts_at_the_last_whitespace() {
        assert_eq!(
            Excerpt::head("alpha bravo charlie", 9).text,
            "alpha \u{2026}"
        );
        assert_eq!(Excerpt::head("alpha bravo", 50).text, "alpha bravo");
        // A passage that is one partial token is omitted, never shown broken.
        let partial = Excerpt::head("abcdefgh", 4);
        assert_eq!(partial.text, "\u{2026}");
        assert_eq!(partial.passage(), "");
        assert!(partial.spans().is_empty());
        assert_eq!(Excerpt::head("", 4), Excerpt::default());
    }

    #[test]
    fn a_passage_with_no_whole_token_is_omitted_not_broken() {
        // A long address at the body's start, longer than the excerpt.
        let url = format!("https://example.com/{}", "segment/".repeat(30));
        let head = Excerpt::head(&format!("{url} trailing words"), 150);
        assert_eq!(head.text, "\u{2026}");
        // A word's tail, a space, and the head of an address.
        let tails = excerpt("a match https://example.com", "tch https://ex", &[]);
        assert_eq!(tails.text, "\u{2026}");
        // The tails of two adjacent tokens around one space.
        let adjacent = excerpt("xxab cdyy", "ab cd", &["ab"]);
        assert_eq!(adjacent.text, "\u{2026}");
        assert!(adjacent.highlights.is_empty());
        // A whole word before the partial address survives with both marks.
        let word = excerpt(
            "a match https://example.com",
            " match https://ex",
            &["match"],
        );
        assert_eq!(word.text, "\u{2026} match \u{2026}");
        assert_eq!(highlighted(&word), ["match"]);
    }

    #[test]
    fn spans_alternate_plain_and_matched_runs() {
        let cut = excerpt(
            "it's the tantivy index",
            "it's the tantivy index",
            &["tantivy"],
        );
        assert_eq!(
            cut.spans(),
            [
                ExcerptSpan {
                    text: "it's the ".to_string(),
                    matched: false
                },
                ExcerptSpan {
                    text: "tantivy".to_string(),
                    matched: true
                },
                ExcerptSpan {
                    text: " index".to_string(),
                    matched: false
                },
            ]
        );
    }
}
