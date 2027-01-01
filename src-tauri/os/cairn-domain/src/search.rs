use std::ops::Range;

use serde::{Deserialize, Serialize};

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
    #[serde(rename = "thread_row")]
    ThreadRow,
    Thread,
    Question,
    Request,
    Notice,
    Help,
    File,
    Skill,
    Agent,
    Addon,
    Workflow,
    Response,
    Route,
    #[serde(rename = "db_table")]
    DbTable,
}

impl SearchContentType {
    pub const ALL: [SearchContentType; 22] = [
        SearchContentType::Issue,
        SearchContentType::Comment,
        SearchContentType::Artifact,
        SearchContentType::Event,
        SearchContentType::Message,
        SearchContentType::Post,
        SearchContentType::PostComment,
        SearchContentType::Tenet,
        SearchContentType::ThreadRow,
        SearchContentType::Thread,
        SearchContentType::Question,
        SearchContentType::Request,
        SearchContentType::Notice,
        SearchContentType::Help,
        SearchContentType::File,
        SearchContentType::Skill,
        SearchContentType::Agent,
        SearchContentType::Addon,
        SearchContentType::Workflow,
        SearchContentType::Response,
        SearchContentType::Route,
        SearchContentType::DbTable,
    ];

    pub const LIBRARY: [SearchContentType; 6] = [
        SearchContentType::Skill,
        SearchContentType::Agent,
        SearchContentType::Addon,
        SearchContentType::Workflow,
        SearchContentType::Response,
        SearchContentType::Route,
    ];

    pub fn is_library(&self) -> bool {
        Self::LIBRARY.contains(self)
    }

    pub fn is_external(&self) -> bool {
        matches!(
            self,
            SearchContentType::Help | SearchContentType::File | SearchContentType::DbTable
        ) || self.is_library()
    }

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
            SearchContentType::Thread => "thread",
            SearchContentType::Question => "question",
            SearchContentType::Request => "request",
            SearchContentType::Notice => "notice",
            SearchContentType::Help => "help",
            SearchContentType::File => "file",
            SearchContentType::Skill => "skill",
            SearchContentType::Agent => "agent",
            SearchContentType::Addon => "addon",
            SearchContentType::Workflow => "workflow",
            SearchContentType::Response => "response",
            SearchContentType::Route => "route",
            SearchContentType::DbTable => "db_table",
        }
    }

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
            SearchContentType::Thread => write!(f, "thread"),
            SearchContentType::Question => write!(f, "question"),
            SearchContentType::Request => write!(f, "request"),
            SearchContentType::Notice => write!(f, "notice"),
            SearchContentType::Help => write!(f, "help"),
            SearchContentType::File => write!(f, "file"),
            SearchContentType::Skill => write!(f, "skill"),
            SearchContentType::Agent => write!(f, "agent"),
            SearchContentType::Addon => write!(f, "addon"),
            SearchContentType::Workflow => write!(f, "workflow"),
            SearchContentType::Response => write!(f, "response"),
            SearchContentType::Route => write!(f, "route"),
            SearchContentType::DbTable => write!(f, "db_table"),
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
            "thread" => Ok(SearchContentType::Thread),
            "question" => Ok(SearchContentType::Question),
            "request" => Ok(SearchContentType::Request),
            "notice" => Ok(SearchContentType::Notice),
            "help" => Ok(SearchContentType::Help),
            "file" => Ok(SearchContentType::File),
            "skill" => Ok(SearchContentType::Skill),
            "agent" => Ok(SearchContentType::Agent),
            "addon" => Ok(SearchContentType::Addon),
            "workflow" => Ok(SearchContentType::Workflow),
            "response" => Ok(SearchContentType::Response),
            "route" => Ok(SearchContentType::Route),
            "db_table" => Ok(SearchContentType::DbTable),
            _ => Err(format!("Unknown content type: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchResult {
    pub id: String,
    pub content_type: SearchContentType,
    pub project_id: String,
    pub issue_id: Option<String>,
    pub job_id: Option<String>,
    pub title: String,
    pub snippet: Vec<ExcerptSpan>,
    pub rank: f64,
    pub created_at: i64,
    pub uri: String,
    pub issue_number: Option<i32>,
    pub issue_title: Option<String>,
    pub node_segment: Option<String>,
    pub task_segment: Option<String>,
    pub exec_seq: Option<i32>,
    pub hit_count: usize,
    pub turn_start: Option<i32>,
    pub turn_end: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Excerpt {
    pub text: String,
    pub highlights: Vec<Range<usize>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcerptSpan {
    pub text: String,
    pub matched: bool,
}

const LEADING_CUT: &str = "\u{2026} ";
const TRAILING_CUT: &str = " \u{2026}";
const OMITTED: &str = "\u{2026}";

impl Excerpt {
    pub fn head(body: &str, max_chars: usize) -> Self {
        let end = body
            .char_indices()
            .nth(max_chars)
            .map_or(body.len(), |(at, _)| at);
        Self::cut(body, 0, end, Vec::new())
    }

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
        let mut text_offset_of = vec![0; end - start + 1];
        let mut in_space = false;
        for (at, ch) in body[start..end].char_indices() {
            if ch.is_whitespace() {
                if !in_space {
                    text.push(' ');
                    in_space = true;
                }
                text_offset_of[at] = text.len() - 1;
            } else {
                in_space = false;
                text_offset_of[at] = text.len();
                text.push(ch);
            }
        }
        text_offset_of[end - start] = text.len();
        let mut highlights: Vec<Range<usize>> = highlights
            .into_iter()
            .filter_map(|range| {
                let (from, to) = (range.start.max(start), range.end.min(end));
                (from < to && body.is_char_boundary(from) && body.is_char_boundary(to))
                    .then(|| text_offset_of[from - start]..text_offset_of[to - start])
            })
            .filter(|range| range.start < range.end)
            .collect();
        highlights.sort_by_key(|range| range.start);
        if !body[end..].trim().is_empty() {
            text.push_str(TRAILING_CUT);
        }
        Self { text, highlights }
    }

    pub fn passage(&self) -> &str {
        if self.text == OMITTED {
            return "";
        }
        let text = self.text.strip_prefix(LEADING_CUT).unwrap_or(&self.text);
        text.strip_suffix(TRAILING_CUT).unwrap_or(text)
    }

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

fn splits_token(body: &str, at: usize) -> bool {
    let before = body[..at].chars().next_back();
    let after = body[at..].chars().next();
    matches!((before, after), (Some(before), Some(after)) if !before.is_whitespace() && !after.is_whitespace())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchOrder {
    #[default]
    Relevance,
    Oldest,
    Newest,
}

impl SearchOrder {
    pub fn is_dated(self) -> bool {
        self != Self::Relevance
    }

    pub fn precedence(self, position: i64) -> i64 {
        match self {
            Self::Relevance => 0,
            Self::Oldest => position.saturating_neg(),
            Self::Newest => position,
        }
    }
}

impl std::str::FromStr for SearchOrder {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "relevance" => Ok(Self::Relevance),
            "oldest" => Ok(Self::Oldest),
            "newest" => Ok(Self::Newest),
            other => Err(format!(
                "order is relevance, oldest or newest, not '{other}'"
            )),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SearchFilters {
    pub project_id: Option<String>,
    pub issue_id: Option<String>,
    pub thread_id: Option<String>,
    pub content_types: Option<Vec<String>>,
    pub role: Option<String>,
    #[serde(default)]
    pub title_only: bool,
    #[serde(default)]
    pub authored: Option<cairn_common::contract::AuthoredSearch>,
    pub since: Option<i64>,
    pub until: Option<i64>,
    #[serde(default)]
    pub exclude_content_types: Vec<String>,
    #[serde(default)]
    pub exclude_keys: Vec<String>,
    #[serde(default)]
    pub exclude_key_prefixes: Vec<String>,
    #[serde(default)]
    pub file_project: Option<String>,
    #[serde(default)]
    pub library_project: Option<String>,
    #[serde(default)]
    pub tables_beside_scope: bool,
    #[serde(default)]
    pub order: SearchOrder,
    pub limit: Option<usize>,
}

#[cfg(test)]
mod excerpt_tests {
    use super::*;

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
        let body = "see cairn://p/cairn/t/library/chat/turn/138 for more context here";
        let cut = excerpt(body, "p/cairn/t/library/chat/turn/138 for more", &["more"]);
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
        let partial = Excerpt::head("abcdefgh", 4);
        assert_eq!(partial.text, "\u{2026}");
        assert_eq!(partial.passage(), "");
        assert!(partial.spans().is_empty());
        assert_eq!(Excerpt::head("", 4), Excerpt::default());
    }

    #[test]
    fn a_passage_with_no_whole_token_is_omitted_not_broken() {
        let url = format!("https://example.com/{}", "segment/".repeat(30));
        let head = Excerpt::head(&format!("{url} trailing words"), 150);
        assert_eq!(head.text, "\u{2026}");
        let tails = excerpt("a match https://example.com", "tch https://ex", &[]);
        assert_eq!(tails.text, "\u{2026}");
        let adjacent = excerpt("xxab cdyy", "ab cd", &["ab"]);
        assert_eq!(adjacent.text, "\u{2026}");
        assert!(adjacent.highlights.is_empty());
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
