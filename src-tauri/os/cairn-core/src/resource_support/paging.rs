//! Who interprets a resource read's `offset` and `limit`.
//!
//! The read grammar gives every target a line window: `offset`/`limit` count
//! rendered lines, and a read the budget cuts hands out a `continue:` footer
//! that advances `offset` by the lines it showed. Some resources define the
//! same two keys as their own paging instead: `vcs/log`'s `offset` skips
//! commits, `/issues`' skips issues. One key cannot mean two things on one URI.
//! A footer that writes a line offset into a URI whose resource reads it as a
//! record offset resumes that many records further on, and everything between
//! is never delivered.
//!
//! [`paging`] is the one answer to "whose key is it" for each resource kind.
//! The read router dispatches on it (a renderer's own keys reach the renderer,
//! never the view), and the parity test below pins it to what each resource's
//! contract advertises, so a resource cannot start declaring `offset` or
//! `limit` without deciding which of the two meanings it takes.

use crate::callback::types::McpCallbackRequest;
use cairn_common::query::QueryParam;
use cairn_uri::ResourceKind;

/// What an absent record window means on one read.
///
/// A renderer's default page exists to keep a read from flooding a model's
/// context. Code that reads (`@cairn/sdk`, the CLI, a service's `ctx.cairn`)
/// has no context to protect, and a default page there is a silent truncation
/// the program cannot see, so the same renderer returns every record unless
/// the caller asked for fewer. The choice follows the caller, never the
/// payload: a read's audience is a fact about who made it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadLimits {
    /// A model-facing read: an absent `limit` is the renderer's default page,
    /// and a requested one is clamped to the renderer's maximum.
    Paged,
    /// A read from code, or a body rendered whole for grep to search: an
    /// absent `limit` is every record, and a requested one is honored exactly.
    Whole,
}

impl ReadLimits {
    pub fn for_request(request: &McpCallbackRequest) -> Self {
        if request.is_model_facing() {
            Self::Paged
        } else {
            Self::Whole
        }
    }

    /// The record limit a renderer applies; `None` is no limit at all.
    pub fn limit(
        self,
        requested: Option<usize>,
        default: usize,
        max: Option<usize>,
    ) -> Option<usize> {
        match self {
            Self::Paged => {
                let limit = requested.unwrap_or(default);
                Some(max.map_or(limit, |max| limit.min(max)))
            }
            Self::Whole => requested,
        }
    }

    /// [`Self::limit`] over the `limit` query parameter.
    pub fn parse_limit(
        self,
        params: &[QueryParam],
        default: usize,
        max: Option<usize>,
    ) -> Result<Option<usize>, String> {
        let requested = crate::resource_support::query::find_query_value(params, "limit")
            .map(|value| {
                value
                    .parse::<usize>()
                    .map_err(|_| format!("Invalid integer for query parameter 'limit': {value}"))
            })
            .transpose()?;
        Ok(self.limit(requested, default, max))
    }
}

/// How a resource kind's `offset`/`limit` query keys are interpreted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Paging {
    /// The resource declares neither key; both are the universal line window.
    Undeclared,
    /// The resource declares the keys and means the universal line window over
    /// its rendered body (a log tail, a text attachment, a browser page).
    Lines,
    /// The renderer pages its own records with both keys. The view never
    /// line-windows the body, and a page the budget cuts continues in records.
    Records,
    /// The renderer caps its page with `limit` and has no `offset` of its own,
    /// so `offset` stays the universal line window over the capped page.
    Limit,
}

impl Paging {
    /// Whether `offset` is the renderer's record offset rather than a line
    /// window. Such an `offset` composes with `grep` like any other filter.
    pub fn renderer_owns_offset(self) -> bool {
        self == Paging::Records
    }
}

pub use cairn_core_base::storage::sql_limit;

/// A record offset as a SQL `OFFSET` binding; one past `i64::MAX` skips
/// every row, as the requested offset would.
pub fn sql_offset(offset: usize) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

/// The first record of a tail read: `offset=-N` names the last `n` of `total`
/// records, all of them when `n` exceeds `total`. A file's line window and a
/// chat digest's turn window count back the same way.
pub fn tail_start(n: u64, total: usize) -> usize {
    total.saturating_sub(usize::try_from(n).unwrap_or(usize::MAX))
}

/// The forward page that reads the last `n` of `total` records, as its
/// `(offset, limit)`. A `limit` beside the tail takes the first `limit` of
/// those records, as it does beside a file's `offset=-N`. The limit is at
/// least one, which every record renderer accepts; an empty collection's
/// page is empty either way.
pub fn tail_window(n: u64, total: usize, limit: Option<usize>) -> (usize, usize) {
    let start = tail_start(n, total);
    let span = total - start;
    (start, limit.map_or(span, |limit| limit.min(span)).max(1))
}

/// Who interprets `offset`/`limit` on a read of `kind`.
pub fn paging(kind: ResourceKind) -> Paging {
    use ResourceKind as K;
    match kind {
        K::Requests
        | K::Rebuilds
        | K::ProjectPublish
        | K::Db
        | K::DbTable
        | K::DevDb
        | K::ThreadDb
        | K::ThreadDbTable
        | K::ProjectIssues
        | K::ProjectPullRequests
        | K::ProjectCheckResults
        | K::ProjectVcsLog
        | K::ProjectVcsBlame
        | K::ProjectEvents
        | K::WorkspaceEvents
        | K::NodeEras
        | K::NodeRebase
        | K::Posts
        | K::ProjectPosts
        | K::ProjectCampPosts
        | K::ProjectTenets
        | K::ProjectMessages
        | K::IssueMessages
        | K::NodeMessages
        | K::TaskMessages
        | K::ProjectServiceLog
        | K::ThreadServiceLog
        | K::ProjectEventFeedback
        | K::ProjectSearch
        | K::WorkspaceSearch
        | K::SearchWeb
        | K::JobSearch
        | K::StoredSearch
        | K::Searches
        | K::NodeSearches => Paging::Records,
        K::Changed
        | K::HomeFeed
        | K::ProjectPages
        | K::NodePageLog
        | K::ProjectHome
        | K::ProjectHeadlines
        | K::ChannelsProvider
        | K::ChannelsConversation
        | K::Operator
        | K::ModelsClientMessages
        | K::NodeProgress
        | K::ProjectMetrics
        | K::ProjectMetric
        | K::ThreadMetrics
        | K::ProjectPublicationLegLog => Paging::Limit,
        K::Logs
        | K::Request
        | K::ProjectAttachment
        | K::NodeChatEvent
        | K::TaskChatEvent
        | K::NodeBrowser
        | K::TaskBrowser
        | K::ProjectBrowser => Paging::Lines,
        _ => Paging::Undeclared,
    }
}

/// One page of records a renderer paged itself with its own `offset`/`limit`,
/// with the counts the view needs to continue it in records rather than lines.
pub struct RecordPage {
    pub body: String,
    /// Plural noun for the header and footer (`"commits"`, `"eras"`).
    pub noun: &'static str,
    /// Records skipped before this page.
    pub offset: usize,
    /// The page size the renderer applied: the requested `limit`, or its
    /// default when none was requested. `None` when the read took every
    /// record ([`ReadLimits::Whole`] with no requested `limit`).
    pub limit: Option<usize>,
    /// Records this page carries.
    pub shown: usize,
    /// Records in the whole filtered result, when the renderer can count them.
    pub total: Option<usize>,
    /// When `total` is `None`: whether the renderer saw records past this
    /// page. Ignored when the total is known.
    pub more: bool,
    /// When every record renders as exactly one body line after a fixed
    /// prelude, how many lines that prelude is. This is what lets a page the
    /// budget cuts be recounted in records; without it a cut page claims no
    /// count and continues from its own start under a smaller `limit`.
    pub prelude_lines: Option<usize>,
    /// Where each record ends, in body lines (see `SegmentMeta::unit_ends`):
    /// the framing for records that span several lines. A renderer builds it
    /// with [`record_end`] after writing each record.
    pub unit_ends: Option<Vec<usize>>,
    /// The address this page's continuation reads instead of the one that
    /// was read: a search continues in its kept record, never by searching
    /// again. `None` continues the read address.
    pub continue_at: Option<String>,
}

/// The body line a record just written to the end of `body` ends on: call it
/// after each record and collect the results into [`RecordPage::unit_ends`].
pub fn record_end(body: &str) -> usize {
    body.lines().count()
}

/// Whether `offset`/`limit` beside `grep` on this kind choose a line window
/// of its rendered body, rather than the page of records its renderer owns.
pub fn grep_offset_is_line_window(kind: cairn_uri::ResourceKind) -> bool {
    !paging(kind).renderer_owns_offset()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::contract::RESOURCE_CONTRACTS;

    #[test]
    fn a_tail_window_counts_back_from_the_end_and_limit_takes_its_first_records() {
        assert_eq!(tail_window(3, 23, None), (20, 3));
        assert_eq!(tail_window(90, 23, None), (0, 23), "more than all is all");
        assert_eq!(
            tail_window(5, 23, Some(2)),
            (18, 2),
            "first 2 of the last 5"
        );
        assert_eq!(tail_window(3, 23, Some(50)), (20, 3));
        assert_eq!(
            tail_window(3, 0, None),
            (0, 1),
            "an empty page, not a refusal"
        );
    }

    /// The classification and the advertised contract say the same thing for
    /// every kind: a kind that declares neither key is unclassified, a record
    /// pager declares both, and a limit-capped renderer declares `limit` and
    /// not `offset`. A new resource that starts declaring either key fails here
    /// until it is classified, which is the moment its continuation footer's
    /// meaning gets decided.
    #[test]
    fn paging_classification_matches_every_contracts_declared_keys() {
        let mismatches: Vec<String> = RESOURCE_CONTRACTS
            .iter()
            .filter_map(|contract| {
                let declares = |key: &str| {
                    contract
                        .read_projections
                        .iter()
                        .any(|projection| projection.key == key)
                };
                let (offset, limit) = (declares("offset"), declares("limit"));
                let paging = paging(contract.kind);
                let consistent = match paging {
                    Paging::Undeclared => !offset && !limit,
                    Paging::Lines => offset || limit,
                    Paging::Records => offset && limit,
                    Paging::Limit => limit && !offset,
                };
                (!consistent).then(|| {
                    format!(
                        "{:?} is classified {paging:?} but its contract declares offset={offset}, limit={limit}",
                        contract.kind
                    )
                })
            })
            .collect();
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }
}
