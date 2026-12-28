use crate::callback::types::McpCallbackRequest;
use cairn_common::query::QueryParam;
use cairn_uri::ResourceKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadLimits {
    Paged,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Paging {
    Undeclared,
    Lines,
    Records,
    Limit,
}

impl Paging {
    pub fn renderer_owns_offset(self) -> bool {
        self == Paging::Records
    }
}

pub use cairn_core_base::storage::sql_limit;

pub fn sql_offset(offset: usize) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

pub fn tail_start(n: u64, total: usize) -> usize {
    total.saturating_sub(usize::try_from(n).unwrap_or(usize::MAX))
}

pub fn tail_window(n: u64, total: usize, limit: Option<usize>) -> (usize, usize) {
    let start = tail_start(n, total);
    let span = total - start;
    (start, limit.map_or(span, |limit| limit.min(span)).max(1))
}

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
        | K::OperatorTransport
        | K::ModelsClientMessages
        | K::NodeProgress
        | K::ProjectMetrics
        | K::ProjectMetric
        | K::ThreadMetrics
        | K::ProjectRoadmaps
        | K::ProjectImpact
        | K::NodeImpact
        | K::NodeSymbols
        | K::ProjectSymbols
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

pub struct RecordPage {
    pub body: String,
    pub noun: &'static str,
    pub offset: usize,
    pub limit: Option<usize>,
    pub shown: usize,
    pub total: Option<usize>,
    pub more: bool,
    pub prelude_lines: Option<usize>,
    pub unit_ends: Option<Vec<usize>>,
    pub continue_at: Option<String>,
}

pub fn record_end(body: &str) -> usize {
    body.lines().count()
}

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
