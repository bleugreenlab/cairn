//! What a caller's read grant lets search return.
//!
//! For agents, scope is relevance rather than access control: every read is
//! workspace-open, so search hides nothing `read` would show them. An outside
//! client is a different principal holding an explicit grant, and its grant
//! covers rendered resources, not storage, and excludes thread databases. So
//! search returns such a caller only what it could read directly, and every
//! exclusion below is consulted once per request from [`for_caller`].

use crate::mcp::types::McpCallbackRequest;

/// The public kind an outside client's grant excludes.
pub(crate) const THREAD_ROW_KIND: &str = "thread_row";

/// The refusal an outside client gets when it names thread-database content.
pub(crate) const THREAD_ROWS_REFUSAL: &str = "Refused: this request speaks for no run, and its \
     read grant covers rendered resources, not thread databases, so search returns it no \
     thread_row hits and has no thread_rows view or row column for it.";

/// What search may return to one caller.
#[derive(Debug, Clone, Default)]
pub(crate) struct SearchGrant {
    /// Public kinds (`thread_row`, ...) this caller never sees.
    pub excluded_kinds: Vec<&'static str>,
}

impl SearchGrant {
    pub(crate) fn excludes(&self, kind: &str) -> bool {
        self.excluded_kinds.contains(&kind)
    }

    /// The excluded kinds as the index's internal content-type names, for its
    /// must-not terms.
    pub(crate) fn excluded_content_types(&self) -> Vec<String> {
        self.excluded_kinds
            .iter()
            .flat_map(|kind| crate::models::SearchContentType::from_public_kinds(kind))
            .map(|content_type| content_type.to_string())
            .collect()
    }
}

/// The grant search applies to `request`.
///
/// A caller that speaks for no run (an enrolled API client, or an unverified
/// local process) is held to the client profile in `mcp::api_client`, which
/// never reads a thread's database; search must not hand those rows over
/// either.
pub(crate) fn for_caller(request: &McpCallbackRequest) -> SearchGrant {
    if request.speaks_for_no_run() {
        SearchGrant {
            excluded_kinds: vec![THREAD_ROW_KIND],
        }
    } else {
        SearchGrant::default()
    }
}
