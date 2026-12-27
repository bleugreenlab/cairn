use cairn_core::address_read::SearchSnapshot;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::search_port::{IssueMatches, SearchPort};
use cairn_db::storage::SearchIndex;
use futures_util::future::BoxFuture;

mod search;
pub use search::*;

pub struct SearchHost;

impl SearchPort for SearchHost {
    fn reserve_records(&self, orch: &Orchestrator) {
        search::reserve_records(orch);
    }

    fn start<'a>(&'a self, orch: &'a Orchestrator) -> BoxFuture<'a, ()> {
        Box::pin(sources::start(orch))
    }

    fn note_base_advance(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        repo_path: &str,
        default_branch: &str,
    ) {
        sources::files::note_base_advance(orch, project_id, repo_path, default_branch);
        sources::library::note_base_advance(orch, project_id);
    }

    fn issue_matches(
        &self,
        index: &SearchIndex,
        query: &str,
        project_ids: &[String],
        until: Option<i64>,
        exclude_keys: Vec<String>,
        depth: usize,
    ) -> Result<IssueMatches, String> {
        resource::issue_matches(index, query, project_ids, until, exclude_keys, depth)
    }

    fn stored_snapshot<'a>(
        &'a self,
        orch: &'a Orchestrator,
        id: i64,
    ) -> BoxFuture<'a, Result<Option<SearchSnapshot>, String>> {
        Box::pin(stored::snapshot(orch, id))
    }
}

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
