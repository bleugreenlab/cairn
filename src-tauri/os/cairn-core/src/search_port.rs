use cairn_db::storage::{QueryTerms, SearchIndex};
use futures_util::future::BoxFuture;

use crate::address_read::SearchSnapshot;
use crate::orchestrator::Orchestrator;

mod records;

pub use records::{
    normalise_for_match, section_rank, short_commit, Reservation, SearchRecords, StoredResult,
};

#[cfg(any(test, feature = "test-utils"))]
pub use records::{RECENT_PER_RUN, RESERVE_BLOCK};

pub trait SearchPort: Send + Sync {
    fn reserve_records(&self, orch: &Orchestrator);
    fn start<'a>(&'a self, orch: &'a Orchestrator) -> BoxFuture<'a, ()>;
    fn note_base_advance(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        repo_path: &str,
        default_branch: &str,
    );
    fn issue_matches(
        &self,
        index: &SearchIndex,
        query: &str,
        project_ids: &[String],
        until: Option<i64>,
        exclude_keys: Vec<String>,
        depth: usize,
    ) -> Result<IssueMatches, String>;
    fn stored_snapshot<'a>(
        &'a self,
        orch: &'a Orchestrator,
        id: i64,
    ) -> BoxFuture<'a, Result<Option<SearchSnapshot>, String>>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueMatch {
    pub issue_id: String,
    pub matched: u64,
    pub covered: u32,
    pub rank: f64,
    pub created_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct IssueMatches {
    pub matches: Vec<IssueMatch>,
    pub terms: QueryTerms,
}

impl IssueMatches {
    pub fn rare_mask(&self, share: f64) -> u64 {
        let ceiling = share * self.terms.num_docs as f64;
        self.terms
            .terms
            .iter()
            .enumerate()
            .filter(|(_, term)| term.doc_freq > 0 && (term.doc_freq as f64) < ceiling)
            .fold(0, |mask, (bit, _)| mask | 1 << bit)
    }
}
