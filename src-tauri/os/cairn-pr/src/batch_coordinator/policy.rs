use cairn_core_base::batch_merge_members::BatchMember;
use cairn_core_base::merge_batches::MergeBatch;
use cairn_core_base::merge_requests::resolution::PrResolutionAttribution;

use super::{remediation, BatchPull, Project, SURFACE};
use crate::actions::deferred_merge_refusal;
use crate::armed_merge::{head_readiness, Readiness};

impl Project<'_> {
    pub(super) async fn arming_refusal(&self, pull: &BatchPull) -> Result<Option<String>, String> {
        let attribution = PrResolutionAttribution::internal(SURFACE, pull.id.as_str());
        deferred_merge_refusal(self.orch, &pull.job_id, Some(&attribution)).await
    }

    pub(super) async fn leave_to_a_person(
        &self,
        batch: &MergeBatch,
        issue: &str,
        members: &[BatchMember],
        pull: &BatchPull,
        refusal: &str,
    ) -> Result<(), String> {
        let builder = batch.remediation_execution_id.as_deref();
        match head_readiness(self.orch, &self.db, &pull.job_id, &pull.head).await? {
            Readiness::Ready => {
                let round = builder.unwrap_or("sealed");
                let text = format!(
                    "{} is ready to merge, and Cairn does not merge it by itself. {refusal} No \
                     other batch starts until this one merges or closes.",
                    self.address(issue).await?
                );
                self.tell_parent(batch, &format!("batch-ready:{}:{round}", batch.id), &text)
                    .await;
                Ok(())
            }
            Readiness::Waiting(_) | Readiness::Disarm(_) if builder.is_some() => Ok(()),
            Readiness::Waiting(_) => self.replace_lost_lanes(batch, issue, pull).await,
            Readiness::Disarm(_) => remediation::begin(self, batch, issue, members, pull).await,
        }
    }
}
