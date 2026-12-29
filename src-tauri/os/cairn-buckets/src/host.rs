use async_trait::async_trait;
use cairn_common::authorization::{
    AuthorityContext, AuthorityDecision, AuthorityGrant, AuthorityReason, AuthorityRequest,
};
use cairn_common::bucket_place::BucketPlace;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::protocol::CallbackRequest;
use cairn_common::standing_grant::HolderFacts;
use cairn_core_base::db::DbState;
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_storage::signing::{PresignS3Request, PresignedUrl, SignerError};
use std::sync::Arc;

#[async_trait]
pub trait BucketHost: Send + Sync {
    fn dbs(&self) -> &DbState;
    fn grant_issuer(&self) -> PrincipalRef;
    fn installation_authorship(&self) -> Result<IssueAuthorship, String>;
    fn is_service_run(&self, run_id: &str) -> bool;
    async fn run_commit(&self, run_id: &str) -> Result<String, String>;

    async fn run_authority(&self, request: &CallbackRequest) -> Option<Arc<dyn RunAuthority>>;
    async fn holder_facts(&self, run_id: &str) -> Result<HolderFacts, String>;
    async fn grant(&self, grant_id: &str) -> Result<Option<AuthorityGrant>, String>;
    async fn reads_inside(&self, facts: &HolderFacts, root: &BucketPlace) -> Result<bool, String>;
    async fn journal_operator_act(
        &self,
        request: &AuthorityRequest,
        appearance: AppearanceSnapshot,
    ) -> Result<(), String>;
    fn refusal_message(&self, request: &AuthorityRequest, reason: AuthorityReason) -> String;
}

// WHY: `authorize_recorded` spends a one-use grant and journals every decision; `gate` spends
// nothing and journals only a refusal, so a lease can be re-checked without costing its grant.
#[async_trait]
pub trait RunAuthority: std::fmt::Debug + Send + Sync {
    fn context(&self) -> &AuthorityContext;
    async fn authorize_recorded(
        &self,
        request: &AuthorityRequest,
    ) -> Result<AuthorityDecision, String>;
    async fn gate(&self, request: &AuthorityRequest) -> Result<AuthorityDecision, String>;
}

#[async_trait]
pub trait BucketPresigner: Send + Sync {
    async fn presign_for(
        &self,
        principal: &PrincipalRef,
        appearance: &AppearanceSnapshot,
        request: &PresignS3Request,
    ) -> Result<PresignedUrl, SignerError>;
    async fn finish_journal(&self);
}

// WHY: the upload owns this value until its commit ends, so the content behind it stays pinned.
pub trait PinnedBlob: Send + Sync {
    fn digest(&self) -> &str;
    fn size(&self) -> u64;
}
