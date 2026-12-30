use std::path::Path;

use async_trait::async_trait;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::JjEnv;
use cairn_core_base::merge_requests::checkout::LeftBehind;
use cairn_core_base::operator_save::{LandingCheckout, LandingRefusal, OperatorSaveHost};
use cairn_core_base::services::GitClient;

use crate::orchestrator::landing::request_branch;
use crate::orchestrator::landing::transaction::{
    land_request_commit, RequestCheckout, RequestLandingError,
};
use crate::orchestrator::{stranded_checkout, Orchestrator};

#[async_trait]
impl OperatorSaveHost for Orchestrator {
    fn db(&self) -> &DbState {
        &self.db
    }

    fn config_dir(&self) -> &Path {
        &self.config_dir
    }

    fn jj(&self) -> JjEnv {
        cairn_core_base::jj::environment(&self.jj_binary_path, &self.config_dir)
    }

    fn git(&self) -> &dyn GitClient {
        &*self.services.git
    }

    async fn create_request_branch(
        &self,
        project_id: &str,
        store: &Path,
        branch: &str,
        commit: &str,
    ) -> Result<(), String> {
        let unplaced = |error: String| format!("could not be prepared for the save: {error}");
        let db = cairn_core_base::routing::owning_db_for_project(&self.db, project_id)
            .await
            .map_err(|error| unplaced(error.to_string()))?;
        let reservation = self
            .reserve_branches(
                store,
                &[branch],
                "place an operator settings save",
                crate::orchestrator::STORE_LOCK_TIMEOUT,
            )
            .await
            .map_err(unplaced)?;
        let guard = self
            .acquire_jj_store_lock(
                store,
                crate::orchestrator::StoreLockClass::Foreground,
                format!("place an operator settings save: {branch}"),
            )
            .await;
        let _lease = cairn_core_base::jj::StoreObjectLease::for_store(store).map_err(unplaced)?;
        let _permit = guard
            .branch_write_permit(
                &db,
                &reservation,
                project_id,
                branch,
                crate::orchestrator::BatchAdmission::None,
            )
            .await
            .map_err(|refusal| unplaced(refusal.to_string()))?;
        guard
            .blocking_phase("create an operator save's request branch", || {
                cairn_core_base::jj::create_bookmark_expecting_absent(store, branch, commit)
            })
            .map_err(unplaced)
    }

    async fn land(
        &self,
        project_id: &str,
        attempt: &str,
        branch: &str,
        title: &str,
        checkout: LandingCheckout<'_>,
    ) -> Result<String, LandingRefusal> {
        let checkout = match checkout {
            LandingCheckout::ChangedFilesChecked => RequestCheckout::ChangedFilesChecked,
            LandingCheckout::RecordedLibrary {
                expected_branch,
                expected_base,
            } => RequestCheckout::RecordedLibrary {
                expected_branch,
                expected_base,
            },
        };
        match land_request_commit(self, project_id, attempt, branch, title, checkout).await {
            Ok(landing) => Ok(landing.landed_commit),
            Err(RequestLandingError::BaseMoved(why)) => Err(LandingRefusal::BaseMoved(why)),
            Err(RequestLandingError::PolicyRefused(_)) => Err(LandingRefusal::PolicyRefused),
            Err(RequestLandingError::Failed(why)) => Err(LandingRefusal::Failed(why)),
        }
    }

    async fn retire_request_branch(
        &self,
        project_id: &str,
        branch: &str,
        target: &str,
        landed_commit: &str,
    ) -> Result<(), String> {
        request_branch::retire_request_branch(self, project_id, branch, target, landed_commit).await
    }

    async fn discard_request_branch(
        &self,
        project_id: &str,
        branch: &str,
        expected_head: &str,
    ) -> Result<(), String> {
        request_branch::discard_request_branch(self, project_id, branch, expected_head).await
    }

    fn untracked_left_behind(&self, default: &str, files: Vec<String>) -> Option<String> {
        stranded_checkout::because(default, &LeftBehind::Untracked(files))
    }

    fn release_stranded(&self, project_id: &str) {
        stranded_checkout::release(self, project_id);
    }
}
