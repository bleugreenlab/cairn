use std::path::Path;

use async_trait::async_trait;

use crate::db::DbState;
use crate::jj::JjEnv;
use crate::services::GitClient;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LandingCheckout<'a> {
    ChangedFilesChecked,
    RecordedLibrary {
        expected_branch: &'a str,
        expected_base: &'a str,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingRefusal {
    BaseMoved(String),
    PolicyRefused,
    Failed(String),
}

#[async_trait]
pub trait OperatorSaveHost: Send + Sync {
    fn db(&self) -> &DbState;

    fn config_dir(&self) -> &Path;

    fn jj(&self) -> JjEnv;

    fn git(&self) -> &dyn GitClient;

    async fn create_request_branch(
        &self,
        project_id: &str,
        store: &Path,
        branch: &str,
        commit: &str,
    ) -> Result<(), String>;

    async fn land(
        &self,
        project_id: &str,
        attempt: &str,
        branch: &str,
        title: &str,
        checkout: LandingCheckout<'_>,
    ) -> Result<String, LandingRefusal>;

    async fn retire_request_branch(
        &self,
        project_id: &str,
        branch: &str,
        target: &str,
        landed_commit: &str,
    ) -> Result<(), String>;

    async fn discard_request_branch(
        &self,
        project_id: &str,
        branch: &str,
        expected_head: &str,
    ) -> Result<(), String>;

    fn untracked_left_behind(&self, default: &str, files: Vec<String>) -> Option<String>;

    fn release_stranded(&self, project_id: &str);
}
