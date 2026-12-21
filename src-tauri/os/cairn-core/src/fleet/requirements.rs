use super::selection::declared_project_requirements_at;
use super::Fleet;
use cairn_common::executor_protocol::ProjectPlacementRequirements;
#[cfg(test)]
use cairn_fleet::connection::ExecutorConnectionState;
#[cfg(test)]
use cairn_fleet::preparation::stamp_preparation_refusals;
use std::path::Path;

impl Fleet {
    pub(crate) fn project_requirements_at(
        &self,
        db: &cairn_core_base::storage::LocalDb,
        home: &Path,
        project_id: &str,
        project_path: &Path,
    ) -> ProjectPlacementRequirements {
        let mut requirements =
            crate::config::project_source_context::ProjectSourceContext::load_in_blocking(
                db, home, project_id,
            )
            .map(|context| declared_project_requirements_at(&context.source(), project_path))
            .unwrap_or_default();
        requirements
            .capabilities
            .extend(self.learned_requirements.capabilities(project_id));
        requirements.capabilities.sort();
        requirements.capabilities.dedup();
        requirements
    }

    pub(crate) fn project_requirements_with_policy(
        &self,
        project_id: &str,
        policy: &crate::config::project_settings::ExecutionProjectPolicy,
        project_path: &Path,
    ) -> ProjectPlacementRequirements {
        let mut requirements = cairn_common::toolchain_requirements::project_placement_requirements(
            &policy.setup_commands,
            &policy.requires,
            project_path,
        );
        requirements
            .capabilities
            .extend(self.learned_requirements.capabilities(project_id));
        requirements.capabilities.sort();
        requirements.capabilities.dedup();
        requirements
    }

    #[cfg(test)]
    pub(crate) async fn flush_preparation_store(&self) -> Result<(), String> {
        let barrier = self.preparation_refusals.lock().unwrap().barrier()?;
        match barrier {
            Some(barrier) => barrier
                .await
                .map_err(|_| "the preparation refusal store's writer has stopped".to_string())?,
            None => Ok(()),
        }
    }

    #[cfg(test)]
    pub(super) fn stamp_preparation_refusals(
        &self,
        entry: &mut ExecutorConnectionState,
    ) -> Vec<String> {
        stamp_preparation_refusals(&mut self.preparation_refusals.lock().unwrap(), entry)
    }
}
