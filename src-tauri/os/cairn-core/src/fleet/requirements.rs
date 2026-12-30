use super::Fleet;
use cairn_common::executor_protocol::ProjectPlacementRequirements;
use std::path::Path;

pub(crate) trait RequirementsFleetInternal {
    fn project_requirements_at(
        &self,
        db: &cairn_core_base::storage::LocalDb,
        home: &Path,
        project_id: &str,
        project_path: &Path,
    ) -> Result<ProjectPlacementRequirements, String>;
    fn project_requirements_with_policy(
        &self,
        project_id: &str,
        policy: &crate::config::project_settings::ExecutionProjectPolicy,
        project_path: &Path,
    ) -> ProjectPlacementRequirements;
}

impl RequirementsFleetInternal for Fleet {
    fn project_requirements_at(
        &self,
        db: &cairn_core_base::storage::LocalDb,
        home: &Path,
        project_id: &str,
        project_path: &Path,
    ) -> Result<ProjectPlacementRequirements, String> {
        let policy =
            cairn_core_base::project_source_context::ProjectSourceContext::load_in_blocking(
                db, home, project_id,
            )
            .and_then(|context| context.live_config(home)?.execution_policy())
            .map_err(|error| cairn_fleet::eligibility::project_config_refusal(&error))?;
        Ok(self.project_requirements_with_policy(project_id, &policy, project_path))
    }

    fn project_requirements_with_policy(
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
}
