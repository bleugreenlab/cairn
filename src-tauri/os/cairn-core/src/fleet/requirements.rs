use super::selection::declared_project_requirements_at;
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
    ) -> ProjectPlacementRequirements;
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
