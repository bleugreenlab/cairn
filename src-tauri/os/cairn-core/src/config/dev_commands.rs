use crate::models::TerminalCommand;

pub(crate) async fn live_terminal_commands(
    orch: &crate::orchestrator::Orchestrator,
    project_id: &str,
) -> Result<Vec<TerminalCommand>, String> {
    let result = async {
        let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            &orch.db.local,
            &orch.config_dir,
            project_id,
        )
        .await?;
        let settings = context.live_config(&orch.config_dir)?.settings_in_force()?;
        Ok::<_, String>(settings.terminal_commands.unwrap_or_default())
    }
    .await;
    result.map_err(|error| {
        format!("Terminal shortcuts for project {project_id} are unavailable: {error}")
    })
}

#[derive(Debug, Default, PartialEq)]
pub struct ResolvedCarveouts {
    pub(crate) unconfined: bool,
}

impl ResolvedCarveouts {
    pub fn is_empty(&self) -> bool {
        !self.unconfined
    }
}

pub(crate) fn resolve_carveouts(
    command: &str,
    project_terminals: &[TerminalCommand],
    accepted: &[String],
) -> ResolvedCarveouts {
    let command = normalize(command);
    let declared = project_terminals
        .iter()
        .map(|terminal| normalize(&terminal.command))
        .any(|candidate| !candidate.is_empty() && candidate == command);
    let accepted = accepted
        .iter()
        .map(|candidate| normalize(candidate))
        .any(|candidate| candidate == command);

    ResolvedCarveouts {
        unconfined: declared && accepted,
    }
}

fn normalize(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn live_terminal_commands(
        orch: &crate::orchestrator::Orchestrator,
        project_id: &str,
    ) -> Result<Vec<TerminalCommand>, String> {
        super::live_terminal_commands(orch, project_id).await
    }

    pub fn resolve_carveouts(
        command: &str,
        project_terminals: &[TerminalCommand],
        accepted: &[String],
    ) -> ResolvedCarveouts {
        super::resolve_carveouts(command, project_terminals, accepted)
    }
}
