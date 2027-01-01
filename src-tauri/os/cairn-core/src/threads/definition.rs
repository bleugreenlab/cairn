use crate::routes::TriggerClause;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ThreadDefinition {
    pub agent: String,
    pub triggers: Vec<TriggerClause>,
}

impl ThreadDefinition {
    pub fn validate(&self) -> Result<(), String> {
        if self.agent.trim().is_empty() {
            return Err("thread definition must contain exactly one agent".into());
        }
        let registry = crate::routes::FactRegistry::default();
        for clause in &self.triggers {
            let source = clause
                .get("fact")
                .and_then(Value::as_str)
                .ok_or_else(|| "each thread trigger requires a scalar 'fact'".to_string())?;
            registry.validate_clause(source, clause)?;
        }
        crate::orchestrator::wakes::validate_derived_thread_triggers(&self.triggers)?;
        Ok(())
    }
}

pub fn default_thread_definition() -> ThreadDefinition {
    ThreadDefinition {
        agent: "thread".into(),
        triggers: Vec::new(),
    }
}

pub fn resolve_thread_definition(stored: Option<&str>) -> Result<ThreadDefinition, String> {
    let definition = match stored {
        Some(json) => serde_json::from_str(json).map_err(|error| error.to_string())?,
        None => default_thread_definition(),
    };
    definition.validate()?;
    Ok(definition)
}

const DEFINITION_REFUSAL: &str = "Ask the operator, with a cairn:~/questions append, to change this thread's definition. Nothing changed.";

pub(super) async fn refuse_widening(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    thread_id: &str,
    next: Option<&str>,
) -> Result<(), String> {
    use cairn_config::agents::resolve_agent;
    use cairn_config::library::{LibraryKind, LibraryRef};
    use cairn_domain::{AgentReach, Fence};

    let thread = cairn_core_base::threads::queries::get(db, thread_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("thread not found")?;
    let next = resolve_thread_definition(next)?.agent;
    // WHY: a definition that no longer resolves has no reach to read, so it counts as the narrowest.
    let current = resolve_thread_definition(thread.definition.as_deref())
        .map(|definition| definition.agent)
        .ok();
    if current.as_ref() == Some(&next) {
        return Ok(());
    }
    let roots = orch.library_roots_async(Some(&thread.project_id)).await?;
    let next_reach = resolve_agent(&roots, &next)
        .map_err(|error| error.to_string())?
        .item
        .reach();
    let library_reach = current
        .as_deref()
        .and_then(|agent| resolve_agent(&roots, agent).ok())
        .map_or(AgentReach::NARROWEST, |agent| agent.item.reach());
    let previous = match live_reach(db, thread_id).await? {
        Some(live) => library_reach.narrowest(&live),
        None => library_reach,
    };
    if next_reach.widens(&previous) {
        return Err(format!(
            "{} Agent `{next}` has fence `{}` and network `{}` and reaches {}, and this thread has fence `{}` and network `{}` and reaches {}. {DEFINITION_REFUSAL}",
            Fence::WIDENING_RULE,
            next_reach.fence.label(),
            next_reach.network.label(),
            next_reach.mcp_servers.label(),
            previous.fence.label(),
            previous.network.label(),
            previous.mcp_servers.label(),
        ));
    }
    // WHY: a merge can put a wider definition in front of a bare name, and an update can widen a
    // pack's copy. Neither is judged as a save, so moving toward one is a later widening.
    let hold = |agent: &str| match LibraryRef::parse(LibraryKind::Agent, agent) {
        Ok(LibraryRef::Workspace(_)) => 2,
        Ok(LibraryRef::Pack { .. }) => 1,
        Ok(LibraryRef::Bare(_)) | Err(_) => 0,
    };
    if let Some(current) = current.filter(|agent| hold(&next) < hold(agent)) {
        return Err(format!(
            "{} This thread runs `{current}`, and `{next}` could later become a wider definition without the operator. {DEFINITION_REFUSAL}",
            Fence::WIDENING_RULE,
        ));
    }
    Ok(())
}

pub(crate) async fn thread_reach(
    orch: &crate::orchestrator::Orchestrator,
    thread_id: &str,
) -> Result<cairn_domain::AgentReach, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, thread_id)
        .await
        .map_err(|error| format!("the thread's database could not be resolved ({error})"))?;
    if let Some(reach) = live_reach(&db, thread_id).await? {
        return Ok(reach);
    }
    let thread = cairn_core_base::threads::queries::get(&db, thread_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(thread) = thread else {
        return Ok(cairn_domain::AgentReach::NARROWEST);
    };
    let agent = resolve_thread_definition(thread.definition.as_deref())?.agent;
    let roots = orch.library_roots_async(Some(&thread.project_id)).await?;
    cairn_config::agents::resolve_agent(&roots, &agent)
        .map(|agent| agent.item.reach())
        .map_err(|error| error.to_string())
}

pub(super) async fn live_reach(
    db: &cairn_core_base::storage::LocalDb,
    thread_id: &str,
) -> Result<Option<cairn_domain::AgentReach>, String> {
    use cairn_core_base::storage::RowExt;
    let Some(job_id) = super::crud::session_job_id(db, thread_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let seat = db
        .query_opt(
            "SELECT execution_id, agent_config_id FROM jobs WHERE id = ?1",
            (job_id,),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((Some(execution_id), Some(agent))) = seat else {
        return Ok(None);
    };
    Ok(
        crate::execution::snapshot_edit::load_execution_snapshot(db, &execution_id)
            .await?
            .and_then(|snapshot| snapshot.agents.get(&agent).map(|agent| agent.reach())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_and_resolves_default() {
        let definition = default_thread_definition();
        serde_json::to_string(&definition).unwrap();
        assert_eq!(resolve_thread_definition(None).unwrap(), definition);
    }

    #[test]
    fn rejects_zero_or_multiple_agents() {
        assert!(resolve_thread_definition(Some(r#"{"agent":"","triggers":[]}"#)).is_err());
    }

    #[test]
    fn accepts_any_registry_clause_and_rejects_unknown_fields() {
        for triggers in [
            r#"[{"fact":"attention","detailUri":"cairn://p/cairn/1","status":"merged"}]"#,
            r#"[{"fact":"file_changed","pathPrefix":"src/ui/"}]"#,
        ] {
            resolve_thread_definition(Some(&format!(
                r#"{{"agent":"thread","triggers":{triggers}}}"#
            )))
            .unwrap_or_else(|error| panic!("{triggers}: {error}"));
        }
        resolve_thread_definition(Some(
            r#"{"agent":"thread","triggers":[{"fact":"file_changed","folderPrefix":"src/"}]}"#,
        ))
        .unwrap_err();
    }
}
