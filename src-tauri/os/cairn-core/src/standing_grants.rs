//! Standing grants of reach in use (tenet 1531): a run cites a label, Cairn
//! checks the citation against the rows its holder holds, places the run on
//! the grant's machine, widens the run's own fence by exactly the frozen
//! widening, and logs the use.
//!
//! Citation is checked at dispatch for a batch and at creation for a terminal
//! or REPL: the label must be held by the citing run's holder (read from the
//! run's own job), unrevoked, its stored widening must fingerprint to what was
//! signed, and for a signed-in tool the login the executor observes now must
//! be the account the grant names. A revoke takes effect at the next
//! citation. `grant_uses` rows are evidence of use, never approvals.

use cairn_common::authorization::{
    AuthorityAudience, AuthorityContext, AuthorityMutation, AuthorityRequest,
};
use cairn_common::executor_protocol::GrantWidening;
use cairn_common::standing_grant::{HolderFacts, ReachKind, ReachWidening};
use cairn_db::storage::authority::{self as store, GrantUse, ReachGrantRow};

use crate::operator_requests::grant::live_executor;
use crate::orchestrator::Orchestrator;
use crate::storage::RowExt;

/// The most labels one run may cite.
pub const MAX_CITED: usize = 8;

/// One cited label, with exactly its own rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CitedLabel {
    pub label: String,
    pub grant_ids: Vec<String>,
    /// The tool login observed for this label's rows; `None` for a label
    /// that lifts no login (a host), whose far side Cairn does not observe.
    pub observed_account: Option<String>,
}

/// What a run's citation resolved to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cited {
    pub labels: Vec<CitedLabel>,
    pub project_id: String,
    pub executor_id: String,
    /// The executor's public name, which placement is pinned to.
    pub machine: String,
    pub widening: GrantWidening,
}

/// The project a run belongs to, from its own row.
async fn run_project(orch: &Orchestrator, run_id: &str) -> Result<String, String> {
    let db = crate::execution::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_opt(
        "SELECT project_id FROM runs WHERE id = ?1",
        (run_id.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .map_err(|error| error.to_string())?
    .flatten()
    .ok_or_else(|| "this run belongs to no project, so it holds no grant".to_string())
}

fn holds(row: &ReachGrantRow, facts: &HolderFacts) -> bool {
    row.grant
        .constraints
        .holder()
        .is_some_and(|holder| holder.covers(facts))
}

/// Resolve the labels a run cites, or refuse naming what is missing.
pub async fn cite(orch: &Orchestrator, run_id: &str, labels: &[String]) -> Result<Cited, String> {
    if labels.len() > MAX_CITED {
        return Err(format!("a run cites at most {MAX_CITED} grants"));
    }
    let project_id = run_project(orch, run_id).await?;
    let facts = HolderFacts {
        project_id: project_id.clone(),
        run_id: run_id.to_string(),
        thread_id: None,
    };
    let all = store::reach_grants_for_project(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &project_id,
        true,
    )
    .await
    .map_err(|error| error.to_string())?;
    let now = chrono::Utc::now().timestamp();
    let mut rows: Vec<&ReachGrantRow> = Vec::new();
    for label in labels {
        let named: Vec<&ReachGrantRow> = all
            .iter()
            .filter(|row| row.label == *label && holds(row, &facts))
            .collect();
        let live: Vec<&ReachGrantRow> = named
            .iter()
            .copied()
            .filter(|row| row.grant.revoked_at.is_none())
            .collect();
        if live.is_empty() {
            return Err(match named.first() {
                Some(revoked) => format!(
                    "`{label}` was revoked{}, so nothing cites it now; ask for it again with a grant request if the work still needs it",
                    revoked
                        .grant
                        .revoked_at
                        .and_then(|at| chrono::DateTime::from_timestamp(at, 0))
                        .map(|at| format!(" at {}", at.to_rfc3339()))
                        .unwrap_or_default()
                ),
                None => format!(
                    "`{label}` is not a grant this run's project holds; cairn://grants?view=reach lists what it holds"
                ),
            });
        }
        for row in live {
            let request = AuthorityRequest::new(
                row.grant.scope.clone(),
                AuthorityMutation::Update,
                format!("cite {label}"),
            )
            .with_reach(facts.clone(), row.widening.fingerprint());
            let context = AuthorityContext {
                audience: Some(AuthorityAudience {
                    workspace_id: crate::authorization::WORKSPACE_ID.into(),
                    project_id: Some(project_id.clone()),
                    executor_id: Some(row.widening.executor.executor_id.clone()),
                    device_id: Some(row.widening.executor.device_id.clone()),
                }),
                run_id: Some(run_id.to_string()),
                ..Default::default()
            };
            row.grant.check(&request, &context, now).map_err(|mismatch| {
                format!(
                    "`{label}` does not cover this run ({}); its row no longer matches what the operator accepted",
                    mismatch.as_str()
                )
            })?;
            rows.push(row);
        }
    }
    let widening = ReachWidening::union(rows.iter().map(|row| &row.widening)).ok_or_else(|| {
        let machines: Vec<String> = rows
            .iter()
            .map(|row| {
                format!(
                    "`{}` on {}",
                    row.label,
                    crate::fleet::management::public_name(orch, &row.widening.executor.executor_id)
                )
            })
            .collect();
        format!(
            "one run lands on one machine, and these grants live on different ones: {}. Cite them in separate runs",
            machines.join(", ")
        )
    })?;
    let live = live_executor(orch, &widening.executor.executor_id)?;
    if live.device_id != widening.executor.device_id {
        return Err(format!(
            "{} now presents a different device than the one these grants were accepted for, so they do not cover runs there",
            live.name
        ));
    }
    live.carries_grants()?;
    let mut expected_accounts = std::collections::BTreeMap::new();
    let mut observed: std::collections::BTreeMap<String, String> = Default::default();
    for row in rows
        .iter()
        .filter(|row| !row.widening.lifted_logins.is_empty())
    {
        let cairn_common::authorization::AuthorityPlace::ExternalAccount {
            provider,
            account_id,
        } = &row.grant.scope.place
        else {
            continue;
        };
        let now = live.observed_account(provider)?;
        if now != *account_id {
            return Err(format!(
                "`{}` names {account_id}, but the login on {} is now {now}, so the grant does not cover this run. Sign back in as {account_id}, or ask for a grant of {now}",
                row.label, live.name
            ));
        }
        expected_accounts.insert(provider.clone(), account_id.clone());
        observed.insert(row.grant.id.clone(), now);
    }
    let mut cited_labels: Vec<CitedLabel> = Vec::new();
    for label in labels {
        if cited_labels.iter().any(|cited| cited.label == *label) {
            continue;
        }
        let own: Vec<&&ReachGrantRow> = rows.iter().filter(|row| row.label == *label).collect();
        cited_labels.push(CitedLabel {
            label: label.clone(),
            grant_ids: own.iter().map(|row| row.grant.id.clone()).collect(),
            observed_account: own
                .iter()
                .find_map(|row| observed.get(&row.grant.id).cloned()),
        });
    }
    Ok(Cited {
        labels: cited_labels,
        project_id,
        executor_id: live.executor_id.clone(),
        machine: live.name,
        widening: GrantWidening {
            home_reads: widening.home_reads,
            lifted_logins: widening.lifted_logins,
            expected_accounts,
        },
    })
}

/// One command a cited run started, and how it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsedCommand {
    pub command: String,
    pub exit_code: Option<i64>,
}

/// Log, for each command a cited run actually ran, one use per cited label,
/// each with that label's own grants and observed account. Called once the
/// executor has reported the items, so an attempt that never launched is not
/// evidence of use. A logging failure never fails the run; it is reported.
pub async fn record_uses(
    orch: &Orchestrator,
    cited: &Cited,
    run_id: &str,
    surface: &str,
    commands: &[UsedCommand],
) {
    let agent = crate::callback::run_context::authenticated_agent_for_run(&orch.db, run_id)
        .await
        .ok();
    let principal = agent
        .as_ref()
        .and_then(|agent| agent.appearance(chrono::Utc::now().timestamp_millis()).ok())
        .map(|(principal, _)| principal);
    let ended_at = chrono::Utc::now().timestamp();
    for label in &cited.labels {
        for command in commands {
            let row = GrantUse {
                id: uuid::Uuid::new_v4().to_string(),
                workspace_id: crate::authorization::WORKSPACE_ID.into(),
                project_id: cited.project_id.clone(),
                label: label.label.clone(),
                grant_ids: label.grant_ids.clone(),
                run_id: Some(run_id.to_string()),
                job_id: agent.as_ref().map(|agent| agent.job_id.clone()),
                node_uri: agent.as_ref().map(|agent| agent.home.clone()),
                agent_principal: principal.clone(),
                executor_id: cited.executor_id.clone(),
                surface: surface.to_string(),
                command: command.command.clone(),
                observed_account: label.observed_account.clone(),
                started_at: ended_at,
                ended_at: Some(ended_at),
                exit_code: command.exit_code,
            };
            if let Err(error) = store::insert_grant_use(&orch.db.local, &row).await {
                tracing::warn!(%error, label = %label.label, "a grant use was not logged");
            }
        }
    }
}

/// One held label as an agent or the operator reads it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HeldLabel {
    pub label: String,
    pub project_id: String,
    /// `project` or `run`.
    pub holder: String,
    /// The one holder these rows belong to; what a revoke names.
    pub holder_key: String,
    pub machine: String,
    /// What each row opens, in the card's words.
    pub opens: Vec<String>,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
    pub revoked_by: Option<String>,
}

fn opens(row: &ReachGrantRow) -> String {
    let cairn_common::authorization::AuthorityPlace::ExternalAccount {
        provider,
        account_id,
    } = &row.grant.scope.place
    else {
        return row.grant.scope.shorthand();
    };
    match row.widening.lifted_logins.is_empty() {
        true => format!("ssh as `{account_id}` (reads `~/.ssh`)"),
        false => {
            let tool = cairn_common::standing_grant::withheld_provider(provider)
                .map(|tool| tool.tool)
                .unwrap_or(provider.as_str());
            format!("`{tool}` as {account_id}")
        }
    }
}

/// Group rows by holder and label, newest first.
pub fn summarize(orch: &Orchestrator, rows: &[ReachGrantRow]) -> Vec<HeldLabel> {
    let mut out: Vec<HeldLabel> = Vec::new();
    for row in rows {
        let holder = row
            .grant
            .constraints
            .holder()
            .map(|holder| match holder {
                cairn_common::standing_grant::GrantHolder::Project { .. } => "project",
                cairn_common::standing_grant::GrantHolder::Run { .. } => "run",
                cairn_common::standing_grant::GrantHolder::Thread { .. } => "thread",
            })
            .unwrap_or("project");
        let project_id = row.grant.audience.project_id.clone().unwrap_or_default();
        let existing = out.iter_mut().find(|held| {
            held.label == row.label
                && held.holder_key == row.holder_key
                && held.project_id == project_id
                && held.revoked_at == row.grant.revoked_at
                && held.created_at == row.grant.created_at
        });
        match existing {
            Some(held) => held.opens.push(opens(row)),
            None => out.push(HeldLabel {
                label: row.label.clone(),
                project_id,
                holder: holder.into(),
                holder_key: row.holder_key.clone(),
                machine: crate::fleet::management::public_name(
                    orch,
                    &row.widening.executor.executor_id,
                ),
                opens: vec![opens(row)],
                created_at: row.grant.created_at,
                revoked_at: row.grant.revoked_at,
                revoked_by: None,
            }),
        }
    }
    out
}

/// The labels a run's project (or the run itself) holds now.
pub async fn held_by_run(orch: &Orchestrator, run_id: &str) -> Result<Vec<HeldLabel>, String> {
    let project_id = run_project(orch, run_id).await?;
    let facts = HolderFacts {
        project_id: project_id.clone(),
        run_id: run_id.to_string(),
        thread_id: None,
    };
    let rows: Vec<ReachGrantRow> = store::reach_grants_for_project(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &project_id,
        false,
    )
    .await
    .map_err(|error| error.to_string())?
    .into_iter()
    .filter(|row| holds(row, &facts))
    .collect();
    Ok(summarize(orch, &rows))
}

/// The launch-context section: one line per held label, omitted when none.
pub async fn launch_section(orch: &Orchestrator, run_id: &str) -> Option<String> {
    let held = held_by_run(orch, run_id).await.ok()?;
    if held.is_empty() {
        return None;
    }
    let mut out = String::from(
        "## Standing grants\n\nYour project holds these grants. Cite one with `run({grants:[\"<label>\"], commands:[...]})`; the run lands on the grant's machine with that reach and no card. Read cairn://grants?view=reach for the list.\n\n",
    );
    for label in held {
        out.push_str(&format!(
            "- `{}` on {}: {}\n",
            label.label,
            label.machine,
            label.opens.join("; ")
        ));
    }
    Some(out)
}

/// What a withheld-login refusal adds for a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantHint {
    /// The run's project already holds this login: the sentence names the
    /// label to cite, and it replaces the run-request offer.
    pub held: bool,
    pub sentence: String,
}

/// The sentence a withheld-login refusal carries for a run: the label to
/// cite when its project holds the login, otherwise the grant filing.
pub async fn withheld_login_sentence(
    orch: &Orchestrator,
    run_id: Option<&str>,
    provider: &str,
) -> GrantHint {
    let hint = |held, sentence| GrantHint { held, sentence };
    let tool = cairn_common::standing_grant::withheld_provider(provider)
        .map(|tool| tool.tool)
        .unwrap_or(provider);
    if let Some(run_id) = run_id {
        if let Ok(held) = held_by_run(orch, run_id).await {
            if let Some(label) = held.iter().find(|label| {
                label
                    .opens
                    .iter()
                    .any(|opens| opens.starts_with(&format!("`{tool}`")))
            }) {
                return hint(
                    true,
                    format!(
                        "Your project holds `{}`; rerun with run({{grants:[\"{}\"], commands:[...]}}).",
                        label.label, label.label
                    ),
                );
            }
        }
    }
    hint(
        false,
        format!(
            "If your project will need `{tool}` again, ask once for a standing grant: write({{changes:[{{target:\"cairn://requests\", mode:\"append\", payload:{{kind:\"grant\", label:\"{provider}\", reach:[{{kind:\"tool\", tool:\"{tool}\"}}], rationale:\"...\"}}}}]}})."
        ),
    )
}

/// Every label on the install, for the operator's list.
pub async fn list_for_operator(orch: &Orchestrator) -> Result<Vec<HeldLabel>, String> {
    let rows = store::reach_grants(&orch.db.local, crate::authorization::WORKSPACE_ID)
        .await
        .map_err(|error| error.to_string())?;
    Ok(summarize(orch, &rows))
}

/// The operator revokes every live row one holder holds under `label`, and
/// no other holder's. `operator` is the label the runner derived from the
/// verified invoke identity.
pub async fn revoke_label_as_operator(
    orch: &Orchestrator,
    holder_key: &str,
    label: &str,
    operator: &str,
) -> Result<Vec<String>, String> {
    let now = chrono::Utc::now().timestamp();
    let revoked = store::revoke_label(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        holder_key,
        label,
        operator,
        now,
    )
    .await
    .map_err(|error| error.to_string())?;
    if revoked.is_empty() {
        return Err(format!("`{label}` is not a live grant of that holder"));
    }
    Ok(revoked)
}

/// The kinds a row of each reach names, for readers that group by kind.
pub fn reach_kind(row: &ReachGrantRow) -> ReachKind {
    if row.widening.lifted_logins.is_empty() {
        ReachKind::Host
    } else {
        ReachKind::Tool
    }
}
