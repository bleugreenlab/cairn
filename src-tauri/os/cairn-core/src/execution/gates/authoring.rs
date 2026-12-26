use std::collections::{HashMap, HashSet};

use cairn_common::adjustment::{self, Adjustment};
use serde_json::Value;

use super::vocabulary::{GateContext, GateOutcome, GateVocabulary, GATE_CLAUSE_EXAMPLE};
use crate::issues::relations::{canonicalize_issue_uri, issue_uri_for_id};
use crate::routes::{FactRegistry, TriggerClause};
use cairn_core_base::storage::{DbError, DbResult};
use cairn_workflow::gates::store::waited_edge;

const SELF_PRODUCIBLE_FACTS: &[&str] = &["artifact_confirmed", "check_verdict"];

const LIVE_PRODUCER_SQL: &str = concat!(
    "SELECT e.id FROM executions e WHERE e.issue_id = ?1 AND e.id != ?2 \
       AND e.status NOT IN ('complete', 'failed', 'cancelled', 'superseded') AND ",
    cairn_db::live_execution_sql!(),
    " AND NOT (",
    cairn_db::gated_unreleased_sql!(),
    ") LIMIT 1"
);

pub fn gate_vocabulary() -> GateVocabulary {
    FactRegistry::default().gates().clone()
}

pub fn parse_after(value: Option<&Value>, key: &str) -> Result<Vec<TriggerClause>, String> {
    let items = match value {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(items)) => items,
        Some(_) => {
            return Err(format!(
                "{key} must be an array of gate clause objects; e.g. [{GATE_CLAUSE_EXAMPLE}]"
            ));
        }
    };
    items
        .iter()
        .enumerate()
        .map(|(index, item)| match item {
            Value::Object(map) => Ok(map
                .iter()
                .map(|(field, value)| (field.clone(), value.clone()))
                .collect()),
            Value::String(prose) => Err(format!(
                "{key}[{index}] is prose (\"{prose}\"); clause objects are the only authoring \
                 form; e.g. {GATE_CLAUSE_EXAMPLE}"
            )),
            _ => Err(format!(
                "{key}[{index}] must be a gate clause object; e.g. {GATE_CLAUSE_EXAMPLE}"
            )),
        })
        .collect()
}

const REPORT_RESOLUTION_REASON: &str =
    "that issue's recipe ends in a report, so it resolves done and can never merge";

pub async fn adjust_report_resolutions(
    orch: &crate::orchestrator::Orchestrator,
    clauses: &mut [TriggerClause],
    key: &str,
) -> Vec<cairn_common::adjustment::Adjustment> {
    let ctx = super::vocabulary::GateContext::new(orch, orch.services.clock.now());
    let mut adjustments = Vec::new();
    for (index, clause) in clauses.iter_mut().enumerate() {
        if clause.get("fact").and_then(Value::as_str) != Some("issue_resolution")
            || clause.get("resolution").and_then(Value::as_str) != Some("merged")
        {
            continue;
        }
        let Some(uri) = clause
            .get("issue")
            .and_then(Value::as_str)
            .and_then(|raw| canonicalize_issue_uri(raw).ok())
        else {
            continue;
        };
        if !issue_ends_in_report(&ctx, &uri).await {
            continue;
        }
        clause.insert("resolution".into(), Value::String("done".into()));
        adjustments.push(cairn_common::adjustment::Adjustment::new(
            format!("{key}[{index}].resolution"),
            "`merged`",
            "`done`",
            REPORT_RESOLUTION_REASON,
        ));
    }
    adjustments
}

async fn issue_ends_in_report(ctx: &super::vocabulary::GateContext<'_>, uri: &str) -> bool {
    let owned = uri.to_string();
    ctx.db_for_issue(uri)
        .await
        .read(move |conn| {
            let uri = owned.clone();
            Box::pin(async move {
                let Some(issue) = crate::issues::relations::resolve_issue_uri(conn, &uri).await?
                else {
                    return Ok(false);
                };
                crate::execution::report_resolution::issue_runs_report_recipe_conn(
                    conn,
                    issue.issue_id.as_str(),
                )
                .await
            })
        })
        .await
        .unwrap_or(false)
}

pub fn parse_authored_after(
    value: Option<&Value>,
    key: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Result<Vec<TriggerClause>, String> {
    let mut clauses = parse_after(value, key)?;
    let vocabulary = gate_vocabulary();
    for (index, clause) in clauses.iter_mut().enumerate() {
        let path = format!("{key}[{index}]");
        vocabulary
            .normalize(clause, &path, adjustments)
            .and_then(|()| vocabulary.validate(clause))
            .map_err(|error| {
                let error = format!("{path}: {error}");
                if adjustments.is_empty() {
                    error
                } else {
                    format!("{}\n{error}", adjustment::render(adjustments))
                }
            })?;
    }
    Ok(clauses)
}

pub fn canonical_predicates(clauses: &[TriggerClause], key: &str) -> Result<Vec<String>, String> {
    let vocabulary = gate_vocabulary();
    let mut seen = HashSet::new();
    let mut predicates = Vec::with_capacity(clauses.len());
    for (index, clause) in clauses.iter().enumerate() {
        vocabulary
            .validate(clause)
            .map_err(|error| format!("{key}[{index}]: {error}"))?;
        let mut canonical = clause.clone();
        if let Some(Value::String(issue)) = clause.get("issue") {
            let issue = canonicalize_issue_uri(issue)
                .map_err(|error| format!("{key}[{index}].issue: {error}"))?;
            canonical.insert("issue".into(), Value::String(issue));
        }
        if let Some(Value::String(tenet)) = clause.get("tenet") {
            let tenet = super::vocabulary::canonicalize_tenet_uri(tenet)
                .map_err(|error| format!("{key}[{index}].tenet: {error}"))?;
            canonical.insert("tenet".into(), Value::String(tenet));
        }
        let json = serde_json::to_string(&canonical)
            .map_err(|error| format!("{key}[{index}] is not serializable: {error}"))?;
        if seen.insert(json.clone()) {
            predicates.push(json);
        }
    }
    Ok(predicates)
}

pub(super) fn is_query_clause(clause: &TriggerClause) -> bool {
    clause.get("fact").and_then(Value::as_str) == Some("query")
}

pub async fn preflight_after(
    orch: &crate::orchestrator::Orchestrator,
    clauses: &[TriggerClause],
    key: &str,
) -> Result<(), String> {
    let predicates = canonical_predicates(clauses, key)?;
    validate_query_gates(orch, &predicates, key).await
}

pub(crate) async fn validate_query_gates(
    orch: &crate::orchestrator::Orchestrator,
    predicates: &[String],
    key: &str,
) -> Result<(), String> {
    for (index, predicate) in predicates.iter().enumerate() {
        let clause: TriggerClause =
            serde_json::from_str(predicate).map_err(|error| format!("{key}[{index}]: {error}"))?;
        if is_query_clause(&clause) {
            let spec = super::query::QuerySpec::parse(&clause)
                .map_err(|error| format!("{key}[{index}]: {error}"))?;
            spec.read(&orch.db.local)
                .await
                .map_err(|error| format!("{key}[{index}]: {error}"))?;
        }
    }
    Ok(())
}

fn waited_issue(predicate_json: &str) -> Option<String> {
    waited_edge(predicate_json).map(|(_, issue)| issue)
}

pub async fn already_satisfied(
    orch: &crate::orchestrator::Orchestrator,
    predicates: &[String],
) -> HashSet<String> {
    let vocabulary = gate_vocabulary();
    let ctx = GateContext::new(orch, orch.services.clock.now());
    let mut satisfied = HashSet::new();
    for predicate in predicates {
        if waited_edge(predicate).is_none() {
            continue;
        }
        let Ok(clause) = serde_json::from_str::<TriggerClause>(predicate) else {
            continue;
        };
        if matches!(
            vocabulary.resolve(&ctx, &clause).await,
            Ok(GateOutcome::Satisfied)
        ) {
            satisfied.insert(predicate.clone());
        }
    }
    satisfied
}

fn self_wait_refusal(origin: &str) -> String {
    let issue = short_issue(origin);
    format!(
        "{issue} would wait on its own artifact or check verdict, but no other live execution \
         on {issue} could produce it (a superseded, finished, or held execution produces \
         nothing), so it would never start. Start or keep the producing execution first and \
         then file this one, or gate on a different issue."
    )
}

fn find_cycle(
    origin: &str,
    targets: &[String],
    edges: &HashMap<String, Vec<String>>,
) -> Option<Vec<String>> {
    let mut visited = HashSet::new();
    let mut stack: Vec<(String, Vec<String>)> = targets
        .iter()
        .rev()
        .map(|target| (target.clone(), vec![origin.to_string(), target.clone()]))
        .collect();
    while let Some((uri, path)) = stack.pop() {
        if uri == origin {
            return Some(path);
        }
        if !visited.insert(uri.clone()) {
            continue;
        }
        for next in edges.get(&uri).into_iter().flatten().rev() {
            let mut next_path = path.clone();
            next_path.push(next.clone());
            stack.push((next.clone(), next_path));
        }
    }
    None
}

fn short_issue(uri: &str) -> &str {
    uri.strip_prefix("cairn://p/").unwrap_or(uri)
}

fn cycle_refusal(path: &[String]) -> String {
    let rendered: Vec<&str> = path.iter().map(|uri| short_issue(uri)).collect();
    format!(
        "{} \u{2014} an execution cannot wait on its own issue, directly or transitively.",
        rendered.join(" after ")
    )
}

pub async fn refuse_cycles_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    dbs: &cairn_core_base::db::DbState,
    own_db: &std::sync::Arc<cairn_core_base::storage::LocalDb>,
    issue_id: &str,
    excluding: Option<&str>,
    predicates: &[String],
    satisfied: &HashSet<String>,
) -> DbResult<()> {
    let mut satisfied = satisfied.clone();
    if let Some(execution_id) = excluding {
        use cairn_core_base::storage::RowExt;
        let mut rows = conn
            .query(
                "SELECT predicate_json FROM execution_gates
                  WHERE execution_id = ?1 AND satisfied_at IS NOT NULL",
                cairn_db::turso::params![execution_id],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            satisfied.insert(row.text(0)?);
        }
    }
    let waits: Vec<(String, String)> = predicates
        .iter()
        .filter(|predicate| !satisfied.contains(*predicate))
        .filter_map(|p| waited_edge(p))
        .collect();
    if waits.is_empty() {
        return Ok(());
    }
    let origin = canonicalize_issue_uri(&issue_uri_for_id(conn, issue_id).await?)
        .map_err(DbError::Internal)?;

    let mut targets = Vec::with_capacity(waits.len());
    let mut waits_on_itself = false;
    for (fact, issue) in waits {
        if issue == origin && SELF_PRODUCIBLE_FACTS.contains(&fact.as_str()) {
            waits_on_itself = true;
        } else {
            targets.push(issue);
        }
    }
    if waits_on_itself
        && cairn_core_base::storage::query_opt_text_conn(
            conn,
            LIVE_PRODUCER_SQL,
            cairn_db::turso::params![issue_id, excluding.unwrap_or("")],
        )
        .await?
        .is_none()
    {
        return Err(DbError::Internal(self_wait_refusal(&origin)));
    }
    if targets.is_empty() {
        return Ok(());
    }

    let mut edges = waiting_edges_conn(conn, excluding).await?;
    let mut loaded = vec![own_db.clone()];
    let mut frontier = targets.clone();
    let mut seen = HashSet::new();
    while let Some(uri) = frontier.pop() {
        if !seen.insert(uri.clone()) {
            continue;
        }
        if let Some(cairn_uri::CairnResource::Issue { project, .. }) = cairn_uri::parse_uri(&uri) {
            let db = dbs.for_project(&project).await;
            if !loaded
                .iter()
                .any(|known| std::sync::Arc::ptr_eq(known, &db))
            {
                let other = db
                    .read(|conn| Box::pin(async move { waiting_edges_conn(conn, None).await }))
                    .await?;
                for (waiting, targets) in other {
                    edges.entry(waiting).or_default().extend(targets);
                }
                loaded.push(db);
            }
        }
        frontier.extend(edges.get(&uri).into_iter().flatten().cloned());
    }

    match find_cycle(&origin, &targets, &edges) {
        Some(path) => Err(DbError::Internal(cycle_refusal(&path))),
        None => Ok(()),
    }
}

async fn waiting_edges_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    excluding: Option<&str>,
) -> DbResult<HashMap<String, Vec<String>>> {
    let mut issue_uris: HashMap<String, Option<String>> = HashMap::new();
    let mut edges: HashMap<String, Vec<String>> = HashMap::new();
    for (waiting_issue_id, predicate_json, _) in
        cairn_workflow::gates::store::list_waiting_gate_predicates_conn(conn, excluding).await?
    {
        let Some(target) = waited_issue(&predicate_json) else {
            continue;
        };
        let waiting = match issue_uris.get(&waiting_issue_id) {
            Some(uri) => uri.clone(),
            None => {
                let uri = issue_uri_for_id(conn, &waiting_issue_id)
                    .await
                    .ok()
                    .and_then(|uri| canonicalize_issue_uri(&uri).ok());
                issue_uris.insert(waiting_issue_id.clone(), uri.clone());
                uri
            }
        };
        if let Some(waiting) = waiting {
            edges.entry(waiting).or_default().push(target);
        }
    }
    Ok(edges)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldState {
    pub has_gates: bool,
    pub released_at: Option<i64>,
    pub superseded: bool,
    pub withdrawn: bool,
    pub issue_resolved: bool,
    pub launched: bool,
}

async fn hold_state_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<HoldState> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT e.released_at, e.lifecycle = 'superseded',
                        EXISTS (SELECT 1 FROM execution_gates WHERE execution_id = ?1),
                        EXISTS (SELECT 1 FROM issues resolved_issue
                                 WHERE resolved_issue.id = e.issue_id AND ",
                cairn_db::resolved_issue_sql!(),
                "), e.lifecycle = 'withdrawn',
                        EXISTS (SELECT 1 FROM jobs launched_job
                                 WHERE launched_job.execution_id = ?1
                                   AND (launched_job.status <> 'pending'
                                        OR EXISTS (SELECT 1 FROM runs launched_run
                                                    WHERE launched_run.job_id = launched_job.id)))
                   FROM executions e WHERE e.id = ?1"
            ),
            cairn_db::turso::params![execution_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Internal(format!("execution {execution_id} not found")))?;
    use cairn_core_base::storage::RowExt;
    Ok(HoldState {
        released_at: row.opt_i64(0)?,
        superseded: row.i64(1)? != 0,
        has_gates: row.i64(2)? != 0,
        issue_resolved: row.i64(3)? != 0,
        withdrawn: row.i64(4)? != 0,
        launched: row.i64(5)? != 0,
    })
}

pub async fn hold_state(
    db: &cairn_core_base::storage::LocalDb,
    execution_id: &str,
) -> Result<HoldState, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move { hold_state_conn(conn, &execution_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

fn require_startable(state: &HoldState, label: &str) -> Result<(), String> {
    if state.withdrawn {
        return Err(format!("{label} was withdrawn and cannot accept gate edits or release. File a new execution instead."));
    }
    if state.issue_resolved {
        return Err(format!(
            "{label} belongs to an issue that has already been merged or closed, so it will never \
             start: that work was resolved without it. Reopen the issue first if it should still \
             run."
        ));
    }
    if state.superseded {
        return Err(format!(
            "{label} was superseded by a later execution on its issue while it was held, so it \
             can never start. File a new execution with the gates you want instead."
        ));
    }
    Ok(())
}

pub fn require_held(state: &HoldState, label: &str) -> Result<(), String> {
    require_startable(state, label)?;
    if let Some(released_at) = state.released_at {
        let at = crate::clock::stamp(released_at).unwrap_or_else(|| released_at.to_string());
        return Err(format!(
            "{label} was released at {at} and is already in the run queue; there is nothing \
             left to release."
        ));
    }
    if !state.has_gates {
        return Err(format!(
            "{label} was never held: it was filed without `after:` gates and joined the run \
             queue directly, so there is nothing to release."
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateEdit {
    Held,
    Rehold,
}

pub fn gate_edit(state: &HoldState, label: &str, gates: &[String]) -> Result<GateEdit, String> {
    require_startable(state, label)?;
    if state.has_gates && state.released_at.is_none() {
        return Ok(GateEdit::Held);
    }
    if state.launched {
        return Err(format!(
            "{label} has already started: a node of it has launched, so gates can no longer \
             hold it. A gate on running work would be a second, weaker hold with no defined \
             meaning. To sequence it behind another issue, record the dependency on the issue \
             itself (append a message to the issue naming what it must wait for) so its agents \
             see it, or stop its nodes and file a new execution with `after:` on the issue's \
             executions collection."
        ));
    }
    if gates.is_empty() {
        return Err(format!(
            "{label} is not held: it is already in the run queue and none of its nodes has \
             launched, so there are no gates to remove. Patch {{after:[...]}} with at least one \
             clause to hold it before it starts."
        ));
    }
    Ok(GateEdit::Rehold)
}

pub async fn replace_gates(
    orch: &crate::orchestrator::Orchestrator,
    execution_id: &str,
    gates: &[String],
    label: &str,
) -> Result<String, String> {
    let satisfied = already_satisfied(orch, gates).await;
    replace_gates_observed(orch, execution_id, gates, label, satisfied).await
}

#[doc(hidden)]
pub async fn replace_gates_observed(
    orch: &crate::orchestrator::Orchestrator,
    execution_id: &str,
    gates: &[String],
    label: &str,
    satisfied: HashSet<String>,
) -> Result<String, String> {
    write_gates(orch, execution_id, gates, label, satisfied, None).await
}

pub(crate) async fn rehold(
    orch: &crate::orchestrator::Orchestrator,
    execution_id: &str,
    gates: &[String],
    label: &str,
    actor: super::cancellation::Actor,
) -> Result<String, String> {
    let satisfied = already_satisfied(orch, gates).await;
    write_gates(orch, execution_id, gates, label, satisfied, Some(actor)).await
}

async fn write_gates(
    orch: &crate::orchestrator::Orchestrator,
    execution_id: &str,
    gates: &[String],
    label: &str,
    satisfied: HashSet<String>,
    rehold: Option<super::cancellation::Actor>,
) -> Result<String, String> {
    use cairn_workflow::gates::store;

    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    let now = orch.services.clock.now();
    let defaults = crate::execution::creation::project_default_branches(&orch.config_dir);
    let (execution, gates_owned, label_owned) =
        (execution_id.to_string(), gates.to_vec(), label.to_string());
    let (released, reheld_issue) = db
        .write(|conn| {
            let defaults = defaults.clone();
            let execution_id = execution.clone();
            let gates = gates_owned.clone();
            let label = label_owned.clone();
            let satisfied = satisfied.clone();
            let rehold = rehold.clone();
            let dbs = orch.db.clone();
            let own_db = db.clone();
            Box::pin(async move {
                let state = hold_state_conn(conn, &execution_id).await?;
                match &rehold {
                    None => require_held(&state, &label).map_err(DbError::Internal)?,
                    Some(actor) => {
                        if gate_edit(&state, &label, &gates).map_err(DbError::Internal)?
                            != GateEdit::Rehold
                        {
                            return Err(DbError::Internal(format!(
                                "{label} was held by another change while this patch was \
                                 applied; read it and patch its gates again."
                            )));
                        }
                        super::cancellation::authorize_conn(
                            conn,
                            &execution_id,
                            actor,
                            &label,
                            "hold",
                        )
                        .await?;
                    }
                }
                // WHY: Release writes this same row so a racing gate replacement and release conflict.
                conn.execute(
                    if rehold.is_some() {
                        "UPDATE executions
                            SET released_at = NULL, release_override_json = NULL,
                                queue_state = NULL
                          WHERE id = ?1"
                    } else {
                        "UPDATE executions SET released_at = NULL
                          WHERE id = ?1 AND released_at IS NULL"
                    },
                    cairn_db::turso::params![execution_id.as_str()],
                )
                .await?;
                if rehold.is_some() {
                    cairn_core_base::jobs::cleanup::delete_owned_jobs(
                        conn,
                        cairn_core_base::jobs::cleanup::JobOwner::Execution,
                        &execution_id,
                    )
                    .await?;
                }
                let (issue_id, project_id) = {
                    use cairn_core_base::storage::RowExt;
                    let mut rows = conn
                        .query(
                            "SELECT e.issue_id, i.project_id
                               FROM executions e LEFT JOIN issues i ON i.id = e.issue_id
                              WHERE e.id = ?1",
                            cairn_db::turso::params![execution_id.as_str()],
                        )
                        .await?;
                    match rows.next().await? {
                        Some(row) => (row.opt_text(0)?, row.opt_text(1)?),
                        None => (None, None),
                    }
                };
                if let Some(issue_id) = issue_id.as_deref() {
                    refuse_cycles_conn(
                        conn,
                        &dbs,
                        &own_db,
                        issue_id,
                        Some(&execution_id),
                        &gates,
                        &satisfied,
                    )
                    .await?;
                }

                let existing = store::list_gates_conn(conn, &execution_id).await?;
                for gate in &existing {
                    if !gates.contains(&gate.predicate_json) {
                        store::delete_gate_conn(conn, &gate.id).await?;
                    }
                }
                for (seq, predicate) in gates.iter().enumerate() {
                    let gate_id = match existing.iter().find(|g| &g.predicate_json == predicate) {
                        Some(gate) => gate.id.clone(),
                        None => store::insert_gates_conn(
                            conn,
                            &execution_id,
                            std::slice::from_ref(predicate),
                            now,
                        )
                        .await?
                        .remove(0),
                    };
                    store::set_gate_seq_conn(conn, &gate_id, seq as i64).await?;
                    if satisfied.contains(predicate) {
                        store::record_outcome_conn(conn, &gate_id, "satisfied", Some(now)).await?;
                    }
                }
                let _ = if gates.is_empty() {
                    cairn_db::stored_status::executions::set_ungated(
                        conn,
                        &execution_id,
                        project_id.as_deref(),
                    )
                    .await?
                } else {
                    cairn_db::stored_status::executions::set_held(
                        conn,
                        &execution_id,
                        project_id.as_deref(),
                    )
                    .await?
                };
                if gates.is_empty() {
                    let released = super::sweep::release_conn(
                        conn,
                        &*defaults,
                        &execution_id,
                        now,
                        &super::sweep::ReleaseCause::GatesRemoved,
                    )
                    .await?;
                    return Ok((released, None));
                }
                let Some(actor) = rehold else {
                    return Ok((super::sweep::ConnRelease::NotHeld, None));
                };
                if let Some(issue_id) = issue_id.as_deref() {
                    conn.execute(
                        "INSERT INTO execution_supersessions
                         (id, issue_id, superseded_execution_id, successor_execution_id, reason,
                          actor_kind, actor_ref, created_at)
                         VALUES (?1, ?2, ?3, NULL, 'reheld', ?4, ?5, ?6)",
                        cairn_db::turso::params![
                            uuid::Uuid::new_v4().to_string(),
                            issue_id,
                            execution_id.as_str(),
                            actor.kind.as_str(),
                            actor.id.as_deref(),
                            now
                        ],
                    )
                    .await?;
                }
                crate::transitions::outcome::recompute_execution_status_conn(conn, &execution_id)
                    .await?;
                if let Some(issue_id) = issue_id.as_deref() {
                    crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id)
                        .await?;
                }
                Ok((super::sweep::ConnRelease::NotHeld, Some((issue_id, actor))))
            })
        })
        .await
        .map_err(|error| error.to_string())?;

    let reheld = match reheld_issue {
        Some((issue_id, actor)) => {
            if let Err(error) = crate::execution::queue::settle(orch).await {
                log::warn!("run queue could not settle after holding {execution_id}: {error}");
            }
            let change =
                crate::notify::execution_db_change_for_id(&db, execution_id, "update").await;
            let _ = orch.services.emitter.emit("db-change", change);
            let change =
                crate::notify::execution_gates_db_change_for_execution(&db, execution_id, "insert")
                    .await;
            let _ = orch.services.emitter.emit("db-change", change);
            if let Some(issue_id) = issue_id {
                orch.invalidate_sidebar_active_issues();
                orch.wake_for_issue(&issue_id).await;
            }
            let by = match actor.id {
                Some(id) => format!("{} {id}", actor.kind),
                None => actor.kind,
            };
            Some(by)
        }
        None => None,
    };

    match released {
        super::sweep::ConnRelease::Released(released) => {
            super::sweep::announce_release(orch, &db, execution_id, released).await;
            return Ok(format!(
                "Removed every gate from {label}; it joined the run queue."
            ));
        }
        super::sweep::ConnRelease::NotHeld => {}
    }
    let evaluation = super::sweep::evaluate_execution(orch, execution_id).await?;
    if reheld.is_none() && !evaluation.released {
        if let Err(error) = crate::execution::queue::settle(orch).await {
            log::warn!("run queue could not settle after gating {execution_id}: {error}");
        }
    }
    if let Some(by) = reheld {
        let now_waits = if evaluation.released {
            "every gate is already satisfied, so it rejoined the end of the run queue".to_string()
        } else {
            format!("it now waits after {}", evaluation.waiting.join("; after "))
        };
        return Ok(format!(
            "Held {label} before any of its nodes launched: it left the run queue and keeps its \
             execution number, and {now_waits}. Recorded as an override by {by}."
        ));
    }
    if evaluation.released {
        return Ok(format!(
            "Replaced the gates on {label}; every one is already satisfied, so it joined the run queue."
        ));
    }
    Ok(format!(
        "Replaced the gates on held {label}: it now waits after {}.",
        evaluation.waiting.join("; after ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn clause(value: Value) -> TriggerClause {
        parse_after(Some(&json!([value])), "payload.after")
            .unwrap()
            .remove(0)
    }

    #[test]
    fn malformed_clause_shapes_are_refused_without_inventing_a_clause() {
        for value in [
            json!(["issue cairn://p/cairn/4724 merged"]),
            json!({"fact": "clock"}),
            json!([42]),
        ] {
            let error = parse_after(Some(&value), "payload.after").unwrap_err();
            assert!(error.contains("e.g."), "{error}");
            assert!(!error.contains("Corrected:"), "{error}");
        }
        assert_eq!(parse_after(Some(&Value::Null), "payload.after"), Ok(vec![]));
    }

    #[test]
    fn canonical_predicates_normalize_the_issue_and_drop_exact_duplicates() {
        let predicates = canonical_predicates(
            &[
                clause(json!({"resolution": "merged", "issue": "cairn://p/CAIRN/7", "fact": "issue_resolution"})),
                clause(json!({"fact": "issue_resolution", "issue": "cairn://p/cairn/7", "resolution": "merged"})),
                clause(json!({"fact": "clock", "notBefore": "2026-09-05T12:00:00Z"})),
            ],
            "payload.after",
        )
        .unwrap();
        assert_eq!(
            predicates,
            vec![
                r#"{"fact":"issue_resolution","issue":"cairn://p/cairn/7","resolution":"merged"}"#
                    .to_string(),
                r#"{"fact":"clock","notBefore":"2026-09-05T12:00:00Z"}"#.to_string(),
            ]
        );
    }

    #[test]
    fn every_issue_naming_fact_forms_a_wait_edge_and_clock_does_not() {
        let nine = Some("cairn://p/cairn/9".to_string());
        assert_eq!(
            waited_issue(r#"{"fact":"pr_state","issue":"cairn://p/cairn/9","state":"merged"}"#),
            nine
        );
    }
}
