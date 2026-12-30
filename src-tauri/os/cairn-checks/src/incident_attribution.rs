use std::path::Path;

use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

use crate::incident_evidence;
use crate::incident_signatures::{meaningful_diagnostic, names_identity};
use crate::main_bouts::render_bracket;
use crate::main_report::{
    revision_label, CadenceReport, CadenceRow, Comparison, LaneVerdict, TestOutcome,
    SILENCE_BOUND_MS,
};

pub fn incident_time(unix_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(unix_ms).map_or_else(
        || "unavailable (out-of-range timestamp)".into(),
        |at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
    )
}

pub async fn observation_context(
    db: &LocalDb,
    project: &str,
    row: &CadenceRow,
) -> DbResult<(String, String)> {
    let observation_id = row.id.clone();
    let row = row.clone();
    db.query_opt(
        "SELECT tree_hash, environment_fingerprint, toolchain_fingerprint,
                verdict_arch, runner_build_id, duration_ms
           FROM check_result_observations WHERE project_id=?1 AND id=?2",
        (project.to_string(), row.id.clone()),
        move |r| Ok((format!(
            "- Observation: {}\n- Actual commit: `{}`\n- Actual tree: `{}`\n- Platform/architecture: `{}` / `{}`\n- Environment class: `{}`\n- Runtime/toolchain: `{}`\n- Runner build: `{}`\n- Executor: `{}`\n- Ran at: {}\n- Duration (ms): {}\n",
            row.reference, row.commit, r.text(0)?, row.platform, r.opt_text(3)?.unwrap_or_else(|| "unavailable".into()),
            r.text(1)?, r.opt_text(2)?.unwrap_or_else(|| "unavailable".into()),
            r.opt_text(4)?.unwrap_or_else(|| "unavailable".into()),
            row.executor_id.as_deref().unwrap_or("unavailable"), incident_time(row.ran_at_ms), r.i64(5)?
        ), r.text(1)?)),
    ).await?.ok_or_else(|| DbError::Row(format!("incident observation {observation_id} is unavailable")))
}

#[doc(hidden)]
pub async fn existing_issue(
    db: &LocalDb,
    project: &str,
    identity: &str,
    signature: &str,
    fingerprint: &str,
    class: &str,
    observed_at: Option<i64>,
) -> DbResult<Option<String>> {
    let key = db
        .query_one(
            "SELECT key FROM projects WHERE id=?1",
            (project.to_string(),),
            |r| r.text(0),
        )
        .await?;
    if let Some(uri) =
        incident_evidence::linked_issue_uri(db, project, fingerprint, observed_at).await?
    {
        return Ok(Some(uri));
    }
    if let Some(uri) =
        incident_evidence::open_identity_issue_uri(db, project, class, identity).await?
    {
        return Ok(Some(uri));
    }
    let label = format!("incident:{class}:{identity}");
    let (family_a, family_b) = if matches!(class, "test-failure" | "evidence-gap") {
        ("test-failure", "evidence-gap")
    } else {
        (class, class)
    };
    let candidates = db.query_all(
        concat!("SELECT i.number,i.title,COALESCE(i.description,''),
                EXISTS(SELECT 1 FROM main_incidents m WHERE m.issue_id=i.id)
                AND NOT EXISTS(SELECT 1 FROM main_incidents m WHERE m.issue_id=i.id AND m.class IN (?2,?3))
         FROM issues i WHERE i.project_id=?1 AND i.status NOT IN (", cairn_db::resolved_issue_statuses_sql!(), ")
           AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL"),
        (project.to_string(), family_a.to_string(), family_b.to_string()),
        |r|Ok((r.i64(0)?,r.text(1)?,r.text(2)?,r.i64(3)?!=0)),
    ).await?;
    let labelled = db
        .query_all(
            concat!(
                "SELECT i.number FROM issues i
           JOIN projects p ON p.id=i.project_id
           JOIN issue_labels il ON il.issue_id=i.id
           JOIN labels l ON l.id=il.label_id AND l.workspace_id=p.workspace_id
          WHERE i.project_id=?1 AND l.name=?2
            AND i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")
            AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
          ORDER BY i.number"
            ),
            (project.to_string(), label.clone()),
            |r| r.i64(0),
        )
        .await?;
    match labelled.as_slice() {
        [] => {}
        [number] => return Ok(Some(format!("cairn://p/{key}/{number}"))),
        many => {
            let owners: Vec<_> = many
                .iter()
                .map(|n| format!("cairn://p/{key}/{n}"))
                .collect();
            return Err(DbError::Row(format!(
                "ambiguous incident ownership: label `{label}` is on {} unresolved issues ({}); no incident was filed. Remove the label from all but one.",
                many.len(),
                owners.join(", ")
            )));
        }
    }
    let marker = format!("Main incident fingerprint: {fingerprint}");
    let matches: Vec<_> = candidates
        .into_iter()
        .filter(|(_, title, body, other_class_owner)| {
            let explicit = body.lines().any(|line| line.trim() == marker);
            let lower = title.to_lowercase();
            let failure_title = [
                "fail",
                "fix ",
                "red ",
                "panic",
                "hang",
                "flak",
                "broken",
                "no-verdict",
                "do not compile",
                "does not compile",
            ]
            .iter()
            .any(|word| lower.contains(word));
            let title_identity = names_identity(title, identity);
            let diagnostic = meaningful_diagnostic(signature) && body.contains(signature);
            explicit
                || (failure_title
                    && !*other_class_owner
                    && (title_identity || diagnostic && names_identity(body, identity)))
        })
        .collect();
    Ok(if matches.len() == 1 {
        Some(format!("cairn://p/{key}/{}", matches[0].0))
    } else {
        None
    })
}

#[doc(hidden)]
pub fn configuration_change(report: &CadenceReport<'_>) -> Option<(bool, String)> {
    let current = report.verdict.row()?;
    let previous = report.comparison.previous()?;
    let (Some(before), Some(after)) = (&previous.governing_revision, &current.governing_revision)
    else {
        return None;
    };
    if before == after || !matches!(after, ConfigRevision::WorkspaceCommit { .. }) {
        return None;
    }
    let same_code = previous.commit == current.commit;
    Some((
        same_code && previous.input_hash != current.input_hash,
        format!(
            "Governing revision changed from {} to {}. {} Previous observation: {}.",
            revision_label(Some(before)),
            revision_label(Some(after)),
            if previous.input_hash == current.input_hash {
                "The store revision changed; this lane’s effective inputs are unchanged."
            } else if same_code {
                "Code is unchanged. The measured input hash changed; configuration causation requires exact-snapshot lane-definition evidence."
            } else {
                "Both code and configuration changed; neither is a uniquely established cause."
            },
            previous.reference
        ),
    ))
}

#[doc(hidden)]
pub fn newly_observed_red(report: &CadenceReport<'_>, test: Option<&str>) -> bool {
    let Some(previous) = report.comparison.previous() else {
        return matches!(report.comparison, Comparison::Baseline);
    };
    let Some(current) = report.verdict.row() else {
        return false;
    };
    if !previous.complete || previous.commit != current.commit {
        return false;
    }
    match test {
        Some(test) => matches!(previous.tests.get(test), None | Some(TestOutcome::Passed)),
        None => previous.verdict_passed,
    }
}

#[doc(hidden)]
pub async fn configuration_attribution(
    db: &LocalDb,
    project: &str,
    report: &CadenceReport<'_>,
    home: Option<&Path>,
) -> DbResult<Option<(bool, String)>> {
    let compared_change = configuration_change(report);
    let Some(row) = report.verdict.row() else {
        return Ok(None);
    };
    let Some(ConfigRevision::WorkspaceCommit { sha, .. }) = &row.governing_revision else {
        return Ok(None);
    };
    let Some(home) = home else {
        return Ok(compared_change.map(|(_, note)| (false, note)));
    };
    let (code, config) = if let Some(previous) = report.comparison.previous() {
        let Some(ConfigRevision::WorkspaceCommit { sha: config, .. }) =
            &previous.governing_revision
        else {
            return Ok(None);
        };
        (previous.commit.clone(), config.clone())
    } else {
        let prior = db.query_opt(
            "SELECT previous_code_sha, previous_config_sha FROM workspace_config_cadence_passes WHERE project_id=?1 AND code_sha=?2 AND config_sha=?3",
            (project.to_string(), row.commit.clone(), sha.clone()),
            |r| Ok((r.opt_text(0)?, r.opt_text(1)?)),
        ).await?;
        let Some((Some(code), Some(config))) = prior else {
            return Ok(None);
        };
        (code, config)
    };
    if config == *sha {
        return Ok(None);
    }
    let home = home.to_path_buf();
    let project = project.to_string();
    let check = report.check.to_string();
    let current_sha = sha.clone();
    let previous_sha = config.clone();
    let changed = tokio::task::spawn_blocking(move || {
        use cairn_core_base::project_config_store::{ProjectConfigStore, WorkspaceSnapshot};
        fn projection(snapshot: &WorkspaceSnapshot, check: &str) -> Result<Option<String>, String> {
            let Some(bytes) = snapshot.file("config.yaml")? else {
                return Ok(None);
            };
            let text = std::str::from_utf8(&bytes).map_err(|e| e.to_string())?;
            let (settings, _) = cairn_config::project_settings::parse_project_settings(text)?;
            if settings.unsupported_checks.contains_key(check) {
                return Err("selected check definition is unsupported".into());
            }
            let Some(contract) = cairn_config::project_settings::checks_contract_from(settings)
            else {
                return Ok(None);
            };
            let Some(entry) = contract.checks.get(check) else {
                return Ok(None);
            };
            let source = cairn_config::project_source::ProjectConfigSource::Workspace { snapshot };
            let policy = cairn_config::project_settings::load_execution_project_policy(&source)?;
            Ok(Some(crate::check_identity::workspace_input_hash(
                "",
                entry,
                &policy,
                &contract.extra_inputs,
            )))
        }
        let store = ProjectConfigStore::open(&home, &project)?;
        let before = projection(&store.snapshot_at(&previous_sha)?, &check)?;
        let after = projection(&store.snapshot_at(&current_sha)?, &check)?;
        Ok::<_, String>(after.is_some() && before != after)
    })
    .await;
    let continuity_known = matches!(&changed, Ok(Ok(_)));
    let proven_change = matches!(changed, Ok(Ok(true)));
    let measured_change = report
        .comparison
        .previous()
        .is_none_or(|previous| previous.input_hash != row.input_hash);
    Ok(Some((code == row.commit && proven_change && measured_change, format!(
        "Main pass configuration transition: Workspace store `{config}` → `{sha}`; evaluated code `{code}` → `{}`. {} This transition alone does not establish a previous passing result.", row.commit,
        if proven_change && code == row.commit { "Code is unchanged. The exact snapshots establish a changed or newly added lane definition." }
        else if proven_change { "Both code and lane configuration changed; neither is a uniquely established cause." }
        else if continuity_known { "The exact snapshots establish unchanged lane configuration; store revision movement alone does not establish configuration causation." }
        else { "Definition continuity is unknown: an exact governing snapshot is unavailable, malformed, or unsupported. Configuration causation is not established." }
    ))))
}

#[doc(hidden)]
pub async fn bracket_owner(
    db: &LocalDb,
    project: &str,
    key: &str,
    report: &CadenceReport<'_>,
    test: &str,
    environment: &str,
) -> DbResult<Option<String>> {
    let Comparison::SameExecutor { previous, .. } = report.comparison else {
        return Ok(None);
    };
    if !matches!(previous.tests.get(test), Some(TestOutcome::Passed))
        || report.bracket.truncated
        || report.bracket.unavailable.is_some()
        || report.bracket.merges.len() != 1
    {
        return Ok(None);
    }
    let prior_environment = db.query_opt_text(
        "SELECT environment_fingerprint FROM check_result_observations WHERE project_id=?1 AND id=?2",
        (project.to_string(), previous.id.clone()),
    ).await?;
    if environment.is_empty() || prior_environment.as_deref() != Some(environment) {
        return Ok(None);
    }
    let Some(issue) = report.bracket.merges[0].issue.as_deref() else {
        return Ok(None);
    };
    let prefix = format!("cairn://p/{key}/");
    let Some(number) = issue
        .strip_prefix(&prefix)
        .and_then(|n| n.parse::<i64>().ok())
    else {
        return Ok(None);
    };
    let home = db
        .query_opt(
            "SELECT t.name, par.name FROM issues i JOIN threads t ON t.id=i.parent_thread_id
          LEFT JOIN threads par ON par.id=t.parent_thread_id
          WHERE i.project_id=?1 AND i.number=?2 AND t.project_id=?1 AND t.status='active'",
            (project.to_string(), number),
            |row| {
                Ok(cairn_db::lineage::thread_home(
                    row.text(0)?,
                    row.opt_text(1)?,
                ))
            },
        )
        .await?;
    Ok(home.map(|home| cairn_uri::build_thread_uri(key, &home)))
}

pub fn comparable_note(report: &CadenceReport<'_>, test: Option<&str>) -> String {
    match report.comparison {
        Comparison::Unavailable { cause, .. } => format!("Comparison unavailable: {cause}."),
        Comparison::Baseline => {
            "Coverage: never observed on a complete comparable lane row (not green).".into()
        }
        comparison => {
            let previous = comparison
                .previous()
                .expect("comparison has a previous row");
            let status = test
                .map(|t| match previous.tests.get(t) {
                    Some(TestOutcome::Passed) => "passed",
                    Some(TestOutcome::Failed(_)) => "already red",
                    Some(TestOutcome::Skipped) => "skipped, not observed",
                    None => "not observed on that row",
                })
                .unwrap_or("complete lane verdict");
            format!(
                "Last comparison: {} at commit `{}`, ran at {}: {status}. {} {}",
                previous.reference,
                previous.commit,
                incident_time(previous.ran_at_ms),
                if report.now_ms - previous.ran_at_ms > SILENCE_BOUND_MS {
                    "Coverage was formerly observed and is now stale, not never observed."
                } else {
                    "Coverage is formerly observed."
                },
                if matches!(comparison, Comparison::SameExecutor { .. }) {
                    "Same executor; environment comparability is checked separately for introduction attribution."
                } else {
                    "Different or unknown executor; no introduction or host-cause claim is made."
                }
            )
        }
    }
}

pub fn evidence_body(
    report: &CadenceReport<'_>,
    context: &str,
    identity: &str,
    excerpt: &str,
    attribution: &str,
) -> String {
    let mut body = format!(
        "Main-cadence incident evidence (fingerprint schema v1).\n\nIdentity: `{identity}`\n\n{context}\n{attribution}\n\n{}\n\n",
        comparable_note(report, (report.kind == LaneVerdict::PerTest).then_some(identity))
    );
    if let Some(row) = report.verdict.row() {
        body.push_str(&format!(
            "Recorded population: {} terminal rows ({} passed, {} failed, {} skipped); complete: {}; selection: {}.\n",
            row.tests.len(), row.passed(), row.failed(), row.skipped(), row.complete,
            row.selection.as_deref().unwrap_or("unknown"),
        ));
        if excerpt.trim().is_empty() && !row.output_tail.trim().is_empty() {
            body.push_str(&format!(
                "\nLane output (not an attributed assertion):\n~~~text\n{}\n~~~\n",
                row.output_tail
            ));
        }
    }
    render_bracket(
        &mut body,
        "Candidate merge bracket (not proof of cause)",
        report.bracket,
    );
    if excerpt.trim().is_empty() {
        body.push_str(
            "\nFailure assertion unavailable. Diagnose the evidence gap; no cause is inferred.\n",
        );
    } else {
        body.push_str(&format!(
            "\nRetained diagnostic:\n~~~text\n{excerpt}\n~~~\n"
        ));
    }
    body.push_str("\nPost-fix acceptance: the owner must state the repair commit, required comparable platform/runtime and repeat count, then cite that evidence before resolving. A green sample never automatically closes this issue. Issue resolution and latest test status are independent. No repair execution or merge was launched.\n");
    body
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct Recorded {
    #[doc(hidden)]
    pub note: String,
    #[doc(hidden)]
    pub held_until_ms: Option<i64>,
}
