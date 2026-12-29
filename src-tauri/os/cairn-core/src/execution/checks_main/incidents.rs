use super::corroboration::{self, Decision, HoldReason};
use super::*;
use crate::execution::main_incidents_store::{self, IncidentDraft};
pub use cairn_checks::incident_attribution::*;
pub use cairn_checks::incident_signatures::{
    assertion_signature, digest, infrastructure_signature, names_identity,
};
use cairn_checks::incident_signatures::{disk_full, lane_signature};
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::storage::{DbError, DbResult};

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn record(
    db: &LocalDb,
    project: &str,
    key: &str,
    notify: &str,
    report: &CadenceReport<'_>,
    authorship: IssueAuthorship,
    delivery: Option<(&str, i64)>,
    names: ExecutorNames<'_>,
    home: Option<&Path>,
) -> DbResult<Recorded> {
    if matches!(
        report.verdict,
        CadenceVerdict::Cancelled { .. }
            | CadenceVerdict::Withdrawn { .. }
            | CadenceVerdict::AwaitingAdoption { .. }
            | CadenceVerdict::ConfigurationWarning { .. }
    ) {
        return Ok(Recorded::default());
    }
    let row = report.verdict.row();
    let config_change = configuration_attribution(db, project, report, home).await?;
    let (context, environment) = match row {
        Some(row) => observation_context(db, project, row).await?,
        None => (format!(
            "- Requested commit: `{}`\n- Requested platform: `{}`\n- Actual tree/platform/runtime/executor: unavailable; no observation was produced.\n",
            report.commit.unwrap_or("unresolved"), report.platform), String::new()),
    };
    let fallback = format!("cairn://p/{key}/{notify}");
    let execution = crate::threads::active_thread_in_project(
        db,
        project,
        &cairn_uri::ThreadHome::top("execution"),
    )
    .await?
    .map(|thread| cairn_uri::build_thread_uri(key, &thread.canonical_home));
    let event = match row {
        Some(row) => row.id.clone(),
        None => delivery.map(|(key, _)| key.to_string()).ok_or_else(|| {
            DbError::Row("row-less incident requires a durable attempt identity".into())
        })?,
    };
    let observed_at = row
        .map(|r| r.ran_at_ms)
        .or(delivery.map(|(_, at)| at))
        .unwrap_or(report.now_ms)
        / 1000;
    let mut drafts = Vec::new();
    let failed = if let Some(row) = row {
        db.query_all(
            "SELECT test_id, COALESCE(failure_excerpt,'') FROM check_test_results
              WHERE observation_id=?1 AND status='failed' ORDER BY test_id",
            (row.id.clone(),),
            |r| Ok((r.text(0)?, r.text(1)?)),
        )
        .await?
    } else {
        Vec::new()
    };
    let on_host: HashSet<&str> = row
        .map(|row| {
            row_diff(row, report.comparison)
                .into_host_condition_tests()
                .collect()
        })
        .unwrap_or_default();
    let reasons: BTreeMap<&str, HoldReason> = match row {
        Some(row) => failed
            .iter()
            .filter(|(_, excerpt)| !disk_full(excerpt))
            .filter_map(|(test, _)| {
                let failure = match row.tests.get(test) {
                    Some(TestOutcome::Failed(failure)) => Some(failure),
                    _ => None,
                };
                corroboration::hold_reason(failure, on_host.contains(test.as_str()))
                    .map(|reason| (test.as_str(), reason))
            })
            .collect(),
        None => BTreeMap::new(),
    };
    let sightings = match row {
        Some(row) if !reasons.is_empty() => {
            let tests: Vec<&str> = reasons.keys().copied().collect();
            corroboration::sightings(
                db,
                project,
                key,
                report.check,
                report.platform,
                report.counts,
                row,
                &tests,
                names,
            )
            .await?
        }
        _ => HashMap::new(),
    };
    let mut ledger = corroboration::Ledger::default();
    let mut disk_tests = Vec::new();
    for (test, excerpt) in &failed {
        if disk_full(excerpt) {
            disk_tests.push((test, excerpt));
            continue;
        }
        let waited = match (row, reasons.get(test.as_str())) {
            (Some(row), Some(&reason)) => {
                let decision = corroboration::decide(
                    reason,
                    row,
                    sightings
                        .get(test.as_str())
                        .map(Vec::as_slice)
                        .unwrap_or_default(),
                    report.now_ms,
                );
                match &decision {
                    Decision::Held { until_ms } => {
                        ledger.hold(test, reason, *until_ms);
                        continue;
                    }
                    Decision::Released(release) => {
                        ledger.release(test, release, corroboration::report_subject(row));
                        continue;
                    }
                    Decision::Corroborated(_) | Decision::Uncorroborated(_) => {
                        ledger.filed(test, &decision, corroboration::report_subject(row));
                        Some((
                            corroboration::filing_line(
                                reason,
                                &decision,
                                corroboration::report_subject(row),
                            ),
                            matches!(decision, Decision::Uncorroborated(_)),
                        ))
                    }
                }
            }
            _ => None,
        };
        let signature = assertion_signature(excerpt);
        let diagnostic_known = [
            "assert",
            "panic",
            "error",
            "timeout",
            "timed out",
            "expected",
            "failed",
        ]
        .iter()
        .any(|word| excerpt.to_lowercase().contains(word));
        let config_caused = config_change
            .as_ref()
            .is_some_and(|(same_code, _)| *same_code)
            && newly_observed_red(report, Some(test));
        let class = if config_caused {
            "configuration-failure"
        } else if signature.is_empty()
            || !diagnostic_known
            || (!config_caused
                && row.is_some_and(|r| {
                    matches!(
                        r.governing_revision,
                        Some(ConfigRevision::WorkspaceCommit { .. })
                    )
                })
                && report.comparison.previous().is_none())
        {
            "evidence-gap"
        } else {
            "test-failure"
        };
        let fingerprint = digest(&[class, report.check, test, &signature]);
        let known = existing_issue(
            db,
            project,
            test,
            &signature,
            &fingerprint,
            class,
            Some(observed_at),
        )
        .await?;
        let suspect = if known.is_none() && !config_caused {
            bracket_owner(db, project, key, report, test, &environment).await?
        } else {
            None
        };
        let attribution = if let Some((_, change)) = &config_change {
            format!(
                "{change} {} {}",
                if config_caused {
                    "This newly observed failure is attributed to the configuration write, not a tree test failure."
                } else {
                    "This failure is not established as introduced by the configuration write."
                },
                known
                    .as_ref()
                    .map(|issue| format!(
                        "Established incident: {issue}; existing issue ownership is retained."
                    ))
                    .unwrap_or_default()
            )
        } else if let Some(issue) = &known {
            format!("Established incident: {issue}; existing issue ownership is retained.")
        } else if suspect.is_some() {
            format!("Bracket-derived suspected introduction: {}. Exactly one merge follows a comparable passing row; this is not proven causation.",
                report.bracket.merges[0].issue.as_deref().unwrap_or("unknown"))
        } else {
            "Attribution unavailable. No unique existing issue or single comparable introduction bracket establishes ownership.".into()
        };
        let attribution = if config_change.is_some() && suspect.is_some() {
            format!("{attribution} Bracket-derived suspected introduction: {}. Exactly one merge follows a comparable passing row; this is not proven causation.", report.bracket.merges[0].issue.as_deref().unwrap_or("unknown"))
        } else {
            attribution
        };
        let mut body = evidence_body(report, &context, test, excerpt, &attribution);
        let mut title = format!("Main {class}: {}", truncate(test, 180));
        if let Some((line, uncorroborated)) = &waited {
            body.push_str(line);
            if *uncorroborated {
                title = format!(
                    "Main {class} (single-host, uncorroborated): {}",
                    truncate(test, 180)
                );
            }
        }
        drafts.push(IncidentDraft {
            fingerprint,
            identity: test.clone(),
            signature,
            class: class.into(),
            title,
            body,
            owner_uri: Some(suspect.unwrap_or_else(|| fallback.clone())),
            existing_issue_uri: known,
            event_key: event.clone(),
            observation_id: row.map(|r| r.id.clone()),
            observed_at: Some(observed_at),
        });
    }
    if !disk_tests.is_empty() {
        let host = row
            .and_then(|r| r.executor_id.as_deref())
            .unwrap_or("unknown");
        let host_identity = row.and_then(|r| r.executor_id.as_deref()).unwrap_or(&event);
        let identity = format!("disk-full:{host_identity}:{}", report.platform);
        let diagnostic = disk_tests
            .iter()
            .map(|(test, excerpt)| format!("{test}\n{excerpt}"))
            .collect::<Vec<_>>()
            .join("\n\n");
        let fingerprint = digest(&["infrastructure", &identity]);
        let known = existing_issue(
            db,
            project,
            &identity,
            &diagnostic,
            &fingerprint,
            "infrastructure",
            Some(observed_at),
        )
        .await?;
        drafts.push(IncidentDraft {
            fingerprint,
            identity: identity.clone(), signature: "os-error-28".into(), class: "infrastructure".into(),
            title: format!("Main infrastructure: disk full on {host}"),
            body: evidence_body(report, &context, &identity, &diagnostic,
                &format!("Positive disk-full evidence; affected population: {} terminal failures. Not a claim that all selected tests failed. Infrastructure owner: {}.",
                    disk_tests.len(), execution.as_deref().unwrap_or("unavailable; notify-thread triage"))),
            owner_uri: Some(execution.clone().unwrap_or_else(|| fallback.clone())),
            existing_issue_uri: known, event_key: event.clone(), observation_id: row.map(|r| r.id.clone()),
            observed_at: Some(observed_at),
        });
    }
    let lane_failure = match report.verdict {
        CadenceVerdict::Death { cause, .. } => Some(("infrastructure", cause.as_str())),
        CadenceVerdict::NoVerdict { cause, .. } => Some(("no-verdict", cause.as_str())),
        CadenceVerdict::Complete(r) if report.kind == LaneVerdict::Exit && !r.verdict_passed => {
            Some(("lane-failure", r.output_tail.as_str()))
        }
        _ => None,
    };
    if let Some((class, cause)) = lane_failure {
        let class = if config_change
            .as_ref()
            .is_some_and(|(same_code, _)| *same_code)
            && class == "lane-failure"
            && newly_observed_red(report, None)
        {
            "configuration-failure"
        } else {
            class
        };
        let identity = format!("{}:{}", report.check, report.platform);
        let diagnostic = format!(
            "{cause}\n{}",
            row.map(|r| r.output_tail.as_str()).unwrap_or("")
        );
        let signature = if class == "infrastructure" {
            let shape = match row {
                Some(row) => db.query_opt_text(
                    "SELECT substrate_shape FROM check_result_observations WHERE project_id=?1 AND id=?2",
                    (project.to_string(), row.id.clone()),
                ).await?,
                None => None,
            };
            infrastructure_signature(
                shape.as_deref(),
                row.and_then(|r| r.failure_kind.map(CheckFailureKind::as_str)),
            )
        } else {
            lane_signature(&diagnostic)
        };
        let fingerprint = digest(&[class, &identity, &signature]);
        let known = existing_issue(
            db,
            project,
            &identity,
            &signature,
            &fingerprint,
            class,
            Some(observed_at),
        )
        .await?;
        drafts.push(IncidentDraft {
            fingerprint,
            identity: identity.clone(),
            signature,
            class: class.into(),
            title: format!("Main {class}: {identity}"),
            body: evidence_body(
                report,
                &context,
                &identity,
                &if matches!(report.verdict, CadenceVerdict::Complete(_)) {
                    cause.to_string()
                } else {
                    diagnostic.clone()
                },
                &format!(
                    "Lane incident; no unreported test is charged. {} Attribution is {}.",
                    config_change
                        .as_ref()
                        .map(|(_, note)| note.as_str())
                        .unwrap_or(""),
                    if class == "configuration-failure" {
                        "to the configuration write, not the tree"
                    } else if class == "infrastructure" {
                        "infrastructure classification, routed to execution when available"
                    } else {
                        "unavailable; further diagnosis is needed"
                    }
                ),
            ),
            owner_uri: Some(if class == "infrastructure" {
                execution.unwrap_or(fallback)
            } else {
                fallback
            }),
            existing_issue_uri: known,
            event_key: event,
            observation_id: row.map(|r| r.id.clone()),
            observed_at: Some(observed_at),
        });
    }
    for draft in &mut drafts {
        draft.body.push_str(&format!(
            "\nMain incident fingerprint: {}\n",
            draft.fingerprint
        ));
    }
    let links =
        main_incidents_store::ingest(db, project, drafts, authorship, report.now_ms / 1000).await?;
    let pending = main_incidents_store::pending_status(db, project).await?;
    let created: Vec<_> = links.iter().filter(|link| link.created).collect();
    let mut note = String::new();
    if !created.is_empty() {
        note.push_str("\nDurable main incidents (no executions started):\n");
        for link in created.iter().take(10) {
            note.push_str(&format!("- {}\n", link.issue_uri));
        }
    }
    if let Some(row) = row {
        note.push_str(&ledger.render(corroboration::report_subject(row)));
    }
    if pending.count > 0 {
        note.push_str(&format!("\nIncident filing pending: {} retained evidence intents; the existing cadence retries them. Last filing error: {}.\n",
            pending.count, pending.last_error.as_deref().unwrap_or("creation budget reached")));
    }
    Ok(Recorded {
        note,
        held_until_ms: ledger.until_ms(),
    })
}
