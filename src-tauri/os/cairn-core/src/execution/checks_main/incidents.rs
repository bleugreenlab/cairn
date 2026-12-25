use super::corroboration::{self, Decision, HoldReason};
use super::*;
use crate::execution::main_incidents_store::{self, IncidentDraft};
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::storage::{DbError, DbResult};
use sha2::{Digest, Sha256};

#[doc(hidden)]
pub fn digest(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    format!("v1:{:x}", hash.finalize())
}

#[doc(hidden)]
pub fn assertion_signature(excerpt: &str) -> String {
    static HARNESS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"^(?:test \S+ has been running for over \d+ seconds$",
            r"|note: run with `RUST_BACKTRACE=",
            r"|note: Some details are omitted, run with `RUST_BACKTRACE=",
            r"|(?:TRY \d+ )?(?:START|SLOW|TERMINATING|SIGTERM|SIGKILL|SIGSEGV|SIGABRT|LEAK|PASS|FAIL|TIMEOUT|RETRY)\s+\[",
            r"|-{3} (?:TRY \d+ )?STD(?:OUT|ERR):)",
        ))
        .expect("valid test harness line regex")
    });
    static PANIC_HEADER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^thread '[^']*'(?: \(\d+\))? panicked at (?:\S+?(?::\d+){1,2}:)?\s*")
            .expect("valid panic header regex")
    });
    static NONCES: LazyLock<[(Regex, &str); 9]> = LazyLock::new(|| {
        let nonce = |pattern: &str| Regex::new(pattern).expect("valid run nonce regex");
        [
            (
                nonce(concat!(
                    r#"(?:/private)?/(?:tmp|var/folders)/[^\s"'`,;()\[\]{}<>]*"#,
                    r#"|[A-Za-z]:\\[^\s"'`,;()\[\]{}<>]*\\Temp\\[^\s"'`,;()\[\]{}<>]*"#,
                    r"|\.tmp[0-9A-Za-z]{6}",
                )),
                "<tmp>",
            ),
            (
                nonce(
                    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b",
                ),
                "<id>",
            ),
            (nonce(r"\b0x[0-9a-fA-F]{8,}\b"), "<addr>"),
            (nonce(r"\b[0-9a-fA-F]{12,}\b"), "<id>"),
            // WHY: A ten-digit Windows status code such as 2147500037 is not a Unix timestamp.
            (nonce(r"\b1\d{9}(?:\d{3}|\d{6}|\d{9})?\b"), "<unix-time>"),
            (
                nonce(r"\b(pid|tid|PID|TID)([\s:=#]*)\d+\b"),
                "${1}${2}<pid>",
            ),
            (nonce(r"\bThreadId\(\d+\)"), "ThreadId(<tid>)"),
            (nonce(r"(\bthread '[^']*') \(\d+\)"), "${1} (<tid>)"),
            (
                nonce(r"(127\.0\.0\.1|0\.0\.0\.0|localhost|\[::1\]):\d+\b"),
                "${1}:<port>",
            ),
        ]
    });
    let mut signature = excerpt
        .lines()
        .map(str::trim)
        .filter(|line| !HARNESS.is_match(line))
        .map(|line| PANIC_HEADER.replace(line, ""))
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.trim().to_string())
        .collect::<Vec<_>>()
        .join("\n");
    for (pattern, placeholder) in NONCES.iter() {
        signature = pattern.replace_all(&signature, *placeholder).into_owned();
    }
    let mut lines = signature.lines();
    let Some(header) = lines.next() else {
        return signature;
    };
    if comparison_assertion(header) {
        let mut parts = vec![truncate(header, 200)];
        for label in ["left:", "right:"] {
            // WHY: Nested Debug fields can be named `right`; the assertion label is less indented.
            if let Some(value) = excerpt
                .lines()
                .filter(|line| line.trim_start().starts_with(label))
                .min_by_key(|line| line.len() - line.trim_start().len())
            {
                let mut value = value.trim().to_string();
                for (pattern, placeholder) in NONCES.iter() {
                    value = pattern.replace_all(&value, *placeholder).into_owned();
                }
                parts.push(truncate(&value, 200));
            }
        }
        return parts.join(" | ");
    }
    signature
}

pub(super) fn failure_summary(excerpt: &str) -> String {
    let signature = assertion_signature(excerpt);
    match signature.lines().next() {
        Some(line) if comparison_assertion(line) => line.to_string(),
        Some(line) => truncate(line, 200),
        None => "(no failure excerpt)".to_string(),
    }
}

fn comparison_assertion(header: &str) -> bool {
    [
        "assertion `left == right` failed",
        "assertion `left != right` failed",
    ]
    .iter()
    .any(|prefix| {
        header
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(':') || rest.starts_with(" | "))
    })
}

fn disk_full(excerpt: &str) -> bool {
    let lower = excerpt.to_lowercase();
    lower.contains("no space left on device")
        || lower.contains("(os error 28)")
        || lower.contains("storagefull")
}

fn incident_time(unix_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(unix_ms).map_or_else(
        || "unavailable (out-of-range timestamp)".into(),
        |at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
    )
}

async fn observation_context(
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
pub fn names_identity(text: &str, identity: &str) -> bool {
    fn identity_char(c: char) -> bool {
        c.is_alphanumeric() || matches!(c, '_' | ':' | '$' | '/' | '.' | '-')
    }
    text.match_indices(identity).any(|(start, _)| {
        let end = start + identity.len();
        !text[..start].chars().next_back().is_some_and(identity_char)
            && !text[end..].chars().next().is_some_and(identity_char)
    })
}

fn meaningful_diagnostic(signature: &str) -> bool {
    signature.len() >= 16
        && [
            "assert",
            "error[",
            "error:",
            "error ts",
            "timeout",
            "no space left",
            "permission denied",
        ]
        .iter()
        .any(|word| signature.to_lowercase().contains(word))
}

#[doc(hidden)]
pub fn infrastructure_signature(shape: Option<&str>, kind: Option<&str>) -> String {
    format!(
        "infra-shape-v1:substrate:{};kind:{}",
        shape.unwrap_or("unrecorded"),
        kind.unwrap_or("unknown")
    )
}

fn lane_signature(diagnostic: &str) -> String {
    let lines: Vec<_> = diagnostic.lines().map(str::trim).collect();
    let mut named = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if (line.starts_with("error[") || line.starts_with("error:") || line.contains(": error TS"))
            && !line.contains("could not compile")
            && !line.contains("aborting due to")
        {
            named.push(*line);
            if let Some(location) = lines
                .iter()
                .skip(index + 1)
                .take(4)
                .find(|line| line.starts_with("-->"))
            {
                named.push(*location);
            }
        }
    }
    if named.is_empty() {
        diagnostic.trim().to_string()
    } else {
        named.join("\n")
    }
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
        main_incidents_store::linked_issue_uri(db, project, fingerprint, observed_at).await?
    {
        return Ok(Some(uri));
    }
    if let Some(uri) =
        main_incidents_store::open_identity_issue_uri(db, project, class, identity).await?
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
            let (settings, _) = crate::config::project_settings::parse_project_settings(text)?;
            if settings.unsupported_checks.contains_key(check) {
                return Err("selected check definition is unsupported".into());
            }
            let Some(contract) = crate::config::project_settings::checks_contract_from(settings)
            else {
                return Ok(None);
            };
            let Some(entry) = contract.checks.get(check) else {
                return Ok(None);
            };
            let source = cairn_config::project_source::ProjectConfigSource::Workspace { snapshot };
            let policy = crate::config::project_settings::load_execution_project_policy(&source)?;
            Ok(Some(
                crate::execution::check_identity::workspace_input_hash(
                    "",
                    entry,
                    &policy,
                    &contract.extra_inputs,
                ),
            ))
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
    let name = db
        .query_opt_text(
            "SELECT t.name FROM issues i JOIN threads t ON t.id=i.parent_thread_id
          WHERE i.project_id=?1 AND i.number=?2 AND t.project_id=?1 AND t.status='active'",
            (project.to_string(), number),
        )
        .await?;
    Ok(name.map(|name| format!("cairn://p/{key}/{name}")))
}

fn comparable_note(report: &CadenceReport<'_>, test: Option<&str>) -> String {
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

fn evidence_body(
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
                .host_conditions
                .into_iter()
                .flat_map(|group| group.tests)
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
                        ledger.release(test, release, row);
                        continue;
                    }
                    Decision::Corroborated(_) | Decision::Uncorroborated(_) => {
                        ledger.filed(test, &decision, row);
                        Some((
                            corroboration::filing_line(reason, &decision, row),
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
        note.push_str(&ledger.render(row));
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
