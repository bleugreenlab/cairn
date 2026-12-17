//! Issue detail resource reader.

use cairn_db::turso::params;

use super::common::{
    get_todo_progress, has_artifact_for_job, has_terminal_for_job, job_status_icon,
    lookup_project_by_key, read_resource, resource_job_from_row, storage_error,
    visible_job_node_segment, ResourceJob, JOB_COLUMNS,
};

use cairn_core::issues::relations;
use cairn_core::models::{ExecutionSnapshot, RecipeNodeType};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_uri::{build_issue_comment_uri, build_issue_uri, build_node_uri};

/// Project the issue's stored resolution or a named current facet with its
/// own date, never the date of an unrelated issue edit.
pub(super) async fn dated_lifecycle_rows(
    conn: &cairn_db::storage::TrackedConnection,
    ids: Vec<String>,
) -> DbResult<Vec<(String, String)>> {
    use cairn_core::internal::clock::stamp;
    use cairn_core::internal::execution::approvals::{pending_approvals_conn, ApprovalScope};
    use cairn_core::models::IssueStatus;
    use std::collections::BTreeMap;

    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let binds = cairn_db::sql::placeholders(ids.len());
    let sql = format!(
        "SELECT i.id, i.title, i.status, i.merged_at, i.closed_at, i.done_at, i.completed_at,
                m.status, m.opened_at, m.github_pr_number,
                (SELECT MAX(j.activity_at) FROM jobs j
                  WHERE j.execution_id = e.id AND j.head_turn = 'running')
           FROM issues i
           LEFT JOIN executions e ON e.issue_id = i.id AND e.lifecycle = 'canonical'
               AND i.status IN ('active', 'waiting')
           LEFT JOIN merge_requests m ON m.id = e.current_pr_id
          WHERE i.id IN ({binds})"
    );
    let mut rows = conn.query(&sql, ids).await?;
    let mut stored = Vec::new();
    let mut waiting = Vec::new();
    while let Some(row) = rows.next().await? {
        let status = row
            .text(2)?
            .parse::<IssueStatus>()
            .map_err(cairn_db::storage::DbError::Row)?;
        if matches!(status, IssueStatus::Active | IssueStatus::Waiting) {
            waiting.push(row.text(0)?);
        }
        stored.push((row, status));
    }
    drop(rows);
    let mut pending = BTreeMap::new();
    let mut missing = BTreeMap::new();
    if !waiting.is_empty() {
        let scope = ApprovalScope::Issues(waiting);
        for output in
            cairn_core::internal::execution::missing_output::blocked_on_output_conn(conn, &scope)
                .await?
        {
            let at = output.unhanded_since.unwrap_or(output.since);
            let entry = missing
                .entry(output.issue_id.clone())
                .or_insert_with(|| output.clone());
            if (at, &output.job_id) > (entry.unhanded_since.unwrap_or(entry.since), &entry.job_id) {
                *entry = output;
            }
        }
        for approval in pending_approvals_conn(conn, &scope).await? {
            // The Children census also prefers an actionable approval over a
            // deferral, and keeps pending approvals in publication order.
            let entry = pending
                .entry(approval.issue_id.clone())
                .or_insert_with(|| approval.clone());
            if entry.deferral.is_some() && approval.deferral.is_none() {
                *entry = approval;
            }
        }
    }

    let mut out = Vec::new();
    for (row, status) in stored {
        let id = row.text(0)?;
        let simple_date = match status {
            IssueStatus::Merged => row.opt_i64(3)?,
            IssueStatus::Closed => row.opt_i64(4)?,
            IssueStatus::Done => row.opt_i64(5)?,
            IssueStatus::Complete | IssueStatus::Failed => row.opt_i64(6)?,
            IssueStatus::Backlog
            | IssueStatus::Queued
            | IssueStatus::Parked
            | IssueStatus::Active
            | IssueStatus::Waiting => None,
        };
        let evidence = match simple_date.and_then(stamp) {
            Some(at) => Some(format!("{status} {at}")),
            None if matches!(status, IssueStatus::Active | IssueStatus::Waiting) => {
                if let Some(approval) = pending.get(&id) {
                    let what = crate::status::label(approval.what());
                    match &approval.deferral {
                        Some(deferral) => stamp(deferral.created_at).map(|at| {
                            format!(
                                "{status} · {what} v{} deferred since {at}",
                                approval.version
                            )
                        }),
                        None => stamp(approval.pending_since).map(|at| {
                            format!(
                                "{status} · {what} v{} awaiting confirmation since {at}",
                                approval.version
                            )
                        }),
                    }
                } else if let Some(output) = missing.get(&id) {
                    let what = crate::status::label(output.what());
                    if let Some(at) = output.unhanded_since {
                        stamp(at).map(|at| {
                            format!("{status} · idle without handoff: no {what} since {at}")
                        })
                    } else {
                        stamp(output.since)
                            .map(|at| format!("{status} · blocked: no {what} since {at}"))
                    }
                } else if row.opt_text(7)?.as_deref() == Some("open") {
                    let pr = row
                        .opt_i64(9)?
                        .filter(|n| *n > 0)
                        .map(|n| format!("PR #{n}"))
                        .unwrap_or_else(|| "PR".into());
                    row.opt_i64(8)?
                        .and_then(stamp)
                        .map(|at| format!("{status} · {pr} opened {at}"))
                } else {
                    row.opt_i64(10)?
                        .and_then(stamp)
                        .map(|at| format!("{status} · agent running since {at}"))
                }
            }
            None => None,
        };
        let fact = match evidence {
            Some(evidence) => format!("{} · {evidence}", crate::status::label(&row.text(1)?)),
            None if !status.is_terminal() => {
                format!("Status unavailable: no dated summary for this {status} issue.")
            }
            None => "Status unavailable: no persisted date for the current issue state.".into(),
        };
        out.push((id, fact));
    }
    Ok(out)
}

struct IssuePrSummary {
    number: Option<i32>,
    url: Option<String>,
    status: String,
    action: Option<String>,
    actor_kind: Option<String>,
    actor_identity: Option<String>,
    surface: Option<String>,
    resolved_at: Option<i64>,
}

/// The canonical URI of a thread, from its id.
async fn thread_uri_for_id(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> Option<String> {
    let mut rows = conn
        .query(
            "SELECT p.key, t.name, (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
             FROM threads t
             JOIN projects p ON p.id = t.project_id
             WHERE t.id = ?1
             LIMIT 1",
            params![thread_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    Some(cairn_uri::build_thread_uri(
        &row.text(0).ok()?,
        &cairn_db::lineage::thread_home(row.text(1).ok()?, row.opt_text(2).ok()?),
    ))
}

async fn render_family_block(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    parent_issue_id: Option<&str>,
    parent_thread_id: Option<&str>,
) -> String {
    let mut lines = Vec::new();
    // One parent line whichever kind the edge names — the two columns are
    // exclusive, and an issue owned by a thread is no more parentless than one
    // owned by an issue. Without this the overview of an adopted issue reads
    // exactly like an orphan's while the thread's census lists it.
    if let Some(parent_issue_id) = parent_issue_id {
        if let Ok(parent_uri) = relations::issue_uri_for_id(conn, parent_issue_id).await {
            lines.push(format!("Parent: `{parent_uri}`"));
        }
    } else if let Some(parent_thread_id) = parent_thread_id {
        if let Some(parent_uri) = thread_uri_for_id(conn, parent_thread_id).await {
            lines.push(format!("Parent: `{parent_uri}`"));
        }
    }

    let mut rows = match conn
        .query(
            "
            SELECT p.key, i.number, i.title
            FROM issues i
            JOIN projects p ON p.id = i.project_id
            WHERE i.parent_issue_id = ?1
            ORDER BY i.number DESC
            ",
            params![issue_id],
        )
        .await
    {
        Ok(rows) => rows,
        Err(_) => return String::new(),
    };
    let mut children = Vec::new();
    while let Ok(Some(row)) = rows.next().await {
        let (Ok(project_key), Ok(number), Ok(title)) = (row.text(0), row.i64(1), row.text(2))
        else {
            continue;
        };
        children.push(format!(
            "- [{}-{}]({}) {}",
            project_key,
            number,
            build_issue_uri(&project_key, number as i32),
            title
        ));
    }
    if !children.is_empty() {
        lines.push(format!("Children:\n{}", children.join("\n")));
    }

    if lines.is_empty() {
        String::new()
    } else {
        format!("## family\n{}\n\n", lines.join("\n"))
    }
}

async fn render_possibly_related_block(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> String {
    let mut rows = match conn
        .query(
            "
            SELECT p.key, i.number, i.title, COUNT(DISTINCT fc.file_path) AS overlap
            FROM file_changes fc
            JOIN jobs j ON j.id = fc.job_id
            JOIN issues i ON i.id = j.issue_id
            JOIN projects p ON p.id = i.project_id
            WHERE i.id != ?1
              AND fc.file_path IN (
                SELECT fc2.file_path
                FROM file_changes fc2
                JOIN jobs j2 ON j2.id = fc2.job_id
                WHERE j2.issue_id = ?1
              )
            GROUP BY i.id, p.key, i.number, i.title
            ORDER BY overlap DESC, i.updated_at DESC
            LIMIT 5
            ",
            params![issue_id],
        )
        .await
    {
        Ok(rows) => rows,
        Err(_) => return String::new(),
    };

    let mut entries = Vec::new();
    while let Ok(Some(row)) = rows.next().await {
        let (Ok(project_key), Ok(number), Ok(title), Ok(overlap)) =
            (row.text(0), row.i64(1), row.text(2), row.i64(3))
        else {
            continue;
        };
        entries.push(format!(
            "- [{}]({}) — {} file{} overlap\n",
            title,
            build_issue_uri(&project_key, number as i32),
            overlap,
            if overlap == 1 { "" } else { "s" }
        ));
    }

    if entries.is_empty() {
        String::new()
    } else {
        format!("## possibly related\n{}\n", entries.join(""))
    }
}

/// `db` owns this issue's rows — the private database, or the team replica for
/// a shared project. `local` is always the private one: the alias registries a
/// principal resolves against live there and nowhere else.
///
/// `upstream` is the issue's "Upstream PR" section, placed after its family;
/// empty when the issue stewards no upstream PR.
pub(super) async fn read_issue_with_sections(
    db: &LocalDb,
    local: &LocalDb,
    dbs: &[std::sync::Arc<LocalDb>],
    project_key: &str,
    number: i32,
    upstream: String,
) -> Result<String, String> {
    let key = project_key.to_owned();
    let (head, authorship, before_endorsements, tail, issue_id) =
        match read_resource(db, move |conn| {
            Box::pin(async move { render_issue_parts(conn, &key, number).await })
        })
        .await
        {
            Ok(parts) => parts,
            Err(error) => return Err(error),
        };
    // The author's display name reads the private database's alias
    // registries, so it is resolved after the issue's read has released.
    let created_by = cairn_core_base::identity::display::display_for(
        local,
        authorship.as_ref().map(|value| &value.author),
        authorship.as_ref().map(|value| &value.appearance),
    )
    .await
    .inline();
    let endorsers =
        match cairn_core::internal::execution::placement::endorsement::support_for(dbs, &issue_id)
            .await
        {
            Ok(endorsers) => endorsers,
            Err(error) => return Err(format!("Failed to read endorsements: {error}")),
        };
    let fixes = cairn_core::internal::execution::main_incidents_store::fix_links(db, &issue_id)
        .await
        .map_err(|error| format!("Failed to read fix links: {error}"))?;
    let fixed_by = if fixes.is_empty() {
        String::new()
    } else {
        let links: Vec<String> = fixes
            .iter()
            .map(|fix| format!("{} (linked by {})", fix.label, fix.by))
            .collect();
        format!("Fixed by: {}\n", links.join(", "))
    };
    let mut endorsements = String::new();
    if !endorsers.is_empty() {
        endorsements.push_str("## endorsed by\n\n");
        for endorser in endorsers {
            endorsements.push_str(&format!(
                "- {} · {}\n",
                endorser.thread_uri,
                endorser.share.display_share()
            ));
        }
        endorsements.push('\n');
    }
    Ok(format!(
        "{head}Created by: {created_by}\n{fixed_by}{before_endorsements}{upstream}{endorsements}{tail}"
    ))
}

/// The "Upstream PR" section of an issue that stewards an upstream pull
/// request, empty for every other issue. Renders the last observed state
/// without contacting GitHub.
pub(super) async fn upstream_pr_section(db: &LocalDb, project_key: &str, number: i32) -> String {
    use cairn_db::storage::upstream_contributions as store;
    let issue = db
        .query_opt(
            "SELECT i.id, i.status FROM issues i JOIN projects p ON p.id = i.project_id
              WHERE p.key = ?1 COLLATE NOCASE AND i.number = ?2",
            (cairn_uri::canonical_project(project_key), i64::from(number)),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await;
    let Ok(Some((issue_id, status))) = issue else {
        return String::new();
    };
    let Ok(Some(row)) = store::for_issue(db, &issue_id).await else {
        return String::new();
    };
    let last_act = store::acts(db, &row.id)
        .await
        .ok()
        .and_then(|acts| acts.into_iter().last());
    render_upstream_pr(&row, last_act.as_ref(), &status)
}

fn render_upstream_pr(
    row: &cairn_db::storage::upstream_contributions::ContributionRow,
    last_act: Option<&cairn_db::storage::upstream_contributions::ContributionActRow>,
    issue_status: &str,
) -> String {
    use cairn_db::storage::upstream_contributions::ContributionState;
    let stamp = |ms: i64| {
        cairn_core::internal::clock::stamp(ms / 1_000).unwrap_or_else(|| "unknown".to_string())
    };
    let short = |sha: &str| sha[..sha.len().min(12)].to_string();
    let number = row.pr_number.unwrap_or_default();
    let pr = format!("{}#{number}", row.upstream_full_name);
    let observed = stamp(row.state_observed_at_ms);
    let mut out = String::from("## Upstream PR\n\n");
    out.push_str(&format!(
        "- {pr} (https://github.com/{}/pull/{number}): state {}, observed {observed}\n",
        row.upstream_full_name,
        row.state.as_str()
    ));
    let head = row
        .last_known_head_sha
        .as_deref()
        .or(row.imported_head_sha.as_deref());
    out.push_str(&format!(
        "- Head: `{}:{}`{}\n",
        row.head_repository,
        row.head_ref,
        head.map(|sha| format!(" at `{}`", short(sha)))
            .unwrap_or_default()
    ));
    match last_act {
        Some(act) => out.push_str(&format!(
            "- Last act: {} ({}), {} (cairn://requests/{})\n",
            act.act,
            act.outcome.as_deref().unwrap_or("open"),
            stamp(act.at_ms),
            act.request_id
        )),
        None => out.push_str("- Last act: none yet\n"),
    }
    if let Some(pushed) = last_act
        .filter(|act| act.outcome.as_deref() == Some("unconfirmed"))
        .and_then(|act| act.new_head.as_deref())
    {
        out.push_str(&format!(
            "- Unconfirmed: origin's `{}` holds `{}`, but GitHub has not yet shown it as the \
             PR's head. It is not pushed again; the first read of the PR that shows it records \
             the update done.\n",
            row.head_ref,
            short(pushed)
        ));
    }
    match row.state {
        ContributionState::Merged | ContributionState::Closed => out.push_str(&format!(
            "- {pr} is {} upstream (observed {observed}); upstream's merge resolves this issue \
             done and its close resolves it closed, except that a failed issue is left failed.\n",
            row.state.as_str()
        )),
        // Between rounds the issue reads `complete`: the round was pushed or
        // is waiting on the operator, and the PR waits on upstream.
        _ if issue_status == "complete" => out.push_str(&format!(
            "- waiting on upstream review of {pr} (state {}, observed {observed})\n",
            row.state.as_str()
        )),
        _ => {}
    }
    out.push('\n');
    out
}

#[cfg(test)]
mod upstream_pr_tests {
    use cairn_db::storage::upstream_contributions::{
        ContributionActRow, ContributionRow, ContributionState,
    };

    fn row(state: ContributionState) -> ContributionRow {
        ContributionRow {
            id: "c".into(),
            project_id: "p".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: Some(5780),
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
            base_sha_at_open: None,
            provenance: "imported".into(),
            opened_by_request_id: None,
            opened_acceptance_id: None,
            imported_head_sha: Some("a".repeat(40)),
            imported_verified_at_ms: Some(1_000),
            filing_issue_id: Some("i".into()),
            state,
            state_observed_at_ms: 1_765_500_000_000,
            merged_sha: None,
            last_known_head_sha: Some("b".repeat(40)),
            last_update_request_id: None,
            created_at_ms: 1_000,
        }
    }

    #[test]
    fn a_complete_stewarding_issue_reads_as_waiting_on_upstream() {
        let act = ContributionActRow {
            id: "a".into(),
            contribution_id: "c".into(),
            request_id: "r1".into(),
            acceptance_id: None,
            execution_id: None,
            act: "update".into(),
            old_head: None,
            new_head: None,
            outcome: Some("done".into()),
            credential: None,
            observed_github_actor: None,
            at_ms: 1_765_500_000_000,
        };
        let section =
            super::render_upstream_pr(&row(ContributionState::Open), Some(&act), "complete");
        assert!(section.starts_with("## Upstream PR"), "{section}");
        assert!(
            section.contains("https://github.com/jundot/omlx/pull/5780"),
            "{section}"
        );
        assert!(
            section.contains("`bleugreen/omlx:perf/x` at `bbbbbbbbbbbb`"),
            "{section}"
        );
        assert!(section.contains("Last act: update (done)"), "{section}");
        assert!(section.contains("cairn://requests/r1"), "{section}");
        assert!(
            section
                .contains("waiting on upstream review of jundot/omlx#5780 (state open, observed "),
            "{section}"
        );
        let running = super::render_upstream_pr(&row(ContributionState::Open), None, "active");
        assert!(!running.contains("waiting on upstream review"), "{running}");
        assert!(running.contains("Last act: none yet"), "{running}");
        let merged = super::render_upstream_pr(&row(ContributionState::Merged), None, "done");
        assert!(merged.contains("is merged upstream"), "{merged}");
        assert!(!merged.contains("cairn://requests/"), "{merged}");
        assert!(!merged.contains("[Merge"), "{merged}");
        assert!(!section.contains("Unconfirmed"), "{section}");
        let unconfirmed = ContributionActRow {
            new_head: Some("c".repeat(40)),
            outcome: Some("unconfirmed".into()),
            ..act
        };
        let section = super::render_upstream_pr(
            &row(ContributionState::Open),
            Some(&unconfirmed),
            "complete",
        );
        assert!(
            section.contains("Unconfirmed: origin's `perf/x` holds `cccccccccccc`"),
            "{section}"
        );
    }
}

/// The issue's merge-queue state, one line each: checked in (an active entry)
/// and a queue-fix repair in progress (an open fix). Empty for an issue the
/// queue does not hold. Checked in is derived from the entry, never an issue
/// status: `merged` stays bound to the landing.
async fn merge_queue_lines(conn: &cairn_db::storage::TrackedConnection, issue_id: &str) -> String {
    use cairn_db::storage::{merge_queue, merge_queue_fixes};
    let mut out = String::new();
    if let Ok(Some(entry)) = merge_queue::active_entry_for_issue_conn(conn, issue_id).await {
        let since = cairn_core::internal::clock::stamp(entry.first_checked_in_at_ms / 1000)
            .unwrap_or_else(|| "unknown".to_string());
        out.push_str(&format!(
            "Merge queue: checked in (entry `{}`, {}, since {since})\n",
            entry.id,
            entry.state.as_str()
        ));
    }
    if let Ok(Some(fix)) = merge_queue_fixes::open_for_issue_conn(conn, issue_id).await {
        out.push_str(&format!(
            "Merge queue: queue-fix round {} in progress (entry `{}` ejected, {})\n",
            fix.fix_round + 1,
            fix.entry_id,
            fix.ejection.replace('_', " ")
        ));
    }
    out
}

/// The issue page around its "Created by" line: everything before it, the
/// authorship that line names, and everything after it. Statements, and the
/// formatting of the rows they return, only; it runs inside the read.
async fn render_issue_parts(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
) -> Result<
    (
        String,
        Option<cairn_core_base::issues::authorship::IssueAuthorship>,
        String,
        String,
        String,
    ),
    String,
> {
    // Get project
    let project_ctx = lookup_project_by_key(conn, project_key).await?;

    // The issue by its key, then its row (description is Nullable).
    let issue_key = cairn_db::storage::address_lookup::issue_id(
        conn,
        &project_ctx.project_id,
        i64::from(number),
    )
    .await
    .map_err(|error| storage_error("Failed to load issue", error))?
    .unwrap_or_default();
    let mut issue_rows = match conn
        .query(
            "
            SELECT id, title, status, description, created_at, parent_issue_id, parent_thread_id,
                   author_principal_json, appearance_snapshot_json,
                   done_at, done_artifact_uri, done_title
            FROM issues
            WHERE id = ?1
            ",
            params![issue_key.as_str()],
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => return Err(storage_error("Failed to load issue", error.into())),
    };

    let (
        issue_id,
        title,
        status,
        description,
        created_at,
        parent_issue_id,
        parent_thread_id,
        authorship,
        done,
    ) = match issue_rows.next().await {
        Ok(Some(row)) => {
            let parsed: DbResult<_> = (|| {
                let authorship = cairn_core_base::issues::authorship::decode_issue_authorship(
                    row.opt_text(7)?,
                    row.opt_text(8)?,
                )?;
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                    row.i64(4)? as i32,
                    row.opt_text(5)?,
                    row.opt_text(6)?,
                    authorship,
                    {
                        let (uri, title) = (row.opt_text(10)?, row.opt_text(11)?);
                        row.opt_i64(9)?.map(|at| (at, uri, title))
                    },
                ))
            })();
            match parsed {
                Ok(issue) => issue,
                Err(error) => return Err(storage_error("Failed to decode issue", error)),
            }
        }
        Ok(None) => return Err(format!("Issue {}/{} not found", project_key, number)),
        Err(error) => return Err(storage_error("Failed to load issue", error.into())),
    };

    let description = description.unwrap_or_default();
    let labels = cairn_core_base::labels::attach::list_labels_for_issue(conn, &issue_id)
        .await
        .unwrap_or_default();

    // Format header
    let created_date = cairn_core::internal::clock::date(created_at as i64)
        .unwrap_or_else(|| "Unknown".to_string());

    let mut head = format!("# {}/{}: {}\n\n", project_key, number, title);
    head.push_str(&format!("Status: {} | Created: {}\n", status, created_date));
    // A done issue names what resolved it: the report that was its work, or
    // nothing when it was marked done by hand with no confirmed report.
    if let Some((done_at, uri, title)) = &done {
        let when =
            cairn_core::internal::clock::date(*done_at).unwrap_or_else(|| "Unknown".to_string());
        let what = match (title, uri) {
            (Some(title), Some(uri)) => format!(" — {title} ({uri})"),
            (None, Some(uri)) => format!(" — {uri}"),
            _ => " — no confirmed report".to_string(),
        };
        head.push_str(&format!("Resolved: done {when}{what}\n"));
    }
    head.push_str(&merge_queue_lines(conn, &issue_id).await);
    let duplicates = cairn_core::issues::duplicates::of_issue_conn(conn, &issue_id)
        .await
        .map_err(|error| storage_error("Failed to load duplicates", error))?;
    if let Some(owner) = &duplicates.duplicate_of {
        head.push_str(&format!("Closed as a duplicate of {owner}\n"));
    }
    if !duplicates.duplicates.is_empty() {
        head.push_str(&format!(
            "Issues closed as its duplicates: {}\n",
            duplicates.duplicates.join(", ")
        ));
    }
    let mut output = String::new();
    if !labels.is_empty() {
        output.push_str(&format!(
            "Labels: {}\n",
            labels
                .iter()
                .map(|label| label.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    // Get PR data for this issue (via merge_requests)
    let pr: Option<IssuePrSummary> = match conn
        .query(
            "
            SELECT mr.github_pr_number, mr.github_pr_url, mr.status, a.action, a.actor_kind, a.actor_identity, a.created_at, a.surface
            FROM merge_requests mr
            LEFT JOIN pr_resolution_attributions a ON a.id = (SELECT a2.id FROM pr_resolution_attributions a2 WHERE a2.merge_request_id = mr.id ORDER BY a2.created_at DESC, CASE WHEN a2.actor_kind = 'unjournaled' THEN 1 ELSE 0 END LIMIT 1)
            WHERE mr.issue_id = ?1
            ORDER BY mr.opened_at DESC
            LIMIT 1
            ",
            (issue_id.as_str(),),
        )
        .await
    {
        Ok(mut rows) => rows.next().await.ok().flatten().and_then(|row| {
            Some(IssuePrSummary {
                number: row.opt_i64(0).ok()?.map(|value| value as i32),
                url: row.opt_text(1).ok()?,
                status: row.text(2).ok()?,
                action: row.opt_text(3).ok()?,
                actor_kind: row.opt_text(4).ok()?,
                actor_identity: row.opt_text(5).ok()?,
                resolved_at: row.opt_i64(6).ok()?,
                surface: row.opt_text(7).ok()?,
            })
        }),
        Err(_) => None,
    };

    // A non-positive number is not a pull-request binding: rendering "PR: #0"
    // here is what let a phantom binding pass for a real pull request on the
    // issue's own summary. See `bound_pr_number` in `pr_data::actions::context`.
    if let Some(IssuePrSummary {
        number: Some(pr_number),
        url: Some(pr_url),
        status: pr_status,
        action,
        actor_kind,
        actor_identity,
        surface,
        resolved_at,
    }) = pr.filter(|pr| pr.number.is_some_and(|number| number > 0))
    {
        output.push_str(&format!("PR: #{} ({}) {}\n", pr_number, pr_status, pr_url));
        let action_matches_state = matches!(
            (pr_status.as_str(), action.as_deref()),
            ("merged", Some("merge")) | ("closed", Some("close"))
        );
        if action_matches_state {
            let actor = cairn_core::merge_requests::resolution::resolution_actor_label(
                actor_kind.as_deref(),
                actor_identity.as_deref(),
                surface.as_deref(),
            );
            let verb = if pr_status == "merged" {
                "Merged"
            } else {
                "Closed"
            };
            output.push_str(&format!(
                "{verb} by {actor} {}\n",
                resolved_at
                    .map(cairn_core::internal::clock::age)
                    .unwrap_or_else(|| "at an unknown time".to_string())
            ));
        }
    }
    output.push('\n');

    output.push_str(
        &render_family_block(
            conn,
            &issue_id,
            parent_issue_id.as_deref(),
            parent_thread_id.as_deref(),
        )
        .await,
    );

    let before_endorsements = std::mem::take(&mut output);

    // Description
    if !description.is_empty() {
        output.push_str("## Description\n\n");
        output.push_str(&description);
        output.push_str("\n\n");
    }

    match cairn_core::issues::criteria::render_section_conn(conn, &issue_id).await {
        Ok(section) => output.push_str(&section),
        Err(error) => output.push_str(&format!(
            "## Success criteria\n\nCould not be read: {error}\n\n"
        )),
    }

    // Comments (inlined)
    let mut comment_rows: Vec<(i64, String, String, i32)> = Vec::new();
    if let Ok(mut rows) = conn
        .query(
            "
            SELECT seq, content, source, created_at
            FROM comments
            WHERE issue_id = ?1
            ORDER BY created_at ASC
            ",
            (issue_id.as_str(),),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            let (Ok(seq), Ok(content), Ok(source), Ok(created_at)) =
                (row.i64(0), row.text(1), row.text(2), row.i64(3))
            else {
                continue;
            };
            comment_rows.push((seq, content, source, created_at as i32));
        }
    }

    if !comment_rows.is_empty() {
        output.push_str(&format!("## Comments ({})\n\n", comment_rows.len()));
        for (seq, content, source, comment_created_at) in &comment_rows {
            let comment_date = cairn_core::internal::clock::stamp(*comment_created_at as i64)
                .unwrap_or_else(|| "Unknown".to_string());
            // `[#N]` is the per-issue comment seq: the addressable id for
            // `cairn://p/PROJECT/NUMBER/comments/N` (edit/delete).
            output.push_str(&format!("[#{}] [{}] {}\n", seq, source, comment_date));
            output.push_str(content);
            output.push_str("\n\n");
        }
    }

    output.push_str(&render_possibly_related_block(conn, &issue_id).await);

    // Nodes - grouped by execution
    output.push_str("## Nodes\n\n");
    output.push_str(&format!("`{}`\n", build_issue_uri(project_key, number)));

    // Get executions ordered by started_at, carrying the `seq` column. Every
    // node URI is addressed by `seq` (not positional index) so the tree agrees
    // with the read resolver and watch `detail_uri`, which both key on
    // `executions.seq` (CAIRN-1222).
    let mut executions: Vec<(String, i64)> = Vec::new();
    if let Ok(mut rows) = conn
        .query(
            "
            SELECT id, seq
            FROM executions
            WHERE issue_id = ?1
            ORDER BY started_at ASC
            ",
            (issue_id.as_str(),),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let (Ok(id), Ok(seq)) = (row.text(0), row.i64(1)) {
                executions.push((id, seq));
            }
        }
    }

    if executions.is_empty() {
        output.push_str("  (no executions yet)\n\n");
        return Ok((head, authorship, before_endorsements, output, issue_id));
    }

    // A held execution has no nodes, so its gate census is the only thing
    // under its line — and the only thing saying why it has none.
    let mut gate_census =
        match cairn_core::internal::execution::gates::census::census_for_executions_conn(
            conn,
            &executions
                .iter()
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>(),
        )
        .await
        {
            Ok(census) => census,
            // Absent census lines would read as "nothing is held"; say instead
            // that they could not be read.
            Err(error) => {
                output.push_str(&format!("  (gate census unavailable: {error})\n"));
                Default::default()
            }
        };

    for (exec_id, exec_seq) in &executions {
        let exec_seq = *exec_seq as i32;
        output.push_str(&format!("├─ `/{}`\n", exec_seq));
        if let Some(census) = gate_census.remove(exec_id) {
            output.push_str(&format!("│  {}\n", census.summary));
        }

        // Get jobs for this execution
        let job_sql = format!(
            "
            SELECT {JOB_COLUMNS}
            FROM jobs
            WHERE execution_id = ?1
            ORDER BY created_at ASC
            "
        );
        let mut exec_jobs: Vec<ResourceJob> = Vec::new();
        if let Ok(mut rows) = conn.query(job_sql.as_str(), (exec_id.as_str(),)).await {
            while let Ok(Some(row)) = rows.next().await {
                if let Ok(job) = resource_job_from_row(&row) {
                    exec_jobs.push(job);
                }
            }
        }

        // Separate top-level and task jobs
        let top_level: Vec<&ResourceJob> = exec_jobs
            .iter()
            .filter(|j| j.parent_job_id.is_none())
            .collect();
        let tasks: Vec<&ResourceJob> = exec_jobs
            .iter()
            .filter(|j| j.parent_job_id.is_some())
            .collect();

        // Top-level action_runs (e.g. a `pr` node) are nodes too — enumerate
        // them beside the job nodes so the tree URIs match the read resolver
        // (CAIRN-1222).
        let mut action_nodes: Vec<(String, String, Option<String>)> = Vec::new();
        if let Ok(mut rows) = conn
            .query(
                "
                SELECT uri_segment, status, output
                FROM action_runs
                WHERE execution_id = ?1
                  AND uri_segment IS NOT NULL
                ORDER BY created_at ASC
                ",
                (exec_id.as_str(),),
            )
            .await
        {
            while let Ok(Some(row)) = rows.next().await {
                if let (Ok(Some(segment)), Ok(status)) = (row.opt_text(0), row.text(1)) {
                    action_nodes.push((segment, status, row.opt_text(2).ok().flatten()));
                }
            }
        }

        let total_nodes = top_level.len() + action_nodes.len();

        for (idx, job) in top_level.iter().enumerate() {
            let is_last_node = idx == total_nodes - 1;
            let prefix = if is_last_node {
                "│  └─"
            } else {
                "│  ├─"
            };
            let child_prefix = if is_last_node {
                "│     "
            } else {
                "│  │  "
            };

            let node_segment = visible_job_node_segment(conn, job).await;

            // A node held for want of supply reads `pending` or at rest
            // otherwise; the tree says it is held and until when.
            let held =
                cairn_core::internal::orchestrator::wakes::active_supply_hold_conn(conn, &job.id)
                    .await
                    .ok()
                    .flatten()
                    .as_ref()
                    .map(|hold| {
                        format!(
                            " waiting on {}",
                            hold.observed_text
                                .as_deref()
                                .unwrap_or(&hold.boundary_source)
                        )
                    })
                    .unwrap_or_default();
            // A node at rest on a turn the provider watchdog cut off, which
            // nothing continued.
            let cut = if super::node::ended_on_cut_turn_conn(conn, &job.id, &job.status).await {
                " cut"
            } else {
                ""
            };
            let status = format!("{}{held}{cut}", job_status_icon(&job.status));

            // Resource indicators
            let has_artifact = has_artifact_for_job(conn, &job.id).await;
            let has_terminal = has_terminal_for_job(conn, &job.id).await;
            let mut indicators = String::new();
            if has_artifact {
                indicators.push_str(" 📄");
            }
            if has_terminal {
                indicators.push_str(" 🖥");
            }

            // Todo progress
            let todo = get_todo_progress(conn, &job.id)
                .await
                .map(|t| format!(" {}", t))
                .unwrap_or_default();

            output.push_str(&format!(
                "{} `{}`[{}]{}{}\n",
                prefix,
                build_node_uri(project_key, number, exec_seq, &node_segment),
                status,
                todo,
                indicators
            ));

            let child_tasks: Vec<&&ResourceJob> = tasks
                .iter()
                .filter(|t| t.parent_job_id.as_ref() == Some(&job.id))
                .collect();
            for (tidx, task) in child_tasks.iter().enumerate() {
                let is_last_task = tidx == child_tasks.len() - 1;
                let task_prefix = if is_last_task { "└─" } else { "├─" };

                let uri_segment = task
                    .uri_segment
                    .clone()
                    .unwrap_or_else(|| "task".to_string());
                let task_status = job_status_icon(&task.status);
                let task_has_artifact = has_artifact_for_job(conn, &task.id).await;
                let task_indicator = if task_has_artifact { " 📄" } else { "" };

                output.push_str(&format!(
                    "{}{} `.../task/{}`[{}]{}\n",
                    child_prefix, task_prefix, uri_segment, task_status, task_indicator
                ));
            }
        }

        // Render action_run node lines after the job nodes, addressed by the
        // same `(seq, uri_segment)` key.
        for (aidx, (segment, status, step)) in action_nodes.iter().enumerate() {
            let is_last_node = top_level.len() + aidx == total_nodes - 1;
            let prefix = if is_last_node {
                "│  └─"
            } else {
                "│  ├─"
            };
            let status_icon = job_status_icon(status);
            // A cut's PR node says why it holds, in place of a PR.
            let handed_off =
                cairn_core::upstream_contributions::cut::recorded_step(step.as_deref())
                    .map(|(state, detail)| {
                        format!(
                            " {}",
                            cairn_core::upstream_contributions::cut::describe_step(&state, &detail)
                        )
                    })
                    .unwrap_or_default();
            output.push_str(&format!(
                "{} `{}`[{}]{}\n",
                prefix,
                build_node_uri(project_key, number, exec_seq, segment),
                status_icon,
                handed_off,
            ));
        }
    }

    output.push('\n');

    Ok((head, authorship, before_endorsements, output, issue_id))
}

/// Read an issue's executions collection. Lists each execution's seq, status,
/// and trigger, and advertises the append-to-start action.
pub(super) async fn read_issue_executions(
    db: &LocalDb,
    project_key: &str,
    number: i32,
) -> Result<String, String> {
    let key = project_key.to_owned();
    read_resource(db, move |conn| {
        Box::pin(async move { render_issue_executions(conn, &key, number).await })
    })
    .await
}

/// Statements, and the formatting of the rows they return, only.
async fn render_issue_executions(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
) -> Result<String, String> {
    let project_ctx = lookup_project_by_key(conn, project_key).await?;
    let issue_id = match conn
        .query(
            "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2 LIMIT 1",
            params![project_ctx.project_id.as_str(), number as i64],
        )
        .await
    {
        Ok(mut rows) => match rows.next().await {
            Ok(Some(row)) => match row.text(0) {
                Ok(id) => id,
                Err(e) => return Err(storage_error("Failed to decode issue", e)),
            },
            Ok(None) => return Err(format!("Issue {}/{} not found", project_key, number)),
            Err(e) => return Err(storage_error("Failed to load issue", e.into())),
        },
        Err(e) => return Err(storage_error("Failed to load issue", e.into())),
    };

    let mut output = format!("# Executions for {}/{}\n\n", project_key, number);
    let mut found = false;
    let mut issue_execution_ids: Vec<String> = Vec::new();
    if let Ok(mut rows) = conn
        .query(
            "SELECT id FROM executions WHERE issue_id = ?1",
            (issue_id.as_str(),),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(id) = row.text(0) {
                issue_execution_ids.push(id);
            }
        }
    }
    // Read before the listing query opens its cursor: a second statement on
    // this connection while that cursor is live empties the listing.
    let mut gate_census =
        match cairn_core::internal::execution::gates::census::census_for_executions_conn(
            conn,
            &issue_execution_ids,
        )
        .await
        {
            Ok(census) => census,
            Err(error) => {
                output.push_str(&format!("(gate census unavailable: {error})\n"));
                Default::default()
            }
        };
    let listing = conn
        .query(
            "SELECT e.seq, e.status, e.triggered_by,
                    (SELECT r.error_message
                     FROM jobs j JOIN runs r ON r.job_id = j.id
                     WHERE j.execution_id = e.id
                       AND r.exit_reason = 'job_preparation_failed'
                       AND r.error_message IS NOT NULL
                     ORDER BY r.created_at DESC LIMIT 1),
                    e.lifecycle,
                    e.id
             FROM executions e
             WHERE e.issue_id = ?1 ORDER BY e.seq ASC",
            (issue_id.as_str(),),
        )
        .await;
    // A failed query must not read as an issue with no executions: that
    // is how a broken column reference once made every issue look as if
    // its executions had been deleted.
    let mut rows = match listing {
        Ok(rows) => rows,
        Err(error) => return Err(storage_error("Failed to load executions", error.into())),
    };
    {
        while let Ok(Some(row)) = rows.next().await {
            found = true;
            let census = row.text(5).ok().and_then(|id| gate_census.remove(&id));
            let seq = row.opt_i64(0).ok().flatten().unwrap_or(0);
            // The projection keeps `held` for a gated execution that can never
            // start (it never ran); the census is what says it is not waiting.
            let withdrawn = row.opt_text(4).ok().flatten().as_deref() == Some("withdrawn");
            let status = match census.as_ref().and_then(|c| c.wont_start.as_ref()) {
                _ if withdrawn => "withdrawn".to_string(),
                Some(_) => "won't start".to_string(),
                None => row.text(1).unwrap_or_default(),
            };
            let census = census
                .map(|census| format!(" — {}", census.summary))
                .unwrap_or_default();
            let triggered_by = row.opt_text(2).ok().flatten().unwrap_or_default();
            let error = row.opt_text(3).ok().flatten();
            // Canonical standing (CAIRN-4665). Secondary evidence, not the
            // enforcement: the fence refuses a superseded execution's turns and
            // effects whether or not this line renders.
            let lifecycle = row.opt_text(4).ok().flatten().unwrap_or_default();
            let standing = match lifecycle.as_str() {
                "superseded" => " — superseded; it no longer owns this issue's attempt".to_string(),
                "parallel" => {
                    " — declared parallel alternative; not this issue's implementation".to_string()
                }
                _ => String::new(),
            };
            output.push_str(&format!(
                "- execution {} [{}] (triggered: {}){}{} — cairn://p/{}/{}/executions/{}",
                seq, status, triggered_by, standing, census, project_key, number, seq
            ));
            if let Some(error) = error {
                let cause = error
                    .lines()
                    .find(|line| !line.trim().is_empty())
                    .unwrap_or(&error);
                output.push_str(&format!(" — {}\n", cause.trim()));
                output.push_str(
                    "  <details><summary>Full preparation error</summary>\n\n  ```text\n",
                );
                for line in error.lines() {
                    output.push_str("  ");
                    output.push_str(line);
                    output.push('\n');
                }
                output.push_str("  ```\n  </details>\n");
            } else {
                output.push('\n');
            }
        }
    }
    if !found {
        output.push_str("(no executions yet)\n");
    }
    Ok(output)
}

async fn resolve_issue_id_for_comments(
    db: &LocalDb,
    project_key: &str,
    number: i32,
) -> Result<String, String> {
    match relations::issue_id_for_project_number(db, project_key, number).await {
        Ok(Some(issue_id)) => Ok(issue_id),
        Ok(None) => Err(format!(
            "Issue {}/{} not found",
            cairn_uri::canonical_project(project_key),
            number
        )),
        Err(error) => Err(format!("Failed to resolve issue: {error}")),
    }
}

fn render_comment(comment: &cairn_core::models::Comment, uri: &str) -> String {
    let date = cairn_core::internal::clock::stamp(comment.created_at)
        .unwrap_or_else(|| "Unknown".to_string());
    let mut out = format!("### comment {}\n", comment.seq);
    // Surface the addressable member URI inline so a reader of the collection
    // can patch (edit content) or delete this specific comment.
    out.push_str(&format!(
        "[{}] {} · edit/delete: {}\n",
        comment.source, date, uri
    ));
    out.push_str(&comment.content);
    out.push_str("\n\n");
    out
}

/// Render an issue's stored comments, each with its stable id, source
/// (user or agent), and timestamp so a caller can pick one to edit or delete.
/// Read-only: creating a comment stays on the issue-URI append.
pub(super) async fn read_issue_comments(
    db: &LocalDb,
    project_key: &str,
    number: i32,
) -> Result<String, String> {
    let issue_id = match resolve_issue_id_for_comments(db, project_key, number).await {
        Ok(issue_id) => issue_id,
        Err(message) => return Err(message),
    };
    let comments = match cairn_core_base::issues::comments::list(db, &issue_id).await {
        Ok(comments) => comments,
        Err(error) => return Err(format!("Failed to load comments: {error}")),
    };
    let project_upper = cairn_uri::canonical_project(project_key);
    let mut out = format!("# Comments — {}/{}\n\n", project_upper, number);
    out.push_str(&format!("{} comment(s)\n\n", comments.len()));
    out.push_str(
        "Edit a comment: patch its `content`; delete it: delete its URI below. \
Post a new comment by appending to the issue URI.\n\n",
    );
    for comment in &comments {
        let uri = build_issue_comment_uri(&project_upper, number, comment.seq as i32);
        out.push_str(&render_comment(comment, &uri));
    }
    Ok(out)
}

/// Render a single issue comment, addressed by its stable id. The comment must
/// belong to the named issue; a mismatch or unknown id reports not-found.
pub(super) async fn read_issue_comment(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    comment_seq: i32,
) -> Result<String, String> {
    let issue_id = match resolve_issue_id_for_comments(db, project_key, number).await {
        Ok(issue_id) => issue_id,
        Err(message) => return Err(message),
    };
    let comment = match cairn_core_base::issues::comments::by_issue_seq(
        db,
        &issue_id,
        i64::from(comment_seq),
    )
    .await
    {
        Ok(comment) => comment,
        Err(error) => return Err(format!("Failed to load comment: {error}")),
    };
    match comment {
        Some(comment) => {
            let project_upper = cairn_uri::canonical_project(project_key);
            let uri = build_issue_comment_uri(&project_upper, number, comment.seq as i32);
            let mut out = format!(
                "# Comment {} on {}/{}\n\n",
                comment.seq, project_upper, number
            );
            out.push_str(&render_comment(&comment, &uri));
            Ok(out)
        }
        None => Err(format!(
            "Comment {comment_seq} not found on issue {}-{number}",
            cairn_uri::canonical_project(project_key)
        )),
    }
}

/// An execution's id, frozen snapshot, and whether it is live. Statements only.
async fn execution_snapshot_row(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    number: i32,
    exec_seq: i32,
) -> Result<(String, String, bool), String> {
    let project_ctx = lookup_project_by_key(conn, project_key).await?;
    let issue_id = match conn
        .query(
            "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2 LIMIT 1",
            params![project_ctx.project_id.as_str(), number as i64],
        )
        .await
    {
        Ok(mut rows) => match rows.next().await {
            Ok(Some(row)) => match row.text(0) {
                Ok(id) => id,
                Err(e) => return Err(storage_error("Failed to decode issue", e)),
            },
            Ok(None) => return Err(format!("Issue {}/{} not found", project_key, number)),
            Err(e) => return Err(storage_error("Failed to load issue", e.into())),
        },
        Err(e) => return Err(storage_error("Failed to load issue", e.into())),
    };

    let row = match conn
        .query(
            concat!(
                "SELECT e.id, e.snapshot, (",
                cairn_db::live_execution_sql!(),
                ") FROM executions e WHERE e.issue_id = ?1 AND e.seq = ?2 LIMIT 1"
            ),
            params![issue_id.as_str(), exec_seq as i64],
        )
        .await
    {
        Ok(mut rows) => match rows.next().await {
            Ok(Some(row)) => match row
                .text(0)
                .and_then(|id| Ok((id, row.opt_text(1)?, row.i64(2)? != 0)))
            {
                Ok((id, Some(json), live)) => (id, json, live),
                Ok((_, None, _)) => {
                    return Err(format!(
                        "Execution {}/{}/{} has no snapshot",
                        project_key, number, exec_seq
                    ));
                }
                Err(e) => return Err(storage_error("Failed to decode snapshot", e)),
            },
            Ok(None) => {
                return Err(format!(
                    "Execution {}/{}/{} not found",
                    project_key, number, exec_seq
                ));
            }
            Err(e) => return Err(storage_error("Failed to load execution", e.into())),
        },
        Err(e) => return Err(storage_error("Failed to load execution", e.into())),
    };
    Ok(row)
}

/// Render a single execution's frozen snapshot: the recipe graph, every agent
/// snapshot (selection, fence, tools, skills), and the skill set. This is the
/// read half of the execution-snapshot resource; the agent-edit half lives in
/// the mutation dispatch.
pub(super) async fn read_issue_execution(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
) -> Result<String, String> {
    let key = project_key.to_owned();
    let read = read_resource(db, move |conn| {
        Box::pin(async move { execution_snapshot_row(conn, &key, number, exec_seq).await })
    });
    let (execution_id, snapshot_json, live) = match read.await {
        Ok(row) => row,
        Err(error) => return Err(error),
    };

    let snapshot = match cairn_core::config::snapshot_migrate::load(&snapshot_json) {
        Ok(snapshot) => snapshot,
        Err(e) => return Err(format!("Failed to parse snapshot: {e}")),
    };

    let evaluations =
        match cairn_core::action_runs::queries::list_condition_evaluations_for_execution(
            db,
            &execution_id,
        )
        .await
        {
            Ok(evaluations) => evaluations,
            Err(error) => return Err(error),
        };

    let mut output = render_execution_snapshot(project_key, number, exec_seq, &snapshot);
    let census = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                cairn_core::internal::execution::gates::census::census_for_executions_conn(
                    conn,
                    &[execution_id],
                )
                .await
            })
        })
        .await;
    match census {
        Ok(mut censuses) => {
            if let Some(census) = censuses.remove(&execution_id) {
                output.push_str(&format!("\n## Execution standing\n{}\n", census.summary));
            }
        }
        Err(error) => output.push_str(&format!("\n(execution standing unavailable: {error})\n")),
    }
    let resolution = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                Ok::<_, cairn_core_base::storage::DbError>(
                    cairn_core::internal::execution::recipe_resolution::resolution_block(
                        conn,
                        &execution_id,
                    )
                    .await,
                )
            })
        })
        .await
        .unwrap_or_default();
    output.push_str(&resolution);
    output.push_str(&render_condition_evaluations(
        project_key,
        number,
        exec_seq,
        &snapshot,
        &evaluations,
        live,
    ));
    Ok(output)
}

/// One line per condition evaluation, oldest first. In a live execution, a node
/// whose latest row is blocked is followed by the exact write that re-evaluates
/// it, so a stalled run reads as something to act on; a superseded or resolved
/// execution says why it offers none. Reasons are shown whole.
fn render_condition_evaluations(
    project_key: &str,
    number: i32,
    exec_seq: i32,
    snapshot: &ExecutionSnapshot,
    evaluations: &[cairn_core::models::ConditionEvaluation],
    live: bool,
) -> String {
    use cairn_core::models::ConditionOutcome;
    use std::collections::HashMap;

    let has_condition_nodes = snapshot
        .recipe
        .nodes
        .iter()
        .any(|node| node.node_type == RecipeNodeType::Condition);
    if evaluations.is_empty() && !has_condition_nodes {
        return String::new();
    }
    let mut output = String::from("\n## conditions\n");
    if evaluations.is_empty() {
        output.push_str("(none evaluated yet)\n");
        return output;
    }

    let latest: HashMap<&str, usize> = evaluations
        .iter()
        .enumerate()
        .map(|(index, evaluation)| (evaluation.recipe_node_id.as_str(), index))
        .collect();
    let execution_uri = cairn_uri::build_issue_execution_uri(project_key, number, exec_seq);

    for (index, evaluation) in evaluations.iter().enumerate() {
        let node_id = evaluation.recipe_node_id.as_str();
        let label = match snapshot.recipe.nodes.iter().find(|node| node.id == node_id) {
            Some(node) if node.name != node_id => format!("{node_id} ({})", node.name),
            _ => node_id.to_string(),
        };
        let reason = evaluation
            .error_message
            .as_deref()
            .unwrap_or("(no reason recorded)");
        let port = evaluation.result_port.as_deref().unwrap_or_default();
        match (evaluation.outcome, evaluation.error_message.is_some()) {
            (ConditionOutcome::Routed, false) => {
                output.push_str(&format!("- {label} → {port}\n"));
            }
            (ConditionOutcome::Routed, true) => {
                output.push_str(&format!(
                    "- {label} → {port} (default; evaluation failed: {reason})\n"
                ));
            }
            (ConditionOutcome::Blocked, _) => {
                output.push_str(&format!("- {label} BLOCKED, routed nowhere: {reason}\n"));
                if latest.get(node_id) != Some(&index) {
                    // An earlier attempt; the latest row speaks for the node.
                } else if !live {
                    output.push_str(
                        "  not re-evaluable: this execution was superseded or its issue is resolved\n",
                    );
                } else {
                    output.push_str(&format!(
                        "  re-evaluate: write({{changes:[{{target:\"{execution_uri}\",mode:\"patch\",payload:{{reevaluate:\"{node_id}\"}}}}]}})\n"
                    ));
                }
            }
        }
    }
    output
}

/// An allotment as one line, the workspace default when it names nothing.
fn allotment_line(models: &[cairn_config::allotment::AllotmentEntry]) -> String {
    if models.is_empty() {
        return "(workspace default)".to_string();
    }
    let entries: Vec<String> = models.iter().map(ToString::to_string).collect();
    format!("[{}]", entries.join(", "))
}

fn render_execution_snapshot(
    project_key: &str,
    number: i32,
    exec_seq: i32,
    snapshot: &ExecutionSnapshot,
) -> String {
    let mut output = format!(
        "# Execution snapshot {}/{} / execution {}\n\n",
        project_key, number, exec_seq
    );

    let recipe = &snapshot.recipe;
    output.push_str("## recipe\n");
    output.push_str(&format!("name: {} ({})\n", recipe.name, recipe.id));
    output.push_str(&format!("trigger: {}\n", recipe.trigger));
    output.push_str("nodes:\n");
    for node in &recipe.nodes {
        let agent = match (&node.node_type, &node.agent_config) {
            (RecipeNodeType::Agent, Some(config)) => {
                let mut line = config
                    .agent_config_id
                    .as_deref()
                    .map(|id| format!(" agent={id}"))
                    .unwrap_or_default();
                if let Some(models) = &config.models {
                    line.push_str(&format!(" models={}", allotment_line(models)));
                }
                if let Some(node) = &config.constraints.same_band_as {
                    line.push_str(&format!(" sameBandAs={node}"));
                }
                if let Some(node) = &config.constraints.different_maker_from {
                    line.push_str(&format!(" differentMakerFrom={node}"));
                }
                line
            }
            _ => String::new(),
        };
        output.push_str(&format!(
            "- {} [{:?}] {}{}\n",
            node.id, node.node_type, node.name, agent
        ));
    }
    if !recipe.edges.is_empty() {
        output.push_str("edges:\n");
        for edge in &recipe.edges {
            output.push_str(&format!(
                "- {} -> {}\n",
                edge.source_node_id, edge.target_node_id
            ));
        }
    }
    output.push('\n');

    output.push_str("## agents\n");
    let mut agent_ids: Vec<&String> = snapshot.agents.keys().collect();
    agent_ids.sort();
    for agent_id in agent_ids {
        let agent = &snapshot.agents[agent_id];
        output.push_str(&format!("### {}\n", agent_id));
        output.push_str(&format!("name: {}\n", agent.name));
        output.push_str(&format!("models: {}\n", allotment_line(&agent.models)));
        let selection = match &agent.selection {
            Some(sel) => format!("pinned to {}/{}", sel.backend, sel.model.as_str()),
            None => "chosen at each node's launch; read the job for its provenance".to_string(),
        };
        output.push_str(&format!("selection: {}\n", selection));
        output.push_str(&format!("fence: {:?}\n", agent.fence.unwrap_or_default()));
        let skills = match &agent.skills {
            Some(skills) if !skills.is_empty() => skills.join(", "),
            Some(_) => "(none)".to_string(),
            None => "(all available)".to_string(),
        };
        output.push_str(&format!("skills: {}\n", skills));
    }
    output.push('\n');

    output.push_str("## skills\n");
    if snapshot.skills.is_empty() {
        output.push_str("(none)\n");
    } else {
        let mut skill_ids: Vec<&String> = snapshot.skills.keys().collect();
        skill_ids.sort();
        for skill_id in skill_ids {
            let skill = &snapshot.skills[skill_id];
            output.push_str(&format!("- {}: {}\n", skill_id, skill.name));
        }
    }

    output
}

#[cfg(test)]
mod condition_render_tests {
    use super::*;
    use cairn_core::models::{
        ConditionEvaluation, ConditionOutcome, NodePosition, RecipeNode, RecipeSnapshot,
        RecipeTrigger, TriggerContext, TriggerType,
    };
    use std::collections::HashMap;

    fn snapshot_with_condition() -> ExecutionSnapshot {
        ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "r".to_string(),
                name: "Build".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![RecipeNode {
                    id: "check-risk".to_string(),
                    node_type: RecipeNodeType::Condition,
                    name: "Check risk".to_string(),
                    position: NodePosition { x: 0.0, y: 0.0 },
                    parent_id: None,
                    trigger_config: None,
                    agent_config: None,
                    action_config: None,
                    checkpoint_config: None,
                    artifact_config: None,
                    condition_config: None,
                    decision_config: None,
                    context_config: None,
                }],
                edges: vec![],
            },
            HashMap::new(),
            HashMap::new(),
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
    }

    fn evaluation(
        outcome: ConditionOutcome,
        port: Option<&str>,
        error: Option<&str>,
    ) -> ConditionEvaluation {
        ConditionEvaluation {
            id: "ce".to_string(),
            execution_id: "exec".to_string(),
            recipe_node_id: "check-risk".to_string(),
            outcome,
            result_port: port.map(str::to_string),
            raw_result: None,
            error_message: error.map(str::to_string),
            evaluated_at: 1,
        }
    }

    #[test]
    fn a_blocked_condition_reads_with_its_reason_and_the_write_that_reevaluates_it() {
        let reason = "AI condition 'Check risk' can't run: no configured account can serve it. Connect an account in Settings → Providers.";
        let rendered = render_condition_evaluations(
            "CAIRN",
            7,
            2,
            &snapshot_with_condition(),
            &[evaluation(ConditionOutcome::Blocked, None, Some(reason))],
            true,
        );
        assert!(
            rendered.contains(&format!(
                "- check-risk (Check risk) BLOCKED, routed nowhere: {reason}"
            )),
            "{rendered}"
        );
    }

    #[test]
    fn a_reevaluated_condition_keeps_the_block_as_history_without_the_prompt() {
        let rendered = render_condition_evaluations(
            "cairn",
            7,
            2,
            &snapshot_with_condition(),
            &[
                evaluation(ConditionOutcome::Blocked, None, Some("response timed out")),
                evaluation(ConditionOutcome::Routed, Some("yes"), None),
            ],
            true,
        );
        assert!(
            rendered
                .contains("- check-risk (Check risk) BLOCKED, routed nowhere: response timed out"),
            "{rendered}"
        );
        assert!(
            rendered.contains("- check-risk (Check risk) → yes\n"),
            "{rendered}"
        );
    }

    #[test]
    fn a_defaulted_condition_names_the_port_and_why() {
        let rendered = render_condition_evaluations(
            "cairn",
            7,
            2,
            &snapshot_with_condition(),
            &[evaluation(
                ConditionOutcome::Routed,
                Some("no"),
                Some("response timed out"),
            )],
            true,
        );
        assert!(
            rendered.contains(
                "- check-risk (Check risk) → no (default; evaluation failed: response timed out)"
            ),
            "{rendered}"
        );
    }
}

#[cfg(test)]
mod execution_snapshot_read_tests {
    use super::*;
    use cairn_core::models::Fence;
    use cairn_core::models::{
        AgentSnapshot, Model, ModelSelection, RecipeSnapshot, RecipeTrigger, SkillSnapshot,
        TriggerContext, TriggerType,
    };

    use cairn_db::turso::params;
    use std::collections::HashMap;

    async fn exec(db: &LocalDb, sql: &'static str) {
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn test_db() -> LocalDb {
        let db = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
            .await
            .unwrap();
        db
    }

    fn snapshot_json() -> String {
        let recipe = RecipeSnapshot {
            id: "r".to_string(),
            name: "My Recipe".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        };
        let agent = AgentSnapshot {
            edited_keys: Default::default(),
            id: "builder".to_string(),
            name: "Builder".to_string(),
            description: String::new(),
            prompt: "p".to_string(),
            models: Vec::new(),
            selection: Some(ModelSelection {
                backend: "claude".to_string(),
                model: Model::new(Model::SONNET),
            }),
            provider_account: None,
            skills: None,
            fence: Some(Fence::Ask),
            sandbox: None,
            on_escape: None,
            model: None,
            resolved_backend: None,
            extras: None,
            seed_budget_tokens: None,
            seed_eras: None,
        };
        let mut agents = HashMap::new();
        agents.insert("builder".to_string(), agent);
        let mut skills = HashMap::new();
        skills.insert(
            "ui".to_string(),
            SkillSnapshot {
                id: "ui".to_string(),
                name: "UI Skill".to_string(),
                description: String::new(),
                prompt: cairn_core::models::SkillPrompt::inline(""),
                allowed_tools: None,
            },
        );
        let snap = ExecutionSnapshot::new(
            recipe,
            agents,
            skills,
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        snap.to_json().unwrap()
    }

    async fn seed(db: &LocalDb) {
        exec(
            db,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1','default','Cairn','cairn','/tmp/repo',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-1','proj-1',1,'T','active',1,1)",
        )
        .await;
        exec(
            db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1','r','issue-1','proj-1','running',1,3)",
        )
        .await;
        let json = snapshot_json();
        db.write(|conn| {
            let json = json.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-1'",
                    params![json.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// The issue's executions collection names a held execution's gates and
    /// their evidence, and leaves the ungated execution beside it alone.
    #[tokio::test]
    async fn execution_collection_renders_a_held_execution_with_its_gates() {
        use cairn_core::internal::execution::gates::census::test_support::{
            hold_execution, HELD_SUMMARY,
        };
        let db = test_db().await;
        seed(&db).await;
        // A re-run supersedes the attempt before it; one canonical per issue.
        exec(
            &db,
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'exec-1'",
        )
        .await;
        exec(
            &db,
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, triggered_by)
             VALUES ('exec-held','r','issue-1','proj-1','held',2,4,'manual')",
        )
        .await;
        hold_execution(&db, "exec-held").await;

        let out = read_issue_executions(&db, "cairn", 1).await.unwrap();
        assert!(
            out.contains(&format!(
                "- execution 4 [held] (triggered: manual) — {HELD_SUMMARY} — cairn://p/cairn/1/executions/4\n"
            )),
            "{out}"
        );
        let ungated = out
            .lines()
            .find(|line| line.starts_with("- execution 3 "))
            .expect("the ungated execution is still listed");
        assert!(!ungated.contains("held"), "{ungated}");
    }

    #[tokio::test]
    async fn renders_seeded_snapshot() {
        let db = test_db().await;
        seed(&db).await;
        let out = read_issue_execution(&db, "cairn", 1, 3).await.unwrap();
        assert!(out.contains("name: My Recipe (r)"), "{out}");
    }

    #[tokio::test]
    async fn execution_collection_renders_the_persisted_preparation_error() {
        let db = test_db().await;
        seed(&db).await;
        exec(&db, "INSERT INTO jobs(id, execution_id, issue_id, project_id, status, created_at, updated_at) VALUES ('job-1','exec-1','issue-1','proj-1','failed',1,1)").await;
        exec(&db, "INSERT INTO runs(id, job_id, status, error_message, exit_reason, created_at, updated_at) VALUES ('run-1','job-1','crashed','jj git import failed: packed-refs lock\\nfull detail','job_preparation_failed',2,2)").await;

        let out = read_issue_executions(&db, "cairn", 1).await.unwrap();
        assert!(
            out.contains("jj git import failed: packed-refs lock"),
            "{out}"
        );
        assert!(out.contains("full detail"), "{out}");
    }

    /// cairn/4897's issue listed "no executions yet" while it had two, which
    /// read as though the execution had been deleted. A superseded execution
    /// and its canonical successor both list, each with its standing.
    #[tokio::test]
    async fn execution_collection_lists_a_superseded_execution_and_its_successor() {
        let db = test_db().await;
        seed(&db).await;
        exec(&db, "UPDATE executions SET lifecycle = 'superseded', status = 'complete' WHERE id = 'exec-1'").await;
        exec(&db, "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('exec-2','r','issue-1','proj-1','running',2,4)").await;
        exec(&db, "INSERT INTO execution_supersessions(id, issue_id, superseded_execution_id, successor_execution_id, reason, actor_kind, actor_ref, created_at) VALUES ('sup-1','issue-1','exec-1','exec-2','successor_created','operator-ui',NULL,2)").await;

        let out = read_issue_executions(&db, "cairn", 1).await.unwrap();
        assert!(
            out.contains("execution 3 [complete] (triggered: manual) — superseded"),
            "{out}"
        );
        assert!(out.contains("execution 4 [running]"), "{out}");
    }
}
