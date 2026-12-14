//! `cairn://p/{project}/tenets` and `cairn://p/{project}/tenets/{number}`.
//!
//! A verdict never renders without who gave it and when: the answerer label
//! and the answer time sit on the same line as the verdict, on every surface,
//! because an unverified desktop answer and a signed-in one release a gate the
//! same way today and a reader must be able to tell them apart.

use cairn_common::query::QueryParam;
use cairn_uri::{build_project_tenets_uri, build_thread_uri};

use cairn_core::internal::resource_support::paging::{ReadLimits, RecordPage};
use cairn_core::internal::storage::LocalDb;
use cairn_core::tenets::{
    RevisionState, TenetFilter, TenetRevision, TenetStatus, TenetView, Verdict,
};

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;

fn value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
        .filter(|value| !value.is_empty())
}

fn wants_json(params: &[QueryParam]) -> Result<bool, String> {
    match value(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!("tenets format must be json, not {other}")),
    }
}

async fn project_id(db: &LocalDb, project_key: &str) -> Result<String, String> {
    cairn_core::internal::mcp::handlers::run_context::project_id_by_key(db, project_key).await
}

/// The verdict line, with its answerer and time always beside it.
pub(crate) fn verdict_line(view: &TenetView) -> Option<String> {
    let row = &view.row;
    let decided = match (row.status, row.verdict) {
        (TenetStatus::Proposed, _) => return Some("Awaiting the operator's verdict".into()),
        (TenetStatus::Withdrawn, _) => {
            return Some("Withdrawn by its thread before a verdict".into())
        }
        (_, Some(Verdict::Yes)) => "Approved: yes",
        (_, Some(Verdict::YourCall)) => "Approved: your call (the thread's judgment, trusted)",
        (_, Some(Verdict::No)) => "Declined: no",
        (_, None) => "Answered",
    };
    let by = view.answerer_label.as_deref().unwrap_or("unattributed");
    let at = row
        .answered_at
        .map(cairn_core::internal::clock::age)
        .unwrap_or_else(|| "at an unrecorded time".into());
    let superseded = match (row.status, view.superseded_by) {
        (TenetStatus::Superseded, Some(successor)) => format!("; since superseded by #{successor}"),
        (TenetStatus::Superseded, None) => "; since superseded".to_string(),
        _ => String::new(),
    };
    Some(format!("{decided} — {by}, {at}{superseded}"))
}

fn thread_link(view: &TenetView) -> String {
    match &view.proposing_thread_name {
        Some(name) => format!(
            "[{}]({})",
            view.proposing_thread,
            build_thread_uri(&view.project_key, &cairn_uri::ThreadHome::top(name))
        ),
        None => format!("{} (thread no longer exists)", view.proposing_thread),
    }
}

/// The revisions after the first that were in force, oldest first: the
/// amendments a reader compares with what the operator answered.
fn amendments(view: &TenetView) -> impl Iterator<Item = &TenetRevision> + '_ {
    view.revisions
        .iter()
        .filter(|revision| revision.revision > 1 && revision.state.was_in_force())
}

/// The verdict line of an answered rewording.
fn rewording_verdict(revision: &TenetRevision) -> Option<String> {
    let verdict = match revision.verdict? {
        Verdict::Yes => "approved: yes",
        Verdict::YourCall => "approved: your call (the thread's judgment, trusted)",
        Verdict::No => "declined: no",
    };
    Some(format!(
        "Rewording at revision {} {verdict} — {}, {}",
        revision.revision,
        revision.answerer_label.as_deref().unwrap_or("unattributed"),
        revision
            .answered_at
            .map(cairn_core::internal::clock::age)
            .unwrap_or_else(|| "at an unrecorded time".into())
    ))
}

fn summary(view: &TenetView) -> String {
    let row = &view.row;
    let mut out = format!(
        "## [#{}]({}) · {}\n\n{}\n\n",
        row.number,
        view.uri,
        row.status.as_str(),
        row.statement
    );
    if let Some(line) = verdict_line(view) {
        out.push_str(&format!("- {line}\n"));
    }
    if let Some(comment) = &row.comment {
        out.push_str(&format!("- Comment: {comment}\n"));
    }
    let amended = amendments(view).count();
    if amended > 0 {
        out.push_str(&format!(
            "- Amended ×{amended} (revision {})\n",
            row.revision
        ));
    }
    if let Some(rewording) = &view.rewording {
        out.push_str(&format!(
            "- Rewording awaits the operator (revision {}): {}\n",
            rewording.revision, rewording.statement
        ));
    }
    out.push_str(&format!("- Thread: {}\n", thread_link(view)));
    if let Some(slug) = &row.slug {
        out.push_str(&format!("- Slug: `{slug}`\n"));
    }
    out
}

/// `cairn://p/{project}/tenets`.
pub(crate) async fn read_collection(
    db: &LocalDb,
    project_key: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    collection_page(db, project_key, params, limits)
        .await
        .map(|page| page.body)
}

/// One page of `cairn://p/{project}/tenets`, counted, which the read view
/// continues in tenets.
pub(crate) async fn collection_page(
    db: &LocalDb,
    project_key: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    for param in params {
        if !matches!(
            param.key.as_str(),
            "status" | "thread" | "slug" | "search" | "offset" | "limit" | "format"
        ) {
            return Err(format!("Unsupported tenets query parameter: {}", param.key));
        }
    }
    let json = wants_json(params)?;
    let requested = match value(params, "limit") {
        None => None,
        Some(limit) => Some(
            limit
                .parse::<usize>()
                .ok()
                .filter(|limit| *limit > 0)
                .ok_or_else(|| "tenets limit must be a positive integer".to_string())?,
        ),
    };
    let limit = limits.limit(requested, DEFAULT_LIMIT, Some(MAX_LIMIT));
    let offset = match value(params, "offset") {
        None => 0,
        Some(offset) => offset
            .parse::<usize>()
            .map_err(|_| "tenets offset must be a whole number".to_string())?,
    };
    let selection = cairn_core::tenets::status_filter(value(params, "status"))?;
    let project_id = project_id(db, project_key).await?;
    let thread_id = match value(params, "thread") {
        None => None,
        Some(name) => Some(
            cairn_core::tenets::thread_for_home(db, &project_id, &cairn_uri::ThreadHome::top(name))
                .await?,
        ),
    };
    let filter = TenetFilter {
        thread_id,
        slug: value(params, "slug").map(str::to_string),
        search: value(params, "search").map(str::to_string),
        offset,
        limit,
        ..selection
    };
    let (views, total) = cairn_core::tenets::list_counted(db, &project_id, &filter).await?;
    let page = |body: String, unit_ends: Option<Vec<usize>>| RecordPage {
        body,
        noun: "tenets",
        offset,
        limit,
        shown: views.len(),
        total: Some(total),
        more: false,
        prelude_lines: None,
        unit_ends,
        continue_at: None,
    };
    if json {
        let body = serde_json::to_string(&views).map_err(|error| error.to_string())?;
        return Ok(page(body, None));
    }
    let policy = cairn_core::tenets::load_policy(db, &project_id).await?;
    let pending = cairn_core::tenets::pending_count(db, &project_id).await?;
    let collection_uri = build_project_tenets_uri(project_key);
    let mut out = format!(
        "# Tenets\n\n{} · {}. Inbox: [{collection_uri}?status=pending]({collection_uri}?status=pending)\n\n",
        awaiting(pending),
        policy.label(),
    );
    if views.is_empty() {
        out.push_str("No tenets match.\n");
        return Ok(page(out, Some(Vec::new())));
    }
    let mut unit_ends = Vec::with_capacity(views.len());
    for (index, view) in views.iter().enumerate() {
        if index > 0 {
            out.push('\n');
        }
        out.push_str(&summary(view));
        unit_ends.push(cairn_core::internal::resource_support::paging::record_end(
            &out,
        ));
    }
    Ok(page(out, Some(unit_ends)))
}

/// "N tenets awaiting a verdict", in the project's own words.
pub(crate) fn awaiting(pending: i64) -> String {
    match pending {
        1 => "1 tenet awaiting a verdict".to_string(),
        n => format!("{n} tenets awaiting a verdict"),
    }
}

/// `cairn://p/{project}/tenets/{key}`. A slug read renders the canonical
/// number.
pub async fn read_entity(
    db: &LocalDb,
    project_key: &str,
    key: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    entity(db, project_key, key, params).await
}

pub(super) async fn dated_verdict_rows(
    conn: &cairn_db::storage::TrackedConnection,
    ids: Vec<String>,
) -> cairn_db::storage::DbResult<Vec<(String, String)>> {
    use cairn_core::internal::clock::stamp;
    use cairn_core::tenets::TenetStatus;
    Ok(cairn_core::tenets::rows_by_ids(conn, ids)
        .await?
        .into_iter()
        .map(|row| {
            let at = match row.status {
                TenetStatus::Proposed => Some(row.created_at),
                TenetStatus::Approved | TenetStatus::Declined => row.answered_at,
                TenetStatus::Withdrawn | TenetStatus::Superseded => None,
            };
            let fact = match at.and_then(stamp) {
                Some(at) => format!(
                    "{} · {} {at}",
                    crate::status::label(&row.statement),
                    row.status.as_str()
                ),
                None => "Status unavailable: no persisted date for the current tenet state.".into(),
            };
            (row.id, fact)
        })
        .collect())
}

async fn entity(
    db: &LocalDb,
    project_key: &str,
    key: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    for param in params {
        if param.key != "format" && param.key != "revision" {
            return Err(format!("Unsupported tenet query parameter: {}", param.key));
        }
    }
    let json = wants_json(params)?;
    let revision = match value(params, "revision") {
        None => None,
        Some(revision) => Some(
            revision
                .parse::<i64>()
                .ok()
                .filter(|revision| *revision > 0)
                .ok_or_else(|| "tenet revision must be a positive integer".to_string())?,
        ),
    };
    let project_id = project_id(db, project_key).await?;
    let number = cairn_core::tenets::resolve_number(db, &project_id, key)
        .await?
        .ok_or_else(|| format!("No tenet `{key}` in project {project_key}."))?;
    let view = cairn_core::tenets::get(db, &project_id, number)
        .await?
        .ok_or_else(|| format!("No tenet #{number} in project {project_key}."))?;
    if let Some(revision) = revision {
        let found = view
            .revisions
            .iter()
            .find(|candidate| candidate.revision == revision)
            .ok_or_else(|| {
                format!(
                    "Tenet #{number} has no revision {revision}; its revisions run 1 to {}.",
                    view.revisions
                        .last()
                        .map(|last| last.revision)
                        .unwrap_or(view.row.revision)
                )
            })?;
        if json {
            return serde_json::to_string(found).map_err(|error| error.to_string());
        }
        return Ok(render_revision(&view, found));
    }
    if json {
        return serde_json::to_string(&view).map_err(|error| error.to_string());
    }
    Ok(render_entity(&view))
}

/// `?revision=N`: one revision whole, under a banner naming the revision in
/// force.
fn render_revision(view: &TenetView, revision: &TenetRevision) -> String {
    let row = &view.row;
    let standing = match revision.state {
        RevisionState::Current => "the revision in force".to_string(),
        RevisionState::Past => format!("was in force; revision {} is now", row.revision),
        RevisionState::Awaiting => format!(
            "a rewording awaiting the operator; revision {} is in force",
            row.revision
        ),
        RevisionState::Approved => match view
            .revisions
            .iter()
            .find(|other| other.adopted_revision == Some(revision.revision))
        {
            Some(adopting) => format!(
                "a rewording the operator approved, put in force by revision {}",
                adopting.revision
            ),
            None => "a rewording the operator approved".to_string(),
        },
        RevisionState::Declined => format!(
            "a rewording the operator declined; revision {} is in force",
            row.revision
        ),
        RevisionState::Withdrawn => format!(
            "a rewording withdrawn by its thread; revision {} is in force",
            row.revision
        ),
    };
    let mut out = format!(
        "# Tenet #{} · revision {}\n\n> Revision {} of [#{}]({}): {standing}.\n\n{}\n\n",
        row.number, revision.revision, revision.revision, row.number, view.uri, revision.statement
    );
    if let Some(rationale) = &revision.rationale {
        out.push_str(&format!("## Rationale\n\n{rationale}\n\n"));
    }
    out.push_str(&format!(
        "## Revision\n\n- Written by {}, {}\n",
        revision.by,
        cairn_core::internal::clock::age(revision.at)
    ));
    match &revision.reason {
        Some(reason) => out.push_str(&format!("- Reason: {}\n", one_line(reason))),
        None => out.push_str("- The proposal as made\n"),
    }
    if row.answered_revision == Some(revision.revision) {
        out.push_str("- The operator's verdict answered this revision\n");
    }
    if let Some(line) = rewording_verdict(revision) {
        out.push_str(&format!("- {line}\n"));
    }
    out
}

/// The diff of `revision` against the in-force revision before it, statement
/// and rationale each when it changed.
fn amendment_diff(previous: &TenetRevision, revision: &TenetRevision) -> String {
    let mut out = String::new();
    let mut block = |label: &str, from: &str, to: &str| {
        out.push_str(&format!(
            "{label}:\n\n~~~diff\n{}~~~\n\n",
            cairn_core::tenets::revision_diff(from, to, previous.revision, revision.revision)
        ));
    };
    if previous.statement != revision.statement {
        block("Statement", &previous.statement, &revision.statement);
    }
    if previous.rationale != revision.rationale {
        block(
            "Rationale",
            previous.rationale.as_deref().unwrap_or_default(),
            revision.rationale.as_deref().unwrap_or_default(),
        );
    }
    out
}

/// `## Amendments`: each revision after the first that was in force, with its
/// reason and its diff against the one before it, so a removed line always
/// shows; then any rewording that did not take force.
fn render_amendments(view: &TenetView, out: &mut String) {
    let unadopted: Vec<&TenetRevision> = view
        .revisions
        .iter()
        .filter(|revision| {
            matches!(
                revision.state,
                RevisionState::Declined | RevisionState::Withdrawn
            )
        })
        .collect();
    if amendments(view).next().is_none() && unadopted.is_empty() {
        return;
    }
    out.push_str("## Amendments\n\n");
    if let Some(answered) = view.row.answered_revision {
        out.push_str(&format!(
            "Answered at revision {answered}; in force: revision {}. Read any revision whole at {}?revision=N.\n\n",
            view.row.revision, view.uri
        ));
    } else {
        out.push_str(&format!(
            "In force: revision {}. Read any revision whole at {}?revision=N.\n\n",
            view.row.revision, view.uri
        ));
    }
    let mut previous: Option<&TenetRevision> = view
        .revisions
        .iter()
        .find(|revision| revision.revision == 1);
    for revision in amendments(view) {
        out.push_str(&format!(
            "### Revision {} · {}, {}\n\n",
            revision.revision,
            revision.by,
            cairn_core::internal::clock::age(revision.at)
        ));
        if let Some(reason) = &revision.reason {
            out.push_str(&format!("Reason: {}\n\n", one_line(reason)));
        }
        let adopted = revision.adopted_revision.and_then(|adopted| {
            view.revisions
                .iter()
                .find(|other| other.revision == adopted)
        });
        if let Some(line) = adopted.and_then(rewording_verdict) {
            out.push_str(&format!("{line}; this revision put it in force\n\n"));
        }
        if let Some(previous) = previous {
            out.push_str(&amendment_diff(previous, revision));
        }
        previous = Some(revision);
    }
    for revision in unadopted {
        let fate = match revision.state {
            RevisionState::Declined => {
                rewording_verdict(revision).unwrap_or_else(|| "Rewording declined".to_string())
            }
            _ => format!(
                "Rewording at revision {} withdrawn by its thread",
                revision.revision
            ),
        };
        out.push_str(&format!(
            "- {fate}: {} ({}, {}; reason: {})\n",
            revision.statement,
            revision.by,
            cairn_core::internal::clock::age(revision.at),
            revision.reason.as_deref().map(one_line).unwrap_or_default()
        ));
    }
    out.push('\n');
}

/// `cairn://p/{project}/tenets/{n}?judgement=<issue URI>`: why tenet `n` was
/// or was not judged against that issue's merge, as JSON. It runs the
/// evidence worker's own path up to the judge call (the merge digest, both
/// candidate channels, the decision and its input) against the tenets
/// approved when the issue's resolution event was written, and calls no
/// judge.
pub async fn read_judgement(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    key: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let answer = async {
        if let Some(param) = params.iter().find(|param| param.key != "judgement") {
            return Err(format!(
                "judgement= takes no other tenet query parameter, not {}",
                param.key
            ));
        }
        let source = value(params, "judgement")
            .ok_or("judgement= names a merged issue's URI, e.g. judgement=cairn://p/PROJECT/N")?;
        let Some(cairn_uri::CairnResource::Issue {
            project: issue_project,
            number: issue_number,
        }) = cairn_uri::parse_uri(source)
        else {
            return Err(format!("judgement= takes an issue URI, not {source}"));
        };
        if !issue_project.eq_ignore_ascii_case(project_key) {
            return Err(format!(
                "judgement= names an issue of project {issue_project}; this tenet belongs to {project_key}"
            ));
        }
        let project_id = project_id(db, project_key).await?;
        let number = cairn_core::tenets::resolve_number(db, &project_id, key)
            .await?
            .ok_or_else(|| format!("No tenet `{key}` in project {project_key}."))?;
        let issue_id = db
            .query_opt(
                "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2",
                (project_id.clone(), issue_number as i64),
                |row| cairn_core::internal::storage::RowExt::text(row, 0),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("No issue {source}."))?;
        let answer =
            cairn_core::tenets::evidence::judgement(orch, db, &project_id, &issue_id, number)
                .await?;
        serde_json::to_string_pretty(&answer).map_err(|error| error.to_string())
    };
    answer.await
}

/// How a tenet's `supersedes` reads. The replacement is in effect only once
/// the successor is approved; a declined or withdrawn successor replaced
/// nothing, and its predecessor stands.
fn supersedes_line(status: TenetStatus, previous: &str) -> String {
    match status {
        TenetStatus::Approved | TenetStatus::Superseded => format!("Supersedes: {previous}"),
        TenetStatus::Proposed => {
            format!("Would supersede {previous} (takes effect only if this tenet is approved)")
        }
        TenetStatus::Declined => {
            format!(
                "Proposed to supersede {previous}; not in effect, because this tenet was declined"
            )
        }
        TenetStatus::Withdrawn => {
            format!(
                "Proposed to supersede {previous}; not in effect, because this tenet was withdrawn"
            )
        }
    }
}

fn render_entity(view: &TenetView) -> String {
    let row = &view.row;
    let mut out = format!(
        "# Tenet #{} · {}{}\n\n{}\n\n",
        row.number,
        row.status.as_str(),
        if view.rewording.is_some() {
            " · rewording awaits verdict"
        } else {
            ""
        },
        row.statement,
    );
    if let Some(rationale) = &row.rationale {
        out.push_str(&format!("## Rationale\n\n{rationale}\n\n"));
    }
    if let Some(rewording) = &view.rewording {
        out.push_str(&format!(
            "## Rewording awaiting the operator\n\nRevision {} by {}, {}. The approved wording stays in force until the operator answers.\n\n- In force: {}\n- Proposed: {}\n- Reason: {}\n\n",
            rewording.revision,
            rewording.by,
            cairn_core::internal::clock::age(rewording.at),
            row.statement,
            rewording.statement,
            rewording.reason.as_deref().map(one_line).unwrap_or_default()
        ));
    }
    render_amendments(view, &mut out);
    out.push_str("## Verdict\n\n");
    if let Some(line) = verdict_line(view) {
        out.push_str(&format!("- {line}\n"));
    }
    if let Some(answered) = row.answered_revision.filter(|_| row.revision > 1) {
        out.push_str(&format!("- Answered at revision {answered}\n"));
    }
    if let Some(comment) = &row.comment {
        out.push_str(&format!("- Comment: {comment}\n"));
    }
    for revision in view
        .revisions
        .iter()
        .filter(|revision| revision.verdict.is_some())
    {
        if let Some(line) = rewording_verdict(revision) {
            out.push_str(&format!("- {line}\n"));
        }
        if let Some(comment) = &revision.comment {
            out.push_str(&format!("  Comment: {comment}\n"));
        }
    }
    out.push_str(&format!("- {}\n\n", view.policy_label));

    out.push_str("## Provenance\n\n");
    out.push_str(&format!("- Canonical: {}\n", view.uri));
    out.push_str(&format!("- Proposed by thread: {}\n", thread_link(view)));
    out.push_str(&format!("- Origin: {}\n", row.origin.as_str()));
    if let Some(slug) = &row.slug {
        out.push_str(&format!("- Slug: `{slug}` (an alias of #{})\n", row.number));
    }
    out.push_str(&format!(
        "- Proposed: {}\n",
        cairn_core::internal::clock::age(row.created_at)
    ));
    if view.thread_your_calls > 0 {
        out.push_str(&format!(
            "- This thread's tenets answered \"your call\": {}\n",
            view.thread_your_calls
        ));
    }
    let tenets = build_project_tenets_uri(&view.project_key);
    if !row.supersedes.is_empty() {
        let previous: Vec<String> = row
            .supersedes
            .iter()
            .map(|number| format!("[#{number}]({tenets}/{number})"))
            .collect();
        out.push_str(&format!(
            "- {}\n",
            supersedes_line(row.status, &previous.join(", "))
        ));
    }
    for added in &view.supersedes_added {
        out.push_str(&format!(
            "- #{} was added after approval by {}, {}\n",
            added.number,
            added
                .added_by
                .as_deref()
                .unwrap_or("an unattributed operator"),
            cairn_core::internal::clock::age(added.added_at)
        ));
    }
    if let Some(successor) = view.superseded_by {
        out.push_str(&format!(
            "- Superseded by: [#{successor}]({tenets}/{successor})\n"
        ));
    }
    // A migrated ruling's rationale renders under `## Rationale` like every
    // tenet's. Rulings imported before it had that column also left a copy in
    // `legacy`, which is deliberately not rendered a second time.
    let provenance = row
        .legacy
        .as_ref()
        .and_then(|legacy| legacy.get("provenance"))
        .filter(|provenance| !provenance.is_null());
    if let Some(provenance) = provenance {
        out.push_str("\n## Migrated ruling\n\n");
        match provenance {
            serde_json::Value::String(text) => out.push_str(&format!("- provenance: {text}\n")),
            other => out.push_str(&format!("- provenance: {other}\n")),
        }
    }

    out.push_str("\n## Gates\n\n");
    if view.gates.is_empty() {
        out.push_str("Gates no execution.\n");
    }
    for gate in &view.gates {
        let state = if gate.foreclosed {
            "foreclosed: won't start"
        } else if gate.released {
            "released"
        } else if gate.satisfied {
            "this verdict satisfied its gate; the execution still waits on its other gates"
        } else {
            "held on this verdict"
        };
        let target = match (&gate.issue, gate.exec_seq) {
            (Some(issue), Some(seq)) => format!("{issue} (execution {seq})"),
            (Some(issue), None) => issue.clone(),
            _ => format!("execution {}", gate.execution_id),
        };
        out.push_str(&format!("- {target} — {state}\n"));
    }

    out.push_str("\n## Evidence\n\n");
    if view.evidence.is_empty() {
        out.push_str("None recorded. Evidence is gathered automatically; agents never write it.\n");
    } else {
        out.push_str(&format!(
            "{} · {} · {}\n\n",
            evidence_count(view, "supports"),
            evidence_count(view, "contradicts"),
            evidence_count(view, "retires")
        ));
    }
    for evidence in &view.evidence {
        let date = |at| cairn_core::tenets::evidence::utc_date(at, "%Y-%m-%d");
        let dismissed = match &evidence.dismissal {
            Some(dismissal) => format!(
                " · dismissed by {} {}: {}",
                dismissal.by,
                date(dismissal.at),
                one_line(&dismissal.reason)
            ),
            None => String::new(),
        };
        let matched = if evidence.matched_terms.is_empty() {
            String::new()
        } else {
            format!(" · names {}", evidence.matched_terms.join(", "))
        };
        out.push_str(&format!(
            "- {} {} ({}, {}){matched}{dismissed}\n",
            evidence.sign,
            evidence.source_uri,
            evidence.measurement(),
            date(evidence.evaluated_at)
        ));
    }
    out
}

/// `2 contradicts`, or `2 contradicts (1 dismissed)` when the proposing
/// thread dismissed any of them.
fn evidence_count(view: &TenetView, sign: &str) -> String {
    let rows = || {
        view.evidence
            .iter()
            .filter(|evidence| evidence.sign == sign)
    };
    let dismissed = rows()
        .filter(|evidence| evidence.dismissal.is_some())
        .count();
    match dismissed {
        0 => format!("{} {sign}", rows().count()),
        n => format!("{} {sign} ({n} dismissed)", rows().count()),
    }
}

/// `text` on one line, so a multi-line reason stays inside its list item.
fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}
