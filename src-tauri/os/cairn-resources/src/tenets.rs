use cairn_common::query::QueryParam;
use cairn_uri::{build_project_tenets_uri, build_thread_uri};

use cairn_core::internal::resource_support::paging::{ReadLimits, RecordPage};
use cairn_core::tenets::{
    Placement, RevisionState, TenetFilter, TenetPlace, TenetRevision, TenetStatus, TenetTree,
    TenetView, TreeParent, Verdict,
};
use cairn_core_base::storage::LocalDb;

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;
const PLACE_CHILDREN_SHOWN: usize = 20;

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
    cairn_core_base::run_context::project_id_by_key(db, project_key).await
}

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
        (TenetStatus::Retired, _) => "; since retired".to_string(),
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

fn amendments(view: &TenetView) -> impl Iterator<Item = &TenetRevision> + '_ {
    view.revisions
        .iter()
        .filter(|revision| revision.revision > 1 && revision.state.was_in_force())
}

fn change_noun(revision: &TenetRevision) -> &'static str {
    if revision.proposed_retire {
        "retirement"
    } else {
        "rewording"
    }
}

fn capitalized_change(revision: &TenetRevision) -> &'static str {
    if revision.proposed_retire {
        "Retirement"
    } else {
        "Rewording"
    }
}

fn rewording_verdict(revision: &TenetRevision) -> Option<String> {
    let verdict = match revision.verdict? {
        Verdict::Yes => "approved: yes",
        Verdict::YourCall => "approved: your call (the thread's judgment, trusted)",
        Verdict::No => "declined: no",
    };
    Some(format!(
        "{} at revision {} {verdict} — {}, {}",
        capitalized_change(revision),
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
            "- {} awaits the operator (revision {}): {}\n",
            capitalized_change(rewording),
            rewording.revision,
            if rewording.proposed_retire {
                rewording
                    .reason
                    .as_deref()
                    .map(one_line)
                    .unwrap_or_default()
            } else {
                rewording.statement.clone()
            }
        ));
    }
    if let Some(reason) = view.retirement().and_then(|asked| asked.reason.as_deref()) {
        out.push_str(&format!("- Retired: {}\n", one_line(reason)));
    }
    for line in place_lines(view) {
        out.push_str(&format!("- {line}\n"));
    }
    out.push_str(&format!("- Thread: {}\n", thread_link(view)));
    if let Some(slug) = &row.slug {
        out.push_str(&format!("- Slug: `{slug}`\n"));
    }
    out
}

fn tenet_link(number: i64, uri: &str) -> String {
    format!("[#{number}]({uri})")
}

fn breadcrumb(place: &TenetPlace) -> String {
    place
        .ancestors
        .iter()
        .map(|ancestor| tenet_link(ancestor.number, &ancestor.uri))
        .collect::<Vec<_>>()
        .join(" › ")
}

fn governs_line(place: &TenetPlace) -> Option<String> {
    (!place.governs.is_empty()).then(|| {
        format!(
            "Governs: {}",
            place
                .governs
                .iter()
                .map(|entry| format!("`{}`", entry.label()))
                .collect::<Vec<_>>()
                .join(", ")
        )
    })
}

fn balances_line(place: &TenetPlace) -> Option<String> {
    (!place.boundary_with.is_empty()).then(|| {
        format!(
            "Balances {}",
            place
                .boundary_with
                .iter()
                .map(|link| match &link.note {
                    Some(note) => format!("{} ({note})", tenet_link(link.number, &link.uri)),
                    None => tenet_link(link.number, &link.uri),
                })
                .collect::<Vec<_>>()
                .join(", ")
        )
    })
}

fn review_line(place: &TenetPlace) -> Option<String> {
    place.needs_subtree_review.as_ref().map(|review| {
        format!(
            "Needs review: its parent {} changed {}",
            tenet_link(review.cause_number, &review.cause_uri),
            cairn_core::internal::clock::age(review.at)
        )
    })
}

fn placement_line(view: &TenetView) -> Option<String> {
    let place = &view.tree.place;
    let proposed = view.row.status == TenetStatus::Proposed;
    match place.placement {
        Placement::Root if proposed => Some("Proposed as a **Root**".into()),
        Placement::Root => Some("**Root**".into()),
        Placement::Filed if proposed => Some(format!("Proposed under {}", breadcrumb(place))),
        Placement::Filed => Some(format!("Under {}", breadcrumb(place))),
        Placement::Unfiled => None,
    }
}

fn place_lines(view: &TenetView) -> Vec<String> {
    let place = &view.tree.place;
    [
        placement_line(view),
        governs_line(place),
        balances_line(place),
        review_line(place),
    ]
    .into_iter()
    .flatten()
    .collect()
}

fn cascade_line(view: &TenetView) -> Option<String> {
    let impact = view.tree.cascade_impact.as_ref()?;
    let mut parts = Vec::new();
    if !impact.folds.is_empty() {
        parts.push(format!(
            "folds {}",
            impact
                .folds
                .iter()
                .map(|number| format!("#{number}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if impact.affected_children_count > 0 {
        let children = impact
            .affected_children
            .iter()
            .map(|number| format!("#{number}"))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(match (view.row.status, impact.affected_children_count) {
            (TenetStatus::Proposed, 1) => {
                format!("1 child tenet moves under this one and will need review ({children})")
            }
            (TenetStatus::Proposed, n) => {
                format!("{n} child tenets move under this one and will need review ({children})")
            }
            _ if view
                .rewording
                .as_ref()
                .is_some_and(|change| change.proposed_retire) =>
            {
                format!("its direct children become unfiled and will need review ({children})")
            }
            (_, 1) => format!("1 child tenet will need review ({children})"),
            (_, n) => format!("{n} child tenets will need review ({children})"),
        });
    }
    (!parts.is_empty()).then(|| format!("If approved: {}", parts.join("; ")))
}

fn render_place(view: &TenetView, out: &mut String) {
    let place = &view.tree.place;
    let tenets = build_project_tenets_uri(&view.project_key);
    let mut lines: Vec<String> = Vec::new();
    lines.push(placement_line(view).unwrap_or_else(|| {
        format!("Unfiled: under no parent and not a Root ({tenets}?parent=unfiled)")
    }));
    if !view.tree.children.is_empty() {
        let shown: Vec<String> = view
            .tree
            .children
            .iter()
            .take(PLACE_CHILDREN_SHOWN)
            .map(|child| {
                format!(
                    "  - {}: {}",
                    tenet_link(child.number, &child.uri),
                    child.statement
                )
            })
            .collect();
        let mut block = format!(
            "Children ({}):\n{}",
            view.tree.children.len(),
            shown.join("\n")
        );
        if view.tree.children.len() > PLACE_CHILDREN_SHOWN {
            block.push_str(&format!(
                "\n  - all of them: {tenets}?parent={}",
                view.row.number
            ));
        }
        lines.push(block);
    }
    if place.descendant_count > view.tree.children.len()
        || place.contradicted_count > 0
        || place.review_needed_count > 0
    {
        lines.push(format!(
            "Subtree: {} below · {} contradicted · {} need review",
            place.descendant_count, place.contradicted_count, place.review_needed_count
        ));
    }
    lines.extend(governs_line(place));
    if !place.boundary_with.is_empty() {
        for link in &place.boundary_with {
            lines.push(format!(
                "Balances {}: {}{}",
                tenet_link(link.number, &link.uri),
                link.statement,
                link.note
                    .as_deref()
                    .map(|note| format!(" — {note}"))
                    .unwrap_or_default()
            ));
        }
    }
    if let Some(line) = review_line(place) {
        lines.push(format!(
            "{line}. Clear it with `{{reviewed:true}}`, an amendment, `{{parent:N}}`, or a successor"
        ));
    }
    lines.extend(cascade_line(view));
    out.push_str("## Place\n\n");
    for line in lines {
        out.push_str(&format!("- {line}\n"));
    }
    out.push('\n');
}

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

pub(crate) async fn collection_page(
    db: &LocalDb,
    project_key: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    for param in params {
        if !matches!(
            param.key.as_str(),
            "status"
                | "thread"
                | "slug"
                | "search"
                | "offset"
                | "limit"
                | "format"
                | "parent"
                | "governs"
                | "needs_review"
                | "view"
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
    let parent = value(params, "parent").map(TreeParent::parse).transpose()?;
    let tree_view = match value(params, "view") {
        None => false,
        Some("tree") => true,
        Some(other) => return Err(format!("tenets view must be tree, not {other}")),
    };
    let project_id = project_id(db, project_key).await?;
    if tree_view {
        if let Some(param) = params.iter().find(|param| {
            !matches!(
                param.key.as_str(),
                "view" | "parent" | "offset" | "limit" | "format"
            )
        }) {
            return Err(format!(
                "view=tree takes parent, offset, limit and format, not {}",
                param.key
            ));
        }
        let parent = parent.unwrap_or(TreeParent::Root);
        let tree = cairn_core::tenets::tree(db, &project_id, parent, offset, limit).await?;
        let body = if json {
            serde_json::to_string(&tree).map_err(|error| error.to_string())?
        } else {
            render_tree(project_key, parent, &tree)
        };
        return Ok(RecordPage {
            body,
            noun: "tenets",
            offset,
            limit,
            shown: tree.nodes.len(),
            total: Some(tree.total),
            more: false,
            prelude_lines: None,
            unit_ends: None,
            continue_at: None,
        });
    }
    let needs_review = match value(params, "needs_review") {
        None | Some("false") => false,
        Some("true") => true,
        Some(other) => return Err(format!("needs_review must be true or false, not {other}")),
    };
    let selection = cairn_core::tenets::status_filter(value(params, "status"))?;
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
        parent,
        governs: value(params, "governs").map(str::to_string),
        needs_review,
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

fn render_tree(project_key: &str, parent: TreeParent, tree: &TenetTree) -> String {
    let tenets = build_project_tenets_uri(project_key);
    let heading = match parent {
        TreeParent::Root => "Roots".to_string(),
        TreeParent::Unfiled => "Unfiled".to_string(),
        TreeParent::Tenet(number) => format!("Under #{number}"),
    };
    let mut out = format!(
        "# Tenet tree · {heading}\n\n{} Roots · {} unfiled ({} contradicted, {} need review) · Roots: {tenets}?view=tree · unfiled: {tenets}?view=tree&parent=unfiled · a tenet's children: {tenets}?view=tree&parent=N\n\n",
        tree.root_count,
        tree.unfiled_count,
        tree.unfiled_contradicted_count,
        tree.unfiled_review_needed_count
    );
    if tree.nodes.is_empty() {
        out.push_str(match parent {
            TreeParent::Root => "No tenet is a Root yet.\n",
            _ => "No tenets here.\n",
        });
        return out;
    }
    for node in &tree.nodes {
        let mut health = Vec::new();
        if node.place.descendant_count > 0 {
            health.push(format!("{} below", node.place.descendant_count));
        }
        if node.place.contradicted_count > 0 {
            health.push(format!("{} contradicted", node.place.contradicted_count));
        }
        if node.place.review_needed_count > 0 {
            health.push(format!("{} need review", node.place.review_needed_count));
        }
        out.push_str(&format!(
            "- {}: {}{}\n",
            tenet_link(node.number, &node.uri),
            node.statement,
            if health.is_empty() {
                String::new()
            } else {
                format!(" · {}", health.join(" · "))
            }
        ));
    }
    out
}

pub(crate) fn awaiting(pending: i64) -> String {
    match pending {
        1 => "1 tenet awaiting a verdict".to_string(),
        n => format!("{n} tenets awaiting a verdict"),
    }
}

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
    let mut facts = Vec::new();
    for row in cairn_core::tenets::rows_by_ids(conn, ids).await? {
        let at = match row.status {
            TenetStatus::Proposed => Some(row.created_at),
            TenetStatus::Approved | TenetStatus::Declined => row.answered_at,
            TenetStatus::Retired => cairn_core::tenets::retired_at_conn(conn, &row.id).await?,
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
        facts.push((row.id, fact));
    }
    Ok(facts)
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

fn render_revision(view: &TenetView, revision: &TenetRevision) -> String {
    let row = &view.row;
    let standing = match revision.state {
        RevisionState::Current => "the revision in force".to_string(),
        RevisionState::Past => format!("was in force; revision {} is now", row.revision),
        RevisionState::Awaiting => format!(
            "a {} awaiting the operator; revision {} is in force",
            change_noun(revision),
            row.revision
        ),
        RevisionState::Approved if revision.proposed_retire => {
            "the retirement the operator approved; the tenet is no longer in force".to_string()
        }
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
            "a {} the operator declined; the tenet reads as revision {}",
            change_noun(revision),
            row.revision
        ),
        RevisionState::Withdrawn => format!(
            "a {} withdrawn before an answer; the tenet reads as revision {}",
            change_noun(revision),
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
            RevisionState::Declined => rewording_verdict(revision)
                .unwrap_or_else(|| format!("{} declined", capitalized_change(revision))),
            _ => format!(
                "{} at revision {} withdrawn",
                capitalized_change(revision),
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
                |row| cairn_core_base::storage::RowExt::text(row, 0),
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

fn supersedes_line(status: TenetStatus, previous: &str) -> String {
    match status {
        TenetStatus::Approved | TenetStatus::Superseded | TenetStatus::Retired => {
            format!("Supersedes: {previous}")
        }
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
        match &view.rewording {
            Some(change) => format!(" · {} awaits verdict", change_noun(change)),
            None => String::new(),
        },
        row.statement,
    );
    if let Some(rationale) = &row.rationale {
        out.push_str(&format!("## Rationale\n\n{rationale}\n\n"));
    }
    if let Some(asked) = view
        .rewording
        .as_ref()
        .filter(|change| change.proposed_retire)
    {
        out.push_str(&format!(
            "## Retirement awaiting the operator\n\nRevision {} by {}, {}. The tenet stays in force until the operator answers.\n\n- Reason: {}\n\n",
            asked.revision,
            asked.by,
            cairn_core::internal::clock::age(asked.at),
            asked.reason.as_deref().map(one_line).unwrap_or_default()
        ));
    } else if let Some(rewording) = &view.rewording {
        let root = match rewording.proposed_root {
            Some(true) => "- Root: it would become a Root\n",
            Some(false) => "- Root: it would no longer be a Root, and would be unfiled\n",
            None => "",
        };
        out.push_str(&format!(
            "## Rewording awaiting the operator\n\nRevision {} by {}, {}. The approved wording and place stay in force until the operator answers.\n\n- In force: {}\n- Proposed: {}\n{root}- Reason: {}\n\n",
            rewording.revision,
            rewording.by,
            cairn_core::internal::clock::age(rewording.at),
            row.statement,
            rewording.statement,
            rewording.reason.as_deref().map(one_line).unwrap_or_default()
        ));
    }
    render_place(view, &mut out);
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
        if let Some(reason) = revision
            .reason
            .as_deref()
            .filter(|_| revision.proposed_retire)
        {
            out.push_str(&format!(
                "  Asked by {}: {}\n",
                revision.by,
                one_line(reason)
            ));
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
    // WHY: `legacy` also holds a migrated ruling's rationale; it renders once, under
    // `## Rationale`.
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

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}
