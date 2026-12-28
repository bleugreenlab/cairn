use cairn_common::identity::PrincipalRef;
use cairn_db::turso::params;
use serde::Serialize;

use super::read::row_conn;
use super::revisions::{
    awaiting_conn, close_rewording_conn, insert_revision_conn, next_revision_conn, revision_id,
    NewRevision, RevisionState, MAX_REASON_CHARS,
};
use super::{emit_changed, TenetRow, TenetStatus};
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{DbResult, RowExt};

pub const MAX_GOVERNS: usize = 12;
pub const MAX_GOVERNS_TARGET_CHARS: usize = 200;
pub const MAX_BOUNDARIES: usize = 4;
pub const MAX_BOUNDARY_NOTE_CHARS: usize = 160;
const MAX_DEPTH: usize = 64;

pub const STRUCTURE_KEYS: &[&str] = &["parent", "root", "governs", "boundary_with"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GovernsKind {
    Uri,
    Path,
    Crate,
    Symbol,
}

impl GovernsKind {
    pub const ALL: [GovernsKind; 4] = [
        GovernsKind::Uri,
        GovernsKind::Path,
        GovernsKind::Crate,
        GovernsKind::Symbol,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            GovernsKind::Uri => "uri",
            GovernsKind::Path => "path",
            GovernsKind::Crate => "crate",
            GovernsKind::Symbol => "symbol",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == value)
    }

    fn nests(self) -> bool {
        matches!(self, GovernsKind::Uri | GovernsKind::Path)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct Governs {
    pub kind: GovernsKind,
    pub target: String,
}

impl Governs {
    pub fn label(&self) -> String {
        format!("{}:{}", self.kind.as_str(), self.target)
    }

    fn covers(&self, kind: Option<GovernsKind>, target: &str) -> bool {
        if kind.is_some_and(|kind| kind != self.kind) {
            return false;
        }
        let target = normalized_target(self.kind, target);
        let target = target.as_str();
        if self.target == target {
            return true;
        }
        let base = self.target.trim_end_matches('/');
        self.kind.nests() && target.starts_with(base) && target[base.len()..].starts_with('/')
    }
}

pub fn governs_matches(entries: &[Governs], query: &str) -> bool {
    let query = query.trim();
    let (kind, target) = match query.split_once(':') {
        Some((kind, target)) => match GovernsKind::parse(kind) {
            Some(kind) => (Some(kind), target.trim()),
            None => (None, query),
        },
        None => (None, query),
    };
    entries.iter().any(|entry| entry.covers(kind, target))
}

fn normalized_target(kind: GovernsKind, target: &str) -> String {
    let target = target.trim();
    match kind {
        GovernsKind::Path => {
            let target = target.strip_prefix("./").unwrap_or(target);
            let trimmed = target.trim_end_matches('/');
            if trimmed.is_empty() {
                target.to_string()
            } else {
                trimmed.to_string()
            }
        }
        GovernsKind::Uri => match cairn_uri::parse_uri(target) {
            Some(resource) => resource.to_uri(),
            None => target.to_string(),
        },
        GovernsKind::Crate | GovernsKind::Symbol => target.to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Boundary {
    pub number: i64,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Structure {
    pub parent: Option<Option<i64>>,
    pub root: Option<bool>,
    pub governs: Option<Vec<Governs>>,
    pub boundary_with: Option<Vec<Boundary>>,
}

impl Structure {
    pub fn is_empty(&self) -> bool {
        self.parent.is_none()
            && self.root.is_none()
            && self.governs.is_none()
            && self.boundary_with.is_none()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowStructure {
    pub parent_tenet_id: Option<String>,
    pub is_root: bool,
    pub placed_at: Option<i64>,
    pub placed_by_thread_id: Option<String>,
    pub needs_subtree_review_at: Option<i64>,
    pub subtree_review_cause_tenet_id: Option<String>,
}

pub fn has_structure_keys(payload: &serde_json::Value) -> bool {
    STRUCTURE_KEYS.iter().any(|key| payload.get(*key).is_some())
}

fn tenet_ref(value: &serde_json::Value, project_key: &str, field: &str) -> Result<i64, String> {
    let shape = || {
        format!(
            "{field} names a tenet by number (1555) or by its canonical URI (cairn://p/{project_key}/tenets/1555)"
        )
    };
    if let Some(number) = value.as_i64() {
        return (number > 0).then_some(number).ok_or_else(shape);
    }
    let text = value.as_str().ok_or_else(shape)?.trim();
    let bare = text.strip_prefix('#').unwrap_or(text);
    if let Ok(number) = bare.parse::<i64>() {
        return (number > 0).then_some(number).ok_or_else(shape);
    }
    match cairn_uri::parse_uri(text) {
        Some(cairn_uri::CairnResource::ProjectTenet { project, key }) => {
            if !project.eq_ignore_ascii_case(project_key) {
                return Err(format!(
                    "{field} names {text}, a tenet of project {project}; a tenet is placed and balanced only within its own project ({project_key})"
                ));
            }
            key.parse::<i64>()
                .ok()
                .filter(|number| *number > 0)
                .ok_or_else(shape)
        }
        _ => Err(shape()),
    }
}

pub fn parse_structure(
    payload: &serde_json::Value,
    project_key: &str,
    prefix: &str,
) -> Result<Structure, String> {
    let mut structure = Structure::default();
    match payload.get("parent") {
        None => {}
        Some(serde_json::Value::Null) => structure.parent = Some(None),
        Some(value) => {
            structure.parent = Some(Some(tenet_ref(
                value,
                project_key,
                &format!("{prefix}parent"),
            )?))
        }
    }
    match payload.get("root") {
        None | Some(serde_json::Value::Null) => {}
        Some(serde_json::Value::Bool(root)) => structure.root = Some(*root),
        Some(_) => {
            return Err(format!(
                "{prefix}root must be true (place the tenet as a Root) or false (it is no longer a Root)"
            ))
        }
    }
    if structure.root.is_some() && matches!(structure.parent, Some(Some(_))) {
        return Err(format!(
            "send {prefix}parent or {prefix}root, not both: a Root has no parent, and a tenet under a parent is not a Root"
        ));
    }
    if let Some(value) = payload.get("governs") {
        structure.governs = Some(parse_governs(value, prefix)?);
    }
    if let Some(value) = payload.get("boundary_with") {
        structure.boundary_with = Some(parse_boundaries(value, project_key, prefix)?);
    }
    Ok(structure)
}

fn parse_governs(value: &serde_json::Value, prefix: &str) -> Result<Vec<Governs>, String> {
    let shape = format!(
        "{prefix}governs is a list of {{kind, target}} with kind uri, path, crate or symbol, such as [{{kind:\"crate\", target:\"cairn-fleet\"}}, {{kind:\"uri\", target:\"cairn://executors\"}}]; [] clears it"
    );
    let items = match value {
        serde_json::Value::Null => return Ok(Vec::new()),
        serde_json::Value::Array(items) => items,
        _ => return Err(shape),
    };
    let mut out: Vec<Governs> = Vec::new();
    for item in items {
        let map = item.as_object().ok_or_else(|| shape.clone())?;
        if map.keys().any(|key| key != "kind" && key != "target") {
            return Err(shape);
        }
        let kind_text = map
            .get("kind")
            .and_then(|kind| kind.as_str())
            .ok_or_else(|| shape.clone())?;
        let kind = GovernsKind::parse(kind_text.trim()).ok_or_else(|| {
            format!("{prefix}governs kind must be uri, path, crate or symbol, not `{kind_text}`")
        })?;
        let raw = map
            .get("target")
            .and_then(|target| target.as_str())
            .ok_or_else(|| shape.clone())?
            .trim();
        if raw.is_empty() {
            return Err(format!("{prefix}governs target needs text"));
        }
        let chars = raw.chars().count();
        if chars > MAX_GOVERNS_TARGET_CHARS {
            return Err(format!(
                "{prefix}governs target is at most {MAX_GOVERNS_TARGET_CHARS} characters; this one is {chars}"
            ));
        }
        if kind == GovernsKind::Uri && cairn_uri::parse_uri(raw).is_none() {
            return Err(format!(
                "{prefix}governs target `{raw}` is not a cairn:// address; name a repository path, crate or symbol with its own kind"
            ));
        }
        let entry = Governs {
            kind,
            target: normalized_target(kind, raw),
        };
        if !out.contains(&entry) {
            out.push(entry);
        }
    }
    if out.len() > MAX_GOVERNS {
        return Err(format!(
            "{prefix}governs names at most {MAX_GOVERNS} anchors; name the narrowest crate, path or address the tenet governs"
        ));
    }
    Ok(out)
}

fn parse_boundaries(
    value: &serde_json::Value,
    project_key: &str,
    prefix: &str,
) -> Result<Vec<Boundary>, String> {
    let field = format!("{prefix}boundary_with");
    let items: Vec<&serde_json::Value> = match value {
        serde_json::Value::Null => return Ok(Vec::new()),
        serde_json::Value::Array(items) => items.iter().collect(),
        single => vec![single],
    };
    let mut out: Vec<Boundary> = Vec::new();
    for item in items {
        let (target, note) = match item.as_object() {
            Some(map) => {
                if map.keys().any(|key| key != "tenet" && key != "note") {
                    return Err(format!(
                        "{field} entries are a tenet number or URI, or {{tenet, note}}"
                    ));
                }
                let tenet = map.get("tenet").ok_or_else(|| {
                    format!("{field} entries are a tenet number or URI, or {{tenet, note}}")
                })?;
                let note = match map.get("note") {
                    None | Some(serde_json::Value::Null) => None,
                    Some(serde_json::Value::String(note)) => {
                        let note = note.split_whitespace().collect::<Vec<_>>().join(" ");
                        let chars = note.chars().count();
                        if chars > MAX_BOUNDARY_NOTE_CHARS {
                            return Err(format!(
                                "{field} note is one line of at most {MAX_BOUNDARY_NOTE_CHARS} characters; this one is {chars}"
                            ));
                        }
                        (!note.is_empty()).then_some(note)
                    }
                    Some(_) => return Err(format!("{field} note must be a string")),
                };
                (tenet, note)
            }
            None => (item, None),
        };
        let number = tenet_ref(target, project_key, &field)?;
        if !out.iter().any(|known| known.number == number) {
            out.push(Boundary { number, note });
        }
    }
    if out.len() > MAX_BOUNDARIES {
        return Err(format!(
            "{field} names at most {MAX_BOUNDARIES} tenets this one balances"
        ));
    }
    Ok(out)
}

async fn parent_of_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT parent_tenet_id FROM tenets WHERE id = ?1",
            params![tenet_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    })
}

pub(super) async fn is_within_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    ancestor_id: &str,
) -> DbResult<bool> {
    let mut current = parent_of_conn(conn, tenet_id).await?;
    let mut steps = 0;
    while let Some(id) = current {
        if id == ancestor_id {
            return Ok(true);
        }
        steps += 1;
        if steps > MAX_DEPTH {
            return Ok(false);
        }
        current = parent_of_conn(conn, &id).await?;
    }
    Ok(false)
}

pub(super) async fn check_parent_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    child: Option<&TenetRow>,
    parent: i64,
) -> DbResult<Result<TenetRow, String>> {
    if child.is_some_and(|child| child.number == parent) {
        return Ok(Err(format!("tenet #{parent} cannot be its own parent")));
    }
    let Some(row) = row_conn(conn, project_id, parent).await? else {
        return Ok(Err(format!(
            "parent: #{parent} names no tenet in this project"
        )));
    };
    if row.status != TenetStatus::Approved {
        return Ok(Err(format!(
            "parent #{parent} is {}; a tenet is filed only under an approved tenet in force",
            row.status.as_str()
        )));
    }
    if let Some(child) = child {
        if is_within_conn(conn, &row.id, &child.id).await? {
            return Ok(Err(format!(
                "#{} is an ancestor of #{parent}, so filing it under #{parent} would make a cycle",
                child.number
            )));
        }
    }
    Ok(Ok(row))
}

pub(super) async fn check_boundaries_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    own: Option<i64>,
    boundaries: &[Boundary],
) -> DbResult<Result<Vec<(String, Option<String>)>, String>> {
    let mut resolved = Vec::with_capacity(boundaries.len());
    for boundary in boundaries {
        if own == Some(boundary.number) {
            return Ok(Err(format!(
                "boundary_with: tenet #{} does not balance itself",
                boundary.number
            )));
        }
        let Some(row) = row_conn(conn, project_id, boundary.number).await? else {
            return Ok(Err(format!(
                "boundary_with: #{} names no tenet in this project",
                boundary.number
            )));
        };
        if !matches!(row.status, TenetStatus::Approved | TenetStatus::Proposed) {
            return Ok(Err(format!(
                "boundary_with: tenet #{} is {}; a tenet balances an approved or pending one",
                boundary.number,
                row.status.as_str()
            )));
        }
        resolved.push((row.id, boundary.note.clone()));
    }
    Ok(Ok(resolved))
}

pub(super) async fn write_governs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    project_id: &str,
    governs: &[Governs],
) -> DbResult<()> {
    conn.execute(
        "DELETE FROM tenet_governs WHERE tenet_id = ?1",
        params![tenet_id],
    )
    .await?;
    for (position, entry) in governs.iter().enumerate() {
        conn.execute(
            "INSERT INTO tenet_governs (tenet_id, project_id, kind, target, position)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                tenet_id,
                project_id,
                entry.kind.as_str(),
                entry.target.as_str(),
                position as i64
            ],
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn write_boundaries_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    project_id: &str,
    boundaries: &[(String, Option<String>)],
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "DELETE FROM tenet_boundaries WHERE tenet_a_id = ?1 OR tenet_b_id = ?1",
        params![tenet_id],
    )
    .await?;
    for (other, note) in boundaries {
        let (a, b) = if tenet_id < other.as_str() {
            (tenet_id, other.as_str())
        } else {
            (other.as_str(), tenet_id)
        };
        conn.execute(
            "INSERT INTO tenet_boundaries (tenet_a_id, tenet_b_id, project_id, note, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![a, b, project_id, note.as_deref(), now],
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn place_under_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    parent_id: &str,
    thread_id: &str,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE tenets SET parent_tenet_id = ?1, is_root = 0, placed_at = ?2,
                placed_by_thread_id = ?3, needs_subtree_review_at = NULL,
                subtree_review_cause_tenet_id = NULL, updated_at = ?2
          WHERE id = ?4",
        params![parent_id, now, thread_id, tenet_id],
    )
    .await?;
    Ok(())
}

pub(super) async fn set_root_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    root: bool,
    thread_id: Option<&str>,
    now: i64,
) -> DbResult<()> {
    if root {
        conn.execute(
            "UPDATE tenets SET is_root = 1, parent_tenet_id = NULL, placed_at = ?1,
                    placed_by_thread_id = ?2, needs_subtree_review_at = NULL,
                    subtree_review_cause_tenet_id = NULL, updated_at = ?1
              WHERE id = ?3",
            params![now, thread_id, tenet_id],
        )
        .await?;
    } else {
        unfile_conn(conn, tenet_id, now).await?;
    }
    Ok(())
}

async fn unfile_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE tenets SET is_root = 0, parent_tenet_id = NULL, placed_at = NULL,
                placed_by_thread_id = NULL, needs_subtree_review_at = NULL,
                subtree_review_cause_tenet_id = NULL, updated_at = ?1
          WHERE id = ?2",
        params![now, tenet_id],
    )
    .await?;
    Ok(())
}

pub(super) async fn clear_review_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<()> {
    conn.execute(
        "UPDATE tenets SET needs_subtree_review_at = NULL, subtree_review_cause_tenet_id = NULL
          WHERE id = ?1 AND needs_subtree_review_at IS NOT NULL",
        params![tenet_id],
    )
    .await?;
    Ok(())
}

pub(super) struct Resolved {
    parent: Option<String>,
    boundaries: Option<Vec<(String, Option<String>)>>,
}

pub(super) async fn resolve_for_proposal_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    structure: &Structure,
) -> DbResult<Result<Resolved, String>> {
    let parent = match structure.parent {
        Some(Some(number)) => match check_parent_conn(conn, project_id, None, number).await? {
            Ok(parent) => Some(parent.id),
            Err(refusal) => return Ok(Err(refusal)),
        },
        _ => None,
    };
    let boundaries = match &structure.boundary_with {
        Some(list) => match check_boundaries_conn(conn, project_id, None, list).await? {
            Ok(resolved) => Some(resolved),
            Err(refusal) => return Ok(Err(refusal)),
        },
        None => None,
    };
    Ok(Ok(Resolved { parent, boundaries }))
}

pub(super) async fn apply_to_proposal_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    project_id: &str,
    thread_id: &str,
    structure: &Structure,
    resolved: &Resolved,
    now: i64,
) -> DbResult<()> {
    if let Some(parent) = &resolved.parent {
        place_under_conn(conn, tenet_id, parent, thread_id, now).await?;
    } else if structure.root == Some(true) {
        set_root_conn(conn, tenet_id, true, Some(thread_id), now).await?;
    }
    if let Some(governs) = &structure.governs {
        write_governs_conn(conn, tenet_id, project_id, governs).await?;
    }
    if let Some(boundaries) = &resolved.boundaries {
        write_boundaries_conn(conn, tenet_id, project_id, boundaries, now).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Restructure {
    pub structure: Structure,
    pub reviewed: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Restructured {
    pub number: i64,
    pub status: TenetStatus,
    pub applied: Vec<String>,
    pub awaiting_root: Option<(i64, bool)>,
}

async fn awaiting_root_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Option<bool>> {
    let mut rows = conn
        .query(
            "SELECT proposed_root FROM tenet_revisions WHERE tenet_id = ?1 AND state = 'awaiting'",
            params![tenet_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.opt_i64(0)?.map(|root| root != 0),
        None => None,
    })
}

pub(super) async fn carry_awaiting_root_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Option<bool>> {
    awaiting_root_conn(conn, tenet_id).await
}

#[allow(clippy::too_many_arguments)]
pub async fn restructure(
    db: &cairn_core_base::storage::LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    thread_id: &str,
    principal: &PrincipalRef,
    change: Restructure,
) -> Result<Restructured, String> {
    if change.structure.is_empty() && !change.reviewed {
        return Err(
            "a placement patch names at least one of `parent`, `root`, `governs`, `boundary_with` or `reviewed`"
                .to_string(),
        );
    }
    let reason = change
        .reason
        .as_deref()
        .map(|reason| reason.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|reason| !reason.is_empty());
    if let Some(reason) = &reason {
        let chars = reason.chars().count();
        if chars > MAX_REASON_CHARS {
            return Err(format!(
                "a reason is one line (at most {MAX_REASON_CHARS} characters; this one is {chars})"
            ));
        }
    }
    let author = serde_json::to_string(principal).map_err(|error| error.to_string())?;
    let project_id = project_id.to_string();
    let thread_id = thread_id.to_string();
    let change = std::sync::Arc::new(change);
    let outcome = db
        .write(|conn| {
            let project_id = project_id.clone();
            let thread_id = thread_id.clone();
            let author = author.clone();
            let reason = reason.clone();
            let change = change.clone();
            Box::pin(async move {
                restructure_conn(
                    conn,
                    &project_id,
                    number,
                    &thread_id,
                    &author,
                    reason.as_deref(),
                    &change,
                    now,
                )
                .await
            })
        })
        .await
        .map_err(|error| format!("Failed to place the tenet: {error}"))??;
    emit_changed(emitter, &project_id, "update");
    Ok(outcome)
}

#[allow(clippy::too_many_arguments)]
async fn restructure_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    number: i64,
    thread_id: &str,
    author: &str,
    reason: Option<&str>,
    change: &Restructure,
    now: i64,
) -> DbResult<Result<Restructured, String>> {
    let Some(row) = row_conn(conn, project_id, number).await? else {
        return Ok(Err(format!("no tenet #{number} in this project")));
    };
    let pending = match row.status {
        TenetStatus::Proposed => true,
        TenetStatus::Approved => false,
        status => {
            return Ok(Err(format!(
                "tenet #{number} is {}; only a pending or approved tenet in force is placed or annotated",
                status.as_str()
            )))
        }
    };
    let structure = &change.structure;
    let mut outcome = Restructured {
        number,
        status: row.status,
        applied: Vec::new(),
        awaiting_root: None,
    };
    if change.reviewed {
        if pending {
            return Ok(Err(format!(
                "tenet #{number} awaits its verdict, so there is no review to record"
            )));
        }
        if row.structure.needs_subtree_review_at.is_none() && structure.parent.is_none() {
            return Ok(Err(format!(
                "tenet #{number} does not need review: no parent of it changed since it was last reviewed"
            )));
        }
    }
    let parent = match structure.parent {
        Some(Some(parent)) => {
            if row.structure.is_root {
                return Ok(Err(format!(
                    "tenet #{number} is {} Root; a Root has no parent. {}",
                    if pending { "proposed as a" } else { "a" },
                    if pending {
                        "Its proposing thread sends `{root:false}` first"
                    } else {
                        "Demoting a Root is the operator's: send `{root:false, reason}` and file it once he approves"
                    }
                )));
            }
            match check_parent_conn(conn, project_id, Some(&row), parent).await? {
                Ok(parent) => Some(Some(parent)),
                Err(refusal) => return Ok(Err(refusal)),
            }
        }
        Some(None) => {
            if row.structure.is_root {
                return Ok(Err(format!(
                    "tenet #{number} is a Root, not filed under a parent; demote it with `{{root:false, reason}}`"
                )));
            }
            if row.structure.parent_tenet_id.is_none() {
                return Ok(Err(format!("tenet #{number} is already unfiled")));
            }
            Some(None)
        }
        None => None,
    };
    let boundaries = match &structure.boundary_with {
        Some(list) => match check_boundaries_conn(conn, project_id, Some(number), list).await? {
            Ok(resolved) => Some(resolved),
            Err(refusal) => return Ok(Err(refusal)),
        },
        None => None,
    };
    if let Some(root) = structure.root {
        if pending {
            if !super::proposer_may_act(&row.proposing_thread_id, thread_id) {
                return Ok(Err(format!(
                    "only the thread that proposed tenet #{number} changes whether it is proposed as a Root before its verdict"
                )));
            }
            if row.structure.is_root == root {
                return Ok(Err(format!(
                    "tenet #{number} is already {}proposed as a Root",
                    if root { "" } else { "not " }
                )));
            }
            set_root_conn(conn, &row.id, root, Some(thread_id), now).await?;
            outcome.applied.push(if root {
                "proposed as a Root".into()
            } else {
                "no longer proposed as a Root".into()
            });
        } else {
            if let Some(retirement) = super::retire::awaiting_retirement_conn(conn, &row.id).await?
            {
                return Ok(Err(super::retire::retirement_waits_refusal(
                    number,
                    retirement.revision,
                )));
            }
            let waiting = awaiting_root_conn(conn, &row.id).await?;
            if row.structure.is_root == root && waiting.is_none() {
                return Ok(Err(format!(
                    "tenet #{number} is already {}a Root",
                    if root { "" } else { "not " }
                )));
            }
            if waiting == Some(root) {
                return Ok(Err(format!(
                    "a change making tenet #{number} {} already awaits the operator",
                    if root { "a Root" } else { "no longer a Root" }
                )));
            }
            let Some(reason) = reason else {
                return Ok(Err(
                    "a Root change on an approved tenet goes to the operator and needs a `reason`: one line on why this tenet belongs (or no longer belongs) at the top of the tree"
                        .to_string(),
                ));
            };
            let revision = match awaiting_conn(conn, &row.id).await? {
                Some((revision, _)) if row.structure.is_root != root => {
                    conn.execute(
                        "UPDATE tenet_revisions SET proposed_root = ?1 WHERE id = ?2",
                        params![root as i64, revision_id(&row.id, revision).as_str()],
                    )
                    .await?;
                    revision
                }
                Some((revision, statement)) => {
                    if statement == row.statement {
                        close_rewording_conn(
                            conn,
                            &row.id,
                            revision,
                            RevisionState::Withdrawn,
                            now,
                        )
                        .await?;
                    } else {
                        conn.execute(
                            "UPDATE tenet_revisions SET proposed_root = NULL WHERE id = ?1",
                            params![revision_id(&row.id, revision).as_str()],
                        )
                        .await?;
                    }
                    outcome.applied.push(format!(
                        "withdrew the Root change waiting on revision {revision}"
                    ));
                    revision
                }
                None => {
                    let revision = next_revision_conn(conn, &row.id).await?;
                    let id = insert_revision_conn(
                        conn,
                        &NewRevision {
                            tenet_id: &row.id,
                            project_id,
                            revision,
                            statement: &row.statement,
                            rationale: row.rationale.as_deref(),
                            reason: Some(reason),
                            state: RevisionState::Awaiting,
                            thread_id,
                            author,
                            now,
                            adopted_revision: None,
                            proposed_root: Some(root),
                            proposed_retire: false,
                        },
                    )
                    .await?;
                    let detail = serde_json::json!({
                        "number": number,
                        "revision": revision,
                        "statement": row.statement,
                        "root": root,
                    })
                    .to_string();
                    let _ = cairn_db::stored_status::notifications::tenet_reworded(
                        conn,
                        &cairn_db::stored_status::notifications::Cause {
                            source_id: &id,
                            project_id,
                            job_id: None,
                            turn_id: None,
                            issue_id: None,
                            at: now,
                        },
                        &detail,
                    )
                    .await?;
                    revision
                }
            };
            if row.structure.is_root != root {
                outcome.awaiting_root = Some((revision, root));
            }
        }
    }
    match parent {
        Some(Some(parent)) => {
            place_under_conn(conn, &row.id, &parent.id, thread_id, now).await?;
            outcome
                .applied
                .push(format!("filed under #{}", parent.number));
        }
        Some(None) => {
            unfile_conn(conn, &row.id, now).await?;
            outcome.applied.push("unfiled".into());
        }
        None => {}
    }
    if let Some(governs) = &structure.governs {
        write_governs_conn(conn, &row.id, project_id, governs).await?;
        outcome.applied.push(if governs.is_empty() {
            "cleared what it governs".into()
        } else {
            format!(
                "governs {}",
                governs
                    .iter()
                    .map(Governs::label)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        });
    }
    if let (Some(resolved), Some(list)) = (&boundaries, &structure.boundary_with) {
        write_boundaries_conn(conn, &row.id, project_id, resolved, now).await?;
        outcome.applied.push(if list.is_empty() {
            "cleared what it balances".into()
        } else {
            format!(
                "balances {}",
                list.iter()
                    .map(|boundary| format!("#{}", boundary.number))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        });
    }
    if change.reviewed {
        clear_review_conn(conn, &row.id).await?;
        outcome.applied.push("reviewed".into());
    }
    conn.execute(
        "UPDATE tenets SET updated_at = ?1 WHERE id = ?2",
        params![now, row.id.as_str()],
    )
    .await?;
    Ok(Ok(outcome))
}
