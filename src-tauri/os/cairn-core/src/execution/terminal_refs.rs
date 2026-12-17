//! Shared terminal address and owner resolution for reads, waits, and wakes.
//!
//! Reads, `run {waitFor:{kind:"terminal"}}`, and `kind:"terminal"` wake
//! subscriptions must agree on the terminal a canonical address names. The scope written in the ref is the scope searched, and nothing falls
//! back to another: a project terminal URI names a project-owned row, a node or
//! task terminal URI names that job's row, and only the caller-relative forms
//! (`cairn:~/terminal/<slug>` and a bare slug) name the caller's own terminals.
//!
//! Slugs are unique only within one owner. A lookup by slug alone against the
//! caller's job therefore cannot see a project terminal at all, and when the
//! caller happens to own a same-slug terminal it binds that one instead and
//! reports success on a different process's output.

use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::{self as uri, CairnResource};

/// The owner a terminal row is keyed by in `job_terminals`: a job, or a project
/// (`job_id` NULL).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum TerminalOwner {
    Job { job_id: String },
    Project { project_id: String },
}

/// What a stop request found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    /// The process was asked to stop. Its exit arrives as the executor's own
    /// exit event, which finalizes the row like any other end.
    Stopped,
    /// The terminal had already ended; there was nothing to stop.
    AlreadyEnded,
}

/// The agent a ref is resolved for: what its caller-relative forms mean.
pub struct TerminalCaller<'a> {
    pub job_id: &'a str,
    /// The caller's canonical home: a node, task, thread, or thread-task URI.
    pub home: &'a str,
    pub project_key: &'a str,
}

impl TerminalCaller<'_> {
    fn own_terminal_uri(&self, slug: &str) -> String {
        format!("{}/terminal/{slug}", self.home.trim_end_matches('/'))
    }

    fn own(&self, slug: &str) -> ResolvedTerminal {
        ResolvedTerminal {
            owner: TerminalOwner::Job {
                job_id: self.job_id.to_string(),
            },
            slug: slug.to_string(),
            uri: self.own_terminal_uri(slug),
        }
    }
}

/// One terminal, as a ref named it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTerminal {
    pub owner: TerminalOwner,
    pub slug: String,
    /// The terminal's canonical URI. Exit and output wakes are routed by this
    /// exact string, so it must be the URI the terminal was created under.
    pub uri: String,
}

/// The ref forms a terminal wait or wake accepts, for refusals to name.
pub const TERMINAL_REF_FORMS: &str = "`cairn:~/terminal/<slug>` or a bare slug for this agent's own terminal, `cairn:@/terminal/<slug>` for a project terminal, or a canonical node, task, or project terminal URI";

/// The project key of an agent home. Every home is `cairn://p/<key>/...`.
pub fn project_key_of_home(home: &str) -> Result<String, String> {
    home.strip_prefix("cairn://p/")
        .and_then(|rest| rest.split('/').next())
        .filter(|key| !key.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("agent home {home} names no project"))
}

/// Resolve a terminal ref to the owner and slug it names, without checking that
/// the terminal exists; [`terminal_not_found`] words that refusal.
pub async fn resolve_terminal_ref(
    db: &LocalDb,
    caller: &TerminalCaller<'_>,
    reference: &str,
) -> Result<ResolvedTerminal, String> {
    let reference = reference.trim();
    let address = reference.split('?').next().unwrap_or(reference);
    if address.is_empty() {
        return Err(format!("terminal ref is empty; use {TERMINAL_REF_FORMS}"));
    }
    if let Some(slug) = address.strip_prefix("cairn:~/terminal/") {
        return slug_of(reference, slug).map(|slug| caller.own(slug));
    }
    if !address.contains(':') && !address.contains('/') {
        return Ok(caller.own(address));
    }
    let canonical = match address.strip_prefix("cairn:@/") {
        Some(rest) => format!("{}/{rest}", uri::build_project_uri(caller.project_key)),
        None => uri::canonicalize_uri_identity(address),
    };
    // The caller's own terminal spelled canonically. Matched before parsing
    // because a thread home's terminals have no parsed resource form.
    if let Some(slug) = canonical.strip_prefix(&caller.own_terminal_uri("")) {
        return slug_of(reference, slug).map(|slug| caller.own(slug));
    }

    let unrecognized = || format!("`{reference}` is not a terminal ref; use {TERMINAL_REF_FORMS}");
    let resource = terminal_resource(&canonical).ok_or_else(unrecognized)?;
    let (project, slug) = match &resource {
        CairnResource::NodeTerminal { project, slug, .. }
        | CairnResource::TaskTerminal { project, slug, .. }
        | CairnResource::ProjectTerminal { project, slug } => (project.clone(), slug.clone()),
        _ => return Err(unrecognized()),
    };
    let own_project = uri::canonical_project(caller.project_key);
    if project != own_project {
        return Err(format!(
            "`{reference}` names a terminal in project `{project}`, but terminal waits and wakes resolve within this agent's own project `{own_project}`"
        ));
    }
    let owner = owner_of(db, &resource).await?;
    Ok(ResolvedTerminal {
        owner,
        slug,
        uri: resource.to_uri(),
    })
}

fn slug_of<'a>(reference: &str, slug: &'a str) -> Result<&'a str, String> {
    if slug.is_empty() || slug.contains('/') {
        return Err(format!(
            "`{reference}` does not end in a terminal slug; use {TERMINAL_REF_FORMS}"
        ));
    }
    Ok(slug)
}

/// Parse every terminal address recognized by reads, including thread descendants.
pub fn terminal_resource(address: &str) -> Option<CairnResource> {
    let resource = uri::delegate_thread_descendant(uri::parse_uri(address)?).ok()?;
    match resource {
        CairnResource::NodeTerminal { .. }
        | CairnResource::TaskTerminal { .. }
        | CairnResource::ProjectTerminal { .. } => Some(resource),
        _ => None,
    }
}

/// Resolve the owner identically for reads, waits, and wake subscriptions.
/// An absent owner is distinct from a database failure, so reads can retain
/// their scope-specific not-found diagnostics.
pub async fn terminal_owner(
    db: &LocalDb,
    resource: &CairnResource,
) -> DbResult<Option<TerminalOwner>> {
    let resource = resource.clone();
    db.read(|conn| {
        let resource = resource.clone();
        Box::pin(async move { terminal_owner_conn(conn, &resource).await })
    })
    .await
}

/// [`terminal_owner`] on the caller's connection.
pub(crate) async fn terminal_owner_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    resource: &CairnResource,
) -> DbResult<Option<TerminalOwner>> {
    let (project, number, exec_seq, node_id, task_name) = match resource {
        CairnResource::NodeTerminal {
            project,
            number,
            exec_seq,
            node_id,
            ..
        } => (project, *number, *exec_seq, node_id, None),
        CairnResource::TaskTerminal {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            ..
        } => (
            project,
            *number,
            *exec_seq,
            node_id,
            Some(task_name.as_str()),
        ),
        CairnResource::ProjectTerminal { project, .. } => {
            return Ok(project_id_for_key_conn(conn, project)
                .await?
                .map(|project_id| TerminalOwner::Project { project_id }));
        }
        _ => {
            return Err(cairn_core_base::storage::DbError::Row(format!(
                "{} is not a terminal URI",
                resource.to_uri()
            )))
        }
    };
    Ok(
        cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
            conn, project, number, exec_seq, node_id, task_name,
        )
        .await?
        .map(|job_id| TerminalOwner::Job { job_id }),
    )
}

/// Whether the terminal at canonical `uri` is still live (running, recovering,
/// closing), so an exit or output wake held on it can still fire. The exit
/// reconciler's rule: a terminal whose row reads `exited`, or that has no row
/// or owner at all, owes its subscribers nothing more.
pub(crate) async fn terminal_is_live_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    uri: &str,
) -> DbResult<bool> {
    let Some(resource) = terminal_resource(uri) else {
        return Ok(false);
    };
    let slug = match &resource {
        CairnResource::NodeTerminal { slug, .. }
        | CairnResource::TaskTerminal { slug, .. }
        | CairnResource::ProjectTerminal { slug, .. } => slug.clone(),
        _ => return Ok(false),
    };
    let mut rows = match terminal_owner_conn(conn, &resource).await? {
        None => return Ok(false),
        Some(TerminalOwner::Job { job_id }) => {
            conn.query(
                "SELECT 1 FROM job_terminals
                  WHERE job_id = ?1 AND slug = ?2 AND status != 'exited' LIMIT 1",
                params![job_id.as_str(), slug.as_str()],
            )
            .await?
        }
        Some(TerminalOwner::Project { project_id }) => {
            conn.query(
                "SELECT 1 FROM job_terminals
                  WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2 AND status != 'exited'
                  LIMIT 1",
                params![project_id.as_str(), slug.as_str()],
            )
            .await?
        }
    };
    Ok(rows.next().await?.is_some())
}

pub async fn owner_of(db: &LocalDb, resource: &CairnResource) -> Result<TerminalOwner, String> {
    terminal_owner(db, resource)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            let address = resource.to_uri();
            match resource {
                CairnResource::NodeTerminal {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    ..
                } => format!(
                    "No node owns the terminal {address}. {}",
                    crate::resource_support::node_owner::node_job_not_found_message(
                        project, *number, *exec_seq, node_id
                    )
                ),
                CairnResource::TaskTerminal { .. } => {
                    format!("No task owns the terminal {address}")
                }
                CairnResource::ProjectTerminal { project, .. } => {
                    format!("No project `{project}` owns the terminal {address}")
                }
                _ => format!("{address} is not a terminal URI"),
            }
        })
}

async fn project_id_for_key(db: &LocalDb, project_key: &str) -> DbResult<Option<String>> {
    let project_key = project_key.to_string();
    db.read(|conn| {
        let project_key = project_key.clone();
        Box::pin(async move { project_id_for_key_conn(conn, &project_key).await })
    })
    .await
}

async fn project_id_for_key_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_key: &str,
) -> DbResult<Option<String>> {
    let key = uri::canonical_project(project_key);
    let mut rows = conn
        .query(
            "SELECT id FROM projects WHERE key = ?1 LIMIT 1",
            params![key.as_str()],
        )
        .await?;
    rows.next().await?.map(|row| row.text(0)).transpose()
}

/// The slugs one owner holds, for a refusal that shows what the searched scope
/// does contain.
pub async fn owner_slugs(db: &LocalDb, owner: &TerminalOwner) -> DbResult<Vec<String>> {
    let owner = owner.clone();
    db.read(|conn| {
        let owner = owner.clone();
        Box::pin(async move {
            let mut rows = match &owner {
                TerminalOwner::Job { job_id } => {
                    conn.query(
                        "SELECT slug FROM job_terminals
                         WHERE job_id = ?1 AND slug IS NOT NULL ORDER BY slug",
                        params![job_id.as_str()],
                    )
                    .await?
                }
                TerminalOwner::Project { project_id } => {
                    conn.query(
                        "SELECT slug FROM job_terminals
                         WHERE project_id = ?1 AND job_id IS NULL AND slug IS NOT NULL
                         ORDER BY slug",
                        params![project_id.as_str()],
                    )
                    .await?
                }
            };
            let mut slugs = Vec::new();
            while let Some(row) = rows.next().await? {
                slugs.push(row.text(0)?);
            }
            Ok(slugs)
        })
    })
    .await
}

/// The refusal for a ref whose terminal does not exist. It names the scope that
/// was searched, and any same-slug terminal in the other scope the caller could
/// have meant by that slug, because "not found" is otherwise true of the query
/// and false of the world.
pub async fn terminal_not_found(
    db: &LocalDb,
    caller: &TerminalCaller<'_>,
    target: &ResolvedTerminal,
) -> String {
    let own = TerminalOwner::Job {
        job_id: caller.job_id.to_string(),
    };
    let searched = match &target.owner {
        owner if *owner == own => "this agent's own terminals".to_string(),
        TerminalOwner::Job { .. } => format!(
            "the terminals of {}",
            target
                .uri
                .rsplit_once("/terminal/")
                .map_or(target.uri.as_str(), |(node, _)| node)
        ),
        TerminalOwner::Project { .. } => format!(
            "the project terminals of `{}`",
            uri::canonical_project(caller.project_key)
        ),
    };
    let slugs = owner_slugs(db, &target.owner).await.unwrap_or_default();
    let holds = if slugs.is_empty() {
        "which holds no terminals".to_string()
    } else {
        format!("which holds: {}", slugs.join(", "))
    };
    let mut message = format!(
        "Terminal not found: no terminal `{}` at {}. Searched {searched}, {holds}.",
        target.slug, target.uri
    );

    let mut elsewhere = Vec::new();
    if target.owner != own
        && lookup_terminal_for_wake(db, &own, &target.slug)
            .await
            .ok()
            .flatten()
            .is_some()
    {
        elsewhere.push(caller.own_terminal_uri(&target.slug));
    }
    if !matches!(target.owner, TerminalOwner::Project { .. }) {
        if let Ok(Some(project_id)) = project_id_for_key(db, caller.project_key).await {
            let project = TerminalOwner::Project { project_id };
            if lookup_terminal_for_wake(db, &project, &target.slug)
                .await
                .ok()
                .flatten()
                .is_some()
            {
                elsewhere.push(uri::build_project_terminal_uri(
                    caller.project_key,
                    &target.slug,
                ));
            }
        }
    }
    if !elsewhere.is_empty() {
        message.push_str(&format!(
            " A different terminal with that slug exists at {}. A terminal ref resolves only in the scope it names, so reference that URI if it is the one you meant.",
            elsewhere.join(" and ")
        ));
    }
    message
}

/// A job-owned terminal row, loaded for terminal-exit wake subscribe validation
/// and the already-exited immediate-fire path.
pub struct TerminalWakeRow {
    pub status: String,
    pub exit_code: Option<i32>,
    pub created_at: i64,
    pub exited_at: Option<i64>,
    pub output_tail: Option<String>,
    /// The live PTY session id, used to reach the session's in-memory output
    /// buffer and phrase-watcher registry when subscribing an output wake.
    pub session_id: Option<String>,
    /// Why the terminal ended, when its exit code cannot say: set only for a
    /// terminal Cairn settled after proving its process gone.
    pub exit_reason: Option<String>,
    /// When Cairn lost sight of the terminal's process, if it is or was in
    /// recovery: where its run clock stops.
    pub lost_at: Option<i64>,
    /// The row's id, which its retained capture record is found by.
    pub terminal_id: Option<String>,
}

/// Look up the terminal one owner holds under `slug`, for a wake subscription or
/// a `waitFor`. The owner is the whole scope: a job row never answers for a
/// project, nor a project row for a job.
pub async fn lookup_terminal_for_wake(
    db: &LocalDb,
    owner: &TerminalOwner,
    slug: &str,
) -> DbResult<Option<TerminalWakeRow>> {
    let owner = owner.clone();
    let slug = slug.to_string();
    db.read(|conn| {
        let owner = owner.clone();
        let slug = slug.clone();
        Box::pin(async move {
            let mut rows = match &owner {
                TerminalOwner::Job { job_id } => {
                    conn.query(
                        "SELECT status, exit_code, created_at, exited_at, output_tail, session_id,
                                exit_reason, lost_at, id
                         FROM job_terminals WHERE job_id = ?1 AND slug = ?2 LIMIT 1",
                        params![job_id.as_str(), slug.as_str()],
                    )
                    .await?
                }
                TerminalOwner::Project { project_id } => {
                    conn.query(
                        "SELECT status, exit_code, created_at, exited_at, output_tail, session_id,
                                exit_reason, lost_at, id
                         FROM job_terminals
                         WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2 LIMIT 1",
                        params![project_id.as_str(), slug.as_str()],
                    )
                    .await?
                }
            };
            terminal_wake_row_from_rows(&mut rows).await
        })
    })
    .await
}

pub async fn lookup_terminal_for_wake_by_session_id(
    db: &LocalDb,
    session_id: &str,
) -> DbResult<Option<TerminalWakeRow>> {
    let session_id = session_id.to_string();
    db.read(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status, exit_code, created_at, exited_at, output_tail, session_id,
                            exit_reason, lost_at, id
                     FROM job_terminals WHERE session_id = ?1 LIMIT 1",
                    params![session_id.as_str()],
                )
                .await?;
            terminal_wake_row_from_rows(&mut rows).await
        })
    })
    .await
}

async fn terminal_wake_row_from_rows(
    rows: &mut cairn_db::turso::Rows,
) -> DbResult<Option<TerminalWakeRow>> {
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(TerminalWakeRow {
        status: row.text(0)?,
        exit_code: row.opt_i64(1)?.map(|code| code as i32),
        created_at: row.i64(2)?,
        exited_at: row.opt_i64(3)?,
        output_tail: row.opt_text(4)?,
        session_id: row.opt_text(5)?,
        exit_reason: row.opt_text(6)?,
        lost_at: row.opt_i64(7)?,
        terminal_id: row.opt_text(8)?,
    }))
}

/// How long a terminal ran, as its exit wake and a read state it: to its exit,
/// or, for a terminal Cairn lost and has not settled, to the moment of loss.
/// The clock never runs on through a recovery window.
pub fn terminal_runtime_secs(
    created_at: i64,
    exited_at: Option<i64>,
    lost_at: Option<i64>,
    now: i64,
) -> i64 {
    (exited_at.or(lost_at).unwrap_or(now) - created_at).max(0)
}

/// The machine a live terminal session runs on, by the name an operator uses.
/// `None` for a session with no executor-hosted lease or an unrouted one.
pub fn terminal_machine_name(
    orch: &crate::orchestrator::Orchestrator,
    session_id: &str,
) -> Option<String> {
    let session = orch
        .pty_state
        .sessions
        .lock()
        .ok()?
        .get(session_id)
        .cloned()?;
    let holder = {
        let session = session.lock().ok()?;
        session.lease.as_ref()?.fence.holder.clone()
    };
    crate::fleet::residency::residency_machine_name(orch, &holder)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOME: &str = "cairn://p/cairn/7/1/builder";

    /// A node that owns a terminal slugged `dev`, beside a project terminal
    /// slugged `dev`, beside another node that also owns a `dev`. This is the
    /// state an agent reaches by following the dev-build skill in order: it
    /// tries a node terminal, learns it is on the wrong platform, and switches
    /// to the project terminal.
    async fn seed_same_slug_scopes(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','Cairn','cairn','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i7','p',7,'T','active',1,1);
             INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i8','p',8,'U','active',1,1);
             INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e7','recipe','i7','p','running',1,1);
             INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e8','recipe','i8','p','running',1,1);
             INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-7','e7','i7','p','Builder','running',1,1,'builder');
             INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-8','e8','i8','p','Builder','running',1,1,'builder');
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail) VALUES ('t-node','job-7','s-node','bun dev:instance','running',1,'dev','node output');
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail) VALUES ('t-other','job-8','s-other','bun dev:instance','running',1,'dev','other node output');
             INSERT INTO job_terminals (id,project_id,session_id,command,status,created_at,slug,output_tail) VALUES ('t-project','p','s-project','bun dev:instance','running',1,'dev','project output');",
        )
        .await
        .unwrap();
        db
    }

    fn caller() -> TerminalCaller<'static> {
        TerminalCaller {
            job_id: "job-7",
            home: HOME,
            project_key: "cairn",
        }
    }

    async fn session_of(db: &LocalDb, target: &ResolvedTerminal) -> Option<String> {
        lookup_terminal_for_wake(db, &target.owner, &target.slug)
            .await
            .unwrap()
            .and_then(|row| row.session_id)
    }

    #[tokio::test]
    async fn every_ref_resolves_in_the_scope_it_names_even_beside_a_same_slug_terminal() {
        let db = seed_same_slug_scopes("terminal_ref_scopes.db").await;
        let caller = caller();
        let project_owner = TerminalOwner::Project {
            project_id: "p".into(),
        };
        let own_owner = TerminalOwner::Job {
            job_id: "job-7".into(),
        };
        let cases = [
            (
                "cairn://p/cairn/terminal/dev",
                &project_owner,
                "cairn://p/cairn/terminal/dev",
                "s-project",
            ),
            (
                "cairn://p/CAIRN/terminal/dev",
                &project_owner,
                "cairn://p/cairn/terminal/dev",
                "s-project",
            ),
            (
                "cairn:@/terminal/dev",
                &project_owner,
                "cairn://p/cairn/terminal/dev",
                "s-project",
            ),
            (
                "cairn:~/terminal/dev",
                &own_owner,
                "cairn://p/cairn/7/1/builder/terminal/dev",
                "s-node",
            ),
            (
                "dev",
                &own_owner,
                "cairn://p/cairn/7/1/builder/terminal/dev",
                "s-node",
            ),
            (
                "cairn://p/cairn/7/1/builder/terminal/dev",
                &own_owner,
                "cairn://p/cairn/7/1/builder/terminal/dev",
                "s-node",
            ),
        ];
        for (reference, owner, uri, session) in cases {
            let target = resolve_terminal_ref(&db, &caller, reference).await.unwrap();
            assert_eq!(&target.owner, owner, "{reference}");
            assert_eq!(target.slug, "dev", "{reference}");
            assert_eq!(target.uri, uri, "{reference}");
            assert_eq!(
                session_of(&db, &target).await.as_deref(),
                Some(session),
                "{reference} must bind the terminal it names, not a same-slug one elsewhere"
            );
        }

        // Another node's terminal is that node's, not the caller's.
        let other = resolve_terminal_ref(&db, &caller, "cairn://p/cairn/8/1/builder/terminal/dev")
            .await
            .unwrap();
        assert_eq!(
            other.owner,
            TerminalOwner::Job {
                job_id: "job-8".into()
            }
        );
        assert_eq!(session_of(&db, &other).await.as_deref(), Some("s-other"));
    }

    #[tokio::test]
    async fn a_ref_outside_the_terminal_vocabulary_is_refused_by_name() {
        let db = seed_same_slug_scopes("terminal_ref_refusals.db").await;
        let caller = caller();
        for reference in [
            "cairn://p/cairn/7/1/builder/todos",
            "cairn:~/terminal/",
            "https://example.com/terminal/dev",
            "",
        ] {
            resolve_terminal_ref(&db, &caller, reference)
                .await
                .unwrap_err();
        }
        resolve_terminal_ref(&db, &caller, "cairn://p/other/terminal/dev")
            .await
            .unwrap_err();
        resolve_terminal_ref(&db, &caller, "cairn://p/cairn/99/1/builder/terminal/dev")
            .await
            .unwrap_err();
    }

    #[test]
    fn a_home_names_its_project() {
        assert_eq!(
            project_key_of_home("cairn://p/cairn/design-review").unwrap(),
            "cairn"
        );
        assert!(project_key_of_home("cairn:~/").is_err());
    }
}
