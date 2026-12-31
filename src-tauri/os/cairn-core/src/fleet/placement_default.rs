use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{ExecutorSelector, EXECUTOR_PLATFORMS};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

const ORIENTATION_GUIDANCE: &str = "Free-placement run batches, terminals and REPLs you create go to a machine matching it unless a call names its own executor; sub-agent tasks do not inherit it (state the platform in the task prompt). Clear with `write cairn:~ patch {executor:null}`.";

pub(crate) const NODE_DEFAULT_LABEL: &str = "(node default)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultOwner {
    Job(String),
    Thread(String),
}

impl DefaultOwner {
    pub(crate) async fn for_job_conn(
        conn: &cairn_db::storage::TrackedConnection,
        job_id: &str,
    ) -> DbResult<Self> {
        let mut rows = conn
            .query(
                &format!(
                    "SELECT j.thread_id FROM jobs j
                     WHERE j.id = ?1 AND j.thread_id IS NOT NULL AND {}",
                    crate::threads::SESSION_JOB_SHAPE
                ),
                params![job_id],
            )
            .await?;
        Ok(match rows.next().await? {
            Some(row) => Self::Thread(row.text(0)?),
            None => Self::Job(job_id.to_string()),
        })
    }

    pub async fn for_job(db: &LocalDb, job_id: &str) -> Result<Self, String> {
        let job_id = job_id.to_string();
        db.read(move |conn| Box::pin(async move { Self::for_job_conn(conn, &job_id).await }))
            .await
            .map_err(|error| error.to_string())
    }

    fn column(&self) -> (&'static str, &str) {
        match self {
            Self::Job(id) => ("job_id", id),
            Self::Thread(id) => ("thread_id", id),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cleared {
    pub(crate) reason: String,
    pub(crate) at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementDefault {
    pub selector: ExecutorSelector,
    pub(crate) set_by: String,
    pub(crate) set_at: i64,
    pub(crate) cleared: Option<Cleared>,
}

pub fn with_default_suffix(default: Option<&PlacementDefault>, detail: String) -> String {
    match default {
        Some(default) => format!("{detail}\n\n{}", default.refusal_suffix()),
        None => detail,
    }
}

impl PlacementDefault {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn active_for_test(selector: ExecutorSelector) -> Self {
        Self {
            selector,
            set_by: "operator".into(),
            set_at: 100,
            cleared: None,
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        self.cleared.is_none()
    }

    pub(crate) fn target(&self) -> String {
        self.selector
            .name
            .clone()
            .unwrap_or_else(|| self.selector.describe())
    }

    fn set_phrase(&self) -> String {
        format!("set {} by {}", stamp(self.set_at), self.set_by)
    }

    pub fn line(&self) -> String {
        match &self.cleared {
            None => format!(
                "Placement default: {} ({}).",
                self.target(),
                self.set_phrase()
            ),
            Some(cleared) => format!(
                "Placement default: none ({} cleared {}: {}).",
                self.target(),
                stamp(cleared.at),
                cleared.reason
            ),
        }
    }

    #[doc(hidden)]
    pub fn orientation_line(&self) -> Option<String> {
        self.is_active()
            .then(|| format!("{} {ORIENTATION_GUIDANCE}", self.line()))
    }

    pub(crate) fn refusal_suffix(&self) -> String {
        format!(
            "{} is this node's placement default ({}). Override it for one call with `executor:{{...}}` on the run, or clear it with `write cairn:~ patch {{executor:null}}`.",
            self.target(),
            self.set_phrase()
        )
    }

    pub(crate) fn resident_refusal_suffix(&self) -> String {
        format!(
            "{} is this node's placement default ({}), which this create inherited. Name `executor:{{...}}` on the create to place it elsewhere, or clear the default with `write cairn:~ patch {{executor:null}}`.",
            self.target(),
            self.set_phrase()
        )
    }

    fn clear_notice(&self) -> Option<String> {
        let cleared = self.cleared.as_ref()?;
        Some(format!(
            "Note: this node's placement default ({}) was cleared {}: {}. This node's batches now place freely; set a platform default with `write cairn:~ patch {{executor:{{os:\"...\"}}}}` only if the work genuinely needs one, and keep state that must stay on one host in a terminal or REPL.",
            self.target(),
            stamp(cleared.at),
            cleared.reason
        ))
    }
}

fn stamp(unix_seconds: i64) -> String {
    crate::clock::stamp(unix_seconds).unwrap_or_else(|| format!("unix {unix_seconds}"))
}

fn now_seconds() -> i64 {
    i64::try_from(cairn_fleet::unix_time_ms() / 1_000).unwrap_or(i64::MAX)
}

pub(crate) fn parse_selector(value: &serde_json::Value) -> Result<ExecutorSelector, String> {
    if value.as_object().is_some_and(|object| object.is_empty()) {
        return Err(
            "payload.executor must name a platform or toolchains; use `executor:null` to clear the default"
                .to_string(),
        );
    }
    let selector = crate::fleet::residency::parse_resident_selector(value)?;
    if let Some(name) = &selector.name {
        return Err(format!(
            "payload.executor: a placement default never names a machine ({{name:\"{name}\"}}), because every later batch would queue behind that one host. Omit the default and let Cairn place each batch, or set {{os:\"...\"}} (optionally with arch or requiredToolchains) when the work genuinely needs a platform. Keep state that must stay on one host in a `cairn:~/terminal/<slug>` or `cairn:~/repl/<slug>`, and name a machine on a single run call (`executor:{{name:\"{name}\"}}`) for host-specific debugging."
        ));
    }
    if let Some(os) = &selector.os {
        if !EXECUTOR_PLATFORMS.contains(&os.as_str()) {
            return Err(format!(
                "payload.executor: os {os:?} is not a platform Cairn places work on; use one of {}",
                EXECUTOR_PLATFORMS.join(", ")
            ));
        }
    }
    Ok(selector)
}

pub(crate) async fn set(
    db: &LocalDb,
    owner: &DefaultOwner,
    selector: &ExecutorSelector,
    set_by: &str,
) -> Result<PlacementDefault, String> {
    store(db, owner, selector, set_by, now_seconds()).await
}

pub(crate) async fn store(
    db: &LocalDb,
    owner: &DefaultOwner,
    selector: &ExecutorSelector,
    set_by: &str,
    now: i64,
) -> Result<PlacementDefault, String> {
    let selector_json = serde_json::to_string(selector).map_err(|error| error.to_string())?;
    let (column, owner_id) = owner.column();
    let (owner_id, set_by_owned) = (owner_id.to_string(), set_by.to_string());
    db.write(move |conn| {
        let (owner_id, selector_json, set_by) = (
            owner_id.clone(),
            selector_json.clone(),
            set_by_owned.clone(),
        );
        Box::pin(async move {
            conn.execute(
                &format!("DELETE FROM placement_defaults WHERE {column} = ?1"),
                params![owner_id.as_str()],
            )
            .await?;
            conn.execute(
                &format!(
                    "INSERT INTO placement_defaults
                        (id, {column}, selector, set_by, set_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)"
                ),
                params![
                    uuid::Uuid::new_v4().to_string(),
                    owner_id.as_str(),
                    selector_json.as_str(),
                    set_by.as_str(),
                    now
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("could not store the placement default: {error}"))?;
    Ok(PlacementDefault {
        selector: selector.clone(),
        set_by: set_by.to_string(),
        set_at: now,
        cleared: None,
    })
}

pub(crate) async fn clear(db: &LocalDb, owner: &DefaultOwner) -> Result<bool, String> {
    let (column, owner_id) = owner.column();
    db.execute(
        format!("DELETE FROM placement_defaults WHERE {column} = ?1"),
        params![owner_id],
    )
    .await
    .map(|removed| removed > 0)
    .map_err(|error| format!("could not clear the placement default: {error}"))
}

fn default_from_row(row: &cairn_db::turso::Row) -> DbResult<PlacementDefault> {
    let selector_json = row.text(0)?;
    let selector = serde_json::from_str(&selector_json).unwrap_or_default();
    let cleared = match (row.opt_text(3)?, row.opt_i64(4)?) {
        (Some(reason), Some(at)) => Some(Cleared { reason, at }),
        _ => None,
    };
    Ok(PlacementDefault {
        selector,
        set_by: row.text(1)?,
        set_at: row.i64(2)?,
        cleared,
    })
}

const DEFAULT_COLUMNS: &str = "selector, set_by, set_at, cleared_reason, cleared_at";

pub async fn load_conn(
    conn: &cairn_db::storage::TrackedConnection,
    owner: &DefaultOwner,
) -> DbResult<Option<PlacementDefault>> {
    let (column, owner_id) = owner.column();
    let mut rows = conn
        .query(
            &format!("SELECT {DEFAULT_COLUMNS} FROM placement_defaults WHERE {column} = ?1"),
            params![owner_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(default_from_row(&row)?)),
        None => Ok(None),
    }
}

pub async fn load(db: &LocalDb, owner: &DefaultOwner) -> Result<Option<PlacementDefault>, String> {
    let owner = owner.clone();
    db.read(move |conn| Box::pin(async move { load_conn(conn, &owner).await }))
        .await
        .map_err(|error| error.to_string())
}

pub async fn for_job_work(
    db: &LocalDb,
    job_id: &str,
) -> (Option<PlacementDefault>, Option<String>) {
    let owner = match DefaultOwner::for_job(db, job_id).await {
        Ok(owner) => owner,
        Err(error) => {
            log::warn!("could not resolve the placement-default owner of job {job_id}: {error}");
            return (None, None);
        }
    };
    let default = match load(db, &owner).await {
        Ok(default) => default,
        Err(error) => {
            log::warn!("could not read the placement default of job {job_id}: {error}");
            return (None, None);
        }
    };
    let notice = match default.as_ref() {
        Some(default) if !default.is_active() => {
            take_clear_notice(db, &owner).await.unwrap_or_else(|error| {
                log::warn!(
                    "could not deliver the cleared placement default of job {job_id}: {error}"
                );
                None
            })
        }
        _ => None,
    };
    (default.filter(PlacementDefault::is_active), notice)
}

pub async fn for_job_resource(
    orch: &Orchestrator,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
) -> Option<PlacementDefault> {
    let db = orch.db.for_project(project).await;
    let job_id = crate::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
        &db, project, number, exec_seq, node_id, task_name,
    )
    .await
    .ok()?;
    for_job(&db, &job_id).await
}

pub async fn for_job(db: &LocalDb, job_id: &str) -> Option<PlacementDefault> {
    let owner = DefaultOwner::for_job(db, job_id).await.ok()?;
    load(db, &owner)
        .await
        .unwrap_or_else(|error| {
            log::warn!("could not read the placement default of job {job_id}: {error}");
            None
        })
        .filter(PlacementDefault::is_active)
}

pub fn resident_selector(
    own: Option<ExecutorSelector>,
    default: impl FnOnce() -> Option<PlacementDefault>,
) -> (Option<ExecutorSelector>, Option<PlacementDefault>) {
    match own.filter(|selector| !selector.is_empty()) {
        Some(selector) => (Some(selector), None),
        None => match default() {
            Some(default) => (Some(default.selector.clone()), Some(default)),
            None => (None, None),
        },
    }
}

pub fn resident_outcome(
    default: Option<&PlacementDefault>,
    outcome: Result<String, String>,
) -> Result<String, String> {
    let Some(default) = default else {
        return outcome;
    };
    outcome.map(|text| label_landing(&text)).map_err(|error| {
        format!(
            "{}\n\n{}",
            name_the_machine_instead(&error),
            default.resident_refusal_suffix()
        )
    })
}

fn name_the_machine_instead(refusal: &str) -> String {
    const JOIN: &str = " without `executor` to join it on **";
    if let Some(at) = refusal.find(JOIN) {
        let machine_start = at + JOIN.len();
        if let Some(machine_len) = refusal[machine_start..].find("**") {
            let machine = &refusal[machine_start..machine_start + machine_len];
            if let Some(create) = refusal[..at].rfind("or create ") {
                let surface = &refusal[create + "or create ".len()..at];
                return format!(
                    "{}or create {surface} with `executor:{{name:\"{machine}\"}}` to join it on **{machine}**{}",
                    &refusal[..create],
                    &refusal[machine_start + machine_len + "**".len()..]
                );
            }
        }
    }
    refusal.replace(
        "or create it without `executor`",
        "or name the machine it runs on in this create's `executor`",
    )
}

pub(crate) async fn take_clear_notice(
    db: &LocalDb,
    owner: &DefaultOwner,
) -> Result<Option<String>, String> {
    let owner = owner.clone();
    db.write(move |conn| {
        let owner = owner.clone();
        Box::pin(async move {
            let (column, owner_id) = owner.column();
            let Some(default) = load_conn(conn, &owner).await? else {
                return Ok(None);
            };
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT 1 FROM placement_defaults
                         WHERE {column} = ?1 AND cleared_at IS NOT NULL AND clear_noticed = 0"
                    ),
                    params![owner_id],
                )
                .await?;
            if rows.next().await?.is_none() {
                return Ok(None);
            }
            drop(rows);
            conn.execute(
                &format!("UPDATE placement_defaults SET clear_noticed = 1 WHERE {column} = ?1"),
                params![owner_id],
            )
            .await?;
            Ok(default.clear_notice())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) fn label_landing(text: &str) -> String {
    let Some(start) = text.find(" on **") else {
        return text.to_string();
    };
    let name_start = start + " on **".len();
    let Some(name_len) = text[name_start..].find("**") else {
        return text.to_string();
    };
    let end = name_start + name_len + "**".len();
    format!("{} {NODE_DEFAULT_LABEL}{}", &text[..end], &text[end..])
}

async fn writer(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
) -> Result<String, String> {
    if request.is_desktop_operator() {
        return Ok("operator".to_string());
    }
    if request.run_id.as_deref().is_none_or(str::is_empty) || request.speaks_for_no_run() {
        return Err("Refused: a placement default is set by the desktop operator or by an authenticated run, and this request is neither. Nothing was changed.".to_string());
    }
    cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .map(|agent| agent.home)
}

pub async fn apply_patch(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    db: &LocalDb,
    owner: &DefaultOwner,
    value: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    let prepared = prepare_patch(orch, request, value).await?;
    commit_patch(db, owner, prepared, dry_run).await
}

#[derive(Debug, Clone)]
pub enum PreparedPatch {
    Set {
        selector: ExecutorSelector,
        set_by: String,
    },
    Clear,
}

pub async fn prepare_patch(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    value: &serde_json::Value,
) -> Result<PreparedPatch, String> {
    if value.is_null() {
        writer(orch, request).await?;
        return Ok(PreparedPatch::Clear);
    }
    if !value.is_object() {
        return Err(
            "payload.executor must be an object ({os}, optionally requiredToolchains) or null to clear"
                .to_string(),
        );
    }
    let selector = parse_selector(value)?;
    let set_by = writer(orch, request).await?;
    Ok(PreparedPatch::Set { selector, set_by })
}

pub async fn commit_patch(
    db: &LocalDb,
    owner: &DefaultOwner,
    prepared: PreparedPatch,
    dry_run: bool,
) -> Result<String, String> {
    match prepared {
        PreparedPatch::Clear if dry_run => Ok("Would clear the placement default".to_string()),
        PreparedPatch::Clear => Ok(match clear(db, owner).await? {
            true => "Placement default: none (cleared).".to_string(),
            false => "Placement default: none (there was none to clear).".to_string(),
        }),
        PreparedPatch::Set { selector, .. } if dry_run => Ok(format!(
            "Would set the placement default to {}",
            selector.describe()
        )),
        PreparedPatch::Set { selector, set_by } => {
            Ok(set(db, owner, &selector, &set_by).await?.line())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn seeded_db() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("placement-defaults.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
               VALUES ('t-exec', 'p', 'execution', 2, 2);
             INSERT INTO jobs (id, parent_job_id, project_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('j-node', NULL, 'p', 'running', 'builder', 'builder', 3, 3);
             INSERT INTO jobs (id, parent_job_id, thread_id, project_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('j-session', NULL, 't-exec', 'p', 'running', 'thread', 'thread', 4, 4);
             INSERT INTO jobs (id, parent_job_id, thread_id, project_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('j-task', 'j-session', 't-exec', 'p', 'running', 'probe', 'probe', 5, 5);",
        )
        .await
        .unwrap();
        db
    }

    fn named(name: &str) -> ExecutorSelector {
        ExecutorSelector {
            name: Some(name.to_string()),
            ..ExecutorSelector::default()
        }
    }

    fn on(os: &str) -> ExecutorSelector {
        ExecutorSelector {
            os: Some(os.to_string()),
            ..ExecutorSelector::default()
        }
    }

    #[tokio::test]
    async fn a_default_round_trips_for_each_owner_kind_and_clears() {
        let db = seeded_db().await;
        for owner in [
            DefaultOwner::Job("j-node".into()),
            DefaultOwner::Thread("t-exec".into()),
        ] {
            let stored = store(&db, &owner, &on("macos"), "operator", 100)
                .await
                .unwrap();
            assert_eq!(load(&db, &owner).await.unwrap(), Some(stored));
            store(&db, &owner, &on("linux"), "operator", 200)
                .await
                .unwrap();
            let loaded = load(&db, &owner).await.unwrap().unwrap();
            assert_eq!(loaded.selector, on("linux"));
            assert_eq!(loaded.set_at, 200);
            assert!(clear(&db, &owner).await.unwrap());
            assert_eq!(load(&db, &owner).await.unwrap(), None);
            assert!(!clear(&db, &owner).await.unwrap());
        }
    }

    #[tokio::test]
    async fn a_task_never_reads_its_parents_default() {
        let db = seeded_db().await;
        store(
            &db,
            &DefaultOwner::Thread("t-exec".into()),
            &on("linux"),
            "operator",
            100,
        )
        .await
        .unwrap();
        let (session, _) = for_job_work(&db, "j-session").await;
        assert_eq!(session.map(|default| default.selector), Some(on("linux")));
        assert_eq!(for_job_work(&db, "j-task").await, (None, None));
    }

    #[tokio::test]
    async fn a_cleared_default_places_freely_and_is_noticed_once() {
        let db = seeded_db().await;
        let node = DefaultOwner::Job("j-node".into());
        store(&db, &node, &on("linux"), "operator", 100)
            .await
            .unwrap();
        db.execute(
            "UPDATE placement_defaults SET cleared_reason = 'gone', cleared_at = 300 WHERE job_id = 'j-node'",
            (),
        )
        .await
        .unwrap();
        assert!(load(&db, &node)
            .await
            .unwrap()
            .unwrap()
            .orientation_line()
            .is_none());
        let (default, notice) = for_job_work(&db, "j-node").await;
        assert_eq!(default, None);
        let notice = notice.expect("the first result after clearing carries the note");
        assert!(notice.contains("{executor:{os:"), "{notice}");
        assert!(!notice.contains("name:"), "{notice}");
        assert_eq!(for_job_work(&db, "j-node").await, (None, None));
        assert_eq!(take_clear_notice(&db, &node).await.unwrap(), None);
    }

    #[test]
    fn a_default_states_a_platform_and_never_names_a_machine() {
        assert!(parse_selector(&json!({"os": "linux", "requiredToolchains": ["rust"]})).is_ok());
        assert!(parse_selector(&json!({"requiredToolchains": ["rust"]})).is_ok());
        let refused = parse_selector(&json!({"name": "bbs"})).unwrap_err();
        for guidance in [
            "{os:",
            "cairn:~/terminal/",
            "cairn:~/repl/",
            "executor:{name:\"bbs\"}",
        ] {
            assert!(refused.contains(guidance), "{guidance}: {refused}");
        }
        parse_selector(&json!({"name": "bbs", "os": "linux"})).unwrap_err();
        parse_selector(&json!({})).unwrap_err();
        parse_selector(&json!({"os": "plan9"})).unwrap_err();
        assert!(parse_selector(&json!({"containment": {}})).is_err());
    }

    #[test]
    fn a_resident_refusal_under_a_default_names_a_way_out_that_works() {
        let default = PlacementDefault {
            selector: on("linux"),
            set_by: "operator".into(),
            set_at: 100,
            cleared: None,
        };
        resident_outcome(
            Some(&default),
            Err("terminal `dev` was not started: REPL `x` holds this job's environment on **mac**, which does not match **bbs**. Stop it first, or create terminal `dev` without `executor` to join it on **mac**. Nothing was started.".into()),
        )
        .unwrap_err();

        resident_outcome(
            Some(&default),
            Err("REPL `x` is already running on **mac**, which does not match the executor this create names. Stop it first (write cairn:~/repl/x mode delete), or create it without `executor`.".into()),
        )
        .unwrap_err();

        let crate::fleet::residency::ResidentPlacement::Refuse(real) =
            crate::fleet::residency::decide_resident_placement(
                "terminal `dev`",
                Some(&named("bbs")),
                Some(&crate::fleet::residency::ResidentHome {
                    executor_name: "mac".into(),
                    satisfies_selector: Some(false),
                    fence_gap: None,
                    live: vec!["REPL `x`".into()],
                }),
            )
        else {
            panic!("a live process on a refused machine refuses the create");
        };
        let rewritten = resident_outcome(Some(&default), Err(real)).unwrap_err();
        assert!(!rewritten.contains("without `executor`"), "{rewritten}");
    }
}
