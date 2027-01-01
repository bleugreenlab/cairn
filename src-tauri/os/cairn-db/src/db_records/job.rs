use crate::storage::{DbResult, RowExt};

// WHY: `db_job_from_row` reads these columns by position, so keep the order;
// jobs queries import this projection rather than spelling their own.
pub const JOB_COLUMNS: &str = "id, execution_id, recipe_node_id, parent_job_id,
    branch, base_commit, current_session_id, resume_session_id, status, agent_config_id,
    issue_id, project_id, task_description, created_at, updated_at, completed_at,
    parent_tool_use_id, task_index, started_at, model, node_name, base_branch,
    current_turn_id, uri_segment, pack_anchor, thread_id";

pub const LIVE_JOB_PREDICATE: &str = concat!(
    "NOT EXISTS (
              SELECT 1 FROM issues i
               WHERE i.id = j.issue_id AND i.status IN (",
    crate::resolved_issue_statuses_sql!(),
    ")
            )
            AND ( j.status NOT IN ('complete', 'failed', 'cancelled')
                  OR EXISTS (
                    SELECT 1 FROM merge_requests mr
                     WHERE mr.source_branch = j.branch
                       AND mr.project_id = j.project_id
                       AND mr.status NOT IN ('merged', 'closed')
                  ) )"
);

pub const BRANCH_CARRIER_PREDICATE: &str = "j.status = 'complete' AND j.agent_config_id IS NULL
    AND j.recipe_node_id IS NULL AND j.parent_job_id IS NULL AND j.current_session_id IS NULL
    AND j.thread_id IS NULL AND j.execution_id IS NOT NULL AND j.branch IS NOT NULL";

pub async fn is_branch_carrier_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            &format!("SELECT 1 FROM jobs j WHERE j.id = ?1 AND {BRANCH_CARRIER_PREDICATE}"),
            (job_id,),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

pub async fn branch_carrier_of_execution_conn(
    conn: &crate::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT j.id FROM jobs j
                  WHERE j.execution_id = ?1 AND {BRANCH_CARRIER_PREDICATE} LIMIT 1"
            ),
            (execution_id,),
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.text(0).map(Some),
        None => Ok(None),
    }
}

#[derive(Debug, Clone)]
pub struct DbJob {
    pub id: String,
    pub execution_id: Option<String>,
    pub recipe_node_id: Option<String>,
    pub parent_job_id: Option<String>,
    pub branch: Option<String>,
    // WHY: an archival record of where the branch was last anchored, not where the
    // job's work sits; resolve that live with `branch::resolve_current_for_read`.
    // docs/jj-store.md names the sanctioned readers.
    pub base_commit: Option<String>,
    pub pack_anchor: Option<String>,
    pub current_session_id: Option<String>,
    pub resume_session_id: Option<String>,
    pub status: String,
    pub agent_config_id: Option<String>,
    pub issue_id: Option<String>,
    pub project_id: String,
    pub task_description: Option<String>,
    pub created_at: i32,
    pub updated_at: i32,
    pub completed_at: Option<i32>,
    pub parent_tool_use_id: Option<String>,
    pub task_index: Option<i32>,
    pub started_at: Option<i32>,
    pub model: Option<String>,
    pub node_name: Option<String>,
    pub base_branch: Option<String>,
    pub current_turn_id: Option<String>,
    pub uri_segment: Option<String>,
    pub thread_id: Option<String>,
}

pub fn db_job_from_row(row: &turso::Row) -> DbResult<DbJob> {
    Ok(DbJob {
        id: row.text(0)?,
        execution_id: row.opt_text(1)?,
        recipe_node_id: row.opt_text(2)?,
        parent_job_id: row.opt_text(3)?,
        branch: row.opt_text(4)?,
        base_commit: row.opt_text(5)?,
        current_session_id: row.opt_text(6)?,
        resume_session_id: row.opt_text(7)?,
        status: row.text(8)?,
        agent_config_id: row.opt_text(9)?,
        issue_id: row.opt_text(10)?,
        project_id: row.text(11)?,
        task_description: row.opt_text(12)?,
        created_at: row.i64(13)? as i32,
        updated_at: row.i64(14)? as i32,
        completed_at: row.opt_i64(15)?.map(|value| value as i32),
        parent_tool_use_id: row.opt_text(16)?,
        task_index: row.opt_i64(17)?.map(|value| value as i32),
        started_at: row.opt_i64(18)?.map(|value| value as i32),
        model: row.opt_text(19)?,
        node_name: row.opt_text(20)?,
        base_branch: row.opt_text(21)?,
        current_turn_id: row.opt_text(22)?,
        uri_segment: row.opt_text(23)?,
        pack_anchor: row.opt_text(24)?,
        thread_id: row.opt_text(25)?,
    })
}

pub async fn load_live_job_by_execution_node_conn(
    conn: &crate::storage::TrackedConnection,
    execution_id: &str,
    recipe_node_id: &str,
) -> DbResult<Option<DbJob>> {
    use crate::storage::QueryConn;
    conn.query_first_row(
        &LOAD_LIVE_JOB_BY_EXECUTION_NODE_SQL,
        (execution_id, recipe_node_id),
    )
    .await?
    .map(|row| db_job_from_row(&row))
    .transpose()
}

const LIVE_NODE_JOB_FILTER: &str = "status <> 'cancelled'";
const LIVE_NODE_JOB_ORDER: &str = "created_at DESC, rowid ASC";

static LOAD_LIVE_JOB_BY_EXECUTION_NODE_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        format!(
            "SELECT {JOB_COLUMNS}
             FROM jobs
             WHERE execution_id = ?1 AND recipe_node_id = ?2 AND {LIVE_NODE_JOB_FILTER}
             ORDER BY {LIVE_NODE_JOB_ORDER}
             LIMIT 1"
        )
    });

#[derive(Clone)]
pub struct LiveNodeJob {
    pub id: String,
    pub status: String,
}

pub async fn load_live_node_jobs(
    conn: &crate::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<LiveNodeJobs> {
    let execution = execution_id.to_string();
    Ok(
        load_live_node_jobs_of(conn, std::slice::from_ref(&execution))
            .await?
            .remove(execution_id)
            .unwrap_or_default(),
    )
}

pub type LiveNodeJobs = std::collections::HashMap<String, LiveNodeJob>;

pub async fn load_live_node_jobs_of(
    conn: &crate::storage::TrackedConnection,
    execution_ids: &[String],
) -> DbResult<std::collections::HashMap<String, LiveNodeJobs>> {
    let mut jobs = std::collections::HashMap::<String, LiveNodeJobs>::new();
    crate::sql::each_listed_row(
        conn,
        execution_ids,
        |list| {
            format!(
                "SELECT recipe_node_id, id, status, execution_id FROM jobs
                 WHERE execution_id IN ({list}) AND recipe_node_id IS NOT NULL
                   AND {LIVE_NODE_JOB_FILTER}
                 ORDER BY {LIVE_NODE_JOB_ORDER}"
            )
        },
        |row| {
            let nodes = jobs.entry(row.text(3)?).or_default();
            if let std::collections::hash_map::Entry::Vacant(entry) = nodes.entry(row.text(0)?) {
                entry.insert(LiveNodeJob {
                    id: row.text(1)?,
                    status: row.text(2)?,
                });
            }
            Ok(())
        },
    )
    .await?;
    Ok(jobs)
}

// WHY: `selection` is a whole JSON record read only by model selection; in `JOB_COLUMNS` it
// would be fetched and decoded on every job load across the codebase.
pub async fn load_job_selection_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query("SELECT selection FROM jobs WHERE id = ?1", (job_id,))
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_text(0),
        None => Ok(None),
    }
}

pub async fn edit_job_model_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
    model: &str,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE jobs SET model = ?1, selection = NULL, updated_at = ?2 WHERE id = ?3",
        (model, now, job_id),
    )
    .await?;
    Ok(())
}

pub async fn set_job_selection_conn(
    conn: &crate::storage::TrackedConnection,
    job_id: &str,
    selection: Option<&str>,
) -> DbResult<()> {
    conn.execute(
        "UPDATE jobs SET selection = ?2 WHERE id = ?1",
        (job_id, selection),
    )
    .await?;
    Ok(())
}

pub async fn load_node_selection_conn(
    conn: &crate::storage::TrackedConnection,
    execution_id: &str,
    recipe_node_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT selection
             FROM jobs
             WHERE execution_id = ?1 AND recipe_node_id = ?2 AND status <> 'cancelled'
             ORDER BY created_at DESC
             LIMIT 1",
            (execution_id, recipe_node_id),
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_text(0),
        None => Ok(None),
    }
}

#[cfg(test)]
mod selection_tests {
    use super::*;

    #[tokio::test]
    async fn a_selection_round_trips_and_a_node_reads_its_live_attempt() {
        let db = crate::storage::migrated_test_db("job-selection.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,recipe_node_id,status,created_at,updated_at) VALUES('old','p','x','builder-1','complete',1,1);
             INSERT INTO jobs(id,project_id,execution_id,recipe_node_id,status,created_at,updated_at) VALUES('archived','p','x','builder-1','cancelled',3,3);
             INSERT INTO jobs(id,project_id,execution_id,recipe_node_id,status,created_at,updated_at) VALUES('new','p','x','builder-1','completed',2,2);
             INSERT INTO jobs(id,project_id,execution_id,recipe_node_id,status,created_at,updated_at) VALUES('a-tied','p','x','builder-1','complete',2,2);",
        )
        .await
        .unwrap();
        let before = db.read_statement_count();
        let jobs = db
            .read(|conn| Box::pin(load_live_node_jobs(conn, "x")))
            .await
            .unwrap();
        assert_eq!(db.read_statement_count() - before, 1);
        let (live, cleared) = db
            .write(move |conn| {
                let jobs = jobs.clone();
                Box::pin(async move {
                    let attempt = load_live_job_by_execution_node_conn(conn, "x", "builder-1")
                        .await?
                        .unwrap();
                    assert_eq!(attempt.id, "new");
                    let batch = &jobs["builder-1"];
                    assert_eq!(batch.id, attempt.id);
                    assert_eq!(batch.status, attempt.status);
                    set_job_selection_conn(conn, "old", Some(r#"{"stale":true}"#)).await?;
                    set_job_selection_conn(conn, "archived", Some(r#"{"stale":true}"#)).await?;
                    assert_eq!(load_job_selection_conn(conn, "new").await?, None);
                    set_job_selection_conn(conn, "new", Some(r#"{"chosen":"claude/opus"}"#))
                        .await?;
                    let live = load_node_selection_conn(conn, "x", "builder-1").await?;
                    set_job_selection_conn(conn, "new", None).await?;
                    let cleared = load_job_selection_conn(conn, "new").await?;
                    Ok((live, cleared))
                })
            })
            .await
            .unwrap();
        assert_eq!(live.as_deref(), Some(r#"{"chosen":"claude/opus"}"#));
        assert_eq!(cleared, None);
    }
}

#[derive(Debug)]
pub struct NewJob<'a> {
    pub id: &'a str,
    pub execution_id: Option<&'a str>,
    pub recipe_node_id: Option<&'a str>,
    pub parent_job_id: Option<&'a str>,
    pub branch: Option<&'a str>,
    pub base_commit: Option<&'a str>,
    pub pack_anchor: Option<&'a str>,
    pub current_session_id: Option<&'a str>,
    pub resume_session_id: Option<&'a str>,
    pub status: &'a str,
    pub agent_config_id: Option<&'a str>,
    pub issue_id: Option<&'a str>,
    pub project_id: &'a str,
    pub task_description: Option<&'a str>,
    pub created_at: i32,
    pub updated_at: i32,
    pub completed_at: Option<i32>,
    pub parent_tool_use_id: Option<&'a str>,
    pub task_index: Option<i32>,
    pub started_at: Option<i32>,
    pub model: Option<&'a str>,
    pub node_name: Option<&'a str>,
    pub base_branch: Option<&'a str>,
    pub current_turn_id: Option<&'a str>,
    pub uri_segment: Option<&'a str>,
}

#[derive(Debug, Default)]
pub struct UpdateJobChangeset<'a> {
    pub branch: Option<Option<&'a str>>,
    pub base_commit: Option<Option<&'a str>>,
    pub pack_anchor: Option<Option<&'a str>>,
    pub current_session_id: Option<Option<&'a str>>,
    pub resume_session_id: Option<Option<&'a str>>,
    pub status: Option<&'a str>,
    pub updated_at: Option<i32>,
    pub completed_at: Option<Option<i32>>,
    pub started_at: Option<Option<i32>>,
    pub model: Option<Option<&'a str>>,
}

#[cfg(test)]
mod jobs_base_commit_sql_reach {
    use std::collections::BTreeSet;
    use std::path::{Path, PathBuf};

    const SANCTIONED_SQL_SITES: &[&str] = &[
        "os/cairn-core/src/execution/seeding.rs",
        "os/cairn-workflow/src/advancement/job_creation.rs",
        "os/cairn-workflow/src/effects/dag/delegation.rs",
        "os/cairn-core/src/execution/jobs/persistence.rs",
        "os/cairn-core/src/execution/jobs/stale_plan.rs",
        "os/cairn-resources/src/mutations/dispatch/rebase/acceptance.rs",
        "os/cairn-resources/src/mutations/dispatch/rebase/acceptance/tests.rs",
        "os/cairn-core/src/orchestrator/base_advance.rs",
        "os/cairn-db/src/storage/migrations/tests/jobs.rs",
    ];

    const SCANNED_ROOTS: &[&str] = &[
        "os/cairn-core/src",
        "os/cairn-resources/src",
        "os/cairn-db/src",
        "os/cairn-workflow/src",
        "cairn-transport/src",
        "cairn-exec/src",
    ];

    const TABLE_POSITION: &[&str] = &["from", "join", "into", "update", "table", ","];

    fn src_tauri_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .expect("cairn-db sits two levels below the src-tauri root")
            .to_path_buf()
    }

    fn raw_string_ends_at(chars: &[char], at: usize, hashes: usize) -> bool {
        chars[at] == '"' && (1..=hashes).all(|offset| chars.get(at + offset) == Some(&'#'))
    }

    fn string_literals(source: &str) -> Vec<String> {
        let code = source
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let chars: Vec<char> = code.chars().collect();
        let mut literals = Vec::new();
        let mut i = 0;
        while i < chars.len() {
            let starts_word = i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_');
            if chars[i] == 'r' && starts_word {
                let mut cursor = i + 1;
                let mut hashes = 0;
                while cursor < chars.len() && chars[cursor] == '#' {
                    hashes += 1;
                    cursor += 1;
                }
                if chars.get(cursor) == Some(&'"') {
                    cursor += 1;
                    let start = cursor;
                    while cursor < chars.len() && !raw_string_ends_at(&chars, cursor, hashes) {
                        cursor += 1;
                    }
                    literals.push(chars[start..cursor.min(chars.len())].iter().collect());
                    i = cursor + 1 + hashes;
                    continue;
                }
            }
            if chars[i] == '"' {
                let mut cursor = i + 1;
                let mut literal = String::new();
                while cursor < chars.len() && chars[cursor] != '"' {
                    if chars[cursor] == '\\' {
                        cursor += 2;
                        continue;
                    }
                    literal.push(chars[cursor]);
                    cursor += 1;
                }
                literals.push(literal);
                i = cursor + 1;
                continue;
            }
            i += 1;
        }
        literals
    }

    fn sql_tokens(literal: &str) -> Vec<String> {
        let mut tokens = Vec::new();
        let mut current = String::new();
        for ch in literal.chars() {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                current.push(ch.to_ascii_lowercase());
                continue;
            }
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            if ch == ',' {
                tokens.push(",".to_string());
            }
        }
        if !current.is_empty() {
            tokens.push(current);
        }
        tokens
    }

    fn literal_reads_jobs_base_commit(literal: &str) -> bool {
        literal.split(';').any(|statement| {
            let tokens = sql_tokens(statement);
            tokens.iter().any(|token| token == "base_commit")
                && tokens
                    .windows(2)
                    .any(|pair| TABLE_POSITION.contains(&pair[0].as_str()) && pair[1] == "jobs")
        })
    }

    fn names_jobs_base_commit_in_sql(source: &str) -> bool {
        string_literals(source)
            .iter()
            .any(|literal| literal_reads_jobs_base_commit(literal))
    }

    fn guard_source_file() -> &'static str {
        file!()
    }

    fn collect_rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                collect_rust_files(&path, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }

    #[test]
    fn the_detector_catches_every_shape_of_a_jobs_base_commit_query() {
        for sql in [
            "SELECT base_commit FROM jobs WHERE id = ?1",
            "UPDATE jobs SET base_commit = ?2 WHERE id = ?1",
            "INSERT INTO jobs(id, base_commit) VALUES(?1, ?2)",
            "SELECT j.base_commit FROM projects p JOIN jobs j ON j.project_id = p.id",
            "SELECT j.base_commit FROM projects p, jobs j WHERE j.project_id = p.id",
            "select base_commit from jobs where id = ?1",
        ] {
            assert!(
                literal_reads_jobs_base_commit(sql),
                "this reads jobs.base_commit and was not flagged: {sql}"
            );
        }
    }

    #[test]
    fn the_detector_reads_raw_string_literals() {
        let source = "const QUERY: &str = r#\"SELECT j.base_commit FROM projects p \
                      JOIN jobs j ON j.project_id = p.id\"#;";
        assert!(
            names_jobs_base_commit_in_sql(source),
            "a raw string literal must not be a bypass"
        );
    }

    #[test]
    fn the_detector_leaves_alone_what_is_not_a_jobs_coordinate_read() {
        for sql in [
            "SELECT content_hash, base_commit, tip_commit FROM object_transfers",
            "INSERT INTO jobs(id) VALUES('job'); INSERT INTO codemap_cache(base_commit_sha) VALUES('sha')",
            "SELECT base_commit FROM jobs_new",
            "SELECT id, branch, status, pack_anchor FROM jobs WHERE id = ?1",
        ] {
            assert!(
                !literal_reads_jobs_base_commit(sql),
                "this is not a jobs.base_commit read and was flagged: {sql}"
            );
        }

        assert!(!names_jobs_base_commit_in_sql(
            "// jobs.base_commit is resolved live from the store, never read from the row\n"
        ));
        assert!(!literal_reads_jobs_base_commit(
            "these files name jobs.base_commit in SQL; resolve it live from the store instead"
        ));
    }

    #[test]
    fn the_detector_reads_each_statement_on_its_own() {
        let jobs = "INSERT INTO jobs(id, project_id, status, branch) \
                    VALUES('job', 'project', 'running', 'feature')";
        let held = "INSERT INTO held_publications(attempt_id, job_id, base_commit, delta_commit) \
                    VALUES('attempt', 'job', 'base', 'delta')";
        for sql in [format!("{jobs};\n{held};"), format!("{held};\n{jobs};")] {
            assert!(
                !literal_reads_jobs_base_commit(&sql),
                "no statement here reads jobs.base_commit, yet it was flagged: {sql}"
            );
        }
        let sql = format!("{held}; SELECT base_commit FROM jobs WHERE id = 'job';");
        assert!(
            literal_reads_jobs_base_commit(&sql),
            "this reads jobs.base_commit and was not flagged: {sql}"
        );
    }

    #[test]
    fn only_sanctioned_sites_name_jobs_base_commit_in_sql() {
        let root = src_tauri_root();
        let mut files = Vec::new();
        for scanned in SCANNED_ROOTS {
            collect_rust_files(&root.join(scanned), &mut files);
        }
        assert!(
            !files.is_empty(),
            "the scan found no Rust sources under {}; the guard is not actually looking at \
             anything",
            root.display()
        );

        let guard_source =
            std::fs::read_to_string(root.join(guard_source_file())).unwrap_or_else(|error| {
                panic!(
                    "the guard's own source must be readable at {}: {error}",
                    guard_source_file()
                )
            });
        assert!(
            names_jobs_base_commit_in_sql(&guard_source),
            "this guard's own fixtures no longer read as jobs.base_commit queries, so they have \
             stopped testing anything and the skip below hides a real file"
        );

        let observed: BTreeSet<String> = files
            .iter()
            .filter(|path| {
                let text = std::fs::read_to_string(path).unwrap_or_else(|error| {
                    panic!("the scan could not read {}: {error}", path.display())
                });
                names_jobs_base_commit_in_sql(&text)
            })
            .map(|path| {
                path.strip_prefix(&root)
                    .unwrap_or(path)
                    .to_string_lossy()
                    .replace('\\', "/")
            })
            .filter(|relative| relative != guard_source_file())
            .collect();
        let sanctioned: BTreeSet<String> = SANCTIONED_SQL_SITES
            .iter()
            .map(|site| (*site).to_string())
            .collect();

        let unsanctioned: Vec<&String> = observed.difference(&sanctioned).collect();
        assert!(
            unsanctioned.is_empty(),
            "these files query jobs.base_commit and are not sanctioned to: {unsanctioned:?}\n\
             \n\
             That column is an archival record of where a branch was last anchored, not a \
             coordinate. If you need where a job's work currently sits, resolve it live from the \
             store (`branch::resolve_current_for_read`), the way run placement, the \
             materialization read authority, and the check impact gate all do. Querying the row \
             instead is what produced CAIRN-3094, 3108, and 3150.\n\
             \n\
             If the new site is genuinely archival, add it to SANCTIONED_SQL_SITES with the \
             reason."
        );

        let departed: Vec<&String> = sanctioned.difference(&observed).collect();
        assert!(
            departed.is_empty(),
            "these sanctioned sites no longer query jobs.base_commit: {departed:?}\n\
             Remove them from SANCTIONED_SQL_SITES so the list keeps meaning something."
        );
    }
}
