use cairn_db::turso::params;

use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum BranchPosture {
    Thread,
    DeclaredBase,
    Own {
        branch: String,
        is_default: bool,
    },
    Unminted {
        base_branch: String,
        recipe_node: bool,
        has_run: bool,
    },
}

impl BranchPosture {
    #[doc(hidden)]
    pub fn commit_refusal(&self, node: &str) -> Option<String> {
        match self {
            BranchPosture::Thread | BranchPosture::DeclaredBase => None,
            BranchPosture::Own {
                is_default: false, ..
            } => None,
            BranchPosture::Own {
                branch,
                is_default: true,
            } => Some(format!(
                "Refusing to commit from {node}: its branch is `{branch}`, the project's default \
                 branch, and its execution was not filed with `branch: base`. A commit here would \
                 land on `{branch}` directly, with no pull request and no review. Nothing was \
                 written. Stop and report this on your issue; do not retry the commit."
            )),
            BranchPosture::Unminted {
                base_branch,
                recipe_node,
                ..
            } => {
                let why = if *recipe_node {
                    "A node's branch is created when it starts, and this one was given a turn \
                     without it."
                } else {
                    "It was created without a branch, so it may read but not commit."
                };
                Some(format!(
                    "Refusing to commit from {node}: it has no branch of its own, so this commit \
                     would land directly on `{base_branch}` with no pull request and no review. \
                     {why} Nothing was written. Stop and report this on your issue; do not retry \
                     the commit."
                ))
            }
        }
    }
}

#[doc(hidden)]
pub async fn branch_posture(db: &LocalDb, job_id: &str) -> Result<Option<BranchPosture>, String> {
    db.query_opt(
        "SELECT j.branch,
                COALESCE(j.base_branch, p.default_branch, 'main'),
                j.thread_id IS NOT NULL,
                j.recipe_node_id IS NOT NULL,
                CASE WHEN json_valid(e.snapshot)
                     THEN json_extract(e.snapshot, '$.branchTarget') END,
                COALESCE(p.default_branch, 'main'),
                EXISTS(SELECT 1 FROM runs r WHERE r.job_id = j.id)
         FROM jobs j
         LEFT JOIN executions e ON e.id = j.execution_id
         LEFT JOIN projects p ON p.id = j.project_id
         WHERE j.id = ?1",
        params![job_id],
        |row| {
            let branch = row.opt_text(0)?;
            let base_branch = row.text(1)?;
            let thread = row.i64(2)? != 0;
            let recipe_node = row.i64(3)? != 0;
            let declared_base = row.opt_text(4)?.as_deref() == Some("base");
            let default_branch = row.text(5)?;
            let has_run = row.i64(6)? != 0;
            Ok(if thread {
                BranchPosture::Thread
            } else if declared_base {
                BranchPosture::DeclaredBase
            } else if let Some(branch) = branch.filter(|branch| !branch.is_empty()) {
                BranchPosture::Own {
                    is_default: branch == default_branch,
                    branch,
                }
            } else {
                BranchPosture::Unminted {
                    base_branch,
                    recipe_node,
                    has_run,
                }
            })
        },
    )
    .await
    .map_err(|error| format!("could not read job {job_id}'s branch: {error}"))
}

#[doc(hidden)]
pub async fn unstarted_node_refusal(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    let posture = branch_posture(db, job_id).await.map_err(|error| {
        format!("Refusing to open a turn: whether this node has started is unknown ({error}).")
    })?;
    let Some(BranchPosture::Unminted {
        base_branch,
        recipe_node: true,
        has_run: false,
    }) = posture
    else {
        return Ok(None);
    };
    Ok(Some(format!(
        "This node has not started yet, so it has no branch of its own. A node's branch is \
         created when it starts; a turn opened before then would commit straight onto \
         `{base_branch}`. Its messages stay queued and reach it once it has started. To start \
         it sooner, move its execution up the queue."
    )))
}
