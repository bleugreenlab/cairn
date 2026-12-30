use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobLogicalHeadError {
    Branchless { job_id: String, thread_owned: bool },
    MissingJob { job_id: String },
    Failed(String),
}

impl std::fmt::Display for JobLogicalHeadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Branchless {
                job_id,
                thread_owned: true,
            } => write!(
                f,
                "job {job_id} belongs to a thread, which runs on the project's base branch \
                 and owns no branch of its own, so it has no logical head to resolve"
            ),
            Self::Branchless {
                job_id,
                thread_owned: false,
            } => write!(
                f,
                "job {job_id} owns no branch, so it has no logical head to resolve"
            ),
            Self::MissingJob { job_id } => {
                write!(f, "job {job_id} was not found in the database that owns it")
            }
            Self::Failed(error) => write!(f, "{error}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobBranchCoordinate {
    pub branch: String,
    pub repository: String,
}

pub async fn job_branch_coordinate(
    db: &LocalDb,
    job_id: &str,
) -> Result<JobBranchCoordinate, JobLogicalHeadError> {
    let query_job_id = job_id.to_string();
    let row = db
        .read(move |conn| {
            let job_id = query_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT j.branch, p.repo_path
                         FROM jobs j
                         LEFT JOIN projects p ON p.id = j.project_id
                         WHERE j.id = ?1
                         LIMIT 1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((row.opt_text(0)?, row.opt_text(1)?)))
            })
        })
        .await
        .map_err(|error| JobLogicalHeadError::Failed(error.to_string()))?;
    let job_id = job_id.to_string();
    let Some((branch, repository)) = row else {
        return Err(JobLogicalHeadError::MissingJob { job_id });
    };
    let Some(branch) = branch else {
        let thread_owned = cairn_core_base::routing::job_owner(db, &job_id).await
            == cairn_core_base::routing::JobOwner::Thread;
        return Err(JobLogicalHeadError::Branchless {
            job_id,
            thread_owned,
        });
    };
    let repository = repository.ok_or_else(|| {
        JobLogicalHeadError::Failed(format!("job {job_id} has no project repository path"))
    })?;
    Ok(JobBranchCoordinate { branch, repository })
}

pub async fn resolve_job_logical_head(
    dbs: &cairn_core_base::db::DbState,
    jj_binary_path: &str,
    config_dir: &std::path::Path,
    job_id: &str,
) -> Result<String, JobLogicalHeadError> {
    let db = cairn_core_base::routing::owning_db_for_job(dbs, job_id)
        .await
        .map_err(|error| JobLogicalHeadError::Failed(error.to_string()))?;
    let JobBranchCoordinate { branch, repository } = job_branch_coordinate(&db, job_id).await?;
    let repository = std::path::PathBuf::from(repository);
    let coordinate_repository = {
        let jj_binary_path = jj_binary_path.to_owned();
        let config_dir = config_dir.to_path_buf();
        let project_repo = repository.clone();
        tokio::task::spawn_blocking(move || {
            let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
        })
        .await
        .map_err(|error| {
            JobLogicalHeadError::Failed(format!(
                "logical head coordinate repository task failed: {error}"
            ))
        })?
        .map_err(JobLogicalHeadError::Failed)?
    };
    cairn_vcs::resolve_coordinate(&coordinate_repository, &branch)
        .await
        .map_err(|error| {
            JobLogicalHeadError::Failed(format!("job branch '{branch}' is unresolvable: {error}"))
        })
}
