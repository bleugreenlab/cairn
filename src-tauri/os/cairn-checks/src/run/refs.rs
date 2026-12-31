use super::*;

pub async fn resolve_check_repository(
    host: &dyn ChecksHost,
    project_id: &str,
    job_id: &str,
    _residence: &Path,
) -> Result<(String, std::path::PathBuf), String> {
    let db = cairn_core_base::routing::owning_db_for_job(host.dbs(), job_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = job_id.to_string();
    let (resolved_project, repo_path) = db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT j.project_id, p.repo_path FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
                (job_id.as_str(),),
            ).await?;
            let row = rows.next().await?.ok_or_else(|| cairn_core_base::storage::DbError::Row(format!("check job {job_id} was not found")))?;
            Ok((row.text(0)?, row.text(1)?))
        })
    }).await.map_err(|error| error.to_string())?;
    if resolved_project != project_id {
        return Err(format!(
            "check dispatch project mismatch: request names {project_id}, job names {resolved_project}"
        ));
    }
    let repo = std::path::PathBuf::from(repo_path);
    let store = cairn_core_base::jj::project_store_dir(host.config_dir(), &repo);
    Ok((repo.to_string_lossy().into_owned(), store))
}

#[doc(hidden)]
pub struct TemporaryCheckRef {
    pub host: Host,
    pub repository: std::path::PathBuf,
    pub store_dir: std::path::PathBuf,
    pub reference: String,
    pub commit: String,
    pub armed: bool,
}

impl std::fmt::Debug for TemporaryCheckRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TemporaryCheckRef")
            .field("repository", &self.repository)
            .field("store_dir", &self.store_dir)
            .field("reference", &self.reference)
            .field("commit", &self.commit)
            .field("armed", &self.armed)
            .finish_non_exhaustive()
    }
}

static HELD_CHECK_REFS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
pub fn hold_check_ref(reference: &str) {
    HELD_CHECK_REFS
        .lock()
        .unwrap()
        .insert(reference.to_string());
}

fn release_check_ref(reference: &str) {
    HELD_CHECK_REFS.lock().unwrap().remove(reference);
}

#[doc(hidden)]
pub fn check_ref_is_held(reference: &str) -> bool {
    HELD_CHECK_REFS.lock().unwrap().contains(reference)
}

impl TemporaryCheckRef {
    #[doc(hidden)]
    pub fn retire(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        retire_check_ref(
            &*self.host,
            &self.store_dir,
            CheckRefRetirement {
                repository: self.repository.clone(),
                reference: self.reference.clone(),
                commit: self.commit.clone(),
                attempts: 0,
            },
        );
    }
}

impl Drop for TemporaryCheckRef {
    fn drop(&mut self) {
        self.retire();
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CheckRefRetirement {
    pub repository: std::path::PathBuf,
    pub reference: String,
    pub commit: String,
    pub attempts: u32,
}

#[derive(Default)]
#[doc(hidden)]
pub struct PendingRetirements {
    pub refs: Vec<CheckRefRetirement>,
    sweep: std::sync::Weak<()>,
}

static RETIRING_CHECK_REFS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, PendingRetirements>>,
> = std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
pub fn retiring_check_refs(
) -> std::sync::MutexGuard<'static, HashMap<std::path::PathBuf, PendingRetirements>> {
    RETIRING_CHECK_REFS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct CheckRefSweepLease {
    store_dir: std::path::PathBuf,
    alive: Arc<()>,
    in_flight: Vec<CheckRefRetirement>,
}

impl Drop for CheckRefSweepLease {
    fn drop(&mut self) {
        let unfinished = std::mem::take(&mut self.in_flight);
        let mut all = retiring_check_refs();
        let Some(pending) = all.get_mut(&self.store_dir) else {
            return;
        };
        if !unfinished.is_empty() {
            log::warn!(
                "the sweep of released check refs in {} ended before settling {} of them; \
                 they are queued again for the next sweep",
                self.store_dir.display(),
                unfinished.len()
            );
            pending.refs.extend(unfinished);
        }
        if std::ptr::eq(pending.sweep.as_ptr(), Arc::as_ptr(&self.alive)) {
            pending.sweep = std::sync::Weak::new();
        }
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
const CHECK_REF_RETIRE_DEBOUNCE: std::time::Duration = std::time::Duration::from_secs(3);

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub const CHECK_REF_RETIRE_DEBOUNCE: std::time::Duration = std::time::Duration::from_millis(150);

const CHECK_REF_RETIRE_ATTEMPTS: u32 = 5;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static CHECK_REF_RETIRE_TRANSACTIONS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<std::path::PathBuf, usize>>,
> = std::sync::LazyLock::new(Default::default);

#[doc(hidden)]
pub fn retire_check_ref(host: &dyn ChecksHost, store_dir: &Path, retirement: CheckRefRetirement) {
    if let Some(sweep) = queue_check_ref_retirement(host, store_dir, retirement) {
        host.spawn_detached(Box::pin(sweep));
    }
}

#[doc(hidden)]
pub fn queue_check_ref_retirement(
    host: &dyn ChecksHost,
    store_dir: &Path,
    retirement: CheckRefRetirement,
) -> Option<impl std::future::Future<Output = ()> + Send + 'static> {
    let lease = {
        let mut all = retiring_check_refs();
        let pending = all.entry(store_dir.to_path_buf()).or_default();
        pending.refs.push(retirement);
        if pending.sweep.strong_count() > 0 {
            return None;
        }
        let alive = Arc::new(());
        pending.sweep = Arc::downgrade(&alive);
        CheckRefSweepLease {
            store_dir: store_dir.to_path_buf(),
            alive,
            in_flight: Vec::new(),
        }
    };
    Some(sweep_retiring_check_refs(host.handle(), lease))
}

async fn sweep_retiring_check_refs(host: Host, mut lease: CheckRefSweepLease) {
    let store_dir = lease.store_dir.clone();
    loop {
        tokio::time::sleep(CHECK_REF_RETIRE_DEBOUNCE).await;
        {
            let mut all = retiring_check_refs();
            let pending = all.entry(store_dir.clone()).or_default();
            if pending.refs.is_empty() {
                all.remove(&store_dir);
                return;
            }
            lease.in_flight = std::mem::take(&mut pending.refs);
        }
        let guard = host.lock_store_for_check_refs(&store_dir).await;
        let mut failed = Vec::new();
        let mut by_repository: HashMap<std::path::PathBuf, Vec<CheckRefRetirement>> =
            HashMap::new();
        for retirement in &lease.in_flight {
            by_repository
                .entry(retirement.repository.clone())
                .or_default()
                .push(retirement.clone());
        }
        for (repository, refs) in by_repository {
            let _phase = guard.phase(format!("delete {} check refs", refs.len()));
            let failures = delete_check_refs(&repository, refs).await;
            lease.in_flight.retain(|retirement| {
                retirement.repository != repository
                    || failures
                        .iter()
                        .any(|(failure, _)| failure.reference == retirement.reference)
            });
            failed.extend(failures);
        }
        drop(guard);
        #[cfg(any(test, feature = "test-utils"))]
        {
            *CHECK_REF_RETIRE_TRANSACTIONS
                .lock()
                .unwrap()
                .entry(store_dir.clone())
                .or_default() += 1;
        }
        let mut retry = Vec::new();
        for (mut retirement, error) in failed {
            retirement.attempts += 1;
            if retirement.attempts < CHECK_REF_RETIRE_ATTEMPTS {
                log::warn!(
                    "sealed check ref retirement attempt {}/{CHECK_REF_RETIRE_ATTEMPTS} failed: \
                     reference={}, commit={}, error={error}",
                    retirement.attempts,
                    retirement.reference,
                    retirement.commit
                );
                retry.push(retirement);
            } else {
                release_check_ref(&retirement.reference);
                log::warn!(
                    "sealed check ref {} was not removed after {CHECK_REF_RETIRE_ATTEMPTS} \
                     attempts and still pins commit {}; it is left for the ref-store \
                     maintenance sweep, which retires check refs no batch holds: {error}",
                    retirement.reference,
                    retirement.commit
                );
            }
        }
        let mut all = retiring_check_refs();
        all.entry(store_dir.clone()).or_default().refs.extend(retry);
        lease.in_flight.clear();
    }
}

#[doc(hidden)]
pub async fn delete_check_refs(
    repository: &Path,
    refs: Vec<CheckRefRetirement>,
) -> Vec<(CheckRefRetirement, String)> {
    let input: String = refs
        .iter()
        .map(|retirement| format!("delete {} {}\n", retirement.reference, retirement.commit))
        .collect();
    let batched = git_check_ref_write(
        repository,
        &["update-ref", "--stdin"],
        Some(&input),
        "retire sealed check commit references",
    )
    .await;
    let refs = match batched {
        Ok(_) => {
            for retirement in &refs {
                release_check_ref(&retirement.reference);
            }
            return Vec::new();
        }
        Err(_) if refs.len() > 1 => refs,
        Err(error) => return refs.into_iter().map(|r| (r, error.clone())).collect(),
    };
    let mut failed = Vec::new();
    for retirement in refs {
        match git_check_ref_write(
            repository,
            &[
                "update-ref",
                "-d",
                &retirement.reference,
                &retirement.commit,
            ],
            None,
            "delete sealed check commit reference",
        )
        .await
        {
            Ok(_) => release_check_ref(&retirement.reference),
            Err(error) => failed.push((retirement, error)),
        }
    }
    failed
}

async fn git_check_ref_write(
    repository: &Path,
    args: &[&str],
    input: Option<&str>,
    context: &str,
) -> Result<String, String> {
    let owned_repository = repository.to_path_buf();
    let owned_args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
    let owned_input = input.map(str::to_string);
    let owned_context = context.to_string();
    cairn_core_base::jj::with_packed_refs_patience_async(
        cairn_core_base::jj::PackedRefs::Checkout(repository),
        context,
        move || {
            let args: Vec<&str> = owned_args.iter().map(String::as_str).collect();
            git_check_run(
                &owned_repository,
                &args,
                owned_input.as_deref(),
                &owned_context,
            )
        },
    )
    .await
}

async fn off_worker<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("git task failed: {error}"))?
}

fn git_check_output(repository: &Path, args: &[&str], context: &str) -> Result<String, String> {
    git_check_run(repository, args, None, context)
}

fn git_check_run(
    repository: &Path,
    args: &[&str],
    input: Option<&str>,
    context: &str,
) -> Result<String, String> {
    use std::io::Write as _;
    let mut child = cairn_common::git_command::git()
        .args(args)
        .current_dir(repository)
        .stdin(if input.is_some() {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        })
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|error| format!("{context}: {error}"))?;
    if let (Some(input), Some(mut stdin)) = (input, child.stdin.take()) {
        stdin
            .write_all(input.as_bytes())
            .map_err(|error| format!("{context}: write git input: {error}"))?;
    }
    let output = child
        .wait_with_output()
        .map_err(|error| format!("{context}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{context}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[doc(hidden)]
pub async fn publish_check_commit_ref(
    host: &dyn ChecksHost,
    repository: &Path,
    store_dir: &Path,
    commit: &str,
    request_id: &str,
) -> Result<TemporaryCheckRef, String> {
    publish_check_commit_ref_with_verifier(
        host,
        repository,
        store_dir,
        commit,
        request_id,
        |repository, reference| {
            git_check_output(
                repository,
                &["rev-parse", "--verify", &format!("{reference}^{{commit}}")],
                "verify sealed check commit reference",
            )
        },
    )
    .await
}

#[doc(hidden)]
pub async fn publish_check_commit_ref_with_verifier<F>(
    host: &dyn ChecksHost,
    repository: &Path,
    store_dir: &Path,
    commit: &str,
    request_id: &str,
    verify: F,
) -> Result<TemporaryCheckRef, String>
where
    F: FnOnce(&Path, &str) -> Result<String, String> + Send + 'static,
{
    let object_repository = repository.to_path_buf();
    let object = format!("{commit}^{{commit}}");
    off_worker(move || {
        git_check_output(
            &object_repository,
            &["cat-file", "-e", &object],
            "verify sealed check commit in the managed Git backend",
        )
    })
    .await?;
    let reference = format!("refs/cairn/checks/{request_id}");
    let absent = "0".repeat(commit.len());
    git_check_ref_write(
        repository,
        &["update-ref", &reference, commit, &absent],
        None,
        "publish sealed check commit reference",
    )
    .await?;
    hold_check_ref(&reference);
    let mut temporary_ref = TemporaryCheckRef {
        host: host.handle(),
        repository: repository.to_path_buf(),
        store_dir: store_dir.to_path_buf(),
        reference,
        commit: commit.to_string(),
        armed: true,
    };
    let verify_repository = repository.to_path_buf();
    let verify_reference = temporary_ref.reference.clone();
    let resolved = match off_worker(move || verify(&verify_repository, &verify_reference)).await {
        Ok(resolved) => resolved,
        Err(error) => {
            temporary_ref.retire();
            return Err(error);
        }
    };
    if resolved != commit {
        temporary_ref.retire();
        return Err(format!(
            "sealed check commit reference resolved to {resolved}, expected {commit}"
        ));
    }
    Ok(temporary_ref)
}
