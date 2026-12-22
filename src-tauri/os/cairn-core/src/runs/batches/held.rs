use crate::orchestrator::base_advance::preparation::{PreparationRefusal, PreparedBranch};
use crate::orchestrator::{BranchReservation, JjStoreGuard, JjStoreOperationTrace, Orchestrator};
use crate::runs::publication::{
    climb_landing_rungs, prepared_barrier, publish_available_delta, straddle_inspection_commands,
    DeltaPublication, LandingRungs, PreparationKey, PublishFailure, RoutedLanding,
    SlotPublicationOutcome,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_vcs::PublicationIdentity;
use std::path::{Path, PathBuf};

// WHY: Losing the `packed-refs.lock` race is how a delta comes to be held, so this waits
// out contention rather than failing on it.
async fn held_ref_transaction(
    repository: &Path,
    context: &str,
    args: &[&str],
) -> Result<(), String> {
    let owned_repository = repository.to_path_buf();
    let owned_context = context.to_string();
    let command: Vec<String> = std::iter::once("update-ref")
        .chain(args.iter().copied())
        .map(str::to_string)
        .collect();
    cairn_core_base::jj::with_packed_refs_patience_async(
        cairn_core_base::jj::PackedRefs::Checkout(repository),
        context,
        move || {
            let command: Vec<&str> = command.iter().map(String::as_str).collect();
            crate::runs::publication::git_output(&owned_repository, &command, &owned_context)
                .map(|_| ())
        },
    )
    .await
}

pub(crate) struct Hold<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) store_dir: &'a Path,
    pub(crate) repository: &'a Path,
    pub(crate) branch: &'a str,
    pub(crate) job_id: Option<&'a str>,
    pub(crate) run_id: Option<&'a str>,
    pub(crate) attempt_id: &'a str,
    pub(crate) base_commit: &'a str,
    pub(crate) delta_commit: &'a str,
    // WHY: `^` is preserved, so an amend republished onto the head it was sealed against
    // still amends it.
    pub(crate) message: &'a str,
    pub(crate) author: Option<&'a PublicationIdentity>,
    pub(crate) error: &'a str,
}

#[derive(Debug)]
pub struct HeldDelta {
    pub(crate) delta_commit: String,
    pub(crate) branch: String,
    pub(crate) error: String,
    pub reference: Result<String, String>,
    pub(crate) recorded: Result<(), String>,
}

impl HeldDelta {
    pub(crate) fn message(&self) -> String {
        let delta = &self.delta_commit;
        let mut text = format!(
            "This batch's changes were committed as {delta} but could not be published to `{}`: \
             {}. The branch is unchanged, so `read` does not show them yet. ",
            self.branch, self.error
        );
        match (&self.recorded, &self.reference) {
            (Ok(()), reference) => {
                match reference {
                    Ok(reference) => {
                        text.push_str(&format!("The commit is held at `{reference}` "))
                    }
                    Err(_) => text.push_str("The commit is held "),
                }
                text.push_str(
                    "and is published, ahead of your own changes, by your next `write` or `run` \
                     with a commit_msg on this branch. To publish it now, `run` a trivial command \
                     (for example `true`) with any commit_msg. Do not redo these edits.",
                );
                if let Err(error) = reference {
                    text.push_str(&format!(
                        " Holding it under a ref also failed ({error}); `git show {delta}` shows \
                         the changes if they need re-applying."
                    ));
                }
            }
            (Err(error), Ok(reference)) => text.push_str(&format!(
                "Recording it for republication failed ({error}), so it will not be published \
                 on its own. It is kept at `{reference}`, and `git show {delta}` shows the \
                 changes; re-apply them and commit as usual."
            )),
            (Err(error), Err(ref_error)) => text.push_str(&format!(
                "Recording it for republication failed ({error}) and so did keeping it under a \
                 ref ({ref_error}). `git show {delta}` shows the changes for as long as they \
                 last; re-apply them and commit as usual."
            )),
        }
        text
    }
}

pub(crate) fn not_in_store_message(delta: &str, error: &str) -> String {
    format!(
        "This batch's changes were committed as {delta} where the batch ran, but never reached \
         the project store: {error}. Nothing was published or held. Re-apply the edits."
    )
}

fn unix_now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(crate) async fn hold_delta(orch: &Orchestrator, hold: Hold<'_>) -> HeldDelta {
    let reference = crate::runs::publication::stranded_ref_name(hold.job_id, hold.attempt_id);
    let reference = held_ref_transaction(
        hold.repository,
        "hold the unpublished delta",
        &[&reference, hold.delta_commit],
    )
    .await
    .map(|()| reference);
    if let Err(error) = &reference {
        log::warn!(
            "held delta {} on `{}` has no protecting ref: {error}",
            hold.delta_commit,
            hold.branch
        );
    }
    let recorded = record_hold(&orch.db.local, &hold, reference.as_ref().ok()).await;
    match &recorded {
        Ok(()) => log::warn!(
            "held delta {} for `{}` (attempt {}): {}",
            hold.delta_commit,
            hold.branch,
            hold.attempt_id,
            hold.error
        ),
        Err(error) => log::error!(
            "delta {} for `{}` could not be recorded for republication: {error}",
            hold.delta_commit,
            hold.branch
        ),
    }
    HeldDelta {
        delta_commit: hold.delta_commit.to_string(),
        branch: hold.branch.to_string(),
        error: hold.error.to_string(),
        reference,
        recorded,
    }
}

async fn record_hold(
    db: &LocalDb,
    hold: &Hold<'_>,
    reference: Option<&String>,
) -> Result<(), String> {
    let now = unix_now();
    db.execute(
        "INSERT INTO held_publications
              (attempt_id, project_id, store_path, repository_path, branch, job_id, base_commit,
               delta_commit, commit_message, author_name, author_email, reference, status,
               last_error, attempts, created_at, updated_at, run_id)
              VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'held', ?13, 1, ?14, ?14, ?15)
         ON CONFLICT(attempt_id) DO UPDATE SET
              status = 'held',
              last_error = excluded.last_error,
              attempts = held_publications.attempts + 1,
              updated_at = excluded.updated_at",
        cairn_db::turso::params![
            hold.attempt_id,
            hold.project_id,
            hold.store_dir.to_string_lossy().into_owned(),
            hold.repository.to_string_lossy().into_owned(),
            hold.branch,
            hold.job_id,
            hold.base_commit,
            hold.delta_commit,
            hold.message,
            hold.author.map(|author| author.name.as_str()),
            hold.author.map(|author| author.email.as_str()),
            reference.map(String::as_str),
            hold.error,
            now,
            hold.run_id
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("record the held delta: {error}"))
}

#[derive(Debug, Clone)]
pub struct HeldRow {
    pub(crate) attempt_id: String,
    pub(crate) project_id: String,
    pub(crate) store_path: PathBuf,
    pub(crate) repository_path: PathBuf,
    pub(crate) branch: String,
    pub(crate) job_id: Option<String>,
    pub(crate) run_id: Option<String>,
    pub(crate) base_commit: String,
    pub(crate) delta_commit: String,
    pub(crate) commit_message: String,
    author_name: Option<String>,
    author_email: Option<String>,
    pub(crate) reference: Option<String>,
    pub(crate) last_error: String,
    pub(crate) status: String,
    pub(crate) landed_head: Option<String>,
    pub(crate) updated_at: i64,
}

impl HeldRow {
    fn author(&self) -> Option<PublicationIdentity> {
        match (&self.author_name, &self.author_email) {
            (Some(name), Some(email)) => Some(PublicationIdentity::new(name, email)),
            _ => None,
        }
    }

    pub(crate) fn origin(&self) -> String {
        let first_line = self.commit_message.lines().next().unwrap_or("").trim();
        match first_line {
            "^" => {
                "from an earlier batch committed with the previous commit's description".to_string()
            }
            "" => "from an earlier batch".to_string(),
            line => format!("from an earlier batch: \"{line}\""),
        }
    }
}

pub async fn held_rows(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<HeldRow>, String> {
    rows_with_status(db, project_id, branch, false).await
}

pub(crate) async fn landed_here(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    delta: &str,
) -> Result<bool, String> {
    db.query_opt(
        "SELECT 1 FROM held_publications
          WHERE project_id = ?1 AND branch = ?2 AND status IN ('unpublished', 'landed')
            AND delta_commit = ?3
          LIMIT 1",
        (
            project_id.to_string(),
            branch.to_string(),
            delta.to_string(),
        ),
        |_| Ok(()),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

pub async fn blocking_rows(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<HeldRow>, String> {
    rows_with_status(db, project_id, branch, true).await
}

async fn rows_with_status(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    include_unpublished: bool,
) -> Result<Vec<HeldRow>, String> {
    db.query_all(
        "SELECT attempt_id, project_id, store_path, repository_path, branch, job_id, base_commit,
                delta_commit, commit_message, author_name, author_email, reference, last_error,
                status, landed_head, run_id, updated_at
           FROM held_publications
          WHERE project_id = ?1 AND branch = ?2
            AND (status = 'held' OR (?3 AND status = 'unpublished'))
          ORDER BY created_at, rowid",
        (
            project_id.to_string(),
            branch.to_string(),
            i64::from(include_unpublished),
        ),
        |row| {
            Ok(HeldRow {
                attempt_id: row.text(0)?,
                project_id: row.text(1)?,
                store_path: PathBuf::from(row.text(2)?),
                repository_path: PathBuf::from(row.text(3)?),
                branch: row.text(4)?,
                job_id: row.opt_text(5)?,
                base_commit: row.text(6)?,
                delta_commit: row.text(7)?,
                commit_message: row.text(8)?,
                author_name: row.opt_text(9)?,
                author_email: row.opt_text(10)?,
                reference: row.opt_text(11)?,
                last_error: row.text(12)?,
                status: row.text(13)?,
                landed_head: row.opt_text(14)?,
                run_id: row.opt_text(15)?,
                updated_at: row.i64(16)?,
            })
        },
    )
    .await
    .map_err(|error| format!("read held commits: {error}"))
}

async fn settle_row(db: &LocalDb, attempt_id: &str, status: &str, landed_head: Option<&str>) {
    if let Err(error) = db
        .execute(
            "UPDATE held_publications
                SET status = ?2, landed_head = ?3, updated_at = ?4
              WHERE attempt_id = ?1",
            (attempt_id, status, landed_head, unix_now()),
        )
        .await
    {
        log::warn!("held publication {attempt_id} was not marked {status}: {error}");
    }
}

// WHY: Keyed by the `idx_held_publications_branch` prefix, so it never scans.
pub(crate) const SETTLE_UNPUBLISHED_SQL: &str = "UPDATE held_publications
    SET status = 'landed', updated_at = ?3
  WHERE project_id = ?1 AND branch = ?2 AND status = 'unpublished'";

// WHY: `publish_managed_branch` calls this while holding the branch's reservation, so no
// drain can mark a row `unpublished` after the pushed head was read.
pub(crate) async fn settle_unpublished(db: &LocalDb, project_id: &str, branch: &str) {
    match db
        .execute(SETTLE_UNPUBLISHED_SQL, (project_id, branch, unix_now()))
        .await
    {
        Ok(0) => {}
        Ok(settled) => log::info!(
            "`{branch}` was pushed, settling {settled} held commit(s) that had not reached the \
             remote"
        ),
        Err(error) => log::warn!(
            "`{branch}` was pushed, but its unpublished held commits were not settled: {error}"
        ),
    }
}

async fn record_unpublished(db: &LocalDb, attempt_id: &str, error: &str) {
    if let Err(write_error) = db
        .execute(
            "UPDATE held_publications
                SET status = 'unpublished', last_error = ?2, updated_at = ?3
              WHERE attempt_id = ?1",
            (attempt_id, error, unix_now()),
        )
        .await
    {
        log::error!(
            "held publication {attempt_id} landed but did not reach the remote, and that was \
             not recorded: {write_error}"
        );
    }
}

async fn record_retry(db: &LocalDb, attempt_id: &str, error: &str) {
    if let Err(write_error) = db
        .execute(
            "UPDATE held_publications
                SET attempts = attempts + 1, last_error = ?2, updated_at = ?3
              WHERE attempt_id = ?1",
            (attempt_id, error, unix_now()),
        )
        .await
    {
        log::warn!("held publication {attempt_id} retry was not recorded: {write_error}");
    }
}

#[derive(Debug)]
pub enum Drained {
    Landed(Box<LandedHeld>),
    Note(String),
}

#[derive(Debug)]
pub struct LandedHeld {
    row: HeldRow,
    head: String,
    export: Result<(), String>,
    already: bool,
    published_onto: Option<String>,
}

pub fn any_landed(drained: &[Drained]) -> bool {
    drained
        .iter()
        .any(|entry| matches!(entry, Drained::Landed(landed) if !landed.already))
}

async fn record_landed_here(db: &LocalDb, attempt_id: &str, head: &str) {
    if let Err(error) = db
        .execute(
            "UPDATE held_publications
                SET status = 'unpublished', landed_head = ?2,
                    last_error = 'landed on the branch here; the push to the remote has not \
                                  completed', updated_at = ?3
              WHERE attempt_id = ?1",
            (attempt_id, head, unix_now()),
        )
        .await
    {
        log::warn!("held publication {attempt_id} landed, and that was not recorded: {error}");
    }
}

#[derive(Debug)]
pub struct HeldDrain {
    pub drained: Vec<Drained>,
    pub head: String,
}

// WHY: The caller holds `reservation` and the store `guard` through its own landing and has
// established the branch is at `expected_head`; an `Err` means nothing was drained.
pub async fn drain_held_publications(
    orch: &Orchestrator,
    prepared: &PreparedBranch,
    db: &LocalDb,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> Result<HeldDrain, PreparationRefusal> {
    let mut head = expected_head.to_string();
    let rows = match held_rows(&orch.db.local, &prepared.project_id, &prepared.branch).await {
        Ok(rows) => rows,
        Err(error) => {
            return Ok(HeldDrain {
                drained: vec![Drained::Note(format!(
                "⚠️ Could not check this branch for held commits, so none were published: {error}."
            ))],
                head,
            })
        }
    };
    if rows.is_empty() {
        return Ok(HeldDrain {
            drained: Vec::new(),
            head,
        });
    }
    let _admission = guard
        .branch_write_permit(
            db,
            reservation,
            &prepared.project_id,
            &prepared.branch,
            admission,
        )
        .await
        .map_err(PreparationRefusal::from)?;
    prepared
        .revalidate_for_publication(db, guard, expected_head)
        .await?;
    let trace = guard.trace();
    let mut drained = Vec::new();
    for row in rows {
        match republish(
            orch,
            &row,
            prepared,
            db,
            reservation,
            guard,
            &head,
            &trace,
            admission,
        )
        .await
        {
            Ok(SlotPublicationOutcome::Published {
                landed,
                export,
                published_onto,
                ..
            }) => {
                record_landed_here(&orch.db.local, &row.attempt_id, &landed.head).await;
                release_ref(&row).await;
                head = landed.head.clone();
                drained.push(Drained::Landed(Box::new(LandedHeld {
                    row,
                    head: landed.head,
                    export,
                    already: false,
                    published_onto: Some(published_onto),
                })));
            }
            Ok(SlotPublicationOutcome::PublishedEarlier { head, export }) => {
                record_landed_here(&orch.db.local, &row.attempt_id, &head).await;
                release_ref(&row).await;
                drained.push(Drained::Landed(Box::new(LandedHeld {
                    row,
                    head,
                    export,
                    already: true,
                    published_onto: None,
                })));
            }
            Ok(SlotPublicationOutcome::AlreadyLanded { head: carried }) => {
                record_landed_here(&orch.db.local, &row.attempt_id, &carried).await;
                release_ref(&row).await;
                drained.push(Drained::Landed(Box::new(LandedHeld {
                    row,
                    head: carried,
                    export: Ok(()),
                    already: true,
                    published_onto: None,
                })));
            }
            Err(PublishFailure::Conflicted { head: at, paths }) => {
                settle_row(&orch.db.local, &row.attempt_id, "stranded", None).await;
                drained.push(Drained::Note(stranded_held_message(&row, &at, &paths)));
            }
            Err(PublishFailure::Retired(retired)) => {
                drained.push(strand_retired(&orch.db.local, &row, &retired).await);
            }
            Err(PublishFailure::Failed(error)) => {
                record_retry(&orch.db.local, &row.attempt_id, &error).await;
                drained.push(Drained::Note(format!(
                    "⚠️ Held commit {} ({}) still could not be published: {error}. It stays \
                     held. {RETIRES_HELD}",
                    row.delta_commit,
                    row.origin()
                )));
                break;
            }
        }
    }
    Ok(HeldDrain { drained, head })
}

// WHY: The held-row query selects by project and branch alone, so store and repository are
// checked here; commit ids are content addresses, so no separate digest is kept.
fn verify_row_for_drain(row: &HeldRow, prepared: &PreparedBranch) -> Result<(), String> {
    if row.project_id != prepared.project_id || row.branch != prepared.branch {
        return Err(format!(
            "it was held for `{}` of project {}, not this branch",
            row.branch, row.project_id
        ));
    }
    let resolve = |path: &Path, what: &str| {
        std::fs::canonicalize(path)
            .map_err(|error| format!("{what} {} cannot be resolved: {error}", path.display()))
    };
    if resolve(&row.store_path, "its store")? != resolve(&prepared.store, "this branch's store")? {
        return Err(format!(
            "it was held in the store at {}, not this branch's store",
            row.store_path.display()
        ));
    }
    let backend = cairn_core_base::jj::store_git_dir(&prepared.store)
        .ok_or_else(|| "this branch's store has no Git backend".to_string())?;
    let common = PathBuf::from(crate::runs::publication::git_output(
        &row.repository_path,
        &["rev-parse", "--git-common-dir"],
        "resolve the held delta's object repository",
    )?);
    let common = if common.is_absolute() {
        common
    } else {
        row.repository_path.join(common)
    };
    if resolve(&common, "its object repository")?
        != resolve(&backend, "this branch's object repository")?
    {
        return Err(format!(
            "its objects are in {}, not the repository behind this branch's store",
            row.repository_path.display()
        ));
    }
    crate::runs::publication::verify_available_delta(
        &row.repository_path,
        &crate::fleet::MutationDelta {
            base_commit: row.base_commit.clone(),
            delta_commit: row.delta_commit.clone(),
            upload_receipt: None,
        },
    )
}

async fn strand_retired(
    db: &LocalDb,
    row: &HeldRow,
    retired: &crate::runs::branch::BranchRetired,
) -> Drained {
    settle_row(db, &row.attempt_id, "stranded", None).await;
    Drained::Note(format!(
        "⚠️ Held commit {} ({}) was not published. {retired}",
        row.delta_commit,
        row.origin()
    ))
}

async fn unattributed_row_authority(
    orch: &Orchestrator,
    row: &HeldRow,
) -> Result<(), PublishFailure> {
    let (None, Some(job_id)) = (row.run_id.as_deref(), row.job_id.as_deref()) else {
        return Ok(());
    };
    match crate::runs::branch::unattributed_held_authority(&orch.db, job_id, &row.branch).await {
        crate::runs::branch::PublicationAuthority::Authorized => Ok(()),
        crate::runs::branch::PublicationAuthority::Retired(retired) => {
            Err(PublishFailure::Retired(retired))
        }
        crate::runs::branch::PublicationAuthority::Frozen(frozen) => {
            Err(PublishFailure::Failed(frozen.to_string()))
        }
        crate::runs::branch::PublicationAuthority::Unknown(error) => Err(PublishFailure::Failed(
            format!("could not confirm this held commit may still publish: {error}"),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
async fn republish(
    orch: &Orchestrator,
    row: &HeldRow,
    prepared: &PreparedBranch,
    db: &LocalDb,
    reservation: &BranchReservation,
    guard: &JjStoreGuard,
    expected_head: &str,
    trace: &JjStoreOperationTrace,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> Result<SlotPublicationOutcome, PublishFailure> {
    unattributed_row_authority(orch, row).await?;
    verify_row_for_drain(row, prepared).map_err(PublishFailure::Failed)?;
    let _pin = cairn_core_base::jj::pin_validated_delta(
        &row.repository_path,
        &row.base_commit,
        &row.delta_commit,
        None,
    )?;
    let author = row.author();
    publish_available_delta(
        orch,
        &DeltaPublication {
            repository: &row.repository_path,
            store_dir: &row.store_path,
            project_id: &row.project_id,
            branch: &row.branch,
            base_commit: &row.base_commit,
            delta_commit: &row.delta_commit,
            message: &row.commit_message,
            author: author.as_ref(),
            job_id: row.job_id.as_deref(),
            trace: Some(trace),
            admission,
            run_id: row.run_id.as_deref(),
            key: None,
            prior_since_ms: None,
        },
        prepared,
        db,
        reservation,
        guard,
        expected_head,
        None,
    )
    .await
}

async fn release_ref(row: &HeldRow) {
    let Some(reference) = row.reference.as_deref() else {
        return;
    };
    if let Err(error) = held_ref_transaction(
        &row.repository_path,
        "release the published held delta",
        &["-d", reference, &row.delta_commit],
    )
    .await
    {
        log::warn!("held delta ref {reference} was not released after landing: {error}");
    }
}

fn stranded_held_message(row: &HeldRow, head: &str, paths: &[String]) -> String {
    let delta = &row.delta_commit;
    let [show, diff] = straddle_inspection_commands(head, delta);
    format!(
        "⚠️ Held commit {delta} ({}) can no longer be published: it conflicts with what the \
         branch now holds at {head} in {}. Nothing from it was committed. `{show}` shows its \
         changes, and `{diff}` compares them with what the branch holds now. Re-apply them on \
         top of the branch's version, editing as you normally would, and commit as usual. \
         Running again without re-applying them will not pick them up.",
        row.origin(),
        paths.join(", "),
    )
}

// WHY: `admission` is the drain's own; a run batch's still-open row must not refuse the
// push of what it drained.
pub async fn settle_drained(
    orch: &Orchestrator,
    drained: Vec<Drained>,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> Vec<String> {
    let mut notes = Vec::with_capacity(drained.len());
    for entry in drained {
        notes.push(match entry {
            Drained::Note(note) => note,
            Drained::Landed(landed) => settle_landed(orch, *landed, admission).await,
        });
    }
    notes
}

async fn settle_landed(
    orch: &Orchestrator,
    landed: LandedHeld,
    admission: crate::orchestrator::BatchAdmission<'_>,
) -> String {
    let LandedHeld {
        row,
        head,
        export,
        already,
        published_onto,
    } = landed;
    let db = match row.job_id.as_deref() {
        Some(job_id) => cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .ok(),
        None => None,
    };
    if let (Some(onto), Some(job_id), Some(db)) = (
        published_onto.as_deref(),
        row.job_id.as_deref(),
        db.as_ref(),
    ) {
        match crate::runs::publication::git_output(
            &row.repository_path,
            &["diff", "--no-ext-diff", "--binary", onto, &head],
            "capture republished held delta patch",
        ) {
            Ok(patch) => {
                crate::routes::file_changes::record_file_changes(
                    orch,
                    db.clone(),
                    job_id,
                    &crate::routes::file_changes::file_changes_from_patch(&patch),
                )
                .await;
            }
            Err(error) => {
                log::warn!("held commit {head} for job {job_id} landed without file stats: {error}")
            }
        }
    }
    let report = climb_landing_rungs(
        orch,
        &LandingRungs {
            project_id: &row.project_id,
            store_dir: &row.store_path,
            branch: &row.branch,
            routed: match (row.job_id.as_deref(), db.as_deref()) {
                (Some(job_id), Some(db)) => Some(RoutedLanding {
                    job_id,
                    project_id: &row.project_id,
                    db,
                }),
                _ => None,
            },
            admission,
        },
        &head,
        export,
    )
    .await;
    match report.published {
        Ok(()) => {
            settle_row(&orch.db.local, &row.attempt_id, "landed", Some(&head)).await;
            if already {
                format!(
                    "Held commit {} ({}) was already on the branch; released{}.",
                    row.delta_commit,
                    row.origin(),
                    report.warnings
                )
            } else {
                format!(
                    "✓ Published held commit {head} ({}){}.",
                    row.origin(),
                    report.warnings
                )
            }
        }
        Err(error) => {
            record_unpublished(&orch.db.local, &row.attempt_id, &error).await;
            format!(
                "⚠️ Republished held commit ({}): {}{}",
                row.origin(),
                cairn_core_base::git::unpublished_commit_message(&head, &error),
                report.warnings
            )
        }
    }
}

#[derive(Debug)]
pub struct PrBarrier {
    pub notes: Vec<String>,
    pub still_held: Result<Vec<HeldRow>, String>,
}

impl PrBarrier {
    pub fn prefix(&self, reply: String) -> String {
        if self.notes.is_empty() {
            return reply;
        }
        format!("{}\n\n{reply}", self.notes.join("\n"))
    }

    pub fn warn_if_held(&self, reply: String) -> String {
        match &self.still_held {
            Ok(rows) if !rows.is_empty() => format!(
                "{reply}\n\n⚠️ The pull request does not carry all of this branch's committed \
                 work yet: {}. Merging is refused until it does. {RETIRES_HELD}",
                describe_held(rows)
            ),
            _ => reply,
        }
    }

    pub fn refuse_merge(&self) -> Result<(), String> {
        let rows = match &self.still_held {
            Ok(rows) if rows.is_empty() => return Ok(()),
            Ok(rows) => rows,
            Err(error) => {
                return Err(self.prefix(format!(
                    "Refusing to merge: whether this branch still holds an unpublished commit \
                     could not be read ({error})."
                )))
            }
        };
        Err(self.prefix(format!(
            "Refusing to merge: the pull request does not carry all of this branch's committed \
             work yet: {}. {RETIRES_HELD}",
            describe_held(rows)
        )))
    }
}

pub async fn held_warning(orch: &Orchestrator, project_id: &str, branch: &str) -> Option<String> {
    let rows = blocking_rows(&orch.db.local, project_id, branch)
        .await
        .ok()?;
    (!rows.is_empty()).then(|| {
        format!(
            "⚠️ Committed work this pull request does not carry yet: {}. Merging is refused \
             until it is published. {RETIRES_HELD}",
            describe_held(&rows)
        )
    })
}

pub(crate) const RETIRES_HELD: &str = "Any `write`, or a `run` with a commit_msg, on this \
     branch republishes a held commit and pushes the branch, and any successful push of the \
     branch settles a commit that has not reached the remote; patching the PR artifact with \
     action:\"publish\" does both without a new commit.";

pub(crate) fn describe_held(rows: &[HeldRow]) -> String {
    rows.iter()
        .map(|row| describe_row(row, landed_head_on_branch(row)))
        .collect::<Vec<_>>()
        .join("; ")
}

fn describe_row(row: &HeldRow, on_branch: Option<bool>) -> String {
    let attempt = last_attempt(row);
    match (row.status.as_str(), row.landed_head.as_deref()) {
        ("unpublished", Some(landed)) => {
            let origin = row.origin();
            match on_branch {
                Some(true) => format!(
                    "commit {landed} ({origin}) is on the branch here but has not reached the \
                     remote ({attempt})"
                ),
                Some(false) => format!(
                    "commit {landed} ({origin}) landed on the branch here, which has since been \
                     rewritten, so its content is carried by the branch's current head rather \
                     than by that commit; the next successful push of the branch settles it \
                     ({attempt})"
                ),
                None => format!(
                    "commit {landed} ({origin}) landed on the branch here but has not reached \
                     the remote; the next successful push of the branch settles it ({attempt})"
                ),
            }
        }
        _ => format!(
            "commit {} ({}{}) has not been published to the branch ({attempt})",
            row.delta_commit,
            row.origin(),
            row.reference
                .as_deref()
                .map(|reference| format!(", held at `{reference}`"))
                .unwrap_or_default(),
        ),
    }
}

fn last_attempt(row: &HeldRow) -> String {
    use crate::orchestrator::base_advance::{HOLD_CLAUSE_LEAD, HOLD_CLAUSE_RELEASE};
    let error = row.last_error.as_str();
    let reason = match error.find(HOLD_CLAUSE_RELEASE) {
        Some(release) => {
            let lead = error[..release].rfind(HOLD_CLAUSE_LEAD).unwrap_or(release);
            format!(
                "{}a run batch carrying a commit_msg held the branch at the time",
                &error[..lead]
            )
        }
        None => error.to_string(),
    };
    match crate::clock::stamp_millis(row.updated_at.saturating_mul(1000)) {
        Some(at) => format!("the last attempt, at {at}, was refused: {reason}"),
        None => format!("the last attempt was refused: {reason}"),
    }
}

fn landed_head_on_branch(row: &HeldRow) -> Option<bool> {
    let landed = row.landed_head.as_deref()?;
    let head = crate::runs::publication::git_output(
        &row.repository_path,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("refs/heads/{}^{{commit}}", row.branch),
        ],
        "read the branch head",
    )
    .ok()?;
    let status = cairn_common::spawn::command("git")
        .args(["merge-base", "--is-ancestor", landed, &head])
        .current_dir(&row.repository_path)
        .status()
        .ok()?;
    match status.code() {
        Some(0) => Some(true),
        Some(1) => Some(false),
        _ => None,
    }
}

pub async fn pr_commit_barrier(orch: &Orchestrator, project_id: &str, branch: &str) -> PrBarrier {
    commit_barrier(orch, project_id, branch, None).await
}

async fn commit_barrier(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    owner_job_id: Option<&str>,
) -> PrBarrier {
    let pending = match blocking_rows(&orch.db.local, project_id, branch).await {
        Ok(rows) => rows,
        Err(error) => {
            return PrBarrier {
                notes: Vec::new(),
                still_held: Err(error),
            }
        }
    };
    let Some(store) = pending.first().map(|row| row.store_path.clone()) else {
        return PrBarrier {
            notes: Vec::new(),
            still_held: Ok(Vec::new()),
        };
    };
    let mut notes = Vec::new();
    // WHY: This runs before the drain because a delta the drain lands is pushed by its own
    // rungs; the retry covers a branch nothing has landed on since.
    let unpublished: Vec<&HeldRow> = pending
        .iter()
        .filter(|row| row.status == "unpublished")
        .collect();
    if !unpublished.is_empty() {
        match crate::orchestrator::base_advance::publish_managed_branch(
            orch,
            &store,
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        {
            Ok(()) => {
                notes.push(format!(
                    "✓ Published `{branch}` with {} commit(s) that had not reached the remote.",
                    unpublished.len()
                ));
            }
            Err(error) => {
                for row in &unpublished {
                    record_unpublished(&orch.db.local, &row.attempt_id, &error).await;
                }
                notes.push(format!(
                    "⚠️ `{branch}` still could not be published to the remote: {error}"
                ));
            }
        }
    }
    if pending.iter().any(|row| row.status == "held") {
        let barrier = prepared_barrier(
            orch,
            Some(&store),
            "held publication drain",
            true,
            PreparationKey {
                project_id,
                branch,
                owner_job_id,
                sealed: None,
            },
            None,
        )
        .await;
        notes.extend(
            settle_drained(
                orch,
                barrier.drained,
                crate::orchestrator::BatchAdmission::None,
            )
            .await,
        );
    }
    PrBarrier {
        notes,
        still_held: blocking_rows(&orch.db.local, project_id, branch).await,
    }
}

pub async fn job_commit_barrier(orch: &Orchestrator, job_id: &str) -> PrBarrier {
    let located = async {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .map_err(|error| error.to_string())?;
        db.query_opt(
            "SELECT project_id, branch FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())
    }
    .await;
    match located {
        Ok(Some((project_id, Some(branch)))) => {
            commit_barrier(orch, &project_id, &branch, Some(job_id)).await
        }
        Ok(_) => PrBarrier {
            notes: Vec::new(),
            still_held: Ok(Vec::new()),
        },
        Err(error) => PrBarrier {
            notes: Vec::new(),
            still_held: Err(format!("locate the job's branch: {error}")),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(delta: &str, message: &str) -> HeldRow {
        HeldRow {
            attempt_id: format!("attempt-{delta}"),
            project_id: "project".into(),
            store_path: PathBuf::from("/store"),
            repository_path: PathBuf::from("/repo"),
            branch: "feature".into(),
            job_id: Some("job".into()),
            run_id: None,
            base_commit: "base".into(),
            delta_commit: delta.into(),
            commit_message: message.into(),
            author_name: None,
            author_email: None,
            reference: Some(format!("refs/cairn/stranded/job/attempt-{delta}")),
            last_error: "the lock was held".into(),
            status: "held".into(),
            landed_head: None,
            updated_at: 1_765_000_000,
        }
    }

    fn unpublished(landed: &str, error: &str) -> HeldRow {
        HeldRow {
            status: "unpublished".into(),
            landed_head: Some(landed.into()),
            last_error: error.into(),
            ..row("delta", "feat: roles")
        }
    }

    #[test]
    fn an_unpublished_row_renders_a_settled_batch_refusal_as_history() {
        let batch = crate::orchestrator::base_advance::InflightRunBatch {
            job_id: "job".into(),
            holder: Some("cairn://p/cairn/8356/1/builder/task/evaluator".into()),
            request_id: "request".into(),
            number: Some(11),
            label: Some("typescript".into()),
            parked_at_ms: 1_765_000_000_000,
            detached_because: Some(crate::runs::batches::detached::INLINE_CAPTURE.to_string()),
            progress: None,
        };
        let refusal = crate::orchestrator::BranchAdmissionRefusal::InFlightBatch {
            branch: "feature".into(),
            batch: batch.hold_clause(),
        }
        .to_string();
        assert!(refusal.contains("cancel"), "the live refusal: {refusal}");

        let barrier = PrBarrier {
            notes: Vec::new(),
            still_held: Ok(vec![unpublished("02ef58b7", &refusal)]),
        };
        let text = barrier.refuse_merge().unwrap_err();
        for stale in [
            "cancel",
            "waiting",
            "batches/11",
            "may commit to this branch",
        ] {
            assert!(!text.contains(stale), "{stale:?} in: {text}");
        }
        assert!(
            text.contains(
                "`feature` was not moved and nothing was published: a run batch \
                           carrying a commit_msg held the branch at the time"
            ),
            "{text}"
        );
        assert!(text.contains("the last attempt, at "), "{text}");
        assert!(text.contains("action:\"publish\""), "{text}");
        let warned = barrier.warn_if_held(String::new());
        assert!(warned.contains(RETIRES_HELD), "{warned}");
    }

    #[test]
    fn an_unpublished_row_rewritten_off_the_branch_is_not_on_the_branch_here() {
        let repo = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(args)
                .current_dir(repo.path())
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {output:?}");
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        };
        git(&["init", "-q", "-b", "feature"]);
        git(&["commit", "-q", "--allow-empty", "-m", "base"]);
        git(&["commit", "-q", "--allow-empty", "-m", "landed"]);
        let landed = git(&["rev-parse", "HEAD"]);
        let mut row = unpublished(&landed, "the push was rejected");
        row.repository_path = repo.path().to_path_buf();
        assert_eq!(landed_head_on_branch(&row), Some(true));
        assert!(describe_held(std::slice::from_ref(&row)).contains("is on the branch here"));

        git(&["reset", "-q", "--hard", "HEAD~1"]);
        git(&["commit", "-q", "--allow-empty", "-m", "recomposed"]);
        assert_eq!(landed_head_on_branch(&row), Some(false));
        let text = describe_held(std::slice::from_ref(&row));
        assert!(!text.contains("is on the branch here"), "{text}");
        assert!(text.contains("has since been rewritten"), "{text}");
        assert!(text.contains("the push was rejected"), "{text}");

        let text = describe_row(&row, None);
        assert!(!text.contains("is on the branch here"), "{text}");
    }

    #[tokio::test]
    async fn the_push_settle_is_keyed_by_the_branch_index() {
        let db = cairn_core_base::storage::migrated_test_db("held-settle-plan.db").await;
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {SETTLE_UNPUBLISHED_SQL}"),
                ("project", "feature", 1_i64),
                |row| row.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(
            plan.contains("idx_held_publications_branch") && !plan.contains("SCAN"),
            "{plan}"
        );
    }

    #[tokio::test]
    async fn an_unattributed_held_delta_stays_refused_across_resolution_and_reopen() {
        for (attempt, held_at) in [("attempt-before", 100), ("attempt-after", 300)] {
            unattributed_held_delta_is_stranded(attempt, held_at).await;
        }
    }

    async fn unattributed_held_delta_is_stranded(attempt: &str, held_at: i64) {
        let db = cairn_core_base::storage::migrated_test_db("held-unattributed.db").await;
        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('project', 'w', 'Proj', 'proj', '/nonexistent/proj', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('issue-1', 'project', 3, 'Issue', 'active', 'idle', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, node_name, status, branch, current_session_id, created_at, updated_at)
             VALUES('job', 'project', 'issue-1', 'builder', 'running', 'feature', 's-new', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, terminal_reason, created_at, closed_at, updated_at)
             VALUES('s-old', 'job', 'claude', 'closed', 'issue_merged', 1, 200, 200);
            INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
             VALUES('s-new', 'job', 'claude', 'open', 400, 400);
            INSERT INTO held_publications(attempt_id, project_id, store_path, repository_path, branch,
                job_id, base_commit, delta_commit, commit_message, reference, status, last_error,
                created_at, updated_at)
             VALUES('{attempt}', 'project', '/nonexistent/store', '/nonexistent/repo', 'feature',
                'job', 'base', 'delta', 'old work', 'refs/cairn/stranded/job/{attempt}', 'held',
                'contention', {held_at}, {held_at});
            ",
        ))
        .await
        .unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        let orch = crate::orchestrator::OrchestratorBuilder::new(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        let rows = held_rows(&orch.db.local, "project", "feature")
            .await
            .unwrap();
        let [row] = rows.as_slice() else {
            panic!("{attempt}: expected the one held row");
        };
        let retired = match unattributed_row_authority(&orch, row).await {
            Err(PublishFailure::Retired(retired)) => retired,
            Err(PublishFailure::Failed(error)) => panic!("{attempt}: not retired: {error}"),
            Err(PublishFailure::Conflicted { .. }) => panic!("{attempt}: not retired: conflicted"),
            Ok(()) => panic!("{attempt}: an unattributed row was authorized"),
        };
        let Drained::Note(_) = strand_retired(&orch.db.local, row, &retired).await else {
            panic!("{attempt}: expected a refusal note");
        };
        let (status, reference) = orch
            .db
            .local
            .query_opt(
                "SELECT status, reference FROM held_publications WHERE attempt_id = ?1",
                (attempt.to_string(),),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, "stranded", "{attempt}: the row stops waiting");
        assert_eq!(
            reference,
            Some(format!("refs/cairn/stranded/job/{attempt}")),
            "{attempt}: the recovery ref is kept"
        );
        assert!(held_rows(&orch.db.local, "project", "feature")
            .await
            .unwrap()
            .is_empty());
    }

    #[test]
    fn a_merge_is_refused_while_the_branch_holds_a_commit() {
        let clear = PrBarrier {
            notes: Vec::new(),
            still_held: Ok(Vec::new()),
        };
        assert!(clear.refuse_merge().is_ok());

        let held = PrBarrier {
            notes: vec!["✓ Published held commit abc (from an earlier batch)".into()],
            still_held: Ok(vec![row("deadbeef", "feat: roles")]),
        };
        held.refuse_merge().unwrap_err();

        let unknown = PrBarrier {
            notes: Vec::new(),
            still_held: Err("db closed".into()),
        };
        assert!(unknown.refuse_merge().unwrap_err().contains("db closed"));
    }
}
