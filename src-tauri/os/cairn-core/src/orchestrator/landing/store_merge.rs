use crate::orchestrator::base_advance::preparation::{
    prepare_branch, PreparationPurpose, PreparationRefusal, PreparationRequest, PreparedBranch,
};
use crate::orchestrator::{JjStoreGuard, Orchestrator};
use std::path::Path;

use cairn_core_base::merge_requests::conflict::conflicted_history_detail;
use cairn_core_base::merge_requests::context::LandingSubject;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceRefusal {
    BaseMoved(String),
    Refused(String),
}

impl From<SourceRefusal> for String {
    fn from(refusal: SourceRefusal) -> Self {
        match refusal {
            SourceRefusal::BaseMoved(why) | SourceRefusal::Refused(why) => why,
        }
    }
}

pub async fn prepare_landing_source(
    orch: &Orchestrator,
    owner_id: &str,
    merge_context: &LandingSubject,
    reservation: &std::sync::Arc<crate::orchestrator::BranchReservation>,
) -> Result<PreparedBranch, SourceRefusal> {
    if let Some(sync) = merge_context.upstream_sync() {
        if !cairn_core_base::jj::is_request_branch(&merge_context.source_branch) {
            return Err(SourceRefusal::Refused(format!(
                "Refusing to land `{}`: an upstream sync lands only its own `{}` branch.",
                merge_context.source_branch,
                cairn_core_base::jj::REQUEST_BRANCH_PREFIX
            )));
        }
        return exact_sync_source(orch, merge_context, sync).await;
    }
    if cairn_core_base::jj::is_request_branch(&merge_context.source_branch) {
        return exact_landing_source(orch, merge_context).await;
    }
    if merge_context.is_operator_request() {
        return Err(SourceRefusal::Refused(format!(
            "Refusing to land `{}`: an operator request lands only its own `{}` branch.",
            merge_context.source_branch,
            cairn_core_base::jj::REQUEST_BRANCH_PREFIX
        )));
    }
    let mut request = landing_preparation_request(owner_id, merge_context);
    request.reservation = Some(reservation.clone());
    request.landing_issue = merge_context.issue_id.clone();
    prepare_branch(orch, request).await.map_err(|refusal| {
        SourceRefusal::Refused(landing_preparation_refusal(merge_context, &refusal))
    })
}

pub(crate) fn resolved_sync_source(
    store: &super::transaction::Store,
    subject: &LandingSubject,
) -> Result<PreparedBranch, String> {
    if subject.target_branch != subject.default_branch {
        return Err(
            "A Sync with upstream pull request can only land on the fork's default branch.".into(),
        );
    }
    let head = cairn_core_base::jj::bookmark_commit_checked(
        &store.jj,
        &store.path,
        &subject.source_branch,
    )?
    .ok_or("The sync issue's branch has no head.")?;
    let fork = super::transaction::landing_base_commit(store, subject)?
        .ok_or("The fork's default branch has no tip.")?;
    let tree = super::transaction::store_commit_shape(store, &head)?.tree;
    Ok(exact_coordinate(
        subject,
        store.path.clone(),
        head,
        tree,
        fork,
    ))
}

async fn exact_landing_source(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
) -> Result<PreparedBranch, SourceRefusal> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let refused = |why: String| {
        SourceRefusal::Refused(format!(
            "Refusing to land `{source}` on `{target}`: {why}. `{target}` was not advanced."
        ))
    };
    let store = super::transaction::store_of(orch, merge_context);
    let head = cairn_core_base::jj::bookmark_commit(&store.jj, &store.path, source)
        .ok_or_else(|| refused(format!("the store has no `{source}`")))?;
    let tip = super::transaction::landing_base_commit(&store, merge_context)
        .map_err(refused)?
        .ok_or_else(|| refused(format!("the store has no `{target}`")))?;
    let shape = super::transaction::store_commit_shape(&store, &head).map_err(refused)?;
    if shape.parents != [tip.clone()] {
        return Err(SourceRefusal::BaseMoved(format!(
            "`{source}`'s commit {head} sits on {}, but `{target}` is at {tip}: the base moved \
             after the seal, so it is sealed again on the new tip. `{target}` was not advanced.",
            shape.parents.join(", ")
        )));
    }
    Ok(exact_coordinate(
        merge_context,
        store.path,
        head,
        shape.tree,
        tip,
    ))
}

async fn exact_sync_source(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    sync: &cairn_core_base::merge_requests::context::UpstreamSyncLanding,
) -> Result<PreparedBranch, SourceRefusal> {
    let upstream_tip = sync.upstream_tip.as_str();
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    let refused = |why: String| {
        SourceRefusal::Refused(format!(
            "Refusing to land the upstream sync `{source}` on `{target}`: {why}. `{target}` was \
             not advanced."
        ))
    };
    let store = super::transaction::store_of(orch, merge_context);
    let head = cairn_core_base::jj::bookmark_commit(&store.jj, &store.path, source)
        .ok_or_else(|| refused(format!("the store has no `{source}`")))?;
    let tip = super::transaction::landing_base_commit(&store, merge_context)
        .map_err(refused)?
        .ok_or_else(|| refused(format!("the store has no `{target}`")))?;
    if head != sync.sealed {
        return Err(refused(format!(
            "`{source}` names {head}, not the commit {} the sync sealed",
            sync.sealed
        )));
    }
    let shape = super::transaction::store_commit_shape(&store, &head).map_err(refused)?;
    let base_moved = |sits_on: String| {
        SourceRefusal::BaseMoved(format!(
            "the upstream sync `{source}` ({head}) sits on {sits_on}, but `{target}` is at \
             {tip}: `{target}` moved after the seal. `{target}` was not advanced."
        ))
    };
    if head == upstream_tip {
        let behind = head != tip
            && cairn_core_base::jj::revset_commit(
                &store.jj,
                &store.path,
                &format!("{tip} & ::{head}"),
            )
            .is_some();
        if !behind {
            return Err(base_moved(format!("a history that does not contain {tip}")));
        }
    } else {
        match shape.parents.as_slice() {
            [first, _] if *first != tip => return Err(base_moved(first.clone())),
            [_, second] if second == upstream_tip => {}
            parents => {
                return Err(refused(format!(
                    "its commit {head} has parents {}, not `{target}`'s {tip} and upstream's \
                     {upstream_tip}",
                    parents.join(", ")
                )))
            }
        }
        let trailer = cairn_core_base::jj::commit_carries_attempt_trailer(
            &store.path,
            &head,
            &sync.attempt_id,
        )
        .map_err(refused)?;
        if !trailer {
            return Err(refused(format!(
                "its commit {head} does not carry `{}`",
                cairn_core_base::jj::request_attempt_trailer(&sync.attempt_id)
            )));
        }
        match cairn_core_base::jj::upstream_merge_tree(&store.jj, &store.path, &tip, upstream_tip)
            .map_err(refused)?
        {
            Ok(tree) if tree == shape.tree => {}
            Ok(tree) => {
                return Err(refused(format!(
                    "its commit {head} has tree {}, not the merge's {tree}",
                    shape.tree
                )))
            }
            Err(_) => {
                return Err(refused(format!(
                    "`{target}`'s {tip} and upstream's {upstream_tip} conflict, so no sealed \
                     merge of them can be clean"
                )))
            }
        }
    }
    Ok(exact_coordinate(
        merge_context,
        store.path,
        head,
        shape.tree,
        tip,
    ))
}

fn exact_coordinate(
    merge_context: &LandingSubject,
    store: std::path::PathBuf,
    head: String,
    tree: String,
    tip: String,
) -> PreparedBranch {
    use crate::orchestrator::base_advance::preparation::{PreparedExport, Provenance};
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    PreparedBranch {
        project_id: merge_context.project_id.clone(),
        store,
        branch: source.to_string(),
        head_before: head.clone(),
        head_after: head,
        tree,
        provenance: Provenance::Exact {
            target: target.to_string(),
            tip: tip.clone(),
        },
        base_commit: tip,
        pinned_base: false,
        advanced: false,
        export: PreparedExport::NotNeeded,
        attempts: 1,
        session: None,
        warnings: Vec::new(),
        advance_pending: None,
        declined_carry: None,
    }
}

pub fn landing_preparation_request(
    job_id: &str,
    merge_context: &LandingSubject,
) -> PreparationRequest {
    let mut request = PreparationRequest::new(
        merge_context.project_id.clone(),
        merge_context.source_branch.clone(),
        Some(job_id.to_string()),
        PreparationPurpose::OwnerMerge,
    );
    request.target_override = Some(merge_context.target_branch.clone());
    request
}

fn landing_preparation_refusal(
    merge_context: &LandingSubject,
    refusal: &PreparationRefusal,
) -> String {
    let source = &merge_context.source_branch;
    let recovery = match refusal {
        PreparationRefusal::Conflict(_) => format!(
            " Recovery: resolve the conflict in `{source}`'s conflict session (`cairn:~/rebase` \
             on its owner's node), then merge again."
        ),
        _ => String::new(),
    };
    format!(
        "Refusing to merge `{source}` into `{target}`: it could not be prepared onto `{target}` \
         ({kind}): {refusal}. `{target}` was not advanced.{recovery}",
        target = merge_context.target_branch,
        kind = refusal.kind(),
    )
}

pub async fn prepared_landing_holds(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    prepared: &PreparedBranch,
    guard: &JjStoreGuard,
) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let Some(mr_id) = merge_context.merge_request_id() else {
        if prepared.base_branch() != merge_context.target_branch {
            return Err(format!(
                "Refusing to land `{}`: it was admitted against `{}`, not `{}`. Nothing was \
                 published.",
                merge_context.source_branch,
                prepared.base_branch(),
                merge_context.target_branch
            ));
        }
        return holds_or_moved(&db, guard, merge_context, prepared).await;
    };
    let target_now = db
        .query_opt_text(
            "SELECT target_branch FROM merge_requests WHERE id = ?1",
            (mr_id.to_string(),),
        )
        .await
        .map_err(|error| format!("the pull request's target is unreadable: {error}"))?;
    if target_now.as_deref().map(str::trim) != Some(merge_context.target_branch.as_str()) {
        return Err(format!(
            "Refusing to merge `{}` into `{}`: its pull request now targets {}. Nothing was \
             published; merge again to land it on its current target.",
            merge_context.source_branch,
            merge_context.target_branch,
            target_now
                .as_deref()
                .map(|target| format!("`{target}`"))
                .unwrap_or_else(|| "nothing".to_string())
        ));
    }
    let target_landed = db
        .query_opt_text(
            "SELECT id FROM merge_requests
              WHERE project_id = ?1 AND source_branch = ?2 AND status = 'merged'
              LIMIT 1",
            (
                merge_context.project_id.clone(),
                merge_context.target_branch.clone(),
            ),
        )
        .await
        .map_err(|error| format!("whether the target already landed is unreadable: {error}"))?;
    if target_landed.is_some() {
        return Err(format!(
            "Refusing to merge `{}` into `{}`: `{}` has itself already merged, so this pull \
             request belongs on the branch it merged into. Nothing was published.",
            merge_context.source_branch, merge_context.target_branch, merge_context.target_branch
        ));
    }
    holds_or_moved(&db, guard, merge_context, prepared).await
}

async fn holds_or_moved(
    db: &cairn_core_base::storage::LocalDb,
    guard: &JjStoreGuard,
    merge_context: &LandingSubject,
    prepared: &PreparedBranch,
) -> Result<bool, String> {
    match prepared.revalidate(db, guard).await {
        Ok(()) => Ok(true),
        Err(PreparationRefusal::Moved { what }) => {
            log::info!(
                "landing: the prepared coordinate of `{}` moved: {what}",
                merge_context.source_branch
            );
            Ok(false)
        }
        Err(refusal) => Err(landing_preparation_refusal(merge_context, &refusal)),
    }
}

#[derive(Debug, Clone)]
pub struct ProspectiveMerge {
    pub source_tip: String,
    pub target_tip: String,
    pub commit_id: String,
    pub operation: String,
    pub tree_hash: String,
    pub tree_entries: Vec<(String, String)>,
    pub changed_files: Vec<cairn_core_base::jj::GraphFileChange>,
}

#[allow(clippy::too_many_arguments)]
pub async fn prospective_default_landing(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    method: &str,
    target_tip: &str,
    source_tip: &str,
    guard: &JjStoreGuard,
    reservation: &crate::orchestrator::BranchReservation,
    edits: &[cairn_core_base::jj::LandingTreeEdit],
    message: &str,
    merge_parent: Option<&str>,
) -> Result<ProspectiveMerge, String> {
    super::transaction::admit_landing_writers(orch, guard, reservation, merge_context).await?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&merge_context.repo_path),
    );
    if method != "squash"
        && !matches!(
            cairn_core_base::jj::flatten_state(
                &jj,
                &store,
                target_tip,
                &merge_context.source_branch
            )?,
            cairn_core_base::jj::FlattenState::Clean
        )
    {
        return Err(format!(
            "Refusing to preserve conflict-flagged history on `{}`.{}",
            merge_context.target_branch,
            conflicted_history_detail(
                &jj,
                &store,
                &format!("{target_tip}..{source_tip}"),
                &merge_context.source_branch,
                Some(&merge_context.target_branch),
            ),
        ));
    }
    let candidate = cairn_core_base::jj::compute_default_landing(
        &jj,
        &store,
        &merge_context.source_branch,
        source_tip,
        target_tip,
        message,
        match (method, merge_parent) {
            ("squash", _) => cairn_core_base::jj::DetachedShape::Squash,
            (_, Some(second)) => cairn_core_base::jj::DetachedShape::MergeWith(second),
            (_, None) => cairn_core_base::jj::DetachedShape::Head,
        },
        edits,
    )?;
    let jj = jj.at_operation(&candidate.operation);
    let commit_id = candidate.commit;
    let tree_hash = cairn_core_base::jj::sealed_tree_hash_via_git(&jj, &store, &commit_id)?;
    let tree_entries = cairn_core_base::jj::tree_entries(&jj, &store, &commit_id)?;
    let patch = jj.run(
        &store,
        &[
            "diff",
            "--ignore-working-copy",
            "--git",
            "--from",
            target_tip,
            "--to",
            &commit_id,
        ],
        "jj diff prospective landing",
    )?;
    Ok(ProspectiveMerge {
        source_tip: source_tip.to_string(),
        target_tip: target_tip.to_string(),
        commit_id,
        operation: candidate.operation,
        tree_hash,
        tree_entries,
        changed_files: cairn_core_base::jj::parse_git_diff(&patch),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::StoreLockClass;
    use cairn_core_base::db::DbState;
    use cairn_core_base::merge_requests::context::{LandingJournal, UpstreamSyncLanding};
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};
    use std::sync::Arc;

    const HUB: &str = "agent/PROJ-1-coordinator-0";
    const SOURCE: &str = "agent/PROJ-2-builder-0";

    async fn orchestrator(root: &Path) -> Orchestrator {
        let db = migrated_test_db("landing-refusals.db").await;
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch,
                                   created_at, updated_at)
             VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1);
             INSERT INTO jobs (id, project_id, status, branch, base_branch, created_at, updated_at)
             VALUES ('job-int', 'proj-1', 'running', '{HUB}', 'main', 1, 1),
                    ('job-src', 'proj-1', 'running', '{SOURCE}', '{HUB}', 1, 1);
             INSERT INTO merge_requests (id, job_id, project_id, title, source_branch,
                                         target_branch, opened_at, updated_at)
             VALUES ('mr', 'job-src', 'proj-1', 'PR', '{SOURCE}', '{HUB}', 1, 1),
                    ('mr-int', 'job-int', 'proj-1', 'PR', '{HUB}', 'main', 1, 1);"
        ))
        .await
        .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(db), search)),
            Arc::new(TestServicesBuilder::new().build()),
            root.join("config"),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    fn subject(journal: LandingJournal) -> LandingSubject {
        LandingSubject {
            project_id: "proj-1".into(),
            repo_path: "/repo".into(),
            is_local: false,
            source_branch: SOURCE.into(),
            target_branch: HUB.into(),
            default_branch: "main".into(),
            issue_id: None,
            title: "PR".into(),
            journal,
            pull_request: None,
            preserves_commits: false,
        }
    }

    fn request() -> LandingJournal {
        LandingJournal::OperatorRequest {
            attempt_id: "attempt".into(),
        }
    }

    fn sync() -> LandingJournal {
        LandingJournal::UpstreamSync(UpstreamSyncLanding {
            attempt_id: "attempt".into(),
            upstream_tip: "upstream".into(),
            sealed: "sealed".into(),
            generation: 0,
        })
    }

    #[tokio::test]
    async fn a_landing_on_a_branch_that_is_not_its_own_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let orch = orchestrator(root.path()).await;
        let store = root.path().join("store");
        let reservation = Arc::new(
            orch.reserve_branches(
                &store,
                &[SOURCE, HUB],
                "test landing",
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap(),
        );
        for (journal, why) in [
            (request(), "an operator request lands only its own"),
            (sync(), "an upstream sync lands only its own"),
        ] {
            let refusal = prepare_landing_source(&orch, "attempt", &subject(journal), &reservation)
                .await
                .expect_err(why);
            assert!(
                matches!(&refusal, SourceRefusal::Refused(text) if text.contains(why)),
                "{refusal:?}"
            );
        }

        let store = super::super::transaction::Store {
            jj: cairn_core_base::jj::environment("jj", root.path()),
            path: store,
        };
        let refusal = resolved_sync_source(&store, &subject(sync()))
            .expect_err("a sync onto a branch other than the default");
        assert!(
            refusal.contains("can only land on the fork's default branch"),
            "{refusal}"
        );
    }

    #[tokio::test]
    async fn a_prepared_landing_whose_target_changed_or_already_merged_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let orch = orchestrator(root.path()).await;
        let store = root.path().join("store");
        let guard = orch
            .acquire_jj_store_lock(&store, StoreLockClass::Foreground, "landing refusal test")
            .await;
        let pull_request = subject(LandingJournal::MergeRequest {
            mr_id: "mr".into(),
            job_id: "job-src".into(),
        });
        let prepared = exact_coordinate(
            &pull_request,
            store,
            "head".into(),
            "tree".into(),
            "tip".into(),
        );
        let refusal = |subject: LandingSubject| {
            let (orch, prepared, guard) = (&orch, &prepared, &guard);
            async move {
                prepared_landing_holds(orch, &subject, prepared, guard)
                    .await
                    .expect_err("the landing must be refused")
            }
        };
        let db = &orch.db.local;

        db.execute_script("UPDATE merge_requests SET target_branch = 'other' WHERE id = 'mr'")
            .await
            .unwrap();
        let retargeted = refusal(pull_request.clone()).await;
        assert!(
            retargeted.contains("its pull request now targets `other`"),
            "{retargeted}"
        );

        db.execute_script(format!(
            "UPDATE merge_requests SET target_branch = '{HUB}' WHERE id = 'mr';
             UPDATE merge_requests SET status = 'merged' WHERE id = 'mr-int';"
        ))
        .await
        .unwrap();
        let merged = refusal(pull_request).await;
        assert!(
            merged.contains(&format!("`{HUB}` has itself already merged")),
            "{merged}"
        );

        let mut elsewhere = subject(request());
        elsewhere.target_branch = "main".into();
        let admitted = refusal(elsewhere).await;
        assert!(
            admitted.contains(&format!("it was admitted against `{HUB}`, not `main`")),
            "{admitted}"
        );
    }
}
