use std::path::Path;
use std::sync::Arc;

use cairn_core::internal::orchestrator::base_advance::preparation::PreparedBranch;
use cairn_core::internal::orchestrator::landing::bind;
use cairn_core::internal::orchestrator::{BranchReservation, JjStoreGuard, Orchestrator};
use cairn_core_base::storage::LocalDb;

use super::default_landing::{
    admit_landing_writers, advance_landing_bookmarks, coordinate_moved, judge_origin_target,
    origin_target_refusal, pin_landing, project_landing_heads, publish_pinned,
    recorded_origin_target, repoint_landed_children, reservation_covers, store_of, Attempt,
    DefaultLanding, Landed, OriginRead, PublishRefs, Store, MAX_LANDING_ATTEMPTS,
};
use super::landing_record::{Publication, PublicationShape};
use super::merge::MergeAttemptJournal;
use cairn_core::internal::orchestrator::landing::request_branch::LANDING_RESERVATION_WAIT;
use cairn_core::internal::orchestrator::landing::store_merge::{
    prepare_landing_source, prepared_landing_holds, ProspectiveMerge,
};
use cairn_core_base::merge_requests::context::{LandingSubject, MergeMrContext};

pub(super) async fn land_on_integration(
    orch: &Orchestrator,
    job_id: &str,
    db: &Arc<LocalDb>,
    merge_context: &MergeMrContext,
    journal: &MergeAttemptJournal<'_>,
    submitted_head: Option<&str>,
) -> Result<DefaultLanding, String> {
    let subject = LandingSubject::from(merge_context);
    let merge_context = &subject;
    let source = merge_context.source_branch.as_str();
    let target = merge_context.target_branch.as_str();
    let store = store_of(orch, merge_context);
    let reservation = Arc::new(
        orch.reserve_branches(
            &store.path,
            &[source, target],
            &format!("landing {source} on {target}"),
            LANDING_RESERVATION_WAIT,
        )
        .await
        .map_err(|error| {
            format!("Refusing to merge `{source}` into `{target}`: {error}. Nothing changed.")
        })?,
    );
    let mut origin_read = OriginRead::Recorded;
    for attempt in 0..MAX_LANDING_ATTEMPTS {
        super::merge_metrics::landing_attempt();
        reservation_covers(&reservation, &store, merge_context)?;
        let origin_target = if merge_context.is_local {
            None
        } else {
            Some(origin_integration(orch, &store, merge_context, &reservation, origin_read).await?)
        };
        let prepared = prepare_landing_source(orch, job_id, merge_context, &reservation).await?;
        cairn_core::internal::orchestrator::landing::transaction::submitted_head_holds(
            source,
            &prepared.head_before,
            submitted_head,
        )?;
        let _objects =
            cairn_core_base::jj::StoreObjectLease::for_store(&store.path).map_err(|error| {
                format!(
                "Refusing to merge `{source}` into `{target}`: the store's Git repository could \
                 not be resolved ({error}). Nothing changed."
            )
            })?;
        let prospect = {
            let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
            let guard = orch
                .acquire_jj_store_lock(
                    &store.path,
                    cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                    format!("child landing prospect for {source}"),
                )
                .await;
            drop(wait);
            if let Some(moved) = coordinate_moved(&store, merge_context, &prepared) {
                log::info!(
                    "landing[{job_id}]: the prepared coordinate of `{source}` moved before its \
                     landing was read (attempt {}): {moved}",
                    attempt + 1
                );
                continue;
            }
            guard.blocking_phase("read the child landing", || {
                fast_forward_prospect(&store, merge_context, &prepared)
            })?
        };

        let preview_relevant = validate(orch, db, &store, merge_context, job_id, &prospect).await?;

        let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
        let guard = orch
            .acquire_jj_store_lock(
                &store.path,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                format!("landing {source} on {target}"),
            )
            .await;
        drop(wait);
        let attempt_id = format!("{}-publication-{}", journal.attempt_id, attempt + 1);
        let publication_journal = MergeAttemptJournal {
            attempt_id: &attempt_id,
            ..*journal
        };
        let landed = land_if_unchanged(
            orch,
            merge_context,
            &store,
            &prepared,
            &prospect,
            preview_relevant,
            origin_target.as_ref(),
            guard,
            &reservation,
            &publication_journal,
        )
        .await?;
        origin_read = origin_read.after(&landed);
        match landed {
            Attempt::Landed(landed) => {
                let Landed {
                    commit,
                    published,
                    notice,
                } = *landed;
                return Ok(DefaultLanding {
                    landed_commit: commit,
                    judged_source: Some(prepared.head_before.clone()),
                    plan: bind::BindPlan::default(),
                    config_notice: notice,
                    published,
                    reservation: Some(reservation),
                });
            }
            Attempt::StoreMoved => log::info!(
                "landing[{job_id}]: `{source}` or `{target}` moved while the landing was \
                 validated (attempt {}); preparing and validating again",
                attempt + 1
            ),
            Attempt::OriginMoved => log::info!(
                "landing[{job_id}]: origin's `{target}` was not the copy the landing leased on \
                 (attempt {}); reading origin and preparing again",
                attempt + 1
            ),
        }
    }
    Err(format!(
        "Refusing to merge `{source}` into `{target}`: `{target}` or the branch kept moving while \
         the landing was validated, {MAX_LANDING_ATTEMPTS} times. `{target}` was not advanced; merge \
         again."
    ))
}

// WHY: origin's copy is judged by the transport's supersession proof, not by store visibility,
// because a dormant child keeps an old version visible on purpose.
async fn origin_integration(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
    reservation: &cairn_core::internal::orchestrator::BranchReservation,
    origin_read: OriginRead,
) -> Result<OriginIntegration, String> {
    let target = merge_context.target_branch.as_str();
    if origin_read == OriginRead::Recorded {
        if let Some(origin) = recorded_origin_target(store, target).await {
            log::debug!(
                "landing: the store's `{target}` is its recorded copy of origin's ({origin}); \
                 leasing on it without a fetch"
            );
            return Ok(OriginIntegration {
                origin,
                rewrites: false,
            });
        }
    }
    let taken = judge_origin_target(orch, store, merge_context, reservation).await?;
    match taken.judged {
        cairn_core_base::jj::OriginFastForward::Current { .. }
        | cairn_core_base::jj::OriginFastForward::Advanced { .. }
        | cairn_core_base::jj::OriginFastForward::Settled { .. } => Ok(OriginIntegration {
            origin: taken.origin,
            rewrites: false,
        }),
        cairn_core_base::jj::OriginFastForward::Superseded { .. }
        | cairn_core_base::jj::OriginFastForward::Diverged { .. } => Ok(OriginIntegration {
            origin: taken.origin,
            rewrites: true,
        }),
        cairn_core_base::jj::OriginFastForward::NoBookmark => Err(origin_target_refusal(
            merge_context,
            format!("the store has no `{target}`"),
        )),
    }
}

struct OriginIntegration {
    origin: String,
    rewrites: bool,
}

async fn rewrite_evidence(
    orch: &Orchestrator,
    store: &Store,
    merge_context: &LandingSubject,
) -> Result<Vec<cairn_core_base::jj::AcceptedAdvanceDrops>, String> {
    let (project, target) = (
        merge_context.project_id.as_str(),
        merge_context.target_branch.as_str(),
    );
    let refuse = |why: String| origin_target_refusal(merge_context, why);
    if target == merge_context.default_branch {
        return Err(refuse(format!(
            "origin's `{target}` is not an ancestor of the landing, and the project default is \
             never rewritten"
        )));
    }
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project)
        .await
        .map_err(|error| refuse(format!("the project's database is unavailable: {error}")))?;
    if cairn_core::internal::orchestrator::base_advance::preparation::live_branch_owner(
        &db, project, target,
    )
    .await
    .map_err(refuse)?
    .is_none()
    {
        return Err(refuse(format!(
            "origin's `{target}` is not an ancestor of the landing, and `{target}` has no live \
             owner, so nothing proves its rewrite is the store's own"
        )));
    }
    let claims =
        cairn_core::internal::orchestrator::base_advance::preparation::accepted_drop_claims(
            &db,
            project,
            &store.path,
            target,
        )
        .await
        .map_err(refuse)?;
    Ok(claims
        .into_iter()
        .map(
            |(head_after, dropped_commit_ids)| cairn_core_base::jj::AcceptedAdvanceDrops {
                head_after,
                dropped_commit_ids,
            },
        )
        .collect())
}

fn fast_forward_prospect(
    store: &Store,
    merge_context: &LandingSubject,
    prepared: &PreparedBranch,
) -> Result<ProspectiveMerge, String> {
    let (head, base) = (prepared.head_after.as_str(), prepared.base_commit.as_str());
    let descends =
        cairn_core_base::jj::revset_commit(&store.jj, &store.path, &format!("{base} & ::{head}"))
            .is_some();
    if !descends {
        return Err(format!(
            "Refusing to merge `{}`: its prepared head {head} does not descend from `{}` at \
             {base}, so it cannot land on it as a fast-forward. Nothing changed.",
            merge_context.source_branch, merge_context.target_branch
        ));
    }
    let patch = store.jj.run(
        &store.path,
        &[
            "diff",
            "--ignore-working-copy",
            "--git",
            "--from",
            base,
            "--to",
            head,
        ],
        "jj diff child landing",
    )?;
    Ok(ProspectiveMerge {
        source_tip: head.to_string(),
        target_tip: base.to_string(),
        commit_id: head.to_string(),
        operation: cairn_vcs::operation_indexing(&store.path, &[head, base])?,
        tree_hash: cairn_core_base::jj::sealed_tree_hash_via_git(&store.jj, &store.path, head)?,
        tree_entries: cairn_core_base::jj::tree_entries(&store.jj, &store.path, head)?,
        changed_files: cairn_core_base::jj::parse_git_diff(&patch),
    })
}

async fn validate(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    store: &Store,
    merge_context: &LandingSubject,
    job_id: &str,
    prospect: &ProspectiveMerge,
) -> Result<Option<bool>, String> {
    let _validate = super::merge_metrics::time(super::merge_metrics::Phase::Validate);
    let (head, tip) = (prospect.commit_id.clone(), prospect.target_tip.clone());
    // WHY: reads off the store lock are pinned to one operation, because an unpinned jj read
    // could merge a split operation log behind the writer.
    let jj = store
        .jj
        .pin_immutable_read(&store.path, &[head.as_str(), tip.as_str()])?;
    let path = store.path.clone();
    let (target, source) = (
        merge_context.target_branch.clone(),
        merge_context.source_branch.clone(),
    );
    tokio::task::spawn_blocking(move || {
        bind::validate_landing(&jj, &path, &head, &tip, &target, &source, &[])
    })
    .await
    .map_err(|error| format!("landing validation did not finish: {error}"))??;

    let repo_path = merge_context.repo_path.as_str();
    let preview_relevant = cairn_core::previews::relevance::for_landing(
        orch,
        &merge_context.project_id,
        Path::new(repo_path),
        &merge_context.default_branch,
        &prospect.target_tip,
        &prospect.commit_id,
    )
    .await;
    match cairn_checks::run::review_tree::verify_review_tree(
        orch,
        db.clone(),
        &merge_context.project_id,
        repo_path,
        Path::new(repo_path),
        &prospect.commit_id,
        &prospect.target_tip,
        &prospect.tree_hash,
        &prospect.tree_entries,
        &prospect.changed_files,
        job_id,
        cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
    )
    .await
    {
        cairn_checks::run::review_tree::ReviewTreeGateResult::Green => Ok(preview_relevant),
        cairn_checks::run::review_tree::ReviewTreeGateResult::CheckFailed { name, detail } => {
            Err(format!("Combined-tree check '{name}' failed: {detail}"))
        }
        cairn_checks::run::review_tree::ReviewTreeGateResult::InfrastructureFailure(error) => Err(
            format!("Combined-tree verification infrastructure failure: {error}. Retry the merge."),
        ),
        cairn_checks::run::review_tree::ReviewTreeGateResult::ConfigurationWarning {
            name,
            warning,
        } => Err(format!(
            "Combined-tree check '{name}' did not run. {warning}"
        )),
        cairn_checks::run::review_tree::ReviewTreeGateResult::Cancelled(detail) => Err(format!(
            "Combined-tree verification was cancelled ({detail}); retry the merge."
        )),
    }
}

#[allow(clippy::too_many_arguments)]
async fn land_if_unchanged(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    store: &Store,
    prepared: &PreparedBranch,
    prospect: &ProspectiveMerge,
    preview_relevant: Option<bool>,
    origin_target: Option<&OriginIntegration>,
    guard: JjStoreGuard,
    reservation: &BranchReservation,
    journal: &MergeAttemptJournal<'_>,
) -> Result<Attempt, String> {
    let (source, target) = (
        merge_context.source_branch.as_str(),
        merge_context.target_branch.as_str(),
    );
    reservation_covers(reservation, store, merge_context)?;
    if let Some(moved) = coordinate_moved(store, merge_context, prepared) {
        log::info!("landing: {moved}; preparing again");
        return Ok(Attempt::StoreMoved);
    }
    if !prepared_landing_holds(orch, merge_context, prepared, &guard).await? {
        return Ok(Attempt::StoreMoved);
    }
    admit_landing_writers(orch, &guard, reservation, merge_context)
        .await
        .map_err(|refusal| {
            format!("Refusing to merge `{source}` into `{target}`: {refusal}. Nothing changed.")
        })?;
    let (head, base) = (prepared.head_after.as_str(), prepared.base_commit.as_str());

    let Some(origin_target) = origin_target else {
        let db =
            cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
                .await
                .map_err(|error| error.to_string())?;
        let published = super::landing_record::begin_landing_publication(
            &db,
            journal,
            Publication {
                target_branch: target.to_string(),
                expected_old: base.to_string(),
                target_before: base.to_string(),
                landing_commit: head.to_string(),
                landing_tree: prospect.tree_hash.clone(),
                source_branch: source.to_string(),
                source_before: head.to_string(),
                source_after: head.to_string(),
                shape: PublicationShape::FastForward,
                merge_parent: None,
            },
            true,
            preview_relevant,
        )
        .await?;
        let moves = [(target, base, head)];
        guard.blocking_phase("land child on integration branch", || {
            advance_landing_bookmarks(store, &moves)
        })?;
        if let Err(error) =
            project_landing_heads(orch, &db, &merge_context.project_id, &[(target, head)]).await
        {
            log::warn!("landing: {error}");
        }
        if let Err(error) = repoint_landed_children(orch, merge_context, &guard).await {
            log::warn!("landing: {error}");
        }
        return Ok(Attempt::Landed(Box::new(Landed {
            commit: Some(head.to_string()),
            published: Some(published),
            notice: None,
        })));
    };

    let source_origin = guard.blocking_phase("read the recorded source on origin", || {
        cairn_core_base::jj::revset_commit_checked(
            &store.jj,
            &store.path,
            &format!("remote_bookmarks(exact:{source:?}, remote=exact:\"origin\")"),
        )
    })?;
    let remote_rewrite = if origin_target.rewrites {
        Some(rewrite_evidence(orch, store, merge_context).await?)
    } else {
        None
    };
    pin_landing(&merge_context.repo_path, journal.attempt_id, head)?;
    let publication = Publication {
        target_branch: target.to_string(),
        expected_old: origin_target.origin.clone(),
        target_before: base.to_string(),
        landing_commit: head.to_string(),
        landing_tree: prospect.tree_hash.clone(),
        source_branch: source.to_string(),
        source_before: head.to_string(),
        source_after: head.to_string(),
        shape: PublicationShape::FastForward,
        merge_parent: None,
    };
    publish_pinned(
        orch,
        store,
        merge_context,
        guard,
        reservation,
        journal,
        publication,
        preview_relevant,
        PublishRefs::SourceAndTarget {
            source_origin,
            remote_rewrite,
        },
        None,
    )
    .await
}
