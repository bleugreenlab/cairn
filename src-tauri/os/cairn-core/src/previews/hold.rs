//! The preview precondition shared by landing and its read-only readiness probe.
//! Only the host's database supplies evidence; branch output is never authority.

use std::path::Path;

use super::{capture::RouteCapture, store::PreviewRecord};
use crate::orchestrator::Orchestrator;

/// Judge trusted evidence against the exact UI tree that would land.
pub(crate) fn assess(
    required: bool,
    ui_tree: &str,
    preview: Option<&PreviewRecord>,
    captures: &[RouteCapture],
    waived: bool,
    cairn_unavailable: bool,
) -> Result<(), String> {
    if !required || waived || cairn_unavailable {
        return Ok(());
    }
    let refuse = |reason| {
        Err(format!(
        "Preview required: {reason}. Name the routes demonstrating this change and write cairn:~/preview."
    ))
    };
    let Some(preview) = preview else {
        return refuse("no live preview has existed");
    };
    // Captures from an earlier ready run do not mask the branch's own build
    // failing now.
    if preview.state == "failed" && preview.failure_attribution.as_deref() == Some("branch") {
        return refuse("the preview failed in the branch's own build or processes");
    }
    if preview.ready_at.is_none() {
        return refuse("the preview has not reached ready");
    }
    if preview.routes.is_empty() {
        return refuse("the preview has no named routes");
    }
    if preview.routes.iter().any(|route| {
        route.label.trim().is_empty()
            || !captures.iter().any(|capture| {
                capture.route_path == route.path
                    && capture.route_label == route.label
                    && capture.ui_tree_hash == ui_tree
                    && capture.commit_id.is_some()
                    && !capture.image_uri.is_empty()
            })
    }) {
        return refuse("every named route must be captured at the UI tree being landed");
    }
    Ok(())
}

/// Whether the trusted default branch's preview policy matches the diff
/// `base..candidate`. Configuration comes from the trusted default branch,
/// never the candidate's config.
async fn required(
    orch: &Orchestrator,
    project: &str,
    repo: &Path,
    default_branch: &str,
    base: &str,
    candidate: &str,
) -> Result<bool, String> {
    let trusted = crate::diff::live_branch_range(
        &orch.jj_binary_path,
        &orch.config_dir,
        repo,
        default_branch,
        default_branch,
    )
    .await?;
    let db = crate::execution::routing::owning_db_for_project(&orch.db, project)
        .await
        .map_err(|error| error.to_string())?;
    let config = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project,
    )
    .await?;
    let requirement = super::required::settings_at(&config.source(), repo, &trusted.tip)?;
    let objects = crate::storage::ObjectStore::new(repo, None)
        .map_err(|error| format!("read preview candidate: {error}"))?;
    let changed = crate::storage::range_changed_paths(&objects, base, candidate)?;
    Ok(requirement.matches(changed.iter().map(String::as_str)))
}

/// Validate a pinned, prepared source head on its prepared base, not the
/// moving source bookmark and not a landing's bound merge commit. `Ok` says
/// whether a preview was required of it at all, however the hold was then
/// released (evidence, a waiver, or a Cairn-unavailable release): the landing
/// journals it with the publication as the adoption denominator.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn validate(
    orch: &Orchestrator,
    project: &str,
    repo: &Path,
    branch: &str,
    default_branch: &str,
    base: &str,
    candidate: &str,
) -> Result<bool, String> {
    if !required(orch, project, repo, default_branch, base, candidate).await? {
        return Ok(false);
    }
    let ui_tree = {
        let objects = crate::storage::ObjectStore::new(repo, None)
            .map_err(|error| format!("read preview candidate: {error}"))?;
        super::select::ui_tree_hash(&objects, candidate)?
    };
    let db = &orch.db.local;
    let waived = super::waiver::current_tree_waiver(db, project, branch, &ui_tree)
        .await?
        .is_some();
    if waived {
        return Ok(true);
    }
    let preview = super::store::load(db, project, branch).await?;
    let unavailable = match preview.as_ref() {
        Some(record)
            if super::store::current_cairn_unavailable(db, record)
                .await?
                .is_some() =>
        {
            let objects = crate::storage::ObjectStore::new(repo, None)
                .map_err(|error| format!("read preview attempt: {error}"))?;
            record
                .commit_id
                .as_deref()
                .and_then(|commit| super::select::ui_tree_hash(&objects, commit).ok())
                .as_deref()
                == Some(ui_tree.as_str())
        }
        _ => false,
    };
    if unavailable {
        return Ok(true);
    }
    let captures = super::capture::list_captures(db, project, branch).await?;
    assess(true, &ui_tree, preview.as_ref(), &captures, false, false)?;
    Ok(true)
}

/// A dry run reads the source's current tree without preparing or moving it.
/// Landing revalidates the prospective combined tree after preparation. A
/// source behind its target is judged exactly when the target has not moved
/// the UI tree since the source's base: the landed UI tree is then the
/// source's, so its evidence, waiver or release is the landing's. Otherwise
/// the landed UI tree is not yet known, and a required preview holds.
pub(crate) async fn readiness(
    orch: &Orchestrator,
    project: &str,
    repo: &Path,
    branch: &str,
    target: &str,
    default_branch: &str,
) -> Result<(), String> {
    let range = crate::diff::live_branch_range(
        &orch.jj_binary_path,
        &orch.config_dir,
        repo,
        branch,
        target,
    )
    .await?;
    let required = validate(
        orch,
        project,
        repo,
        branch,
        default_branch,
        &range.base,
        &range.tip,
    )
    .await?;
    if !required || range.base == range.target_head {
        return Ok(());
    }
    let objects = crate::storage::ObjectStore::new(repo, None)
        .map_err(|error| format!("read preview candidate: {error}"))?;
    let ui_tree = |commit: &str| super::select::ui_tree_hash(&objects, commit);
    if ui_tree(&range.base)? != ui_tree(&range.target_head)? {
        return Err("Preview required: the target's UI changed since this branch's base; prepare this branch onto its current target before verifying the UI tree that would land".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::store::Route;
    use super::*;

    fn preview() -> PreviewRecord {
        PreviewRecord {
            id: "preview".into(),
            project_id: "project".into(),
            branch: "feature".into(),
            issue_id: None,
            job_id: None,
            commit_id: Some("head".into()),
            runner_kind: "shared".into(),
            runner_commit: None,
            backend_key: None,
            state: "ready".into(),
            failure_attribution: None,
            failure: None,
            routes: vec![Route {
                path: "/issue".into(),
                label: "Issue".into(),
            }],
            vite_port: None,
            runner_port: None,
            url: None,
            seed_built_at: None,
            started_at: 1,
            ready_at: Some(2),
            stopped_at: None,
            stop_reason: None,
            touched_at: 2,
        }
    }

    fn capture() -> RouteCapture {
        RouteCapture {
            route_path: "/issue".into(),
            route_label: "Issue".into(),
            image_uri: "cairn://p/project/1/images/1".into(),
            ui_tree_hash: "current".into(),
            commit_id: Some("head".into()),
            captured_at: 3,
        }
    }

    #[test]
    fn preview_hold_acceptance_matrix() {
        assert!(assess(true, "current", None, &[], false, false).is_err());
        let mut p = preview();
        let current = capture();
        let mut stale = current.clone();
        stale.ui_tree_hash = "stale".into();
        assert!(assess(true, "current", Some(&p), &[stale], false, false).is_err());
        let captures = std::slice::from_ref(&current);
        assert!(assess(true, "current", Some(&p), captures, false, false).is_ok());
        p.routes.clear();
        assert!(assess(true, "current", Some(&p), captures, false, false).is_err());
        assert!(assess(false, "current", None, &[], false, false).is_ok());
        p = preview();
        p.state = "failed".into();
        p.ready_at = None;
        p.failure_attribution = Some("branch".into());
        p.failure = Some("infrastructure failure: Cairn unavailable".into());
        assert!(assess(true, "current", Some(&p), &[], false, false).is_err());
        // Only the trusted event lookup, not the text above, supplies this bit.
        assert!(assess(true, "current", Some(&p), &[], false, true).is_ok());
        assert!(assess(true, "current", None, &[], true, false).is_ok());
        p = preview();
        p.routes.push(Route {
            path: "/second".into(),
            label: "Second".into(),
        });
        assert!(assess(
            true,
            "current",
            Some(&p),
            std::slice::from_ref(&current),
            false,
            false
        )
        .is_err());
        p.routes.pop();
        p.state = "stopped".into();
        assert!(assess(
            true,
            "current",
            Some(&p),
            std::slice::from_ref(&current),
            false,
            false
        )
        .is_ok());
        // A branch failure after a ready run holds despite its old captures.
        p.state = "failed".into();
        p.failure_attribution = Some("branch".into());
        assert!(assess(
            true,
            "current",
            Some(&p),
            std::slice::from_ref(&current),
            false,
            false
        )
        .is_err());
        p = preview();
        let mut commitless = current;
        commitless.commit_id = None;
        assert!(assess(true, "current", Some(&p), &[commitless], false, false).is_err());
    }

    /// The hold over a real non-colocated store: the trusted default-branch
    /// policy judges the branch's own diff, the store's commits are readable
    /// through the project repository, a waiver on the exact UI tree releases
    /// the hold while still reporting the preview as required, and readiness
    /// for a branch behind its target releases with it only while the target
    /// has not moved the UI tree.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn hold_reads_the_real_store_and_releases_only_on_the_tree_it_judged() {
        use crate::jj::tests::{git, git_stdout, init_project, jj_bin};
        let Some(bin) = jj_bin() else {
            eprintln!("skipping hold real-store test: jj not resolvable");
            return;
        };
        let repo = tempfile::TempDir::new().unwrap();
        init_project(repo.path());
        let commit = |path: &str, body: &str| {
            let file = repo.path().join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, body).unwrap();
            git(repo.path(), &["add", "-A"]);
            git(repo.path(), &["commit", "-q", "-m", path]);
        };
        let head = || git_stdout(repo.path(), &["rev-parse", "HEAD"]);
        commit("src/App.tsx", "export default 0;\n");
        git(repo.path(), &["branch", "no-config"]);
        commit(".cairn/config.yaml", "defaultBranch: main\n");
        git(repo.path(), &["branch", "without-previews"]);
        commit(".cairn/config.yaml", "previews: {}\n");
        let base = head();
        git(repo.path(), &["checkout", "-q", "-b", "agent/ui"]);
        commit("src/App.tsx", "export default 1;\n");
        let ui_tip = head();
        git(repo.path(), &["checkout", "-q", "main"]);
        git(repo.path(), &["checkout", "-q", "-b", "agent/backend"]);
        commit("src-tauri/lib.rs", "fn f() {}\n");
        let backend_tip = head();
        git(repo.path(), &["checkout", "-q", "main"]);

        let db = crate::storage::migrated_test_db("preview-hold-real-store.db").await;
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) \
             VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
            (repo.path().to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        let config = tempfile::tempdir().unwrap();
        let index =
            crate::storage::SearchIndex::open_or_create(config.path().join("search")).unwrap();
        let orch = Orchestrator::builder(
            std::sync::Arc::new(crate::db::DbState::new(
                std::sync::Arc::new(db),
                std::sync::Arc::new(index),
            )),
            std::sync::Arc::new(
                crate::services::testing::TestServicesBuilder::new()
                    .with_git(crate::services::RealGitClient)
                    .build(),
            ),
            config.path().to_path_buf(),
            crate::resource_support::testing::port(),
        )
        .jj_binary_path(bin)
        .build();
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = crate::jj::project_store_dir(&orch.config_dir, repo.path());
        crate::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
        let judge = |branch: &'static str, tip: String| {
            let (orch, repo, base) = (&orch, repo.path(), base.clone());
            async move { validate(orch, "proj-1", repo, branch, "main", &base, &tip).await }
        };

        for target in ["no-config", "without-previews"] {
            assert_eq!(
                validate(
                    &orch,
                    "proj-1",
                    repo.path(),
                    "agent/ui",
                    target,
                    &base,
                    &ui_tip
                )
                .await,
                Ok(false)
            );
            orch.db
                .local
                .execute(
                    "UPDATE projects SET default_branch = ?1 WHERE id = 'proj-1'",
                    (target,),
                )
                .await
                .unwrap();
            assert!(
                !super::super::required::for_branch(&orch, "proj-1", "agent/ui")
                    .await
                    .unwrap()
            );
        }
        orch.db
            .local
            .execute(
                "UPDATE projects SET default_branch = 'main' WHERE id = 'proj-1'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(judge("agent/backend", backend_tip).await, Ok(false));
        let held = judge("agent/ui", ui_tip.clone()).await.unwrap_err();
        assert!(held.starts_with("Preview required"), "{held}");

        let objects = crate::storage::ObjectStore::new(repo.path(), None).unwrap();
        let ui_tree = super::super::select::ui_tree_hash(&objects, &ui_tip).unwrap();
        let mut record = preview();
        record.project_id = "proj-1".into();
        record.branch = "agent/ui".into();
        record.commit_id = Some(ui_tip.clone());
        super::super::store::save(&orch.db.local, &record)
            .await
            .unwrap();
        let mut pass = super::super::capture::CapturePass {
            project_id: "proj-1".into(),
            branch: "agent/ui".into(),
            issue_id: None,
            commit_id: Some(ui_tip.clone()),
            ui_tree_hash: ui_tree.clone(),
            images: vec![(record.routes[0].clone(), "cairn://p/proj/1/images/1".into())],
            captured_at: 3,
        };
        super::super::capture::record_pass(&orch.db.local, &pass)
            .await
            .unwrap();
        assert_eq!(judge("agent/ui", ui_tip.clone()).await, Ok(true));
        record.commit_id = Some("unavailable-old-commit".into());
        super::super::store::save(&orch.db.local, &record)
            .await
            .unwrap();
        assert_eq!(judge("agent/ui", ui_tip.clone()).await, Ok(true));
        record.commit_id = Some(ui_tip.clone());
        super::super::store::save(&orch.db.local, &record)
            .await
            .unwrap();
        pass.ui_tree_hash = "stale".into();
        super::super::capture::record_pass(&orch.db.local, &pass)
            .await
            .unwrap();
        assert!(judge("agent/ui", ui_tip.clone()).await.is_err());

        record.state = "failed".into();
        record.failure_attribution = Some("branch".into());
        record.failure = Some("infrastructure failure: admission refused".into());
        super::super::store::save(&orch.db.local, &record)
            .await
            .unwrap();
        assert!(judge("agent/ui", ui_tip.clone()).await.is_err());
        record.failure_attribution = Some("cairn".into());
        super::super::store::save(&orch.db.local, &record)
            .await
            .unwrap();
        // A trusted failure must belong to this commit and current attempt.
        for (commit, at, released) in [
            (base.clone(), 4, false),
            (ui_tip.clone(), 0, false),
            (ui_tip.clone(), 4, true),
        ] {
            super::super::store::record_event(
                &orch.db.local,
                &super::super::store::PreviewEvent {
                    project_id: "proj-1".into(),
                    issue_id: None,
                    branch: "agent/ui".into(),
                    commit_id: Some(commit),
                    kind: super::super::store::EventKind::CairnUnavailable,
                    actor: None,
                    source: "resource",
                    detail: Some(serde_json::json!({"message":"shared main build failed"})),
                    at,
                },
            )
            .await
            .unwrap();
            assert_eq!(judge("agent/ui", ui_tip.clone()).await.is_ok(), released);
        }
        // Even a current outage event cannot upgrade a branch-owned failure.
        record.failure_attribution = Some("branch".into());
        super::super::store::save(&orch.db.local, &record)
            .await
            .unwrap();
        assert!(judge("agent/ui", ui_tip.clone()).await.is_err());
        orch.db
            .local
            .execute(
                "INSERT INTO preview_events (id, project_id, branch, kind, actor, source, detail, at)
                 VALUES ('w', 'proj-1', 'agent/ui', 'waived', 'operator', 'pr_card', ?1, 1)",
                (serde_json::json!({ "uiTreeHash": ui_tree }).to_string(),),
            )
            .await
            .unwrap();
        assert_eq!(judge("agent/ui", ui_tip.clone()).await, Ok(true));

        let ready = || readiness(&orch, "proj-1", repo.path(), "agent/ui", "main", "main");
        commit("src-tauri/main.rs", "fn main() {}\n");
        crate::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
        assert_eq!(ready().await, Ok(()), "main moved only the backend");
        commit("src/Other.tsx", "export default 2;\n");
        crate::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
        let behind = ready().await.unwrap_err();
        assert!(behind.contains("target's UI changed"), "{behind}");

        let creator = cairn_common::identity::PrincipalRef::Machine {
            device_id: "config-operator".into(),
        };
        let config_store = crate::config::project_config_store::ProjectConfigStore::initialize(
            &orch.config_dir,
            "proj-1",
            &creator,
        )
        .unwrap();
        let empty = config_store.snapshot().unwrap();
        config_store
            .transaction(
                empty.sha(),
                &creator,
                "Narrow preview policy",
                &[crate::config::project_config_store::StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: b"previews: { required: { impact: [] } }".to_vec(),
                }],
            )
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE projects SET config_source = 'workspace' WHERE id = 'proj-1'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(judge("agent/ui", ui_tip).await, Ok(false));
        assert!(
            !super::super::required::for_branch(&orch, "proj-1", "agent/ui")
                .await
                .unwrap()
        );
    }
}
