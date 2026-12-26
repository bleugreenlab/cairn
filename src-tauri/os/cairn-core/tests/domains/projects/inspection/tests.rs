use cairn_core::models::ProjectUpstream;
use cairn_core::projects::inspection::*;
use cairn_core::projects::subprocess::GhError;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

fn git_fixture(root: &Path, args: &[&str]) -> Vec<u8> {
    let result = Command::new("git")
        .args([
            "--no-optional-locks",
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
        ])
        .args(args)
        .current_dir(root)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    result.stdout
}

fn eligible(facts: &RepoInspection) -> bool {
    facts.has_tracked_cairn_dir
        && facts.is_fork == Some(false)
        && facts.has_write_permission == Some(true)
}

#[test]
fn github_identity_is_explicit_and_closed() {
    for origin in [
        "git@github.com:owner/repo.git",
        "https://github.com/owner/repo",
        "ssh://git@github.com/owner/repo.git",
    ] {
        assert_eq!(
            github_identity(origin).as_deref(),
            Some("github.com/owner/repo")
        );
    }
    for origin in [
        "",
        "owner/repo",
        "https://gitlab.com/owner/repo",
        "https://github.com.evil/owner/repo",
        "https://github.com/owner/repo?x=1",
        "git@github.com:owner/repo/extra",
        "git@github.com:-owner/--exec=evil",
        "https://user@github.com/owner/repo",
        "file:///owner/repo",
        "https://github.com/owner/%72epo",
    ] {
        assert!(github_identity(origin).is_none(), "{origin}");
    }
}

#[test]
fn metadata_defaults_need_each_positive_fact() {
    for tracked in [false, true] {
        for (response, expected_fork, expected_write) in [
            (
                Some(r#"{"isFork":false,"viewerPermission":"WRITE"}"#),
                Some(false),
                Some(true),
            ),
            (
                Some(r#"{"isFork":false,"viewerPermission":"ADMIN"}"#),
                Some(false),
                Some(true),
            ),
            (
                Some(
                    r#"{"isFork":true,"viewerPermission":"WRITE","parent":{"name":"repo","owner":{"login":"up"}}}"#,
                ),
                Some(true),
                Some(true),
            ),
            (
                Some(r#"{"isFork":true,"viewerPermission":"WRITE"}"#),
                None,
                Some(true),
            ),
            (
                Some(
                    r#"{"isFork":true,"viewerPermission":"WRITE","parent":{"name":"--exec=x","owner":{"login":"up"}}}"#,
                ),
                None,
                Some(true),
            ),
            (
                Some(r#"{"isFork":false,"viewerPermission":"READ"}"#),
                Some(false),
                Some(false),
            ),
            (
                Some(r#"{"isFork":false,"viewerPermission":"MAINTAIN"}"#),
                Some(false),
                Some(true),
            ),
            (
                Some(r#"{"isFork":false,"viewerPermission":"TRIAGE"}"#),
                Some(false),
                Some(false),
            ),
            (
                Some(r#"{"isFork":false,"viewerPermission":"FUTURE"}"#),
                Some(false),
                None,
            ),
            (Some(r#"{"isFork":false}"#), None, None),
            (Some("not json"), None, None),
            (None, None, None),
        ] {
            let mut facts = RepoInspection {
                has_tracked_cairn_dir: tracked,
                ..Default::default()
            };
            apply_metadata(&mut facts, response.map(|s| s.as_bytes().to_vec()));
            assert_eq!(facts.is_fork, expected_fork);
            assert_eq!(facts.has_write_permission, expected_write);
            assert_eq!(
                eligible(&facts),
                tracked && expected_fork == Some(false) && expected_write == Some(true)
            );
        }
    }
}

#[tokio::test]
async fn inspection_uses_head_and_selected_boundary_without_mutation() {
    let temp = tempfile::tempdir().unwrap();
    let unreadable_git = temp.path().join("invalid-git");
    std::fs::create_dir_all(unreadable_git.join(".git")).unwrap();
    let facts = inspect_with_lookup(unreadable_git, |_| async {
        panic!("failed local inspection must not consult GitHub")
    })
    .await;
    assert!(facts.is_git_repo);
    assert!(!facts.has_tracked_cairn_dir && !eligible(&facts));

    let root = temp.path().join("repo");
    std::fs::create_dir(&root).unwrap();
    git_fixture(&root, &["init", "-b", "main"]);
    git_fixture(
        &root,
        &[
            "config",
            "remote.origin.url",
            "git@github.com:owner/repo.git",
        ],
    );
    std::fs::create_dir(root.join(".cairn")).unwrap();
    std::fs::write(root.join(".cairn/config.yaml"), "# local\n").unwrap();
    let unborn = inspect_with_lookup(root.clone(), |_| async {
        panic!("unborn HEAD cannot establish eligibility")
    })
    .await;
    assert!(unborn.is_git_repo && unborn.has_cairn_dir);
    assert!(!unborn.has_tracked_cairn_dir && !eligible(&unborn));
    git_fixture(&root, &["commit", "--allow-empty", "-m", "initial"]);
    for state in ["untracked", "ignored", "staged", "tracked"] {
        match state {
            "ignored" => std::fs::write(root.join(".git/info/exclude"), ".cairn/\n").unwrap(),
            "staged" => {
                git_fixture(&root, &["add", "-f", ".cairn/config.yaml"]);
            }
            "tracked" => {
                git_fixture(&root, &["commit", "-m", "configuration"]);
            }
            _ => {}
        }
        let before_head = git_fixture(&root, &["rev-parse", "HEAD"]);
        let before_index = std::fs::read(root.join(".git/index")).ok();
        let before_file = std::fs::read(root.join(".cairn/config.yaml")).unwrap();
        let before_status = git_fixture(&root, &["status", "--porcelain=v1", "--ignored"]);
        let facts = inspect_with_lookup(root.clone(), |request| async move {
            assert_eq!(request, GhRequest::Repository("owner/repo".into()));
            Ok(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
        })
        .await;
        assert!(facts.is_git_repo && facts.has_cairn_dir);
        assert_eq!(facts.has_tracked_cairn_dir, state == "tracked", "{state}");
        assert_eq!(eligible(&facts), state == "tracked");
        let unavailable =
            inspect_with_lookup(root.clone(), |_| async { Err(GhError::TimedOut) }).await;
        assert_eq!(unavailable.has_tracked_cairn_dir, state == "tracked");
        assert!(unavailable.has_cairn_dir && !eligible(&unavailable));
        assert_eq!(git_fixture(&root, &["rev-parse", "HEAD"]), before_head);
        assert_eq!(std::fs::read(root.join(".git/index")).ok(), before_index);
        assert_eq!(
            std::fs::read(root.join(".cairn/config.yaml")).unwrap(),
            before_file
        );
        assert_eq!(
            git_fixture(&root, &["status", "--porcelain=v1", "--ignored"]),
            before_status
        );
    }

    let nested = root.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let facts = inspect_with_lookup(nested, |_| async { panic!("must not inherit origin") }).await;
    assert!(!facts.is_git_repo && !facts.has_tracked_cairn_dir);
    let worktree = temp.path().join("worktree");
    git_fixture(
        &root,
        &["worktree", "add", "-b", "other", worktree.to_str().unwrap()],
    );
    assert!(worktree.join(".git").is_file());
    let facts = inspect_with_lookup(worktree, |_| async { Err(GhError::TimedOut) }).await;
    assert!(facts.is_git_repo && facts.has_tracked_cairn_dir);
    git_fixture(&root, &["config", "--unset", "remote.origin.url"]);
    let facts = inspect_with_lookup(root, |_| async { panic!("no origin") }).await;
    assert!(facts.has_tracked_cairn_dir && !eligible(&facts));
}

fn eligible_parent(root: &Path) {
    std::fs::create_dir_all(root.join(".cairn")).unwrap();
    std::fs::write(root.join(".cairn/config.yaml"), "# parent\n").unwrap();
    git_fixture(root, &["init", "-b", "main"]);
    git_fixture(
        root,
        &[
            "config",
            "remote.origin.url",
            "git@github.com:owner/repo.git",
        ],
    );
    git_fixture(root, &["add", ".cairn"]);
    git_fixture(root, &["commit", "-m", "configuration"]);
}

async fn assert_unowned(folder: PathBuf, case: &str) {
    let facts = inspect_with_lookup(folder, |_| async {
        panic!("unproven ownership must not consult GitHub")
    })
    .await;
    assert!(!facts.has_tracked_cairn_dir, "{case}");
    assert_eq!(facts.is_fork, None, "{case}");
    assert_eq!(facts.has_write_permission, None, "{case}");
}

#[tokio::test]
async fn forged_git_markers_do_not_inherit_another_repository() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("parent");
    eligible_parent(&parent);
    let parent_git = std::fs::canonicalize(parent.join(".git")).unwrap();
    let linked = temp.path().join("linked");
    git_fixture(
        &parent,
        &["worktree", "add", "-b", "linked", linked.to_str().unwrap()],
    );
    let linked_admin = std::fs::canonicalize(parent_git.join("worktrees/linked")).unwrap();

    let forged = |name: &str| {
        let folder = parent.join(name);
        std::fs::create_dir(&folder).unwrap();
        folder
    };
    #[cfg(unix)]
    {
        let folder = forged("symlink");
        std::os::unix::fs::symlink(&parent_git, folder.join(".git")).unwrap();
        let top = git_fixture(&folder, &["rev-parse", "--show-toplevel"]);
        assert_eq!(
            std::fs::canonicalize(String::from_utf8(top).unwrap().trim()).unwrap(),
            std::fs::canonicalize(&folder).unwrap()
        );
        assert_unowned(folder, "symlinked .git").await;
    }
    let folder = forged("gitfile");
    std::fs::write(
        folder.join(".git"),
        format!("gitdir: {}\n", parent_git.display()),
    )
    .unwrap();
    assert_unowned(folder, "gitfile naming the parent git dir").await;

    let folder = forged("borrowed-worktree");
    std::fs::write(
        folder.join(".git"),
        format!("gitdir: {}\n", linked_admin.display()),
    )
    .unwrap();
    assert_unowned(folder, "gitfile naming another worktree's admin dir").await;

    let folder = forged("commondir");
    let admin = folder.join(".git");
    std::fs::create_dir_all(admin.join("refs")).unwrap();
    std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::write(
        admin.join("commondir"),
        format!("{}\n", parent_git.display()),
    )
    .unwrap();
    assert_unowned(folder, ".git directory sharing the parent common dir").await;

    let folder = forged("in-folder-admin");
    let admin = folder.join("admin");
    std::fs::create_dir_all(admin.join("refs")).unwrap();
    std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::write(
        admin.join("commondir"),
        format!("{}\n", parent_git.display()),
    )
    .unwrap();
    std::fs::write(
        admin.join("gitdir"),
        format!("{}\n", folder.join(".git").display()),
    )
    .unwrap();
    std::fs::write(folder.join(".git"), "gitdir: admin\n").unwrap();
    assert_unowned(folder, "in-folder worktree admin outside the common dir").await;

    #[cfg(unix)]
    {
        let folder = forged("new-workdir");
        let admin = folder.join(".git");
        std::fs::create_dir(&admin).unwrap();
        for entry in ["refs", "objects", "config"] {
            std::os::unix::fs::symlink(parent_git.join(entry), admin.join(entry)).unwrap();
        }
        std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        assert_unowned(folder, "admin entries symlinked into the parent").await;
    }

    let facts = inspect_with_lookup(linked, |_| async {
        Ok(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
    })
    .await;
    assert!(eligible(&facts));
    let facts = inspect_with_lookup(parent, |_| async {
        Ok(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
    })
    .await;
    assert!(eligible(&facts));
}

#[tokio::test]
async fn submodule_is_owned_and_bare_repository_is_not() {
    let temp = tempfile::tempdir().unwrap();
    let upstream = temp.path().join("upstream");
    eligible_parent(&upstream);
    let superproject = temp.path().join("superproject");
    std::fs::create_dir(&superproject).unwrap();
    git_fixture(&superproject, &["init", "-b", "main"]);
    git_fixture(
        &superproject,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            upstream.to_str().unwrap(),
            "sub",
        ],
    );
    let submodule = superproject.join("sub");
    assert!(submodule.join(".git").is_file());
    let facts = inspect_with_lookup(submodule, |request| async move {
        panic!("unexpected lookup {request:?}")
    })
    .await;
    assert!(facts.is_git_repo && facts.has_tracked_cairn_dir);

    let forged = superproject.join("forged");
    std::fs::create_dir(&forged).unwrap();
    let modules = std::fs::canonicalize(superproject.join(".git/modules/sub")).unwrap();
    std::fs::write(
        forged.join(".git"),
        format!("gitdir: {}\n", modules.display()),
    )
    .unwrap();
    assert_unowned(forged, "gitfile naming another submodule's git dir").await;

    let bare = temp.path().join("bare.git");
    git_fixture(
        temp.path(),
        &[
            "clone",
            "--bare",
            upstream.to_str().unwrap(),
            bare.to_str().unwrap(),
        ],
    );
    git_fixture(
        &bare,
        &[
            "config",
            "remote.origin.url",
            "git@github.com:owner/repo.git",
        ],
    );
    let facts = inspect_with_lookup(bare, |_| async { panic!("bare is not a checkout") }).await;
    assert!(!facts.is_git_repo && !facts.has_tracked_cairn_dir && !eligible(&facts));
}

fn view(fork: bool, permission: &str, parent: Option<&str>, branch: &str) -> Vec<u8> {
    let parent = parent.map_or("null".to_owned(), |parent| {
        let (owner, name) = parent.split_once('/').unwrap();
        format!(r#"{{"name":"{name}","owner":{{"login":"{owner}"}}}}"#)
    });
    format!(
            r#"{{"owner":{{"login":"x"}},"isFork":{fork},"viewerPermission":"{permission}","parent":{parent},"defaultBranchRef":{{"name":"{branch}"}}}}"#
        )
        .into_bytes()
}

fn checkout(root: &Path, origin: &str) {
    std::fs::create_dir_all(root).unwrap();
    git_fixture(root, &["init", "-b", "main"]);
    git_fixture(root, &["config", "remote.origin.url", origin]);
    git_fixture(root, &["commit", "--allow-empty", "-m", "initial"]);
}

fn answering(
    answers: Vec<(GhRequest, Result<Vec<u8>, GhError>)>,
    calls: &std::sync::atomic::AtomicUsize,
) -> impl Fn(GhRequest) -> std::future::Ready<Result<Vec<u8>, GhError>> + '_ {
    move |request| {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let answer = answers
            .iter()
            .find(|(asked, _)| asked == &request)
            .map(|(_, answer)| answer.clone())
            .unwrap_or_else(|| panic!("unexpected lookup {request:?}"));
        std::future::ready(answer)
    }
}

fn repository(name: &str) -> GhRequest {
    GhRequest::Repository(name.into())
}

#[tokio::test]
async fn fork_facts_resolve_the_parent_as_upstream() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap().join("fork");
    checkout(&root, "git@github.com:me/repo.git");
    let parent_view = (
        repository("up/repo"),
        Ok(view(false, "READ", None, "trunk")),
    );
    let expected = Some(ProjectUpstream {
        full_name: "up/repo".into(),
        default_branch: "trunk".into(),
    });
    let calls = AtomicUsize::new(0);

    let fork = (
        repository("me/repo"),
        Ok(view(true, "ADMIN", Some("up/repo"), "main")),
    );
    let lookup = answering(vec![fork.clone(), parent_view.clone()], &calls);
    let facts = inspect_with_lookup(root.clone(), &lookup).await;
    assert_eq!(facts.github_repository.as_deref(), Some("me/repo"));
    assert_eq!(facts.default_branch.as_deref(), Some("main"));
    assert_eq!(facts.upstream_remote, Some(UpstreamRemote::Absent));
    assert_eq!(upstream_of(facts), expected);

    let foreign = (
        repository("me/repo"),
        Ok(view(true, "READ", Some("up/repo"), "main")),
    );
    let lookup = answering(vec![foreign, parent_view.clone()], &calls);
    assert_eq!(resolve_upstream_with(root.clone(), &lookup).await, expected);

    git_fixture(
        &root,
        &[
            "remote",
            "add",
            "upstream",
            "https://github.com/UP/repo.git",
        ],
    );
    let lookup = answering(vec![fork.clone(), parent_view.clone()], &calls);
    let facts = inspect_with_lookup(root.clone(), &lookup).await;
    assert_eq!(facts.upstream_remote, Some(UpstreamRemote::Matches));
    assert_eq!(upstream_of(facts), expected);

    git_fixture(
        &root,
        &[
            "remote",
            "set-url",
            "upstream",
            "git@github.com:other/repo.git",
        ],
    );
    let facts = inspect_with_lookup(root.clone(), &lookup).await;
    assert_eq!(facts.upstream_remote, Some(UpstreamRemote::Conflicts));
    assert_eq!(upstream_of(facts), None);
    git_fixture(&root, &["remote", "remove", "upstream"]);

    for permission in ["WRITE", "READ"] {
        calls.store(0, Ordering::SeqCst);
        let plain = (
            repository("me/repo"),
            Ok(view(false, permission, None, "main")),
        );
        let lookup = answering(vec![plain], &calls);
        assert_eq!(resolve_upstream_with(root.clone(), &lookup).await, None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    calls.store(0, Ordering::SeqCst);
    let forged = (
        repository("me/repo"),
        Ok(view(true, "ADMIN", Some("-up/repo"), "main")),
    );
    let lookup = answering(vec![forged], &calls);
    let facts = inspect_with_lookup(root.clone(), &lookup).await;
    assert_eq!(facts.is_fork, None);
    assert_eq!(upstream_of(facts), None);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    for failure in [GhError::TimedOut, GhError::SignedOut, GhError::NotFound] {
        let lookup = answering(
            vec![fork.clone(), (repository("up/repo"), Err(failure))],
            &calls,
        );
        let facts = inspect_with_lookup(root.clone(), &lookup).await;
        assert_eq!(facts.is_fork, Some(true));
        assert_eq!(upstream_of(facts), None);
    }
    let lookup = answering(
        vec![(repository("me/repo"), Err(GhError::Unavailable))],
        &calls,
    );
    assert_eq!(resolve_upstream_with(root, &lookup).await, None);
}

#[tokio::test]
async fn a_hanging_lookup_delays_resolution_by_at_most_the_deadline() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("fork");
    checkout(&root, "https://github.com/me/repo");
    let started = std::time::Instant::now();
    let resolved =
        resolve_upstream_with(root, |_| std::future::pending::<Result<Vec<u8>, GhError>>()).await;
    assert_eq!(resolved, None);
    assert!(started.elapsed() < DEADLINE + Duration::from_secs(1));
}

#[test]
fn inspections_cross_the_wire_as_the_ui_names_them() {
    use serde_json::json;
    let folder = RepoInspection {
        is_git_repo: true,
        is_fork: Some(true),
        github_repository: Some("me/r".into()),
        fork_parent: Some("up/r".into()),
        upstream: Some(ProjectUpstream {
            full_name: "up/r".into(),
            default_branch: "main".into(),
        }),
        upstream_remote: Some(UpstreamRemote::Conflicts),
        ..Default::default()
    };
    let folder = serde_json::to_value(folder).unwrap();
    assert_eq!(folder["githubRepository"], "me/r");
    assert_eq!(folder["forkParent"], "up/r");
    assert_eq!(
        folder["upstream"],
        json!({"fullName": "up/r", "defaultBranch": "main"})
    );
    assert_eq!(folder["upstreamRemote"], "conflicts");
    for (problem, expected) in [
        (UrlProblem::SignedOut, json!({"kind": "signedOut"})),
        (UrlProblem::InvalidUrl, json!({"kind": "invalidUrl"})),
        (
            UrlProblem::Failed("x".into()),
            json!({"kind": "failed", "detail": "x"}),
        ),
    ] {
        assert_eq!(serde_json::to_value(problem).unwrap(), expected);
    }
    let url = serde_json::to_value(UrlInspection {
        full_name: Some("me/r".into()),
        has_tracked_cairn_dir: Some(false),
        viewer_login: Some("me".into()),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(url["fullName"], "me/r");
    assert_eq!(url["hasTrackedCairnDir"], false);
    assert_eq!(url["viewerLogin"], "me");
}

#[test]
fn typed_repositories_parse_to_one_full_name() {
    for input in [
        "owner/repo",
        " owner/repo ",
        "https://github.com/owner/repo",
        "https://github.com/owner/repo/",
        "https://github.com/owner/repo.git",
        "git@github.com:owner/repo.git",
        "ssh://git@github.com/owner/repo",
    ] {
        assert_eq!(
            repository_full_name(input).as_deref(),
            Some("owner/repo"),
            "{input}"
        );
    }
    for input in [
        "",
        "owner",
        "owner/repo/extra",
        "-owner/repo",
        "owner/--upload-pack=x",
        "https://gitlab.com/owner/repo",
        "https://github.com/owner/repo?tab=1",
        "https://github.com/owner/repo//",
        "../owner/repo",
    ] {
        assert_eq!(repository_full_name(input), None, "{input}");
    }
}

#[tokio::test]
async fn url_inspection_reports_what_adding_would_do() {
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let contents = |name: &str| GhRequest::CairnContents(name.into());

    let lookup = answering(
        vec![
            (
                repository("me/repo"),
                Ok(view(false, "WRITE", None, "main")),
            ),
            (
                contents("me/repo"),
                Ok(br#"[{"name":"config.yaml"}]"#.to_vec()),
            ),
        ],
        &calls,
    );
    let facts = inspect_url_with_lookup("https://github.com/me/repo", &lookup).await;
    assert_eq!(facts.full_name.as_deref(), Some("me/repo"));
    assert_eq!(facts.is_fork, Some(false));
    assert_eq!(facts.has_write_permission, Some(true));
    assert_eq!(facts.has_tracked_cairn_dir, Some(true));
    assert_eq!(facts.default_branch.as_deref(), Some("main"));
    assert_eq!((facts.viewer_login, facts.problem), (None, None));

    let lookup = answering(
        vec![
            (
                repository("them/repo"),
                Ok(view(true, "READ", Some("up/repo"), "dev")),
            ),
            (contents("them/repo"), Err(GhError::NotFound)),
            (GhRequest::ViewerLogin, Ok(b"me\n".to_vec())),
        ],
        &calls,
    );
    let facts = inspect_url_with_lookup("them/repo", &lookup).await;
    assert_eq!(facts.is_fork, Some(true));
    assert_eq!(facts.parent.as_deref(), Some("up/repo"));
    assert_eq!(facts.has_write_permission, Some(false));
    assert_eq!(facts.has_tracked_cairn_dir, Some(false));
    assert_eq!(facts.viewer_login.as_deref(), Some("me"));

    let lookup = answering(
        vec![
            (
                repository("them/repo"),
                Ok(view(false, "READ", None, "main")),
            ),
            (contents("them/repo"), Err(GhError::TimedOut)),
            (GhRequest::ViewerLogin, Err(GhError::TimedOut)),
        ],
        &calls,
    );
    let facts = inspect_url_with_lookup("them/repo", &lookup).await;
    assert_eq!(
        (facts.has_tracked_cairn_dir, facts.viewer_login),
        (None, None)
    );

    for (failure, problem) in [
        (GhError::SignedOut, UrlProblem::SignedOut),
        (GhError::Unavailable, UrlProblem::Unavailable),
        (GhError::NotFound, UrlProblem::NotFound),
    ] {
        let lookup = answering(vec![(repository("me/repo"), Err(failure))], &calls);
        let facts = inspect_url_with_lookup("me/repo", &lookup).await;
        assert_eq!(facts.problem, Some(problem));
        assert_eq!((facts.is_fork, facts.has_write_permission), (None, None));
    }

    let facts =
        inspect_url_with_lookup("not a url", |_| async { panic!("invalid input looked up") }).await;
    assert_eq!(facts.problem, Some(UrlProblem::InvalidUrl));
}
