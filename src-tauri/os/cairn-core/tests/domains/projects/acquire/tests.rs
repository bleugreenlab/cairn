use cairn_core::projects::acquire::testing::{clone_with, fork_with};
use cairn_core::projects::acquire::{missing_git, CloneOutcome, ForkResult, CLONE_DEADLINE};
use cairn_core::projects::inspection::{self, GhRequest};
use cairn_core::projects::subprocess::{GhError, Outcome};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

fn git(dir: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args(["-c", "user.name=T", "-c", "user.email=t@example.invalid"])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

const LOGIN: [&str; 6] = ["api", "--hostname", "github.com", "user", "--jq", ".login"];

fn is_login(args: &[String]) -> bool {
    args == LOGIN
}

fn succeeded(body: &str) -> Outcome {
    Outcome::Succeeded(body.as_bytes().to_vec())
}

fn view(permission: &str) -> String {
    format!(
        r#"{{"isFork":false,"viewerPermission":"{permission}","parent":null,"defaultBranchRef":{{"name":"main"}}}}"#
    )
}

const FORKED: &str = r#"{"full_name":"me/repo-1","default_branch":"main","parent":{"full_name":"them/repo"},"owner":{"login":"me"}}"#;

fn scripted<'a>(
    calls: &'a Mutex<Vec<Vec<String>>>,
    answer: impl Fn(&[String]) -> Outcome + 'a,
) -> impl Fn(Vec<String>, Duration) -> std::future::Ready<Outcome> + 'a {
    move |args, _| {
        let outcome = answer(&args);
        calls.lock().unwrap().push(args);
        std::future::ready(outcome)
    }
}

#[tokio::test]
async fn fork_refuses_what_the_operator_can_push_to_or_cannot_check() {
    for (answer, expected) in [
        (succeeded(&view("WRITE")), "already push"),
        (succeeded(&view("ADMIN")), "already push"),
        (succeeded(&view("MAINTAIN")), "already push"),
        (succeeded(&view("FUTURE")), "could not read your permission"),
        (succeeded("not json"), "could not read your permission"),
        (Outcome::TimedOut, "could not confirm"),
        (
            Outcome::Failed {
                code: Some(4),
                stdout: vec![],
                stderr: b"gh auth login".to_vec(),
            },
            "signed out",
        ),
    ] {
        let calls = Mutex::new(Vec::new());
        let answer = Mutex::new(Some(answer));
        let run = scripted(&calls, |_| answer.lock().unwrap().take().unwrap());
        let error = fork_with("them/repo", "me", run, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.contains(expected), "{error}");
        assert_eq!(calls.lock().unwrap().len(), 1);
    }
    let calls = Mutex::new(Vec::new());
    let run = scripted(&calls, |_| panic!("invalid names are never looked up"));
    assert!(fork_with("-x/repo", "me", run, Duration::ZERO)
        .await
        .is_err());
}

#[tokio::test]
async fn fork_posts_once_and_waits_for_the_fork_to_answer() {
    let calls = Mutex::new(Vec::new());
    let probes = Mutex::new(0);
    let run = scripted(&calls, |args| match (args[0].as_str(), args[1].as_str()) {
        ("repo", "view") if args[2] == "github.com/them/repo" => succeeded(&view("READ")),
        ("api", _) if is_login(args) => succeeded("me\n"),
        ("api", _) => succeeded(FORKED),
        ("repo", "view") => {
            let mut probes = probes.lock().unwrap();
            *probes += 1;
            if *probes < 3 {
                Outcome::Failed {
                    code: Some(1),
                    stdout: vec![],
                    stderr: b"Could not resolve to a Repository".to_vec(),
                }
            } else {
                succeeded(r#"{"name":"repo-1"}"#)
            }
        }
        _ => panic!("unexpected gh {args:?}"),
    });
    let fork = fork_with("them/repo", "me", run, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        fork,
        ForkResult {
            full_name: "me/repo-1".into(),
            default_branch: "main".into(),
            parent_full_name: "them/repo".into(),
        }
    );
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls[1], LOGIN.map(String::from));
        assert_eq!(
            calls[2],
            [
                "api",
                "--hostname",
                "github.com",
                "--method",
                "POST",
                "repos/them/repo/forks"
            ]
            .map(String::from)
        );
        assert_eq!(
            calls.len(),
            6,
            "one view, one login, one POST, three probes"
        );
    }

    let calls = Mutex::new(Vec::new());
    let run = scripted(&calls, |args| match args[0].as_str() {
        "repo" => succeeded(&view("READ")),
        _ if is_login(args) => succeeded("me\n"),
        _ => succeeded(
            r#"{"full_name":"me/re po","default_branch":"main","parent":{"full_name":"them/repo"}}"#,
        ),
    });
    assert!(fork_with("them/repo", "me", run, Duration::ZERO)
        .await
        .is_err());
}

#[tokio::test]
async fn fork_goes_only_to_the_confirmed_account() {
    for (login, expected) in [
        (Some("someone-else\n"), "signed in as someone-else"),
        (None, "could not confirm which account"),
    ] {
        let calls = Mutex::new(Vec::new());
        let run = scripted(&calls, |args| match args[0].as_str() {
            "repo" => succeeded(&view("READ")),
            _ if is_login(args) => match login {
                Some(login) => succeeded(login),
                None => Outcome::TimedOut,
            },
            _ => panic!("nothing may be forked: {args:?}"),
        });
        let error = fork_with("them/repo", "me", run, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.contains(expected), "{error}");
        assert!(error.contains("Nothing was forked"), "{error}");
    }
    let calls = Mutex::new(Vec::new());
    let run = scripted(&calls, |args| match args[0].as_str() {
        "repo" => succeeded(&view("READ")),
        _ if is_login(args) => succeeded("me\n"),
        _ => succeeded(
            r#"{"full_name":"org/repo","default_branch":"main","parent":{"full_name":"them/repo"}}"#,
        ),
    });
    let error = fork_with("them/repo", "me", run, Duration::ZERO)
        .await
        .unwrap_err();
    assert!(error.contains("org/repo"), "{error}");
}

fn bare_remote(root: &Path) -> PathBuf {
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "-q", "-b", "main"]);
    std::fs::write(work.join("README"), "hello\n").unwrap();
    git(&work, &["add", "README"]);
    git(&work, &["commit", "-q", "-m", "initial"]);
    let bare = root.join("remote.git");
    git(
        root,
        &[
            "clone",
            "-q",
            "--bare",
            work.to_str().unwrap(),
            bare.to_str().unwrap(),
        ],
    );
    bare
}

fn cloning<'a>(
    calls: &'a Mutex<Vec<Vec<String>>>,
    bare: &'a Path,
    origin: &'a str,
) -> impl Fn(Vec<String>, Duration) -> std::future::Ready<Outcome> + 'a {
    scripted(calls, move |args| {
        assert_eq!(&args[..3], ["clone", "--no-recurse-submodules", "--"]);
        assert!(args[3].starts_with("https://github.com/"), "{args:?}");
        let into = Path::new(&args[4]);
        git(
            into.parent().unwrap(),
            &[
                "clone",
                "-q",
                bare.to_str().unwrap(),
                into.to_str().unwrap(),
            ],
        );
        git(into, &["remote", "set-url", "origin", origin]);
        succeeded("")
    })
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn cloning_without_git_names_git_and_where_to_get_it() {
    let probed = std::cell::Cell::new(false);
    let reason = missing_git(None, || {
        probed.set(true);
        true
    })
    .unwrap();
    assert!(reason.starts_with("Cloning needs Git"), "{reason}");
    assert!(reason.contains("https://git-scm.com/downloads"), "{reason}");
    assert!(!probed.get(), "nothing to probe when git does not resolve");

    assert_eq!(missing_git(Some("/opt/homebrew/bin/git"), || false), None);
    assert_eq!(missing_git(Some("/usr/bin/git"), || true), None);
    assert_eq!(
        missing_git(Some("/usr/bin/git"), || false).is_some(),
        cfg!(target_os = "macos")
    );
}

#[tokio::test]
async fn clone_lands_whole_or_not_at_all() {
    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let bare = bare_remote(&root);
    let parent = root.join("parent");
    std::fs::create_dir(&parent).unwrap();
    let calls = Mutex::new(Vec::new());
    let run = cloning(&calls, &bare, "https://github.com/me/repo");

    let target = parent.join("absent");
    let outcome = clone_with("me/repo", &target, &run, CLONE_DEADLINE)
        .await
        .unwrap();
    assert_eq!(
        outcome,
        CloneOutcome::Cloned {
            path: target.clone()
        }
    );
    assert_eq!(
        std::fs::read_to_string(target.join("README")).unwrap(),
        "hello\n"
    );
    let empty = parent.join("empty");
    std::fs::create_dir(&empty).unwrap();
    clone_with("me/repo", &empty, &run, CLONE_DEADLINE)
        .await
        .unwrap();
    assert!(empty.join("README").exists());
    assert_eq!(
        entries(&parent),
        ["absent", "empty"],
        "no staging folder remains"
    );

    let again = clone_with("me/repo", &target, &run, CLONE_DEADLINE)
        .await
        .unwrap();
    assert_eq!(
        again,
        CloneOutcome::AlreadyCloned {
            path: target.clone()
        }
    );
    let other = clone_with("them/other", &target, &run, CLONE_DEADLINE)
        .await
        .unwrap_err();
    assert!(other.contains("not empty"), "{other}");
    let occupied = parent.join("occupied");
    std::fs::create_dir(&occupied).unwrap();
    std::fs::write(occupied.join("keep"), "mine").unwrap();
    assert!(clone_with("me/repo", &occupied, &run, CLONE_DEADLINE)
        .await
        .is_err());
    assert_eq!(
        std::fs::read_to_string(occupied.join("keep")).unwrap(),
        "mine"
    );
    assert_eq!(calls.lock().unwrap().len(), 2, "refusals clone nothing");

    for outcome in [
        Outcome::TimedOut,
        Outcome::Failed {
            code: Some(128),
            stdout: vec![],
            stderr: b"fatal: early EOF".to_vec(),
        },
    ] {
        let outcome = Mutex::new(Some(outcome));
        let partial = |args: Vec<String>, _: Duration| {
            let into = Path::new(&args[4]);
            std::fs::create_dir_all(into.join(".git")).unwrap();
            std::fs::write(into.join("half"), "x").unwrap();
            std::future::ready(outcome.lock().unwrap().take().unwrap())
        };
        let failed = parent.join("failed");
        let error = clone_with("me/repo", &failed, partial, CLONE_DEADLINE)
            .await
            .unwrap_err();
        assert!(error.contains("Nothing was written"), "{error}");
        assert!(!failed.exists());
        assert_eq!(entries(&parent), ["absent", "empty", "occupied"]);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_hung_clone_is_killed_and_its_staging_removed() {
    let temp = tempfile::tempdir().unwrap();
    let parent = std::fs::canonicalize(temp.path()).unwrap();
    let hang = |args: Vec<String>, deadline: Duration| {
        let mut command = std::process::Command::new("sh");
        command.args([
            "-c",
            &format!(
                "mkdir -p '{0}/.git' && (while true; do date >> '{0}/.git/written'; sleep 0.05; done) & exec sleep 60",
                args[4]
            ),
        ]);
        cairn_core::projects::subprocess::testing::run_group_within(command, deadline)
    };
    let target = parent.join("slow");
    let started = std::time::Instant::now();
    let error = clone_with("me/repo", &target, hang, Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(error.contains("did not finish"), "{error}");
    assert!(entries(&parent).is_empty(), "{:?}", entries(&parent));
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(entries(&parent).is_empty(), "{:?}", entries(&parent));
}

#[test]
fn clone_outcomes_cross_the_wire_as_the_ui_names_them() {
    assert_eq!(
        serde_json::to_value(CloneOutcome::AlreadyCloned {
            path: "/p/r".into()
        })
        .unwrap(),
        serde_json::json!({"status": "AlreadyCloned", "path": "/p/r"})
    );
    assert_eq!(
        serde_json::to_value(CloneOutcome::Cloned {
            path: "/p/r".into()
        })
        .unwrap(),
        serde_json::json!({"status": "Cloned", "path": "/p/r"})
    );
    assert_eq!(
        serde_json::to_value(ForkResult {
            full_name: "me/r".into(),
            default_branch: "main".into(),
            parent_full_name: "them/r".into(),
        })
        .unwrap(),
        serde_json::json!({"fullName": "me/r", "defaultBranch": "main", "parentFullName": "them/r"})
    );
}

#[tokio::test]
async fn an_unknown_fork_outcome_is_not_reported_as_nothing_created() {
    for (answer, expected) in [
        (Outcome::TimedOut, "could not tell whether GitHub forked"),
        (
            Outcome::Failed {
                code: Some(1),
                stdout: vec![],
                stderr: b"gh: Resource not accessible by integration (HTTP 403)".to_vec(),
            },
            "Nothing was created",
        ),
        (
            Outcome::Failed {
                code: Some(1),
                stdout: vec![],
                stderr: b"gh: Server Error (HTTP 502)".to_vec(),
            },
            "could not tell whether GitHub forked",
        ),
    ] {
        let calls = Mutex::new(Vec::new());
        let answer = Mutex::new(Some(answer));
        let run = scripted(&calls, |args| match args[0].as_str() {
            "repo" => succeeded(&view("READ")),
            _ if is_login(args) => succeeded("me\n"),
            _ => answer.lock().unwrap().take().unwrap(),
        });
        let error = fork_with("them/repo", "me", run, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}

#[tokio::test]
async fn a_foreign_url_becomes_a_tracked_fork() {
    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let bare = bare_remote(&root);
    let calls = Mutex::new(Vec::new());
    let forking = scripted(&calls, |args| match args[0].as_str() {
        "repo" if args[2] == "github.com/them/repo" => succeeded(&view("READ")),
        "api" if is_login(args) => succeeded("me\n"),
        "api" => succeeded(FORKED),
        _ => succeeded(r#"{"name":"repo-1"}"#),
    });
    let fork = fork_with("them/repo", "me", forking, Duration::ZERO)
        .await
        .unwrap();

    let target = root.join("projects").join("repo");
    std::fs::create_dir(target.parent().unwrap()).unwrap();
    let origin = format!("git@github.com:{}.git", fork.full_name);
    let run = cloning(&calls, &bare, &origin);
    clone_with(&fork.full_name, &target, run, CLONE_DEADLINE)
        .await
        .unwrap();
    let offline = format!("url.{}/offline/.insteadOf", root.display());
    git(&target, &["config", &offline, "git@github.com:"]);

    let lookup = |request: GhRequest| {
        let body = match request {
            GhRequest::Repository(name) if name == "me/repo-1" => {
                r#"{"isFork":true,"viewerPermission":"ADMIN","parent":{"name":"repo","owner":{"login":"them"}},"defaultBranchRef":{"name":"main"}}"#
            }
            GhRequest::Repository(name) if name == "them/repo" => {
                r#"{"isFork":false,"viewerPermission":"READ","parent":null,"defaultBranchRef":{"name":"develop"}}"#
            }
            other => panic!("unexpected lookup {other:?}"),
        };
        std::future::ready(Ok::<_, GhError>(body.as_bytes().to_vec()))
    };
    let upstream = inspection::resolve_upstream_with(target.clone(), lookup).await;
    let db = cairn_core_base::storage::LocalDb::open_migrated_for_test(root.join("cairn.db"))
        .await
        .unwrap();
    struct Clock;
    impl cairn_core_base::services::Clock for Clock {
        fn now(&self) -> i64 {
            1
        }
        fn now_u64(&self) -> u64 {
            1
        }
    }
    let project = cairn_core::projects::crud::create(
        &db,
        &Clock,
        cairn_core::models::CreateProject {
            upstream,
            id: None,
            name: "Repo".into(),
            key: "repo".into(),
            repo_path: target.to_string_lossy().into_owned(),
            config_source: cairn_core::models::CreateProjectConfigSource::InTree,
        },
        None,
        None,
        "test-device",
    )
    .await
    .unwrap();
    assert_eq!(project.upstream_full_name.as_deref(), Some("them/repo"));
    assert_eq!(project.upstream_default_branch.as_deref(), Some("develop"));
    assert_eq!(
        git(&target, &["config", "--get", "remote.upstream.url"]),
        "git@github.com:them/repo.git"
    );
}
