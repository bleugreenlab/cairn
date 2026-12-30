#![cfg(all(unix, feature = "test-utils"))]

use std::path::{Path, PathBuf};
use std::process::Command;

use cairn_common::git_command::{git, GitCommand};

struct Fixture {
    root: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        for dir in ["home", "marks", "repo"] {
            std::fs::create_dir(root.path().join(dir)).unwrap();
        }
        let fixture = Self { root };
        fixture.plain(&["init", "-q", "-b", "main"]);
        std::fs::write(
            fixture.repo().join(".gitattributes"),
            "*.txt filter=evil diff=evil merge=evil\n",
        )
        .unwrap();
        for (branch, text) in [("main", "one\n"), ("side", "side\n")] {
            fixture.plain(&["checkout", "-q", "-B", branch]);
            std::fs::write(fixture.repo().join("a.txt"), text).unwrap();
            fixture.plain(&["add", "."]);
            fixture.plain(&["commit", "-qm", branch]);
        }
        fixture.plain(&["checkout", "-q", "main"]);
        std::fs::write(fixture.repo().join("a.txt"), "main\n").unwrap();
        fixture.plain(&["commit", "-qam", "main two"]);
        fixture
    }

    fn repo(&self) -> PathBuf {
        self.root.path().join("repo")
    }

    fn environment(&self) -> Vec<(&'static str, String)> {
        let home = self.root.path().join("home").display().to_string();
        vec![
            ("XDG_CONFIG_HOME", format!("{home}/.config")),
            ("HOME", home),
            ("GIT_CONFIG_NOSYSTEM", "1".into()),
            ("GIT_TERMINAL_PROMPT", "0".into()),
            ("GIT_AUTHOR_NAME", "a".into()),
            ("GIT_AUTHOR_EMAIL", "a@example.invalid".into()),
            ("GIT_COMMITTER_NAME", "a".into()),
            ("GIT_COMMITTER_EMAIL", "a@example.invalid".into()),
        ]
    }

    fn plain_in(&self, dir: &Path, args: &[&str]) {
        let output = Command::new("git")
            .args(args)
            .current_dir(dir)
            .envs(self.environment())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn plain(&self, args: &[&str]) {
        self.plain_in(&self.repo(), args);
    }

    fn guarded(&self, dedicated: bool, args: &[&str]) -> GitCommand {
        let mut command = git();
        command
            .on_dedicated_host(dedicated)
            .args(args)
            .current_dir(self.repo())
            .envs(self.environment());
        command
    }

    fn marker(&self, name: &str, then: &str) -> String {
        use std::os::unix::fs::PermissionsExt;
        let path = self.root.path().join(format!("{name}.sh"));
        let mark = self.root.path().join("marks").join(name);
        std::fs::write(
            &path,
            format!("#!/bin/sh\ntouch '{}'\n{then}\n", mark.display()),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path.display().to_string()
    }

    fn marks(&self) -> Vec<String> {
        let mut marks = Vec::new();
        for entry in std::fs::read_dir(self.root.path().join("marks")).unwrap() {
            let entry = entry.unwrap();
            marks.push(entry.file_name().to_string_lossy().into_owned());
            std::fs::remove_file(entry.path()).unwrap();
        }
        marks
    }

    fn assert_refused(&self, key: &str, args: &[&str]) {
        self.marks();
        let error = self.guarded(true, args).output().unwrap_err().to_string();
        assert!(
            error
                .to_ascii_lowercase()
                .contains(&key.to_ascii_lowercase()),
            "{key}: {error}"
        );
        assert_eq!(self.marks(), Vec::<String>::new(), "{key} {args:?}");
    }
}

const CHECKOUT: &[&str] = &["checkout", "-f", "side"];
const DIFF: &[&str] = &["diff", "--ext-diff", "main", "side"];
const MERGE: &[&str] = &["merge", "--no-edit", "side"];
const COMMIT: &[&str] = &["commit", "--allow-empty", "-m", "x"];
const FETCH: &[&str] = &["fetch", "o"];

#[test]
fn each_program_setting_runs_in_ordinary_mode_and_is_refused_by_name_on_a_dedicated_host() {
    let ssh = &[("remote.o.url", "ssh://git@127.0.0.1:1/x")][..];
    let sign = &[("commit.gpgSign", "true")][..];
    let sign_ssh = &[
        ("commit.gpgSign", "true"),
        ("gpg.format", "ssh"),
        ("user.signingKey", "/x"),
    ][..];
    let sign_ssh_no_key = &[("commit.gpgSign", "true"), ("gpg.format", "ssh")][..];
    let git_protocol = &[("remote.o.url", "git://127.0.0.1:1/x")][..];
    let local = &[("remote.o.url", ".")][..];
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [&'a str]);
    let cases: &[Case] = &[
        ("filter.evil.smudge", &[], CHECKOUT),
        ("filter.evil.process", &[], CHECKOUT),
        ("filter.evil.clean", &[], &["add", "-A"]),
        ("diff.evil.command", &[], DIFF),
        ("diff.evil.textconv", &[], DIFF),
        ("diff.external", &[], DIFF),
        ("merge.evil.driver", &[], MERGE),
        ("core.sshCommand", ssh, FETCH),
        ("core.gitProxy", git_protocol, FETCH),
        ("remote.o.uploadpack", local, FETCH),
        ("remote.o.receivepack", local, &["push", "o", "main:x"]),
        ("gpg.program", sign, COMMIT),
        ("gpg.ssh.program", sign_ssh, COMMIT),
        ("gpg.ssh.defaultKeyCommand", sign_ssh_no_key, COMMIT),
        ("core.editor", &[], &["commit", "--allow-empty"]),
        ("sequence.editor", &[], &["rebase", "-i", "--root"]),
    ];
    for (key, also, args) in cases {
        let fixture = Fixture::new();
        for (name, value) in *also {
            fixture.plain(&["config", name, value]);
        }
        let filters = matches!(*key, "filter.evil.smudge" | "filter.evil.clean");
        let program = fixture.marker("program", if filters { "cat" } else { "exit 1" });
        fixture.plain(&["config", key, &program]);
        std::fs::write(fixture.repo().join("b.txt"), "new\n").unwrap();
        fixture.assert_refused(key, args);
        fixture
            .guarded(false, args)
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        assert_eq!(
            fixture.marks(),
            ["program"],
            "{key} did not run in ordinary mode"
        );
    }
}

#[test]
fn settings_from_an_include_or_a_worktree_file_are_refused_too() {
    let fixture = Fixture::new();
    let included = fixture.root.path().join("included");
    std::fs::write(
        &included,
        format!(
            "[filter \"evil\"]\n smudge = {}\n",
            fixture.marker("included", "cat")
        ),
    )
    .unwrap();
    fixture.plain(&["config", "include.path", included.to_str().unwrap()]);
    fixture.assert_refused("filter.evil.smudge", CHECKOUT);

    let fixture = Fixture::new();
    fixture.plain(&["config", "extensions.worktreeConfig", "true"]);
    fixture.plain(&[
        "config",
        "--worktree",
        "filter.evil.smudge",
        &fixture.marker("worktree", "cat"),
    ]);
    fixture.assert_refused("filter.evil.smudge", CHECKOUT);
}

#[test]
fn an_include_that_is_missing_or_shared_is_refused_even_when_nested() {
    use std::os::unix::fs::PermissionsExt;
    let write = |path: &Path, text: &str| std::fs::write(path, text).unwrap();
    for named in ["absolute", "relative", "home", "nested"] {
        let fixture = Fixture::new();
        let target = fixture.root.path().join(if named == "home" {
            "home/included"
        } else {
            "included"
        });
        match named {
            "relative" => fixture.plain(&["config", "include.path", "../../included"]),
            "home" => fixture.plain(&["config", "include.path", "~/included"]),
            "nested" => {
                let outer = fixture.root.path().join("outer");
                write(&outer, "[include]\n path = included\n");
                fixture.plain(&["config", "include.path", outer.to_str().unwrap()]);
            }
            _ => fixture.plain(&["config", "include.path", target.to_str().unwrap()]),
        }
        fixture.assert_refused("does not exist", &["status"]);
        write(&target, "");
        let allowed = fixture.guarded(true, &["status"]).output();
        assert!(allowed.is_ok(), "{named}: {allowed:?}");
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o666)).unwrap();
        fixture.assert_refused("every account", &["status"]);
    }
}

#[test]
fn a_program_that_starts_git_itself_gets_the_same_check_and_pins() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = Fixture::new();
    let stand_in = fixture.root.path().join("gh");
    std::fs::write(&stand_in, "#!/bin/sh\ngit status --porcelain\n").unwrap();
    std::fs::set_permissions(&stand_in, std::fs::Permissions::from_mode(0o755)).unwrap();
    let gh = |dedicated| {
        let mut command = GitCommand::starting_git_inside(Command::new(&stand_in));
        command
            .on_dedicated_host(dedicated)
            .args(["pr", "create"])
            .current_dir(fixture.repo())
            .envs(fixture.environment());
        command.output()
    };
    fixture.plain(&[
        "config",
        "core.fsmonitor",
        &fixture.marker("fsmonitor", "exit 1"),
    ]);
    fixture.marks();
    assert!(gh(false).unwrap().status.success());
    assert_eq!(fixture.marks(), ["fsmonitor"]);
    assert!(gh(true).unwrap().status.success());
    assert_eq!(fixture.marks(), Vec::<String>::new());
    fixture.plain(&[
        "config",
        "filter.evil.clean",
        &fixture.marker("clean", "cat"),
    ]);
    let error = gh(true).unwrap_err().to_string();
    assert!(error.contains("filter.evil.clean"), "{error}");
    assert_eq!(fixture.marks(), Vec::<String>::new());
}

#[test]
fn an_unknown_setting_is_refused_by_name() {
    let fixture = Fixture::new();
    fixture.plain(&["config", "invented.setting", "1"]);
    fixture.assert_refused("invented.setting", &["status"]);
}

#[test]
fn the_same_value_in_the_global_config_is_allowed_and_another_value_is_not() {
    let fixture = Fixture::new();
    let program = fixture.marker("program", "cat");
    fixture.plain(&["config", "filter.evil.smudge", &program]);
    fixture.plain(&["config", "--global", "filter.evil.smudge", "other"]);
    fixture.assert_refused("filter.evil.smudge", CHECKOUT);
    fixture.plain(&["config", "--global", "filter.evil.smudge", &program]);
    let output = fixture.guarded(true, CHECKOUT).output().unwrap();
    assert!(output.status.success());
    assert_eq!(fixture.marks(), ["program"]);
}

fn plant_hook(repository: &Path, name: &str, program: &str) {
    let hooks = repository.join("hooks");
    std::fs::create_dir_all(&hooks).unwrap();
    std::fs::copy(program, hooks.join(name)).unwrap();
}

#[test]
fn hooks_and_fsmonitor_run_in_ordinary_mode_only() {
    let fixture = Fixture::new();
    plant_hook(
        &fixture.repo().join(".git"),
        "post-checkout",
        &fixture.marker("hook", "exit 0"),
    );
    fixture.plain(&[
        "config",
        "core.fsmonitor",
        &fixture.marker("fsmonitor", "exit 1"),
    ]);
    let output = fixture.guarded(true, CHECKOUT).output().unwrap();
    assert!(output.status.success());
    assert_eq!(fixture.marks(), Vec::<String>::new());

    let output = fixture
        .guarded(false, &["checkout", "-f", "main"])
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    assert!(output.status.success());
    let mut marks = fixture.marks();
    marks.sort();
    assert_eq!(marks, ["fsmonitor", "hook"]);
}

#[test]
fn a_local_or_helper_remote_is_refused_after_git_rewrites_its_address() {
    for rewrite in [None, Some("insteadOf"), Some("pushInsteadOf")] {
        let fixture = Fixture::new();
        let bare = fixture.root.path().join("bare.git");
        fixture.plain_in(
            fixture.root.path(),
            &["init", "-q", "--bare", "-b", "main", bare.to_str().unwrap()],
        );
        plant_hook(&bare, "pre-receive", &fixture.marker("receiver", "exit 0"));
        let address = bare.display().to_string();
        match rewrite {
            None => fixture.plain(&["config", "remote.o.url", &address]),
            Some(kind) => {
                fixture.plain(&["config", "remote.o.url", "https://example.invalid/x"]);
                fixture.plain(&[
                    "config",
                    &format!("url.{address}.{kind}"),
                    "https://example.invalid/x",
                ]);
            }
        }
        let push = &["push", "o", "main:x"];
        let output = fixture.guarded(true, push).output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("'file' not allowed"));
        assert_eq!(fixture.marks(), Vec::<String>::new());
        assert!(fixture
            .guarded(false, push)
            .output()
            .unwrap()
            .status
            .success());
        assert_eq!(fixture.marks(), ["receiver"]);
    }

    let fixture = Fixture::new();
    let helper = format!("ext::{}", fixture.marker("helper", "exit 1"));
    fixture.plain(&["config", "remote.o.url", &helper]);
    fixture.plain(&["config", "protocol.ext.allow", "always"]);
    assert!(!fixture
        .guarded(true, FETCH)
        .output()
        .unwrap()
        .status
        .success());
    assert_eq!(fixture.marks(), Vec::<String>::new());
}

#[test]
fn a_repository_another_account_can_write_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = Fixture::new();
    assert!(fixture.guarded(true, &["status"]).output().is_ok());
    std::fs::set_permissions(
        fixture.repo().join(".git/config"),
        std::fs::Permissions::from_mode(0o666),
    )
    .unwrap();
    fixture.assert_refused("every account", &["status"]);
}

#[test]
fn a_repository_with_checked_out_submodules_is_refused() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(fixture.repo().join(".git/modules/child")).unwrap();
    fixture.assert_refused("submodules", &["status"]);
}

#[test]
fn programs_named_by_inherited_variables_run_only_in_ordinary_mode() {
    const NAME: &str = "programs_named_by_inherited_variables_run_only_in_ordinary_mode";
    if let Some(repo) = std::env::var_os("CAIRN_TEST_INHERITED_REPO") {
        let dedicated = std::env::var_os("CAIRN_TEST_INHERITED_DEDICATED").is_some();
        let mut command = git();
        command
            .on_dedicated_host(dedicated)
            .args(["diff", "main", "side"])
            .current_dir(repo);
        assert!(command.output().is_ok());
        return;
    }
    let fixture = Fixture::new();
    let program = fixture.marker("inherited", "exit 0");
    for dedicated in [false, true] {
        let mut child = Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", NAME])
            .envs(fixture.environment())
            .env("GIT_EXTERNAL_DIFF", &program)
            .env("CAIRN_TEST_INHERITED_REPO", fixture.repo());
        if dedicated {
            child.env("CAIRN_TEST_INHERITED_DEDICATED", "1");
        }
        let output = child.output().unwrap();
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        assert!(
            output.status.success() && text.contains("1 passed"),
            "{text}"
        );
        assert_eq!(fixture.marks().is_empty(), dedicated, "{text}");
    }
}

const REMOTE: &str = "https://127.0.0.1:1/x";

fn with_a_committed_pointer() -> Fixture {
    let fixture = Fixture::new();
    fixture.plain(&["config", "remote.o.url", REMOTE]);
    let pointer = format!(
        "version https://git-lfs.github.com/spec/v1\noid sha256:{:064}\nsize 12\n",
        1
    );
    std::fs::write(fixture.repo().join("big.bin"), pointer).unwrap();
    fixture.plain(&["add", "big.bin"]);
    fixture.plain(&["commit", "-qm", "pointer"]);
    fixture
}

#[test]
fn a_push_that_would_publish_an_lfs_pointer_is_refused_without_any_lfs_file_here() {
    let fixture = with_a_committed_pointer();
    assert!(!fixture.repo().join(".git/lfs").exists());
    fixture.plain(&["tag", "-a", "v1", "-m", "v1"]);
    for push in [
        &["push", "o", "main:x"][..],
        &["push", "o", "+HEAD:refs/heads/x"],
        &["push", "--force", REMOTE, "main:x"],
        &["push", "-o", "ci.skip", "o", "main"],
        &["push", "o", "side:side", "refs/tags/v1:refs/tags/v1"],
        &["-c", "push.default=current", "push", "o"],
        &["push", "--all", "o"],
        &["push", "o", "refs/heads/*:refs/heads/*"],
    ] {
        fixture.assert_refused("big.bin", push);
    }
}

#[test]
fn a_push_that_adds_no_lfs_pointer_still_runs() {
    let runs = |fixture: &Fixture, push: &[&str]| {
        let output = fixture.guarded(true, push).output();
        assert!(output.is_ok(), "{push:?}: {output:?}");
    };
    let fixture = with_a_committed_pointer();
    std::fs::create_dir_all(fixture.repo().join(".git/lfs/objects/ab")).unwrap();
    runs(&fixture, &["push", "o", "side"]);
    runs(&fixture, &["push", "o", ":x"]);

    let head = fixture.guarded(true, &["rev-parse", "HEAD"]).output();
    let held = String::from_utf8(head.unwrap().stdout).unwrap();
    fixture.plain(&["commit", "--allow-empty", "-qm", "after"]);
    for leased in ["x", "unrelated"] {
        let lease = format!("--force-with-lease=refs/heads/{leased}:{}", held.trim());
        fixture.assert_refused("big.bin", &["push", &lease, REMOTE, "main:x"]);
    }

    fixture.plain(&["update-ref", "refs/remotes/o/main", held.trim()]);
    fixture.assert_refused("could not ask", &["push", "o", "main:x"]);
}

// WHY: a dedicated host refuses a repository on disk, so this answers for the two servers.
fn push_with_two_servers(fixture: &Fixture, push: &[&str]) -> (Result<(), String>, Vec<String>) {
    use cairn_common::git_command::ReadyCommand;
    let mut asked = Vec::new();
    let mut command = fixture.guarded(true, push);
    let result = command
        .ready_with(&mut |check| {
            let address = check
                .get_args()
                .last()
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            if !check.get_args().any(|arg| arg == "ls-remote") {
                return check.output();
            }
            let server = address.strip_prefix("https://server.invalid/").unwrap();
            asked.push(server.to_owned());
            Command::new("git")
                .args(["ls-remote", "--heads", "--tags"])
                .arg(fixture.root.path().join(server))
                .output()
        })
        .map(|_| ())
        .map_err(|error| error.to_string());
    (result, asked)
}

#[test]
fn only_what_the_push_destination_itself_holds_is_left_out() {
    let fixture = with_a_committed_pointer();
    for server in ["full", "empty"] {
        let path = fixture.root.path().join(server);
        fixture.plain_in(
            fixture.root.path(),
            &["init", "-q", "--bare", "-b", "main", path.to_str().unwrap()],
        );
    }
    let full = fixture.root.path().join("full");
    fixture.plain(&["push", "-q", full.to_str().unwrap(), "main"]);
    fixture.plain(&["update-ref", "refs/remotes/o/main", "main"]);
    fixture.plain(&["commit", "--allow-empty", "-qm", "after"]);
    let address = |server: &str| format!("https://server.invalid/{server}");
    let by_name = &["push", "o", "main:x"][..];
    let check = |push: &[&str], allowed: bool, expected: &[&str]| {
        let (result, asked) = push_with_two_servers(&fixture, push);
        assert_eq!(asked, expected, "{push:?}");
        match result {
            Ok(()) => assert!(allowed, "{push:?} was allowed"),
            Err(error) => assert!(!allowed && error.contains("big.bin"), "{push:?}: {error}"),
        }
    };

    fixture.plain(&["config", "remote.o.url", &address("full")]);
    check(by_name, true, &["full"]);
    check(&["push", &address("full"), "main:x"], true, &["full"]);
    check(&["push", &address("empty"), "main:x"], false, &["empty"]);
    let one_off = |server: &str| format!("remote.one-off.url={}", address(server));
    let push_one_off = |server: &str, allowed: bool, expected: &[&str]| {
        let push = ["-c", &one_off(server), "push", "one-off", "main:x"];
        check(&push, allowed, expected);
    };
    push_one_off("full", true, &["full"]);
    push_one_off("empty", false, &["empty"]);

    fixture.plain(&["config", "remote.o.pushurl", &address("empty")]);
    check(by_name, false, &["empty"]);
    fixture.plain(&["config", "--add", "remote.o.pushurl", &address("full")]);
    check(by_name, false, &[]);
    fixture.plain(&["config", "--unset-all", "remote.o.pushurl"]);

    let rewrite = format!("url.{}.pushInsteadOf", address("empty"));
    fixture.plain(&["config", &rewrite, &address("full")]);
    check(by_name, false, &["empty"]);
    check(&["push", &address("full"), "main:x"], false, &[]);
    push_one_off("full", false, &[]);
    fixture.plain(&["config", "--unset-all", &rewrite]);
    let rewrite = format!("url.{}.insteadOf", address("empty"));
    fixture.plain(&["config", &rewrite, &address("full")]);
    check(by_name, false, &["empty"]);
}

#[test]
fn whoever_bounds_a_command_runs_every_git_process_its_checks_start() {
    use cairn_common::git_command::ReadyCommand;
    let fixture = with_a_committed_pointer();
    let mut started = Vec::new();
    let mut push = fixture.guarded(true, &["push", "o", "main:x"]);
    let refused = push.ready_with(&mut |check| {
        started.push(check.get_args().next().unwrap().to_owned());
        check.output()
    });
    assert!(refused.unwrap_err().to_string().contains("big.bin"));
    assert_eq!(
        started,
        [
            "config",
            "rev-parse",
            "remote",
            "ls-remote",
            "rev-list",
            "cat-file"
        ]
    );

    let mut status = fixture.guarded(true, &["status"]);
    let stopped = status.ready_with(&mut |_| Err(std::io::Error::other("stopped")));
    assert_eq!(stopped.unwrap_err().to_string(), "stopped");
    let mut ordinary = fixture.guarded(false, &["push", "o", "main:x"]);
    assert!(ordinary.ready_with(&mut |_| unreachable!()).is_ok());
}

#[test]
fn a_trusted_settings_file_another_account_can_write_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let mode = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    let fixture = Fixture::new();
    let home = fixture.root.path().join("home");
    let program = fixture.marker("program", "cat");
    fixture.plain(&["config", "filter.evil.smudge", &program]);
    fixture.plain(&["config", "--global", "filter.evil.smudge", &program]);
    let global = home.join(".gitconfig");
    mode(&global, 0o666);
    fixture.assert_refused("every account", CHECKOUT);
    let mut outside = fixture.guarded(true, &["check-ref-format", "refs/heads/x"]);
    outside.current_dir(&home);
    assert!(outside
        .output()
        .unwrap_err()
        .to_string()
        .contains("every account"));
    mode(&global, 0o644);
    assert!(fixture.guarded(true, &["status"]).output().is_ok());

    for key in ["include.path", "includeIf.gitdir:/nowhere/.path"] {
        let fixture = Fixture::new();
        let included = fixture.root.path().join("home/included");
        fixture.plain(&["config", "--global", key, "included"]);
        fixture.assert_refused("does not exist", &["status"]);
        std::fs::write(&included, "").unwrap();
        let allowed = fixture.guarded(true, &["status"]).output();
        assert!(allowed.is_ok(), "{key}: {allowed:?}");
        mode(&included, 0o666);
        fixture.assert_refused("every account", &["status"]);
    }

    let fixture = Fixture::new();
    let folder = fixture.root.path().join("home/.config/git");
    std::fs::create_dir_all(&folder).unwrap();
    assert!(fixture.guarded(true, &["status"]).output().is_ok());
    mode(&folder, 0o777);
    fixture.assert_refused("every account", &["status"]);
    mode(&folder, 0o755);
    std::fs::write(folder.join("config"), "").unwrap();
    mode(&folder.join("config"), 0o666);
    fixture.assert_refused("every account", &["status"]);
}

#[test]
fn commands_outside_a_repository_and_from_inside_a_bare_one_still_run() {
    let fixture = Fixture::new();
    let mut outside = fixture.guarded(true, &["check-ref-format", "refs/heads/x"]);
    outside.current_dir(fixture.root.path().join("home"));
    assert!(outside.output().unwrap().status.success());

    let bare = fixture.root.path().join("bare.git");
    let mut init = fixture.guarded(
        true,
        &["init", "-q", "--bare", "-b", "main", bare.to_str().unwrap()],
    );
    assert!(init.output().unwrap().status.success());
    let mut inside = fixture.guarded(true, &["rev-parse", "--is-bare-repository"]);
    assert!(inside.current_dir(&bare).output().unwrap().status.success());
    let mut named = git();
    named
        .on_dedicated_host(true)
        .envs(fixture.environment())
        .arg("--git-dir")
        .arg(&bare)
        .args(["for-each-ref"]);
    assert!(named.output().unwrap().status.success());
}
