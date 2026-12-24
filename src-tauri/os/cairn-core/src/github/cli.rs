use std::path::Path;
use std::process::Command;

// WHY: upstream calls run on the host's `gh` login: the GitHub App has no
// installation on a third party's repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpstreamRepo {
    full_name: String,
}

impl UpstreamRepo {
    pub(crate) fn new(full_name: &str) -> Result<Self, String> {
        // WHY: GitHub CLI API paths interpret placeholders, so names must not contain them.
        let owner_ok = |part: &str| {
            !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        };
        let name_ok = |part: &str| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        };
        match full_name.split_once('/') {
            Some((owner, name)) if owner_ok(owner) && name_ok(name) => Ok(Self {
                full_name: full_name.to_string(),
            }),
            _ => Err(format!(
                "`{full_name}` is not an `owner/name` GitHub repository, so `gh` was not run"
            )),
        }
    }

    pub(crate) fn pr_read(&self, number: i64) -> Command {
        let mut command = self.read_command();
        command.args(["api", &format!("repos/{}/pulls/{number}", self.full_name)]);
        command
    }

    pub(crate) fn pr_reviews(&self, number: i64) -> Command {
        self.paginated(&format!("pulls/{number}/reviews"))
    }

    pub(crate) fn pr_review_comments(&self, number: i64) -> Command {
        self.paginated(&format!("pulls/{number}/comments"))
    }

    pub(crate) fn issue_comments(&self, number: i64) -> Command {
        self.paginated(&format!("issues/{number}/comments"))
    }

    pub(crate) fn operator_login(&self) -> Command {
        let mut command = self.read_command();
        command.args(["api", "user", "--jq", ".login"]);
        command
    }

    pub(crate) fn full_name(&self) -> &str {
        &self.full_name
    }

    pub(crate) fn operator_account(&self) -> Command {
        let mut command = self.read_command();
        command.args(["api", "user", "--jq", "{id: .id, login: .login}"]);
        command
    }

    pub(crate) fn pulls_for_head(&self, owner: &str, branch: &str) -> Command {
        let mut command = self.read_command();
        command.args([
            "api",
            "--method",
            "GET",
            &format!("repos/{}/pulls", self.full_name),
            "-f",
            &format!("head={owner}:{branch}"),
            "-f",
            "state=all",
            "-f",
            "per_page=100",
        ]);
        command
    }

    pub(crate) fn pr_create(
        &self,
        base: &str,
        owner: &str,
        branch: &str,
        title: &str,
        body_file: &std::path::Path,
        draft: bool,
    ) -> Command {
        let mut command = self.read_command();
        command.env("GH_REPO", &self.full_name).args([
            "pr",
            "create",
            "--repo",
            &self.full_name,
            "--base",
            base,
            "--head",
            &format!("{owner}:{branch}"),
            "--title",
            title,
            "--body-file",
        ]);
        command.arg(body_file);
        if draft {
            command.arg("--draft");
        }
        command
    }

    pub(crate) fn comment_read(
        &self,
        number: i64,
        reply: &cairn_common::requests::ReplyTarget,
    ) -> Command {
        use cairn_common::requests::ReplyKind;
        let id = reply.id;
        let path = match reply.kind {
            ReplyKind::ReviewComment => format!("pulls/comments/{id}"),
            ReplyKind::IssueComment => format!("issues/comments/{id}"),
            ReplyKind::Review => format!("pulls/{number}/reviews/{id}"),
        };
        let mut command = self.read_command();
        command.args(["api", &format!("repos/{}/{path}", self.full_name)]);
        command
    }

    pub(crate) fn reply_post(
        &self,
        number: i64,
        thread_root: Option<i64>,
        input: &std::path::Path,
    ) -> Command {
        let path = match thread_root {
            Some(root) => format!("pulls/{number}/comments/{root}/replies"),
            None => format!("issues/{number}/comments"),
        };
        self.write_api("POST", &path, input)
    }

    pub(crate) fn pr_edit(&self, number: i64, input: &std::path::Path) -> Command {
        self.write_api("PATCH", &format!("pulls/{number}"), input)
    }

    fn write_api(&self, method: &str, path: &str, input: &std::path::Path) -> Command {
        let mut command = self.read_command();
        command.args([
            "api",
            "--method",
            method,
            &format!("repos/{}/{path}", self.full_name),
            "--input",
        ]);
        command.arg(input);
        command
    }

    fn paginated(&self, path: &str) -> Command {
        let mut command = self.read_command();
        command.args([
            "api",
            "--paginate",
            &format!("repos/{}/{path}?per_page=100", self.full_name),
        ]);
        command
    }

    fn read_command(&self) -> Command {
        #[cfg(any(test, feature = "test-utils"))]
        let mut command = testing::pr_read_double(&self.full_name)
            .map(Command::new)
            .unwrap_or_else(crate::env::gh);
        #[cfg(not(any(test, feature = "test-utils")))]
        let mut command = crate::env::gh();
        command
            .env("GH_PROMPT_DISABLED", "1")
            .env("GH_NO_UPDATE_NOTIFIER", "1");
        command
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginRepo {
    owner: String,
    name: String,
}

impl OriginRepo {
    pub fn of_checkout(checkout: &Path) -> Result<Self, String> {
        let resolved =
            super::credentials::get_owner_repo(&checkout.to_string_lossy()).map_err(|error| {
                format!(
                    "could not name origin's GitHub repository from `{}` ({error}), so `gh` was \
                     not run",
                    checkout.display()
                )
            })?;
        Self::new(resolved.0, resolved.1)
    }

    fn new(owner: String, name: String) -> Result<Self, String> {
        let valid = |part: &str| !part.is_empty() && !part.contains(['/', ':', ' ']);
        if valid(&owner) && valid(&name) {
            Ok(Self { owner, name })
        } else {
            Err(format!(
                "origin names no usable GitHub repository (`{owner}/{name}`), so `gh` was not run"
            ))
        }
    }

    pub(crate) fn full_name(&self) -> String {
        format!("{}/{}", self.owner, self.name)
    }

    pub(crate) fn head(&self, branch: &str) -> String {
        format!("{}:{branch}", self.owner)
    }

    pub(crate) fn gh(&self, checkout: &Path) -> Command {
        #[cfg(any(test, feature = "test-utils"))]
        let mut command = testing::origin_double(checkout)
            .map(Command::new)
            .unwrap_or_else(crate::env::gh);
        #[cfg(not(any(test, feature = "test-utils")))]
        let mut command = crate::env::gh();
        command
            .current_dir(checkout)
            .env("GH_REPO", self.full_name())
            .env("GH_PROMPT_DISABLED", "1")
            .env("GH_NO_UPDATE_NOTIFIER", "1");
        command
    }

    pub fn pr_create(
        &self,
        checkout: &Path,
        title: &str,
        body: &str,
        base: Option<&str>,
        branch: &str,
    ) -> Command {
        let mut command = self.gh(checkout);
        command.args(["pr", "create", "--title", title, "--body", body]);
        if let Some(base) = base {
            command.args(["--base", base]);
        }
        command.args(["--head", &self.head(branch)]);
        command
    }

    pub fn pr_view_for_head(&self, checkout: &Path, branch: &str) -> Command {
        let mut command = self.gh(checkout);
        command.args(["pr", "view", branch, "--json", "number,url,state"]);
        command
    }

    pub fn pr_edit_prose(&self, checkout: &Path, number: i64, title: &str, body: &str) -> Command {
        let mut command = self.gh(checkout);
        command.args([
            "pr",
            "edit",
            &number.to_string(),
            "--title",
            title,
            "--body",
            body,
        ]);
        command
    }

    pub fn pr_edit_base(&self, checkout: &Path, number: i64, base: &str) -> Command {
        let mut command = self.gh(checkout);
        command.args(["pr", "edit", &number.to_string(), "--base", base]);
        command
    }

    pub fn pr_list_for_head(&self, checkout: &Path, branch: &str) -> Command {
        let mut command = self.gh(checkout);
        command.args([
            "pr",
            "list",
            "--head",
            branch,
            "--state",
            "all",
            "--json",
            "number,url,state",
            "--limit",
            "10",
        ]);
        command
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::{LazyLock, Mutex};

    static ORIGIN_DOUBLES: LazyLock<Mutex<HashMap<PathBuf, PathBuf>>> =
        LazyLock::new(Default::default);

    pub struct OriginDouble(PathBuf);

    impl Drop for OriginDouble {
        fn drop(&mut self) {
            ORIGIN_DOUBLES.lock().unwrap().remove(&self.0);
        }
    }

    pub fn serve_origin(checkout: &std::path::Path, program: PathBuf) -> OriginDouble {
        ORIGIN_DOUBLES
            .lock()
            .unwrap()
            .insert(checkout.to_owned(), program);
        OriginDouble(checkout.to_owned())
    }

    pub(super) fn origin_double(checkout: &std::path::Path) -> Option<PathBuf> {
        ORIGIN_DOUBLES.lock().unwrap().get(checkout).cloned()
    }

    static PR_READ_DOUBLES: LazyLock<Mutex<HashMap<String, PathBuf>>> =
        LazyLock::new(Default::default);

    #[doc(hidden)]
    pub fn serve_pr_reads(upstream: &str, program: PathBuf) {
        PR_READ_DOUBLES
            .lock()
            .unwrap()
            .insert(upstream.to_string(), program);
    }

    pub(super) fn pr_read_double(upstream: &str) -> Option<PathBuf> {
        PR_READ_DOUBLES.lock().unwrap().get(upstream).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::OriginRepo;
    use std::path::Path;
    use std::process::Command;

    fn fork_checkout() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for args in [
            &["init", "--quiet", "-b", "main"][..],
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/bleugreen/omlx.git",
            ],
            &[
                "remote",
                "add",
                "upstream",
                "https://github.com/jundot/omlx.git",
            ],
            &["config", "remote.upstream.gh-resolved", "base"],
        ] {
            let status = Command::new("git")
                .args(args)
                .current_dir(dir.path())
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?}");
        }
        dir
    }

    fn gh_repo(command: &Command) -> Option<String> {
        command.get_envs().find_map(|(key, value)| {
            (key == "GH_REPO").then(|| value.map(|v| v.to_string_lossy().into_owned()))?
        })
    }

    #[test]
    fn a_fork_checkout_pins_gh_to_origin_not_upstream() {
        let checkout = fork_checkout();
        let origin = OriginRepo::of_checkout(checkout.path()).unwrap();
        assert_eq!(origin.full_name(), "bleugreen/omlx");
        assert_eq!(origin.head("agent/x"), "bleugreen:agent/x");
        let command = origin.gh(checkout.path());
        assert_eq!(gh_repo(&command).as_deref(), Some("bleugreen/omlx"));
        assert_eq!(command.get_current_dir(), Some(checkout.path()));
    }

    fn argv(command: &Command) -> Vec<String> {
        command
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn every_pull_request_command_in_a_fork_checkout_addresses_origin() {
        let checkout = fork_checkout();
        let path = checkout.path();
        let origin = OriginRepo::of_checkout(path).unwrap();
        let commands = [
            (
                "create",
                origin.pr_create(path, "T", "B", Some("main"), "agent/x"),
            ),
            ("view", origin.pr_view_for_head(path, "agent/x")),
            ("edit", origin.pr_edit_prose(path, 7, "T", "B")),
            ("edit --base", origin.pr_edit_base(path, 7, "main")),
            ("list", origin.pr_list_for_head(path, "agent/x")),
        ];
        for (name, command) in &commands {
            assert_eq!(
                gh_repo(command).as_deref(),
                Some("bleugreen/omlx"),
                "gh pr {name}"
            );
            assert_eq!(command.get_current_dir(), Some(path), "gh pr {name}");
            let args = argv(command);
            assert!(
                !args
                    .iter()
                    .any(|arg| arg == "-R" || arg.starts_with("--repo")),
                "gh pr {name}: {args:?}"
            );
            assert!(
                !args.iter().any(|arg| arg.contains("jundot")),
                "gh pr {name}: {args:?}"
            );
        }
        assert_eq!(
            argv(&commands[0].1),
            [
                "pr",
                "create",
                "--title",
                "T",
                "--body",
                "B",
                "--base",
                "main",
                "--head",
                "bleugreen:agent/x"
            ]
        );
    }

    #[test]
    fn the_upstream_read_names_its_repository_and_only_reads() {
        let upstream = super::UpstreamRepo::new("jundot/omlx").unwrap();
        assert_eq!(
            argv(&upstream.pr_read(5780)),
            ["api", "repos/jundot/omlx/pulls/5780"]
        );
        use cairn_common::requests::{ReplyKind, ReplyTarget};
        let input = Path::new("/tmp/reply.json");
        assert_eq!(
            argv(&upstream.reply_post(5780, Some(11), input)),
            [
                "api",
                "--method",
                "POST",
                "repos/jundot/omlx/pulls/5780/comments/11/replies",
                "--input",
                "/tmp/reply.json"
            ]
        );
        assert_eq!(
            argv(&upstream.reply_post(5780, None, input))[3],
            "repos/jundot/omlx/issues/5780/comments"
        );
        assert_eq!(
            argv(&upstream.pr_edit(5780, input))[..4],
            ["api", "--method", "PATCH", "repos/jundot/omlx/pulls/5780"]
        );
        let review = ReplyTarget {
            kind: ReplyKind::Review,
            id: 9,
        };
        assert_eq!(
            argv(&upstream.comment_read(5780, &review)),
            ["api", "repos/jundot/omlx/pulls/5780/reviews/9"]
        );
        assert!(super::UpstreamRepo::new("{owner}/{repo}").is_err());
        assert!(super::UpstreamRepo::new("jundot").is_err());
        assert!(super::UpstreamRepo::new("a/b/c").is_err());
    }

    #[test]
    fn a_checkout_without_origin_gets_no_gh() {
        let dir = tempfile::tempdir().unwrap();
        Command::new("git")
            .args(["init", "--quiet", "-b", "main"])
            .current_dir(dir.path())
            .status()
            .unwrap();
        let error = OriginRepo::of_checkout(dir.path()).unwrap_err();
        assert!(error.contains("`gh` was not run"), "{error}");
        assert!(OriginRepo::of_checkout(Path::new("/no/such/checkout")).is_err());
    }
}
