//! The GitHub CLI, pinned to a project's own repository.
//!
//! `gh` run in a checkout without a repository picks its base repository
//! itself: a remote marked `gh-resolved = base` (what `gh repo set-default`
//! writes) wins, and otherwise, with no TTY to prompt, the remote-name rank
//! `upstream` > `github` > `origin`. A fork project's checkout carries an
//! `upstream` remote, so an unpinned call addresses the repository the fork
//! was made from. Every `gh` call Cairn makes for a project therefore starts
//! here, from origin's repository, and carries it as `GH_REPO`, which outranks
//! both the checkout's remotes and its `gh-resolved` marker. Nothing is written
//! to the checkout: the operator's own `gh` keeps whatever default they chose.

use std::path::Path;
use std::process::Command;

/// A project's origin repository on GitHub.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OriginRepo {
    owner: String,
    name: String,
}

impl OriginRepo {
    /// Origin's repository, read from the checkout's `origin` remote. There is
    /// no fallback: a checkout whose origin cannot be named gets no `gh` call,
    /// because `gh`'s own resolution is exactly what must not decide.
    pub(crate) fn of_checkout(checkout: &Path) -> Result<Self, String> {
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

    /// `owner/name`, the form `GH_REPO` takes.
    pub(crate) fn full_name(&self) -> String {
        format!("{}/{}", self.owner, self.name)
    }

    /// `owner:branch`: a head branch that names origin's owner, so a pull
    /// request's head is origin's branch whatever the base resolves to.
    pub(crate) fn head(&self, branch: &str) -> String {
        format!("{}:{branch}", self.owner)
    }

    /// `gh` for this repository, run in `checkout`, unable to prompt.
    pub(crate) fn gh(&self, checkout: &Path) -> Command {
        let mut command = crate::env::gh();
        command
            .current_dir(checkout)
            .env("GH_REPO", self.full_name())
            .env("GH_PROMPT_DISABLED", "1")
            .env("GH_NO_UPDATE_NOTIFIER", "1");
        command
    }

    /// `gh pr create` from `branch`. The head names origin's owner, so even a
    /// base resolved anywhere but origin could only ever receive origin's
    /// branch, never a same-named branch of another owner.
    pub(crate) fn pr_create(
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

    /// `gh pr view` of the pull request whose head is `branch`.
    pub(crate) fn pr_view_for_head(&self, checkout: &Path, branch: &str) -> Command {
        let mut command = self.gh(checkout);
        command.args(["pr", "view", branch, "--json", "number,url"]);
        command
    }

    /// `gh pr edit` of a pull request's title and body.
    pub(crate) fn pr_edit_prose(
        &self,
        checkout: &Path,
        number: i64,
        title: &str,
        body: &str,
    ) -> Command {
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

    /// `gh pr edit` of a pull request's base branch.
    pub(crate) fn pr_edit_base(&self, checkout: &Path, number: i64, base: &str) -> Command {
        let mut command = self.gh(checkout);
        command.args(["pr", "edit", &number.to_string(), "--base", base]);
        command
    }

    /// `gh pr list` of every pull request, in any state, whose head is
    /// `branch`. `--state all` on purpose: a merged or closed pull request is
    /// still the right answer for "what happened to this change".
    pub(crate) fn pr_list_for_head(&self, checkout: &Path, branch: &str) -> Command {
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

#[cfg(test)]
mod tests {
    use super::OriginRepo;
    use std::path::Path;
    use std::process::Command;

    /// A fork's checkout: origin is the fork, upstream the repository it was
    /// forked from and marked as `gh`'s default, as `gh repo set-default` does.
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

    /// Every pull-request command Cairn runs in a fork's checkout addresses
    /// origin, through `GH_REPO`, and none names a repository in its argv that
    /// could override it.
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
