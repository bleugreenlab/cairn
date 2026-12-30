use std::path::Path;
#[cfg(any(test, feature = "test-utils"))]
use std::process::Command;

use cairn_common::git_command::GitCommand;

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

    pub fn full_name(&self) -> String {
        format!("{}/{}", self.owner, self.name)
    }

    pub(crate) fn head(&self, branch: &str) -> String {
        format!("{}:{branch}", self.owner)
    }

    pub(crate) fn gh(&self, checkout: &Path) -> GitCommand {
        #[cfg(any(test, feature = "test-utils"))]
        let mut command = testing::origin_double(checkout)
            .map(|program| GitCommand::starting_git_inside(Command::new(program)))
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
    ) -> GitCommand {
        let mut command = self.gh(checkout);
        command.args(["pr", "create", "--title", title, "--body", body]);
        if let Some(base) = base {
            command.args(["--base", base]);
        }
        command.args(["--head", &self.head(branch)]);
        command
    }

    pub fn pr_view_for_head(&self, checkout: &Path, branch: &str) -> GitCommand {
        let mut command = self.gh(checkout);
        command.args(["pr", "view", branch, "--json", "number,url,state"]);
        command
    }

    pub fn pr_edit_prose(
        &self,
        checkout: &Path,
        number: i64,
        title: &str,
        body: &str,
    ) -> GitCommand {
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

    pub fn pr_edit_base(&self, checkout: &Path, number: i64, base: &str) -> GitCommand {
        let mut command = self.gh(checkout);
        command.args(["pr", "edit", &number.to_string(), "--base", base]);
        command
    }

    pub fn pr_list_for_head(&self, checkout: &Path, branch: &str) -> GitCommand {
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
}

#[cfg(test)]
mod tests {
    use super::{GitCommand, OriginRepo};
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

    fn gh_repo(command: &GitCommand) -> Option<String> {
        command.as_command().get_envs().find_map(|(key, value)| {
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
        assert_eq!(
            command.as_command().get_current_dir(),
            Some(checkout.path())
        );
    }

    fn argv(command: &GitCommand) -> Vec<String> {
        command
            .as_command()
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
            assert_eq!(
                command.as_command().get_current_dir(),
                Some(path),
                "gh pr {name}"
            );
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
