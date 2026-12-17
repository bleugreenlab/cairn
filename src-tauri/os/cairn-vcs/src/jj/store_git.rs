use std::path::{Path, PathBuf};

/// `git` against the store's backing repository, which holds every commit
/// the store does.
pub struct StoreGit {
    git_dir: PathBuf,
}

impl StoreGit {
    pub fn of(store: &Path) -> Result<Self, String> {
        Ok(Self {
            git_dir: super::store_git_dir(store)
                .ok_or_else(|| format!("resolve the backing repository of {}", store.display()))?,
        })
    }

    fn command(&self, args: &[&str]) -> std::process::Command {
        let mut command = cairn_platform::env::git();
        command
            .arg("--git-dir")
            .arg(&self.git_dir)
            .args(args)
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_NO_REPLACE_OBJECTS", "1");
        command
    }

    pub fn output(&self, args: &[&str]) -> Result<String, String> {
        let output = self
            .command(args)
            .output()
            .map_err(|error| format!("git {}: {error}", args.join(" ")))?;
        if !output.status.success() {
            return Err(format!(
                "git {}: {}",
                args.join(" "),
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    fn predicate(&self, args: &[&str]) -> Result<bool, String> {
        let output = self.command(args).output().map_err(|e| e.to_string())?;
        match output.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => Err(format!(
                "git {}: {}",
                args.join(" "),
                String::from_utf8_lossy(&output.stderr).trim()
            )),
        }
    }

    pub fn is_ancestor(&self, ancestor: &str, descendant: &str) -> Result<bool, String> {
        self.predicate(&["merge-base", "--is-ancestor", ancestor, descendant])
    }

    /// Check for a commit object without accepting abbreviations, refs or rev expressions.
    pub fn has_commit(&self, oid: &str) -> Result<bool, String> {
        if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(false);
        }
        let resolved = self
            .command(&[
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{oid}^{{commit}}"),
            ])
            .output()
            .map_err(|e| e.to_string())?;
        match resolved.status.code() {
            Some(0) => Ok(String::from_utf8_lossy(&resolved.stdout)
                .trim()
                .eq_ignore_ascii_case(oid)),
            Some(1) => Ok(false),
            _ => Err(format!(
                "git rev-parse: {}",
                String::from_utf8_lossy(&resolved.stderr).trim()
            )),
        }
    }

    pub fn merge_base(&self, a: &str, b: &str) -> Result<Option<String>, String> {
        let output = self
            .command(&["merge-base", a, b])
            .output()
            .map_err(|e| e.to_string())?;
        match output.status.code() {
            Some(0) => Ok(Some(
                String::from_utf8_lossy(&output.stdout).trim().to_owned(),
            )),
            Some(1) => Ok(None),
            _ => Err(format!(
                "git merge-base: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )),
        }
    }

    /// Stream a bounded batch of diffs: the full diff never sits in memory.
    pub fn patch_ids(&self, commits: &[&str]) -> Result<Vec<(String, String)>, String> {
        if commits.is_empty() {
            return Ok(Vec::new());
        }
        let mut args = vec![
            "log",
            "--no-show-signature",
            "-p",
            "--format=commit %H",
            "--no-merges",
            "--no-walk",
            "--stdin",
        ];
        args.extend_from_slice(DIFF_ARGS);
        args.push("--");
        self.patch_id_pipe(&args, commits)
    }

    pub fn combined_patch_id(&self, base: &str, head: &str) -> Result<Option<String>, String> {
        let mut args = vec!["diff"];
        args.extend_from_slice(DIFF_ARGS);
        args.extend([base, head, "--"]);
        Ok(self
            .patch_id_pipe(&args, &[])?
            .into_iter()
            .next()
            .map(|(patch, _)| patch))
    }

    fn patch_id_pipe(
        &self,
        args: &[&str],
        commits: &[&str],
    ) -> Result<Vec<(String, String)>, String> {
        use std::io::Write as _;
        use std::process::Stdio;
        let mut producer = self
            .command(args)
            .stdin(if commits.is_empty() {
                Stdio::null()
            } else {
                Stdio::piped()
            })
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| format!("start git {}: {e}", args[0]))?;
        // Git consumes --stdin revisions before walking them. Using stdin keeps
        // a 2,000-OID batch below platform command-line length limits.
        let input = producer.stdin.take().map(|mut input| {
            commits
                .iter()
                .try_for_each(|commit| writeln!(input, "{commit}"))
        });
        let output = self
            .command(&["patch-id", "--stable"])
            .stdin(producer.stdout.take().expect("piped stdout"))
            .output();
        let status = producer
            .wait()
            .map_err(|e| format!("wait for git {}: {e}", args[0]))?;
        let output = output.map_err(|e| format!("git patch-id: {e}"))?;
        if !output.status.success() {
            return Err(format!(
                "git patch-id: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        if !status.success() {
            return Err(format!("git {} exited with {status}", args[0]));
        }
        if let Some(Err(error)) = input {
            return Err(format!("write git log revisions: {error}"));
        }
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| {
                line.split_once(' ')
                    .map(|(patch, commit)| (patch.to_owned(), commit.to_owned()))
                    .ok_or_else(|| format!("unexpected git patch-id output: {line}"))
            })
            .collect()
    }
}

const DIFF_ARGS: &[&str] = &[
    "--no-ext-diff",
    "--no-textconv",
    "--no-color",
    "--no-renames",
    "--full-index",
    "--binary",
    "--no-relative",
    "--src-prefix=a/",
    "--dst-prefix=b/",
    "--diff-algorithm=myers",
    "--no-indent-heuristic",
    "--unified=3",
];
