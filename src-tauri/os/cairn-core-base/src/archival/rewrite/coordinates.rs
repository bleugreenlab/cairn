use super::*;

pub(super) struct CommitResolver<'a> {
    git_dir: &'a Path,
    full: HashMap<String, Option<String>>,
}

impl<'a> CommitResolver<'a> {
    pub(super) fn new(git_dir: &'a Path) -> Self {
        Self {
            git_dir,
            full: HashMap::new(),
        }
    }

    pub(super) fn resolve_full(&mut self, sha: &str) -> Option<String> {
        if let Some(full) = self.full.get(sha) {
            return full.clone();
        }
        let resolved = git_stdout(
            self.git_dir,
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{sha}^{{commit}}"),
            ],
        )
        .filter(|full| !full.is_empty());
        self.full.insert(sha.to_string(), resolved.clone());
        resolved
    }
}

fn git_stdout(git_dir: &Path, args: &[&str]) -> Option<String> {
    let output = cairn_common::git_command::git()
        .current_dir(git_dir)
        .args(args)
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}
