//! A throwaway git repository for the merge queue's git-level tests.

pub(super) struct Repo {
    _dir: tempfile::TempDir,
    pub(super) work: std::path::PathBuf,
}

impl Repo {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().to_path_buf();
        let repo = Self { _dir: dir, work };
        repo.git(&["init", "-q", "-b", "main"]);
        repo
    }

    pub(super) fn git(&self, args: &[&str]) -> String {
        let output = cairn_platform::env::git()
            .current_dir(&self.work)
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    pub(super) fn commit(&self, file: &str, content: &str) -> String {
        self.commit_files(&[(file, Some(content))])
    }

    /// Write (or, for `None`, delete) each file and commit them together.
    pub(super) fn commit_files(&self, files: &[(&str, Option<&str>)]) -> String {
        for (file, content) in files {
            let path = self.work.join(file);
            match content {
                Some(content) => {
                    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                    std::fs::write(&path, content).unwrap();
                    self.git(&["add", file]);
                }
                None => {
                    self.git(&["rm", "-q", file]);
                }
            }
        }
        self.git(&["commit", "-q", "--allow-empty", "-m", "change"]);
        self.git(&["rev-parse", "HEAD"])
    }

    pub(super) fn branch_from(&self, at: &str, name: &str) {
        self.git(&["checkout", "-q", "-b", name, at]);
    }

    pub(super) fn show(&self, rev: &str, file: &str) -> String {
        self.git(&["show", &format!("{rev}:{file}")])
    }

    pub(super) fn git_dir(&self) -> std::path::PathBuf {
        self.work.join(".git")
    }
}
