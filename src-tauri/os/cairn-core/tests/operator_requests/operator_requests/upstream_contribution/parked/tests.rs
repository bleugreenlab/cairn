use cairn_core::operator_requests::upstream_contribution::parked::*;
use cairn_vcs::jj::StoreGit;

struct History {
    dir: tempfile::TempDir,
}

impl History {
    fn new() -> Self {
        let dir = tempfile::TempDir::new().unwrap();
        let history = Self { dir };
        history.git(&["init", "-q", "-b", "main"]);
        history.commit("base.txt", "base");
        history.git(&["checkout", "-qb", "feature"]);
        history
    }

    fn git(&self, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .current_dir(self.dir.path())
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

    fn commit(&self, path: &str, message: &str) -> String {
        std::fs::write(self.dir.path().join(path), message).unwrap();
        self.git(&["add", "-A"]);
        self.git(&["commit", "-qm", message]);
        self.git(&["rev-parse", "HEAD"])
    }

    fn classify(&self, tip: &str, merged: &str, onto: &str, head: &str) -> Landing {
        let git = StoreGit::at(self.dir.path().join(".git"));
        classify(&git, tip, merged, onto, head).unwrap()
    }

    fn own_commits_onto(&self, target: &str, own: &[&str]) -> String {
        self.git(&["checkout", "-qB", "replayed", target]);
        for commit in own {
            self.git(&["cherry-pick", commit]);
        }
        self.git(&["rev-parse", "HEAD"])
    }

    fn stack(&self) -> (String, String, String, String) {
        let d1 = self.commit("d1.txt", "d1");
        let d2 = self.commit("d2.txt", "d2");
        let s1 = self.commit("s1.txt", "s1");
        let s2 = self.commit("s2.txt", "s2");
        (d1, d2, s1, s2)
    }
}

#[test]
fn a_squash_merged_dependency_is_replayed_only_once_the_cut_sits_on_the_squash() {
    let h = History::new();
    let (_, d2, s1, s2) = h.stack();
    h.git(&["checkout", "-q", "main"]);
    h.git(&["merge", "--squash", &d2]);
    h.git(&["commit", "-qm", "squash"]);
    let squash = h.git(&["rev-parse", "HEAD"]);
    assert_eq!(h.classify(&squash, &squash, &d2, &s2), Landing::Contains);
    let replayed = h.own_commits_onto(&squash, &[&s1, &s2]);
    assert_eq!(
        h.classify(&squash, &squash, &d2, &replayed),
        Landing::Replayed
    );
}

#[test]
fn a_merge_committed_dependency_is_replayed_though_it_stays_an_ancestor() {
    let h = History::new();
    let (_, d2, s1, s2) = h.stack();
    h.git(&["checkout", "-q", "main"]);
    h.git(&["merge", "--no-ff", "-qm", "merge", &d2]);
    let merge = h.git(&["rev-parse", "HEAD"]);
    assert_eq!(h.classify(&merge, &merge, &d2, &s2), Landing::Contains);
    let replayed = h.own_commits_onto(&merge, &[&s1, &s2]);
    assert_eq!(
        h.classify(&merge, &merge, &d2, &replayed),
        Landing::Replayed
    );
}

#[test]
fn a_rebase_merged_dependency_is_replayed_only_once_the_cut_sits_on_the_rebased_commits() {
    let h = History::new();
    let (d1, d2, s1, s2) = h.stack();
    h.git(&["checkout", "-q", "main"]);
    h.git(&["cherry-pick", "-x", &d1, &d2]);
    let rebased = h.git(&["rev-parse", "HEAD"]);
    assert_eq!(h.classify(&rebased, &rebased, &d2, &s2), Landing::Contains);
    let replayed = h.own_commits_onto(&rebased, &[&s1, &s2]);
    assert_eq!(
        h.classify(&rebased, &rebased, &d2, &replayed),
        Landing::Replayed
    );
}

#[test]
fn a_fast_forwarded_dependency_needs_no_replay() {
    let h = History::new();
    let (_, d2, _, s2) = h.stack();
    h.git(&["checkout", "-q", "main"]);
    h.git(&["merge", "--ff-only", "-q", &d2]);
    assert_eq!(h.classify(&d2, &d2, &d2, &s2), Landing::Replayed);
}

#[test]
fn a_replayed_cut_stays_replayed_as_upstream_moves_on() {
    let h = History::new();
    let (_, d2, s1, s2) = h.stack();
    h.git(&["checkout", "-q", "main"]);
    h.git(&["merge", "--no-ff", "-qm", "merge", &d2]);
    let merge = h.git(&["rev-parse", "HEAD"]);
    let replayed = h.own_commits_onto(&merge, &[&s1, &s2]);
    h.git(&["checkout", "-q", "main"]);
    let later = h.commit("later.txt", "later");
    assert_eq!(
        h.classify(&later, &merge, &d2, &replayed),
        Landing::Replayed
    );
}
