//! The read-only upstream base: a job declared on a fork's upstream default
//! branch as `<branch>@upstream`.
//!
//! The base names the store's existing untracked remote bookmark, which only
//! the upstream poll's own fetch and import move (cairn/8586). Reading it as a
//! base imports nothing, tracks nothing and never resolves through the
//! project's git refs or its `HEAD`: a missing bookmark is an answer, never a
//! fallback to another branch. A branch on this base is never published to
//! upstream and never lands there.
//!
//! Which jobs may declare it is [`UpstreamBaseUse`]: each use is admitted by
//! name, and a job that has none is refused.

/// The git remote a fork's upstream is reached through, and the remote half
/// of every upstream base's name.
pub const UPSTREAM_REMOTE: &str = "upstream";

/// A declared `<branch>@upstream` base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamBase {
    branch: String,
}

/// Why a job may sit on an upstream base. A job whose declaration names an
/// upstream base and matches no use is refused before its branch is minted
/// and before any catch-up runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamBaseUse {
    /// A job stewarding an existing upstream pull request
    /// (`execution.contribution`): it merges upstream's default branch into
    /// the PR's fork branch and publishes only through the operator's
    /// `update` act.
    Contribution,
    /// A job porting fork-main landings onto upstream's default branch
    /// (`execution.cutFrom`): it catches up by replay and is published only
    /// through the `upstream_contribution` request's `open` act, never by the
    /// PR step.
    Cut,
}

impl UpstreamBase {
    /// The base on upstream's `branch`; refused for a name that is not one
    /// plain branch.
    pub fn for_branch(branch: &str) -> Result<Self, String> {
        if !plain_branch(branch) {
            return Err(format!("`{branch}` is not a plain upstream branch name"));
        }
        Ok(Self {
            branch: branch.to_string(),
        })
    }

    /// The base a declaration names, when it names an upstream one.
    pub fn parse(declared: &str) -> Option<Self> {
        let branch = declared.strip_suffix(&format!("@{UPSTREAM_REMOTE}"))?;
        Self::for_branch(branch).ok()
    }

    /// Upstream's branch name, as the remote bookmark records it.
    pub fn branch(&self) -> &str {
        &self.branch
    }

    /// The declaration as a job records it: `<branch>@upstream`.
    pub fn declared(&self) -> String {
        format!("{}@{UPSTREAM_REMOTE}", self.branch)
    }

    /// Refuse a job that declares this base without a use admitting it.
    pub fn admit(&self, used_for: Option<UpstreamBaseUse>) -> Result<UpstreamBaseUse, String> {
        used_for.ok_or_else(|| {
            format!(
                "`{}` is a read-only upstream base, accepted only for a job stewarding an \
                 upstream pull request (`execution.contribution`) or porting fork landings \
                 upstream (`execution.cutFrom`); this job is neither, so nothing was started",
                self.declared()
            )
        })
    }
}

fn plain_branch(branch: &str) -> bool {
    !branch.is_empty()
        && !branch.starts_with(['-', '/'])
        && !branch.ends_with('/')
        && !branch.starts_with("refs/")
        && !branch.contains(['@', ':', ' ', '*', '^', '~', '?', '[', '\\'])
        && !branch.contains("..")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_plain_branch_at_upstream_is_an_upstream_base() {
        let base = UpstreamBase::parse("main@upstream").unwrap();
        assert_eq!(base.branch(), "main");
        assert_eq!(base.declared(), "main@upstream");
        for other in [
            "main",
            "main@origin",
            "@upstream",
            "a@b@upstream",
            "refs/x@upstream",
        ] {
            assert!(UpstreamBase::parse(other).is_none(), "{other}");
        }
    }

    #[test]
    fn a_job_without_a_use_is_refused() {
        let base = UpstreamBase::for_branch("main").unwrap();
        assert!(base
            .admit(None)
            .unwrap_err()
            .contains("read-only upstream base"));
        for used in [UpstreamBaseUse::Contribution, UpstreamBaseUse::Cut] {
            assert_eq!(base.admit(Some(used)).unwrap(), used);
        }
    }
}
