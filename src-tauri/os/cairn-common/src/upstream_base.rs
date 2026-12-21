pub const UPSTREAM_REMOTE: &str = "upstream";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamBase {
    branch: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamBaseUse {
    Contribution,
    Cut,
}

impl UpstreamBase {
    pub fn for_branch(branch: &str) -> Result<Self, String> {
        if !plain_branch(branch) {
            return Err(format!("`{branch}` is not a plain upstream branch name"));
        }
        Ok(Self {
            branch: branch.to_string(),
        })
    }

    pub fn parse(declared: &str) -> Option<Self> {
        let branch = declared.strip_suffix(&format!("@{UPSTREAM_REMOTE}"))?;
        Self::for_branch(branch).ok()
    }

    pub fn branch(&self) -> &str {
        &self.branch
    }

    pub fn declared(&self) -> String {
        format!("{}@{UPSTREAM_REMOTE}", self.branch)
    }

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
