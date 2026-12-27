use std::collections::HashMap;
use std::path::Path;

pub const BRACKET_SCAN: usize = 400;

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct MainChain {
    #[doc(hidden)]
    pub depth: HashMap<String, usize>,
}

impl MainChain {
    #[doc(hidden)]
    pub fn from_log(output: &str) -> Self {
        Self {
            depth: output
                .lines()
                .map(str::trim)
                .filter(|commit| !commit.is_empty())
                .enumerate()
                .map(|(depth, commit)| (commit.to_string(), depth))
                .collect(),
        }
    }

    pub fn depth(&self, commit: &str) -> Option<usize> {
        self.depth.get(commit).copied()
    }

    pub fn is_empty(&self) -> bool {
        self.depth.is_empty()
    }

    pub fn commits(&self) -> impl Iterator<Item = &str> {
        self.depth.keys().map(String::as_str)
    }
}

#[doc(hidden)]
pub fn first_parent_ancestry(
    jj: &cairn_core_base::jj::JjEnv,
    repository: &Path,
    tip: &str,
) -> Result<MainChain, String> {
    let jj = jj.pin_immutable_read(repository, &[tip])?;
    let revset = format!("first_ancestors({tip}, {BRACKET_SCAN})");
    jj.run(
        repository,
        &[
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            &revset,
            "-T",
            r#"commit_id ++ "\n""#,
        ],
        "jj log (main cadence first-parent chain)",
    )
    .map(|output| MainChain::from_log(&output))
}
