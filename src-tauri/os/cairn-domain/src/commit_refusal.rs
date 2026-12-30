pub const AMBIGUOUS_COMMITS_SHOWN: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitRefusal {
    Ambiguous {
        candidates: Vec<(String, String)>,
        total: usize,
    },
    Unresolvable(String),
}

impl CommitRefusal {
    pub fn describe(&self, subject: &str, location: &str, entry: &str) -> String {
        match self {
            Self::Ambiguous { candidates, total } => {
                let listed = candidates
                    .iter()
                    .take(AMBIGUOUS_COMMITS_SHOWN)
                    .map(|(id, subject)| format!("{} \"{subject}\"", short_commit(id)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let unlisted = total.saturating_sub(candidates.len().min(AMBIGUOUS_COMMITS_SHOWN));
                let more = if unlisted > 0 {
                    format!(" and {unlisted} more")
                } else {
                    String::new()
                };
                format!(
                    "{subject} `{location}` `{entry}` is a prefix {total} commits share: {listed}{more}; name one with more characters"
                )
            }
            Self::Unresolvable(why) => {
                format!("{subject} `{location}` `{entry}` names no commit: {why}")
            }
        }
    }
}

pub fn not_reachable_on_main(commit: &str, main: &str) -> String {
    format!(
        "commit {commit} exists but is not reachable on main ({})",
        short_commit(main)
    )
}

pub fn commit_revision(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

fn short_commit(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}
