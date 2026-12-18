use std::path::Path;

pub const REQUEST_BRANCH_PREFIX: &str = "request/";

pub const REQUEST_ATTEMPT_TRAILER: &str = "Cairn-Request-Attempt";

pub const UPSTREAM_SYNC_ATTEMPT_PREFIX: &str = "sync-";

pub fn is_upstream_sync_attempt(attempt_id: &str) -> bool {
    attempt_id.starts_with(UPSTREAM_SYNC_ATTEMPT_PREFIX)
}

pub fn is_request_branch(branch: &str) -> bool {
    branch.starts_with(REQUEST_BRANCH_PREFIX)
}

pub fn request_branch(attempt_id: &str) -> String {
    format!("{REQUEST_BRANCH_PREFIX}{attempt_id}")
}

pub fn request_attempt_of(branch: &str) -> Option<&str> {
    branch
        .strip_prefix(REQUEST_BRANCH_PREFIX)
        .filter(|attempt| !attempt.is_empty())
}

pub fn request_attempt_trailer(attempt_id: &str) -> String {
    format!("{REQUEST_ATTEMPT_TRAILER}: {attempt_id}")
}

fn carries_attempt_trailer(message: &str, attempt_id: &str) -> bool {
    super::trailer_values(message, REQUEST_ATTEMPT_TRAILER).any(|value| value == attempt_id)
}

pub fn commit_carries_attempt_trailer(
    store: &Path,
    commit: &str,
    attempt_id: &str,
) -> Result<bool, String> {
    Ok(carries_attempt_trailer(
        &commit_message(store, commit)?,
        attempt_id,
    ))
}

fn commit_message(store: &Path, commit: &str) -> Result<String, String> {
    let git_dir = super::store_git_dir(store)
        .ok_or_else(|| format!("resolve the backing repository of {}", store.display()))?;
    let output = cairn_platform::env::git()
        .arg(format!("--git-dir={}", git_dir.display()))
        .args(["show", "-s", "--format=%B", commit])
        .output()
        .map_err(|error| format!("read the message of {commit}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "read the message of {commit}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

// WHY: The caller holds the branch reservation and store lock across the ownership check and retirement.
pub fn discard_unlanded_bookmark_expecting(
    store: &Path,
    branch: &str,
    expected_head: &str,
) -> Result<super::Retirement, String> {
    let attempt = request_attempt_of(branch).ok_or_else(|| {
        format!(
            "refusing to discard `{branch}`: only a `{REQUEST_BRANCH_PREFIX}` branch is ever \
             discarded unlanded"
        )
    })?;
    let state = super::read_local_branch_state(store, branch)?;
    if state.bookmark.as_deref() != Some(expected_head)
        || state
            .git_ref
            .as_deref()
            .is_some_and(|git_ref| git_ref != expected_head)
    {
        return Ok(super::Retirement::Refused(format!(
            "`{branch}` is not at {expected_head} (bookmark {:?}, git ref {:?})",
            state.bookmark, state.git_ref
        )));
    }
    if !carries_attempt_trailer(&commit_message(store, expected_head)?, attempt) {
        return Err(format!(
            "refusing to discard `{branch}`: its head {expected_head} does not carry \
             `{}`, so it is not this attempt's sealed commit",
            request_attempt_trailer(attempt)
        ));
    }
    super::retire_bookmark_expecting(store, branch, &state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_namespace_names_its_attempt_and_nothing_else() {
        assert!(is_request_branch("request/att-1"));
        assert!(!is_request_branch("agent/request/att-1"));
        assert_eq!(request_attempt_of(&request_branch("att-1")), Some("att-1"));
        assert_eq!(request_attempt_of("request/"), None);
        assert_eq!(request_attempt_of("main"), None);
    }

    #[test]
    fn only_this_attempts_own_trailer_line_counts() {
        let message =
            "Bump version to 1.2.3\n\nCairn-Request-Act: abc\nCairn-Request-Attempt: att-1\n";
        assert!(carries_attempt_trailer(message, "att-1"));
        assert!(!carries_attempt_trailer(message, "att-12"));
        assert!(!carries_attempt_trailer(
            "mentions Cairn-Request-Attempt: att-1 inline",
            "att-1"
        ));
    }
}
