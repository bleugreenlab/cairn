// WHY: closed. These are the project names reserved when threads moved under `t`, so no
// flat address to one can have meant a thread. A project noun added since must stay off
// this list, because flat links to a thread of that name exist: give the noun exact
// parser arms ahead of the flat thread arm, which leaves deeper flat paths to the thread.
pub const NAMES_NEVER_FLAT_THREADS: &[&str] = &[
    "actions",
    "addons",
    "agents",
    "all",
    "attachments",
    "browser",
    // WHY: retired, and reserved for good: stored history still holds
    // `cairn://p/<P>/camps/base`, which must never parse as a thread.
    "camps",
    "chat",
    "check-observations",
    "check-requests",
    "check-results",
    "codemap",
    "comments",
    "events",
    "headlines",
    "notices",
    "images",
    "impact",
    "issues",
    "map",
    "messages",
    "metrics",
    "pages",
    "posts",
    "previews",
    "publish",
    "pull-requests",
    "queue",
    // WHY: retired, and reserved for good: transcripts and stored links still hold
    // `cairn://p/<P>/recipes`, which must never parse as a thread.
    "recipes",
    "references",
    "repl",
    "requests",
    "home",
    "responses",
    "roadmaps",
    "routes",
    "search",
    "services",
    "settings",
    // WHY: stored links to the retired project resource must never parse as threads.
    "merge-queue",
    "skills",
    "symbols",
    "t",
    "tenets",
    "terminal",
    "threads",
    "vcs",
    "wakes",
    "workflows",
];

pub const RESERVED_THREAD_SEGMENTS: &[&str] = &[
    "agent-calls",
    "annotations",
    "arc",
    "artifact",
    "attachments",
    "automations",
    "batches",
    "browser",
    "buckets",
    "calls",
    "changed",
    "chat",
    "checks",
    "db",
    "diff",
    "eras",
    "feed",
    "images",
    "impact",
    "messages",
    "metrics",
    "pages",
    "permissions",
    "preview",
    "procedures",
    "progress",
    "question",
    "questions",
    "queue",
    "rebase",
    "relevant",
    "upstream-sync",
    "repl",
    "search",
    "searches",
    "services",
    "symbols",
    "scratch",
    "tools",
    "task",
    "tasks",
    "tenets",
    "terminal",
    "threads",
    "todos",
    "wakes",
    "writes",
];

// WHY: absent from NAMES_NEVER_FLAT_THREADS because the parser refuses those as
// threads, and `cairn://p/<P>/root` is a thread. The thread lifecycle reserves it.
pub const ROOT_THREAD_NAME: &str = "root";

// WHY: the segment that marks a thread address. It stays reserved among project
// names so a flat address can never mean a thread called `t`, and no thread takes it,
// because the mention `@PROJECT/t/NAME` already means the top-level thread NAME.
pub(crate) const THREAD_MARKER: &str = "t";

pub(crate) fn is_flat_thread_name(name: &str) -> bool {
    check_name(name).is_ok() && !NAMES_NEVER_FLAT_THREADS.contains(&name)
}

pub fn validate_child_thread_name(name: &str) -> Result<(), String> {
    check_child_name(name)?;
    validate_thread_name(name)
}

pub(crate) fn check_child_name(name: &str) -> Result<(), String> {
    if RESERVED_THREAD_SEGMENTS.contains(&name) {
        return Err(format!(
            "child thread name '{name}' is reserved: it is a thread sub-address. A child thread may not be named any of: {}",
            RESERVED_THREAD_SEGMENTS.join(", ")
        ));
    }
    check_name(name)
}

pub fn validate_thread_name(name: &str) -> Result<(), String> {
    check_name(name)?;
    if name == THREAD_MARKER {
        return Err(format!(
            "thread name '{THREAD_MARKER}' is reserved: it marks a thread address, as in cairn://p/PROJECT/{THREAD_MARKER}/NAME; choose another name"
        ));
    }
    Ok(())
}

pub fn flat_address_notice(project: &str, home: &crate::ThreadHome) -> Option<String> {
    if home.is_child() {
        return None;
    }
    let address = crate::build_thread_uri(project, home);
    let flat = format!("{}/{}", crate::build_project_uri(project), home.path());
    let outcome = match crate::parse_uri(&flat) {
        Some(resource) if crate::thread_root(&resource).is_some() => return None,
        Some(_) => "resolves to the project resource instead",
        None => "does not reach it",
    };
    Some(format!(
        "The thread's address is {address}; the flat form {flat} {outcome}"
    ))
}

pub(crate) fn check_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("thread name must not be empty".into());
    }
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(
            "thread name must contain only lowercase ASCII letters, digits, and '-'".into(),
        );
    }
    if name.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("thread name must not be purely numeric".into());
    }
    if !name.bytes().any(|byte| byte.is_ascii_alphanumeric()) {
        return Err("thread name must contain at least one letter or digit".into());
    }
    if name.starts_with('-') || name.ends_with('-') {
        return Err("thread name must not start or end with '-'".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
