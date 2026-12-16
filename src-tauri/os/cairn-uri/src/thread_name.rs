//! Stable project-level thread-name validation.

/// Project-level resource segments that cannot be used as a thread's stable name.
///
/// This is the canonical list shared by creation and URI parsing.
pub const RESERVED_PROJECT_SEGMENTS: &[&str] = &[
    "actions",
    "agents",
    "attachments",
    "browser",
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
    "issues",
    "map",
    "messages",
    "metrics",
    "pages",
    "previews",
    "publish",
    "pull-requests",
    "queue",
    "recipes",
    "references",
    "repl",
    "requests",
    "home",
    "responses",
    "routes",
    "search",
    "services",
    "settings",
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

/// Every segment that can follow a thread's home and mean something other
/// than a child thread: the union of the thread sub-paths
/// [`crate::delegate_thread_descendant`] and the parser interpret, and the
/// node sub-resource keywords ([`crate::RESERVED_NODE_SEGMENTS`]). A child
/// thread may not take one of these names, because `cairn://p/P/parent/chat`
/// must stay the parent's chat. `reserved_thread_segments_cover_every_sub_path`
/// fails when a thread sub-path is added without its name here.
pub const RESERVED_THREAD_SEGMENTS: &[&str] = &[
    "annotations",
    "arc",
    "artifact",
    "attachments",
    "automations",
    "batches",
    "browser",
    // A thread's buckets (`/buckets/<name>`); reserved before the resource
    // exists so no child thread takes the name first.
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
    "repl",
    "search",
    "searches",
    "services",
    "symbols",
    "task",
    "tasks",
    "tenets",
    "terminal",
    "threads",
    "todos",
    "wakes",
    "writes",
];

/// Whether `name` may be a child thread's name: a valid thread name that is
/// not a thread sub-address. The refusal lists every reserved word.
pub fn validate_child_thread_name(name: &str) -> Result<(), String> {
    if RESERVED_THREAD_SEGMENTS.contains(&name) {
        return Err(format!(
            "child thread name '{name}' is reserved: it is a thread sub-address. A child thread may not be named any of: {}",
            RESERVED_THREAD_SEGMENTS.join(", ")
        ));
    }
    validate_thread_name(name)
}

pub fn validate_thread_name(name: &str) -> Result<(), String> {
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
    if RESERVED_PROJECT_SEGMENTS.contains(&name) {
        return Err(format!("thread name is reserved: {name}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
