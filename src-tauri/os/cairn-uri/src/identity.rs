use crate::thread_name::{is_flat_thread_name, THREAD_MARKER};
use crate::{canonicalize_uri_identity, delegate_thread_descendant, parse_uri, CairnResource};

const PROJECT_PREFIX: &str = "cairn://p/";

fn mark_flat_thread(uri: &str) -> Option<String> {
    let (project, path) = uri.strip_prefix(PROJECT_PREFIX)?.split_once('/')?;
    let name = path.split('/').next()?;
    is_flat_thread_name(name).then(|| format!("{PROJECT_PREFIX}{project}/{THREAD_MARKER}/{path}"))
}

fn flat_spelling(canonical: &str) -> Option<String> {
    let (project, path) = canonical.strip_prefix(PROJECT_PREFIX)?.split_once('/')?;
    let path = path.strip_prefix(THREAD_MARKER)?.strip_prefix('/')?;
    let name = &path[..path.find(['/', '?', '#', ':']).unwrap_or(path.len())];
    is_flat_thread_name(name).then(|| format!("{PROJECT_PREFIX}{project}/{path}"))
}

fn thread_agent_home(uri: &str) -> Option<String> {
    let raw = parse_uri(uri)?;
    crate::thread_home_path(&raw)?;
    let resource = delegate_thread_descendant(raw).ok()?;
    let is_home = match &resource {
        CairnResource::Thread { path, .. } => path.is_empty(),
        CairnResource::Task { .. } | CairnResource::ThreadService { .. } => true,
        _ => false,
    };
    is_home.then(|| resource.to_uri())
}

// WHY: only for a field that can hold nothing but an agent's home. It reads a flat name
// as the thread even when a project noun has since claimed that exact address, which is
// right for a home written before the claim and wrong for a target, which may name the
// project resource. So an address under such a noun can never be used as a home.
pub fn canonical_home(uri: &str) -> String {
    if !uri.contains(['?', '#']) {
        let marked = mark_flat_thread(uri);
        if let Some(home) = thread_agent_home(marked.as_deref().unwrap_or(uri)) {
            return home;
        }
    }
    if parse_uri(uri).is_some() {
        canonicalize_uri_identity(uri)
    } else {
        uri.to_string()
    }
}

pub fn same_home(left: &str, right: &str) -> bool {
    left == right || canonical_home(left) == canonical_home(right)
}

pub fn is_agent_home(uri: &str) -> bool {
    let canonical = canonical_home(uri);
    thread_agent_home(&canonical).is_some()
        || matches!(
            parse_uri(&canonical),
            Some(
                CairnResource::Node { .. }
                    | CairnResource::Task { .. }
                    | CairnResource::ProjectService { .. }
            )
        )
}

pub fn same_address(left: &str, right: &str) -> bool {
    left == right || canonicalize_uri_identity(left) == canonicalize_uri_identity(right)
}

// WHY: the stored spellings a SQL lookup must accept, as two binds so the statement has
// one shape. Both are the same text when there is only one spelling.
pub fn home_spellings(uri: &str) -> [String; 2] {
    let canonical = canonical_home(uri);
    let flat = flat_spelling(&canonical).unwrap_or_else(|| canonical.clone());
    [canonical, flat]
}

pub fn address_spellings(uri: &str) -> [String; 2] {
    let canonical = canonicalize_uri_identity(uri);
    let flat = flat_spelling(&canonical)
        .filter(|flat| canonicalize_uri_identity(flat) == canonical)
        .unwrap_or_else(|| canonical.clone());
    [canonical, flat]
}

#[cfg(test)]
mod tests;
