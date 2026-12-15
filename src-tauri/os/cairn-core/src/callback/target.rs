#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetFamily {
    Resource,
    File,
}

pub fn invalid_target_error(target: &str) -> String {
    format!(
        "Invalid target: expected cairn://... or file:...; use file:relative/path (logical project-relative), file:/absolute/path, or bare file: for the logical project root instead of '{target}'"
    )
}

pub fn target_family(target: &str) -> Result<TargetFamily, String> {
    // One classification rule, shared with the validator in cairn-common.
    use cairn_common::change_validation::{classify_target, TargetKind};
    match classify_target(target) {
        TargetKind::Resource => Ok(TargetFamily::Resource),
        TargetKind::File => Ok(TargetFamily::File),
        TargetKind::Invalid => Err(invalid_target_error(target)),
    }
}

pub fn target_is_rebase(target: &str) -> bool {
    cairn_uri::parse_uri(target)
        .and_then(|parsed| cairn_uri::delegate_thread_descendant(parsed).ok())
        .is_some_and(|resource| matches!(resource, cairn_uri::CairnResource::NodeRebase { .. }))
}

/// [`target_is_rebase`] for a target as a transcript recorded it, which may still
/// be home-relative. Only the address's shape is read, so any node home answers.
pub(crate) fn recorded_target_is_rebase(target: &str) -> bool {
    match crate::resource_support::home::resolve_home_relative_against(
        "cairn://p/any/1/1/any",
        target,
    ) {
        Some(canonical) => target_is_rebase(&canonical),
        None => target_is_rebase(target),
    }
}
