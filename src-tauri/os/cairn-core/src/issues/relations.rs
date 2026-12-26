pub use cairn_db::relations::*;

pub fn cites(text: &str, project: &str, number: i64) -> bool {
    [
        format!("{project}/{number}"),
        format!("cairn://p/{project}/{number}"),
    ]
    .iter()
    .any(|reference| {
        text.match_indices(reference).any(|(start, matched)| {
            let before = text[..start].chars().next_back();
            let after = text[start + matched.len()..].chars().next();
            !before.is_some_and(|c| c.is_alphanumeric() || "_-/:.".contains(c))
                && !after.is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '-')
        })
    })
}
