//! Grant identifiers as stored.

pub fn stored_grant_id(id: &str) -> String {
    if uuid::Uuid::parse_str(id).is_ok() {
        return id.to_string();
    }
    unigram::UnigramId::<16>::recover(id)
        .map(|words| uuid::Uuid::from_bytes(words.into_bytes()).to_string())
        .unwrap_or_else(|_| id.to_string())
}
