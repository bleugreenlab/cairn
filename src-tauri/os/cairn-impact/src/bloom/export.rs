use super::Ranking;

pub(super) fn json(ranking: &Ranking) -> serde_json::Result<String> {
    serde_json::to_string_pretty(ranking)
}
