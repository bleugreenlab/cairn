use std::collections::BTreeSet;

use super::SelectionRecord;

#[derive(Debug, Clone, Default)]
pub struct ResolvedConstraints {
    pub same_band_as: Option<(String, SelectionRecord)>,
    pub different_maker_from: Option<(String, SelectionRecord)>,
    pub fork_provider: Option<String>,
    pub excluded_providers: BTreeSet<String>,
}
