use std::sync::OnceLock;

use serde::Deserialize;

use super::{Rule, LOG_TARGET};

const CHECKED_IN: &str = include_str!("../../../plan-audit-allowlist.toml");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AllowKind {
    Debt,
    Deliberate,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllowEntry {
    pub file: String,
    pub rule: String,
    pub table: String,
    pub statement: String,
    pub kind: AllowKind,
    pub issue: String,
    pub reason: String,
}

impl AllowEntry {
    fn names(&self, file: &str, rule: Rule, table: &str, statement: &str) -> bool {
        self.statement == statement
            && self.file == file
            && self.table == table
            && self.rule == rule.as_str()
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    #[serde(default)]
    allow: Vec<AllowEntry>,
}

pub fn parse_allowlist(text: &str) -> Result<Vec<AllowEntry>, String> {
    toml::from_str::<Document>(text)
        .map(|document| document.allow)
        .map_err(|error| error.to_string())
}

pub fn allowlist() -> &'static [AllowEntry] {
    static LIST: OnceLock<Vec<AllowEntry>> = OnceLock::new();
    LIST.get_or_init(|| {
        parse_allowlist(CHECKED_IN).unwrap_or_else(|error| {
            log::error!(
                target: LOG_TARGET,
                "plan audit: plan-audit-allowlist.toml does not parse, so every gating finding \
                 stays a WARN: {error}"
            );
            Vec::new()
        })
    })
}

pub fn entry_for<'a>(
    entries: &'a [AllowEntry],
    file: &str,
    rule: Rule,
    table: &str,
    statement: &str,
) -> Option<&'a AllowEntry> {
    entries
        .iter()
        .find(|entry| entry.names(file, rule, table, statement))
}
