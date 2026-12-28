use serde::{Deserialize, Serialize};

use crate::manifest::{ItemRuns, PackAuthor, PackFormat, PackItemKind};
use crate::server_config::McpServerConfig;

pub const INDEX_FORMAT: &str = "cairn-library-index/1";
pub const INDEX_FILE: &str = "index.json";
pub const SIGNATURE_FILE: &str = "index.json.signatures";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LibraryIndex {
    pub format: String,
    pub source: IndexSource,
    pub serial: u64,
    pub generated_at: String,
    pub entries: Vec<IndexEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl LibraryIndex {
    pub fn entry(&self, id: &str) -> Option<&IndexEntry> {
        self.entries.iter().find(|entry| entry.id == id)
    }

    // WHY: CI signs these exact bytes and `verify_index` checks the raw file, so key order,
    // indentation and the trailing newline are signed content; the golden vector pins them.
    pub fn to_canonical_json(&self) -> Result<String, String> {
        let value = serde_json::to_value(self)
            .map_err(|e| format!("Failed to serialize library index: {e}"))?;
        let mut text = serde_json::to_string_pretty(&crate::canonical_json(value))
            .map_err(|e| format!("Failed to serialize library index: {e}"))?;
        text.push('\n');
        Ok(text)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexSource {
    pub url: String,
    #[serde(rename = "ref")]
    pub git_ref: String,
    pub commit: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexEntry {
    pub id: String,
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<PackAuthor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub homepage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keywords: Vec<String>,
    pub format: PackFormat,
    pub origin: EntryOrigin,
    pub content_hash: String,
    #[serde(deserialize_with = "crate::skip_recipe_items")]
    pub items: Vec<IndexItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl IndexEntry {
    pub fn is_selection(&self) -> bool {
        self.items.iter().any(|item| item.from.is_some())
    }

    pub fn runs(&self) -> ItemRuns {
        self.items
            .iter()
            .map(|item| item.runs)
            .max()
            .unwrap_or_default()
    }

    pub fn item(&self, kind: PackItemKind, id: &str) -> Option<&IndexItem> {
        self.items
            .iter()
            .find(|item| item.kind == kind && item.id == id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum EntryOrigin {
    Source {
        path: String,
    },
    Upstream {
        url: String,
        commit: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        path: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexItem {
    pub kind: PackItemKind,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    pub hash: String,
    pub runs: ItemRuns,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition: Option<McpServerConfig>,
}
