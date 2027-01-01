use cairn_common::read::{
    Affordance, BodyFormat, ImageBlock, NaturalUnit, SegmentKind, SegmentMeta,
};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::resource_support::paging::RecordPage;
use crate::threads::compaction::{RecordSections, TocEntry};
use cairn_db::models::question::{PromptResolution, QuestionAnswer};
use cairn_packs::{self as pack, PackItem};
use cairn_tokenize::{count, Family};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrepWindow {
    pub body: String,
    pub match_count: Option<usize>,
    pub file_count: usize,
    pub shown: Option<usize>,
    pub unit_noun: &'static str,
    pub total_units: usize,
    pub unit_ends: Vec<usize>,
    pub hits: Vec<(String, u64)>,
}

impl GrepWindow {
    pub const BODY_FORMAT: BodyFormat = BodyFormat::Matches;

    pub fn segment_meta(&self, uri: impl Into<String>, file_dimension: bool) -> SegmentMeta {
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::Grep,
            NaturalUnit::Match,
            Self::BODY_FORMAT,
        );
        meta.match_count = self.match_count;
        meta.file_count = file_dimension.then_some(self.file_count);
        meta.total_units = Some(self.total_units);
        meta.unit_noun = Some(self.unit_noun.to_string());
        meta.grep_shown = self.shown;
        meta.unit_ends = Some(self.unit_ends.clone());
        meta
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuestionsOutcome {
    pub text: String,
    pub answers: Option<Vec<QuestionAnswer>>,
    pub uri: Option<String>,
    pub prompt_id: Option<String>,
}

impl From<String> for QuestionsOutcome {
    fn from(text: String) -> Self {
        Self {
            text,
            answers: None,
            uri: None,
            prompt_id: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnsweredPrompt {
    pub resolution: PromptResolution,
    pub rendered: String,
    pub framed: String,
    pub uri: Option<String>,
}

impl From<AnsweredPrompt> for QuestionsOutcome {
    fn from(answered: AnsweredPrompt) -> Self {
        Self {
            text: answered.framed,
            answers: answered
                .resolution
                .answers()
                .map(|answers| answers.clone().into_answers()),
            uri: answered.uri,
            prompt_id: None,
        }
    }
}

pub struct RenderedResource {
    pub body_format: BodyFormat,
    pub content: String,
    pub natural_unit: NaturalUnit,
    pub unit_noun: Option<&'static str>,
    pub total_units: Option<usize>,
    pub shown_units: Option<usize>,
    pub offset: Option<i64>,
    pub limit: Option<usize>,
    pub match_count: Option<usize>,
    pub grep_shown: Option<usize>,
    pub record_prelude_lines: Option<usize>,
    pub more_records: bool,
    pub unit_ends: Option<Vec<usize>>,
    pub affordance: Option<Affordance>,
    pub images: Vec<ImageBlock>,
    pub failed: bool,
    pub adjustments: Vec<String>,
    pub continue_at: Option<String>,
    pub elapsed: Option<std::time::Duration>,
    pub notes: Vec<String>,
}

impl RenderedResource {
    pub fn line(
        body_format: BodyFormat,
        content: String,
        affordance: Option<Affordance>,
        offset: Option<i64>,
        limit: Option<usize>,
    ) -> Self {
        Self {
            body_format,
            content,
            natural_unit: NaturalUnit::Line,
            unit_noun: None,
            total_units: None,
            shown_units: None,
            offset,
            limit,
            match_count: None,
            grep_shown: None,
            record_prelude_lines: None,
            more_records: false,
            unit_ends: None,
            affordance,
            images: Vec::new(),
            failed: false,
            adjustments: Vec::new(),
            continue_at: None,
            elapsed: None,
            notes: Vec::new(),
        }
    }

    pub fn failed(error: String, affordance: Option<Affordance>) -> Self {
        Self {
            failed: true,
            ..Self::line(BodyFormat::Text, error, affordance, None, None)
        }
    }

    pub fn into_body(self) -> Result<String, String> {
        if self.failed {
            Err(self.content)
        } else {
            Ok(self.content)
        }
    }

    pub fn grep(window: GrepWindow, affordance: Option<Affordance>) -> Self {
        Self {
            body_format: GrepWindow::BODY_FORMAT,
            content: window.body,
            natural_unit: NaturalUnit::Match,
            unit_noun: Some(window.unit_noun),
            total_units: Some(window.total_units),
            shown_units: None,
            offset: None,
            limit: None,
            match_count: window.match_count,
            grep_shown: window.shown,
            record_prelude_lines: None,
            more_records: false,
            unit_ends: Some(window.unit_ends),
            affordance,
            images: Vec::new(),
            failed: false,
            adjustments: Vec::new(),
            continue_at: None,
            elapsed: None,
            notes: Vec::new(),
        }
    }

    pub fn record(
        body_format: BodyFormat,
        page: RecordPage,
        affordance: Option<Affordance>,
    ) -> Self {
        Self {
            body_format,
            content: page.body,
            natural_unit: NaturalUnit::Record,
            unit_noun: Some(page.noun),
            total_units: page.total,
            shown_units: Some(page.shown),
            offset: Some(page.offset as i64),
            limit: page.limit,
            match_count: None,
            grep_shown: None,
            record_prelude_lines: page.prelude_lines,
            more_records: page.total.is_none() && page.more,
            unit_ends: page.unit_ends,
            affordance,
            images: Vec::new(),
            failed: false,
            adjustments: Vec::new(),
            continue_at: page.continue_at,
            elapsed: None,
            notes: Vec::new(),
        }
    }

    pub fn turns(
        body_format: BodyFormat,
        content: String,
        shown_units: usize,
        offset: usize,
        limit: Option<usize>,
        total_units: usize,
        affordance: Option<Affordance>,
    ) -> Self {
        Self {
            body_format,
            natural_unit: NaturalUnit::Turn,
            unit_noun: Some("turns"),
            total_units: Some(total_units),
            shown_units: Some(shown_units),
            offset: Some(offset as i64),
            limit,
            match_count: None,
            grep_shown: None,
            record_prelude_lines: None,
            more_records: false,
            unit_ends: Some(rendered_chat_turn_ends(&content)),
            content,
            affordance,
            images: Vec::new(),
            failed: false,
            adjustments: Vec::new(),
            continue_at: None,
            elapsed: None,
            notes: Vec::new(),
        }
    }
}

pub fn rendered_chat_turn_ends(content: &str) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut lines = 0;
    for line in content.lines() {
        if line.starts_with("## Turn ") {
            if let Some(open) = ends.last_mut() {
                *open = lines;
            }
            ends.push(0);
        }
        lines += 1;
    }
    if let Some(last) = ends.last_mut() {
        *last = lines;
    }
    ends
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceTargetHash {
    pub target: String,
    pub kind: String,
    pub exists: bool,
    pub hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeGateWrite {
    pub job_id: String,
    pub output_name: String,
    pub version: i64,
    pub artifact_uri: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResourceAppliedChange {
    pub index: usize,
    pub target: String,
    pub mode: String,
    pub kind: String,
    pub summary: String,
    pub data: Option<serde_json::Value>,
    pub deferred_pr_sync: Option<crate::merge_requests::artifact_sync::DeferredPrSync>,
    pub resume_gate: Option<ResumeGateWrite>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceMutationFailure {
    pub index: usize,
    pub target: String,
    pub mode: String,
    pub kind: String,
    pub error: String,
}

pub type ResourceMutationResult<T> = Result<T, ResourceMutationFailure>;

pub enum QuestionRef<'a> {
    Uri(&'a str),
    Prompt(&'a str),
}

#[derive(Debug, Clone, Copy)]
pub struct SeedPolicy {
    pub budget_tokens: usize,
    pub inline_eras: usize,
}

impl Default for SeedPolicy {
    fn default() -> Self {
        Self {
            budget_tokens: 12_000,
            inline_eras: 3,
        }
    }
}

pub fn seed_tokens(text: &str) -> usize {
    // WHY: A fixed token family keeps the seed budget stable across consuming models.
    count(text, Family::V5) as usize
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacementCut {
    pub boundary: ReplacementBoundary,
    pub thread: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplacementBoundary {
    Before {
        event_id: String,
        item_ordinal: i64,
        cut_at: i64,
    },
    ActiveTip {
        revision: i64,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerbatimTurns {
    pub kept: Vec<usize>,
    pub total: usize,
}

impl VerbatimTurns {
    pub fn describe(&self) -> String {
        if self.kept.is_empty() {
            return format!("none of {} turns", self.total);
        }
        let mut ranges: Vec<(usize, usize)> = Vec::new();
        for &index in &self.kept {
            match ranges.last_mut() {
                Some((_, end)) if *end + 1 == index => *end = index,
                _ => ranges.push((index, index)),
            }
        }
        let rendered: Vec<String> = ranges
            .iter()
            .map(|&(start, end)| {
                if start == end {
                    format!("{}", start + 1)
                } else {
                    format!("{}–{}", start + 1, end + 1)
                }
            })
            .collect();
        let noun = if self.kept.len() == 1 {
            "turn"
        } else {
            "turns"
        };
        format!("{noun} {} of {}", rendered.join(", "), self.total)
    }
}

pub struct NodeSeed {
    pub content: String,
    pub verbatim: VerbatimTurns,
    pub handoff: Option<String>,
}

pub struct ThreadSeed {
    pub content: String,
    pub verbatim: VerbatimTurns,
    pub source_bytes: i64,
    pub candidate_bytes: i64,
    pub entries: Vec<TocEntry>,
    pub new_entries: usize,
    pub compacted_through_block: Option<i64>,
    pub recency_start_block: i64,
    pub consumed_child_issue_ids: Vec<String>,
    pub source_session_id: String,
    pub minted_eras: Vec<crate::threads::compaction::EraMint>,
    pub record_bytes: i64,
    pub record_sections: RecordSections,
    pub eras_through_seq: Option<i64>,
    pub history_revision: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PackMutationResult {
    pub action: String,
    pub pack_id: String,
    pub changed_paths: Vec<String>,
    pub removed_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collisions: Vec<pack::PackCollision>,
    pub restored_items: Vec<PackItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_item: Option<PackItem>,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

pub struct ProjectCrossing {
    pub path: PathBuf,
    pub ambient_allowed: bool,
}

pub struct ResourceFilePlan {
    pub changes: Vec<cairn_common::contract::ChangeItem>,
    pub commit_id: String,
    pub mutations: std::collections::BTreeMap<usize, Vec<ResourceFileMutation>>,
    pub workspace: Option<ResourceStorePlan>,
}

pub struct ResourceStorePlan {
    pub project_id: String,
    pub sha: String,
    pub mutations: std::collections::BTreeMap<usize, Vec<ResourceFileMutation>>,
}

impl ResourceStorePlan {
    pub fn effects_hash(&self) -> ResourceTargetHash {
        use sha2::{Digest, Sha256};
        // WHY: resource_file_effects_hash treats provenance timestamps as volatile only under tree-relative paths.
        let tree_relative = self
            .mutations
            .iter()
            .map(|(index, files)| {
                let files = files
                    .iter()
                    .map(|file| ResourceFileMutation {
                        path: cairn_config::project_source::tree_rel(&file.path),
                        before: None,
                        after: file.after.clone(),
                    })
                    .collect();
                (*index, files)
            })
            .collect();
        let effects = resource_file_effects_hash(&tree_relative);
        let mut hash = Sha256::new();
        for part in [
            "workspace-effects",
            self.project_id.as_str(),
            self.sha.as_str(),
            effects.hash.as_str(),
        ] {
            hash.update((part.len() as u64).to_le_bytes());
            hash.update(part.as_bytes());
        }
        ResourceTargetHash {
            target: format!("workspace-effects:{}", self.project_id),
            kind: WORKSPACE_EFFECTS_KIND.into(),
            exists: true,
            hash: format!("{:x}", hash.finalize()),
        }
    }

    pub fn store_effects(&self) -> Vec<crate::project_config_store::StoreEffect> {
        use crate::project_config_store::StoreEffect;
        self.mutations
            .values()
            .flatten()
            .map(|file| match &file.after {
                Some(bytes) => StoreEffect::Write {
                    path: file.path.clone(),
                    bytes: bytes.clone(),
                },
                None => StoreEffect::Delete {
                    path: file.path.clone(),
                },
            })
            .collect()
    }
}

pub const WORKSPACE_EFFECTS_KIND: &str = "workspace-effects";

#[derive(Clone)]
pub struct ResourceFileMutation {
    pub path: String,
    pub before: Option<Vec<u8>>,
    pub after: Option<Vec<u8>>,
}

impl ResourceFilePlan {
    pub fn effects_hash(&self) -> ResourceTargetHash {
        resource_file_effects_hash(&self.mutations)
    }
}

pub fn resource_file_effects_hash(
    mutations: &std::collections::BTreeMap<usize, Vec<ResourceFileMutation>>,
) -> ResourceTargetHash {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for (index, files) in mutations {
        hash.update((*index as u64).to_le_bytes());
        let mut files = files.iter().collect::<Vec<_>>();
        files.sort_by(|left, right| left.path.cmp(&right.path));
        for file in files {
            hash.update((file.path.len() as u64).to_le_bytes());
            hash.update(file.path.as_bytes());
            match &file.after {
                None => hash.update([0]),
                Some(content) => {
                    hash.update([1]);
                    let mut canonical = None;
                    let provenance = file
                        .path
                        .strip_prefix(&cairn_config::project_source::tree_rel("skills/"))
                        .and_then(|relative| relative.split_once('/'))
                        .is_some_and(|(id, tail)| !id.is_empty() && tail == ".meta.json");
                    if provenance {
                        if let Ok(mut metadata) =
                            serde_json::from_slice::<serde_json::Value>(content)
                        {
                            if let Some(object) = metadata.as_object_mut() {
                                object.remove("created_at");
                                object.remove("updated_at");
                                canonical = serde_json::to_vec(&metadata).ok();
                            }
                        }
                    }
                    let bytes = canonical.as_deref().unwrap_or(content);
                    hash.update((bytes.len() as u64).to_le_bytes());
                    hash.update(bytes);
                }
            }
        }
    }
    ResourceTargetHash {
        target: "resource-effects".into(),
        kind: "resource-effects".into(),
        exists: true,
        hash: format!("{:x}", hash.finalize()),
    }
}
