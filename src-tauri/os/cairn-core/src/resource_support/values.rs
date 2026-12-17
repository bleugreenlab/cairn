//! Values that cross the resource surface: what a read produces, what a
//! write reports, and the seed and question shapes the engine passes through it.

use cairn_common::read::{
    Affordance, BodyFormat, ImageBlock, NaturalUnit, SegmentKind, SegmentMeta,
};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::config::pack::{self, PackItem};
use crate::models::question::{PromptResolution, QuestionAnswer};
use crate::resource_support::paging::RecordPage;
use crate::threads::compaction::{RecordSections, TocEntry};
use cairn_tokenize::{count, Family};

/// A rendered grep body together with the counts of the COMPLETE result.
///
/// The counts are taken before the `offset`/`head_limit` window is applied.
/// Counting the printed body instead answers "how many did I print", while
/// every caller of an enumeration is asking "how many are there" — and a
/// truncated enumeration that reports its own size is indistinguishable from a
/// complete one, which is how a windowed grep talked a planner into a signature
/// change that missed three call sites.
///
/// [`Self::shown`] is the window's confession: `Some(n)` means the body carries
/// only `n` of [`Self::total_units`] results, and no reader may treat it as the
/// whole set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrepWindow {
    pub body: String,
    /// Matches in the complete result. `None` under `files_with_matches`, whose
    /// body carries no match dimension at all.
    pub match_count: Option<usize>,
    /// Files in the complete result.
    pub file_count: usize,
    /// Results rendered when the window elided some, counted in
    /// [`Self::unit_noun`]'s unit. `None` when the body is the whole result.
    pub shown: Option<usize>,
    /// The unit `head_limit` counts in this output mode.
    pub unit_noun: &'static str,
    /// Results in the complete set, in the window's own unit.
    pub total_units: usize,
    /// Where each result the body carries ends, in body lines (see
    /// `render_grep_rows`), so a budget cut can be recounted in results.
    pub unit_ends: Vec<usize>,
}

impl GrepWindow {
    /// Write these counts onto a grep segment's metadata, so the header suffix
    /// and the continue footer describe the complete result and say plainly how
    /// much of it the body carries.
    ///
    /// `file_dimension` is whether this target has a file count worth reporting:
    /// a grep over one named file (or one materialized body) does not — the
    /// caller already named it.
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

/// What asking returns to the asking call: the text the agent reads and, when
/// the answer arrived inline, the answers keyed by question index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuestionsOutcome {
    pub text: String,
    pub answers: Option<Vec<QuestionAnswer>>,
    /// The question's own URI, for a non-blocking ask.
    pub uri: Option<String>,
    /// The stored prompt's id, for a non-blocking ask: its exact identity,
    /// for a caller that binds the question it raised.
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

/// A recorded resolution as broadcast to an inline waiter: how the question
/// was resolved, its plain rendering, and the framed text the asker reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnsweredPrompt {
    pub resolution: PromptResolution,
    pub rendered: String,
    /// The resolution as the asker reads it, naming the question's URI and
    /// text so it still says which question after compaction.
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

/// The structured result of resolving a `cairn://` resource: separated content
/// and affordance, plus the natural-unit metadata the batch view layer needs to
/// window and to render the enriched header.
///
/// - `Line` documents/collections carry the unwindowed body; the view applies
///   `offset`/`limit` as a line window.
/// - `Record` collections (`/issues`, `/messages`) are already item-windowed by
///   the producer (SQL/cursor pushdown); the view must not re-window by lines.
pub struct RenderedResource {
    pub body_format: BodyFormat,
    pub content: String,
    pub natural_unit: NaturalUnit,
    pub unit_noun: Option<&'static str>,
    pub total_units: Option<usize>,
    pub shown_units: Option<usize>,
    /// `Line`: raw line offset (negative = tail). `Record`: item offset (>= 0).
    pub offset: Option<i64>,
    pub limit: Option<usize>,
    /// `Match`: real matches in the COMPLETE grep result (not context lines,
    /// and not reduced by a `head_limit` window). Drives the `[N matches]`
    /// header suffix for a universal-grep result.
    pub match_count: Option<usize>,
    /// `Match`: results the body carries when a `head_limit` window elided some
    /// of `total_units`. `None` when the body is the whole result.
    pub grep_shown: Option<usize>,
    pub record_prelude_lines: Option<usize>,
    /// `Record` with no countable total: the producer saw another page.
    pub more_records: bool,
    /// `Match`/`Record`/`Turn`: where each unit the body carries ends, in body
    /// lines (see `SegmentMeta::unit_ends`).
    pub unit_ends: Option<Vec<usize>>,
    pub affordance: Option<Affordance>,
    /// Image blocks (e.g. a browser screenshot) lifted into the read envelope
    /// alongside the text body. Empty for ordinary text resources.
    pub images: Vec<ImageBlock>,
    /// The read failed and `content` is its error: the read batch renders it
    /// as an `[error]` segment rather than a body.
    pub failed: bool,
    /// What the producer changed in the request to carry it out, one rendered
    /// `Adjusted:` line each (`cairn_common::adjustment`); the read batch shows
    /// them under the segment's header.
    pub adjustments: Vec<String>,
    /// `Record`: the address the continuation reads instead of the read
    /// address (`RecordPage::continue_at`).
    pub continue_at: Option<String>,
    /// How long the producer took, for one that states it; the read batch
    /// shows it in the segment header's suffix.
    pub elapsed: Option<std::time::Duration>,
    /// Lines about how the answer was reached, shown under the segment header
    /// after any adjustments and kept out of `content`.
    pub notes: Vec<String>,
}

impl RenderedResource {
    /// A `Line`-unit result the view windows by `offset`/`limit`.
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

    /// A read that failed, carrying its error and, when the resource resolved,
    /// its affordance block: a refusal is where the reader most needs the
    /// filters the resource takes.
    pub fn failed(error: String, affordance: Option<Affordance>) -> Self {
        Self {
            failed: true,
            ..Self::line(BodyFormat::Text, error, affordance, None, None)
        }
    }

    /// The body, or the failure the read reported. A renderer that composes a
    /// produced resource into a larger body passes its failure on rather than
    /// taking the error text for content.
    pub fn into_body(self) -> Result<String, String> {
        if self.failed {
            Err(self.content)
        } else {
            Ok(self.content)
        }
    }

    /// A `Match`-unit result: the universal grep already paginated the body by
    /// `head_limit`, so the view never re-windows it. The counts describe the
    /// COMPLETE result and `grep_shown` says how much of it the body carries,
    /// so a capped grep is never mistaken for an exhaustive one.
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

    /// A page of records the renderer paged itself with its own
    /// `offset`/`limit`. The view continues it in records, never in lines.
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

    /// A chat digest result: the producer already applied turn offset/limit.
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

/// Where each rendered turn ends: the line before the next `## Turn ` header,
/// and the last turn at the end of the body.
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

#[derive(Debug, Clone, PartialEq)]
pub struct ResourceAppliedChange {
    pub index: usize,
    pub target: String,
    pub mode: String,
    pub kind: String,
    pub summary: String,
    pub data: Option<serde_json::Value>,
    /// A create-pr artifact stored under the caller's held store lock, whose
    /// pull-request sync the caller runs once it releases the lock.
    pub deferred_pr_sync: Option<crate::merge_requests::artifact_sync::DeferredPrSync>,
    /// A resume-gate version this item stored, which the calling `write`
    /// parks on once the batch has applied.
    pub resume_gate: Option<crate::execution::gates::resume_gate::ResumeGateWrite>,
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

/// How a caller names one question: its canonical URI, or its prompt id.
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
    // One deterministic family makes the configured bound stable even when the
    // consuming model changes. Precision across model tokenizers is not the goal.
    count(text, Family::V5) as usize
}

/// Where a replacement seed's source ends. `thread` selects the thread seed
/// shape, decided by the same capability a forced reseed uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacementCut {
    pub boundary: ReplacementBoundary,
    pub thread: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplacementBoundary {
    /// Strictly before item `item_ordinal` of event `event_id`, created at
    /// `cut_at` (epoch seconds): the history a correction replaces from.
    Before {
        event_id: String,
        item_ordinal: i64,
        cut_at: i64,
    },
    /// Every row of one complete read of active history, which must be at
    /// installed `revision`: the retained prefix, each correction and its
    /// generated effects notice, and what followed. A launch composing it
    /// writes its own input afterwards, so that input is never part of it.
    ActiveTip { revision: i64 },
}

/// Which turns a seed carries verbatim, numbered as its `## Recent` section
/// labels them: by position in the job's whole turn sequence, so a rebuilt
/// agent reading "turns 40–42 of 42" knows the rest are behind addresses.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerbatimTurns {
    /// Zero-based indices of the kept turns, ascending.
    pub kept: Vec<usize>,
    /// How many turns the history held when the seed was composed.
    pub total: usize,
}

impl VerbatimTurns {
    /// `turns 12, 40–42 of 42`, as one-based ranges.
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

/// A composed non-thread node seed and the turns it keeps verbatim.
pub struct NodeSeed {
    pub content: String,
    pub verbatim: VerbatimTurns,
}

/// A composed thread seed, and the two measurements that price it.
pub struct ThreadSeed {
    /// The seed body: record, table of contents, verbatim window.
    pub content: String,
    /// The turns the `## Recent` section carries verbatim.
    pub verbatim: VerbatimTurns,
    /// `P` — what the turns this composition would drop weigh verbatim.
    pub source_bytes: i64,
    /// `p` — what those same turns weigh as table-of-contents lines.
    pub candidate_bytes: i64,
    /// The whole table of contents: entries carried forward plus new ones.
    pub entries: Vec<TocEntry>,
    /// How many entries this composition newly generated.
    pub new_entries: usize,
    pub compacted_through_block: Option<i64>,
    pub recency_start_block: i64,
    /// Marks this composition folded into chapters.
    pub consumed_child_issue_ids: Vec<String>,
    /// The session this seed was composed against. A generation recording it
    /// stays pending until the job leaves that session, which is what makes a
    /// failed rotation retryable.
    pub source_session_id: String,
    pub minted_eras: Vec<crate::threads::compaction::EraMint>,
    pub record_bytes: i64,
    /// What each of the record's sections weighed, summing to `record_bytes`.
    pub record_sections: RecordSections,
    pub eras_through_seq: Option<i64>,
    /// The installed replacement revision of the active history this seed read.
    pub history_revision: i64,
}

/// What one pack mutation did, in the terms the catalog itself uses.
///
/// The human `summary` is what an agent's write reports; every other field is
/// the same facts in a form a settings screen can act on, so the two surfaces
/// cannot describe one action differently.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PackMutationResult {
    /// `install`, `update`, `restore`, `uninstall`, `remove-item`, or `reset-item`.
    pub action: String,
    pub pack_id: String,
    /// Workspace-relative paths a sync wrote or retired.
    pub changed_paths: Vec<String>,
    /// Paths an uninstall deleted.
    pub removed_paths: Vec<String>,
    /// Bare names this pack now shares with another installed pack. Resolving
    /// one is refused until something local defines it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collisions: Vec<pack::PackCollision>,
    /// Items a restore brought back.
    pub restored_items: Vec<PackItem>,
    /// The single item a removal took out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_item: Option<PackItem>,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

/// A project write that reaches a path outside the worktree.
pub struct ProjectCrossing {
    pub path: PathBuf,
    /// Whether a caller with no run (the operator's own shell, holding this
    /// home's local secret) may proceed. An export only reads the database that
    /// caller already owns and writes where it says, so it may; creating a
    /// project or running git on one still needs an authenticated run.
    pub ambient_allowed: bool,
}

/// A resource batch lowered to ordinary logical file mutations at one immutable head.
pub struct ResourceFilePlan {
    /// One file carrier per original caller item. Carriers enumerate the paths
    /// for authorization and hashing; mutations below carry the prepared bytes.
    pub changes: Vec<crate::callback::types::ChangeItem>,
    /// The checkout head the in-tree effects were planned against; empty when
    /// the plan carries only store effects.
    pub commit_id: String,
    /// In-tree checkout effects, keyed by original item index.
    pub mutations: std::collections::BTreeMap<usize, Vec<ResourceFileMutation>>,
    /// Effects bound for a Workspace project's configuration store. Its indices
    /// keep their original resource items in `changes`: they are published as
    /// one store transaction, never as checkout files.
    pub workspace: Option<ResourceStorePlan>,
}

/// Library effects planned against one immutable configuration-store commit.
/// Paths are store-relative (`skills/x/SKILL.md`, never under `.cairn/`).
pub struct ResourceStorePlan {
    pub project_id: String,
    /// The store commit the effects were planned against; publication is
    /// refused if the store has moved since.
    pub sha: String,
    pub mutations: std::collections::BTreeMap<usize, Vec<ResourceFileMutation>>,
}

impl ResourceStorePlan {
    /// Bind a preview to the planned store commit and every synthesized byte, so
    /// an apply after any store change, or with different effects, is stale.
    pub fn effects_hash(&self) -> ResourceTargetHash {
        use sha2::{Digest, Sha256};
        // Hash under tree-relative names so provenance timestamps are treated
        // as volatile exactly as they are for in-tree effects.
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

    /// Every planned effect in item order, as one store transaction applies it:
    /// a later item's bytes for a path supersede an earlier one's.
    pub fn store_effects(&self) -> Vec<cairn_core_base::project_config_store::StoreEffect> {
        use cairn_core_base::project_config_store::StoreEffect;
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

/// The preview hash kind that binds a Workspace library plan.
pub const WORKSPACE_EFFECTS_KIND: &str = "workspace-effects";

/// One file effect synthesized by a resource authoring operation. Its expected
/// bytes belong to the in-flight logical view immediately before this item.
#[derive(Clone)]
pub struct ResourceFileMutation {
    pub path: String,
    pub before: Option<Vec<u8>>,
    pub after: Option<Vec<u8>>,
}

impl ResourceFilePlan {
    /// Bind a preview to all synthesized after-bytes, including inherited host
    /// definitions and binary assets. Only clock-generated provenance timestamps
    /// are volatile; every other metadata field remains part of the digest.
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
