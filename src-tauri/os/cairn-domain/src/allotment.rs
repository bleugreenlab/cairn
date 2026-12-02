//! Model pools, the capability ladder, and allotments.
//!
//! A **pool** is a named set of models the user owns. A *band* pool is one
//! rung of the **ladder**: an unordered set of models the operator considers
//! equally capable. Bands are ranked by where they appear in `pools`, highest
//! first, and by nothing else; inside a band selection takes the cheapest
//! supply. A *set* pool is hand-picked. `sm`, `md` and `lg` are seeded band
//! pools, not built-in meanings: the user may rename or delete them.
//!
//! An **allotment** is what a definition or recipe node names: any union of
//! pools and specific `provider/model` pairs (`models: [sm, md, lg]`,
//! `models: [lg, claude/fable]`). Selection chooses inside it; a model named
//! directly is a statement of intent and is never replaced by another.
//!
//! This module is configuration only: the shapes, their grammar and
//! validation, how an allotment expands into candidates on bands, and the
//! conversions from the shapes it replaced (the tier x provider preset grid,
//! and numeric ladder levels). Choosing among candidates (requirement,
//! constraints, supply) belongs to cairn-core.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{Model, ModelSelection, Preset, PresetOptionValue, RuntimeExtras};

/// The `models` settings key.
///
/// Reading it converts the retired numeric shape (band pools with
/// `band: {min}` and ladder entries with a `level`), so every reader sees
/// bands; see [`read_models`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", try_from = "ModelsFile")]
pub struct ModelsConfig {
    /// Band pools, highest first, and set pools.
    #[serde(default)]
    pub pools: Vec<Pool>,
    #[serde(default)]
    pub ladder: Vec<Rung>,
    /// The allotment of a definition that names none.
    #[serde(default = "default_default_models")]
    pub default_models: Vec<AllotmentEntry>,
    /// What the one-time conversion from tiers could not carry over exactly,
    /// shown once on the Models page until the user dismisses it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conversion_notes: Vec<String>,
}

fn default_default_models() -> Vec<AllotmentEntry> {
    vec![AllotmentEntry::Pool("md".to_string())]
}

impl Default for ModelsConfig {
    fn default() -> Self {
        Self {
            pools: Vec::new(),
            ladder: Vec::new(),
            default_models: default_default_models(),
            conversion_notes: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelsFile {
    #[serde(default)]
    pools: Vec<PoolFile>,
    #[serde(default)]
    ladder: Vec<RungFile>,
    #[serde(default = "default_default_models")]
    default_models: Vec<AllotmentEntry>,
    #[serde(default)]
    conversion_notes: Vec<String>,
}

impl TryFrom<ModelsFile> for ModelsConfig {
    type Error = String;

    fn try_from(file: ModelsFile) -> Result<Self, String> {
        let (pools, ladder, _) = read_models(file.pools, file.ladder, false)?;
        Ok(Self {
            pools,
            ladder,
            default_models: file.default_models,
            conversion_notes: file.conversion_notes,
        })
    }
}

/// A named set of models.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "PoolFile", into = "PoolFile")]
pub struct Pool {
    pub id: String,
    /// What the Models page calls it (`Large` for `lg`); the id when unset.
    /// Renaming changes this alone, so definitions naming the id still read.
    pub name: Option<String>,
    pub description: String,
    pub kind: PoolKind,
}

impl Pool {
    /// The name a person reads: `name`, else the id.
    pub fn label(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.id)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum PoolKind {
    /// The ladder entries whose `band` is this pool's id. Its rank is its
    /// place among the band pools.
    Band,
    /// Hand-picked models.
    Set { members: Vec<ModelSelection> },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PoolFile {
    id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    band: Option<BandFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    members: Option<Vec<String>>,
}

/// `band: true`, or the retired `band: {min: ..}` a `models` read converts.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum BandFile {
    Flag(bool),
    Retired { min: f64 },
}

impl TryFrom<PoolFile> for Pool {
    type Error = String;

    fn try_from(file: PoolFile) -> Result<Self, String> {
        let band = match file.band {
            Some(BandFile::Flag(flag)) => flag,
            Some(BandFile::Retired { .. }) => {
                return Err(format!(
                    "pool '{}' has `band: {{ min: .. }}`, which was retired; write `band: true`: bands rank by their order in `pools`, highest first",
                    file.id
                ))
            }
            None => false,
        };
        let kind = match (band, file.members) {
            (true, None) => PoolKind::Band,
            (false, Some(members)) => PoolKind::Set {
                members: members
                    .iter()
                    .map(|member| parse_model_ref(member))
                    .collect::<Result<_, _>>()?,
            },
            (true, Some(_)) => {
                return Err(format!(
                    "pool '{}' has both `band` and `members`; a pool is a band of the ladder or a hand-picked set, not both",
                    file.id
                ))
            }
            (false, None) => {
                return Err(format!(
                    "pool '{}' needs `band: true` or `members: [provider/model, ..]`",
                    file.id
                ))
            }
        };
        Ok(Pool {
            id: file.id,
            name: file.name.filter(|name| !name.trim().is_empty()),
            description: file.description,
            kind,
        })
    }
}

impl From<Pool> for PoolFile {
    fn from(pool: Pool) -> Self {
        let (band, members) = match pool.kind {
            PoolKind::Band => (Some(BandFile::Flag(true)), None),
            PoolKind::Set { members } => (None, Some(members.iter().map(model_ref).collect())),
        };
        PoolFile {
            id: pool.id,
            name: pool.name,
            description: pool.description,
            band,
            members,
        }
    }
}

/// One model's band and how it launches.
///
/// A rung carries no effort: effort is a property of the work, so a launch
/// takes its requirement's effort, else the provider's default.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Rung {
    #[serde(
        serialize_with = "serialize_model_ref",
        deserialize_with = "deserialize_model_ref"
    )]
    pub model: ModelSelection,
    /// The band pool it belongs to. `None` keeps the entry's launch options
    /// without putting it in any band.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub band: Option<String>,
    /// Launch options other than effort (`serviceTier`, `fastMode`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub options: BTreeMap<String, PresetOptionValue>,
}

impl Rung {
    /// The non-effort launch options as the runtime bag a launch reads.
    pub fn option_extras(&self) -> RuntimeExtras {
        Preset {
            model: self.model.model.clone(),
            options: self
                .options
                .iter()
                .filter(|(key, _)| key.as_str() != EFFORT_OPTION)
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        }
        .to_extras()
    }
}

const EFFORT_OPTION: &str = "reasoningEffort";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RungFile {
    #[serde(deserialize_with = "deserialize_model_ref")]
    model: ModelSelection,
    #[serde(default)]
    band: Option<String>,
    /// The retired numeric position a `models` read converts to a band.
    #[serde(default)]
    level: Option<RetiredLevel>,
    #[serde(default)]
    options: BTreeMap<String, PresetOptionValue>,
}

/// A retired ladder level: a bare number, or `{value, source?, from?}`.
#[derive(Deserialize)]
#[serde(untagged)]
enum RetiredLevel {
    Bare(f64),
    Sourced { value: f64 },
}

impl RetiredLevel {
    fn value(&self) -> f64 {
        match self {
            Self::Bare(value) | Self::Sourced { value } => *value,
        }
    }
}

/// Where a level fell when no band of the file being read says: equal
/// spacing over the seeded bands, which is the spacing seeded workspaces had.
const SEED_LEVEL_MINS: &[(&str, f64)] = &[("xl", 0.75), ("lg", 0.5), ("md", 0.25), ("sm", 0.0)];

/// Ladder entries whose retired numeric `level` could not yet be placed in a
/// band, kept with that level for [`ModelsOverlay::resolve_retired_levels`].
type RetiredLevels = Vec<(ModelSelection, f64)>;

/// Pools and ladder entries as read, with the retired numeric shape
/// converted: band pools that carried `band: {min}` are ordered by it,
/// highest first, and become `band: true` (a seeded id gains its name); a
/// ladder entry's `level` becomes the band whose `[min, next min)` holds it,
/// a level below every min going to the lowest band. An entry's own `band`
/// wins over its level, and no entry is ever dropped.
///
/// The mins come from this file's retired bands. A workspace file with none
/// spaces its own band pools evenly, else uses [`SEED_LEVEL_MINS`]. A project
/// overlay with none (one that only moved models) cannot know the band table
/// it was written against, so with `defer` its levels come back unresolved,
/// for [`ModelsOverlay::resolve_retired_levels`] to place against the
/// workspace's.
fn read_models(
    pools: Vec<PoolFile>,
    ladder: Vec<RungFile>,
    defer: bool,
) -> Result<(Vec<Pool>, Vec<Rung>, RetiredLevels), String> {
    let mut retired: Vec<(f64, PoolFile)> = Vec::new();
    let mut rest: Vec<PoolFile> = Vec::new();
    for mut pool in pools {
        match pool.band {
            Some(BandFile::Retired { min }) => {
                pool.band = Some(BandFile::Flag(true));
                if pool.name.is_none() {
                    pool.name = seed_band_name(&pool.id).map(str::to_string);
                }
                retired.push((min, pool));
            }
            _ => rest.push(pool),
        }
    }
    retired.sort_by(|left, right| right.0.total_cmp(&left.0));
    let mut mins: Vec<(String, f64)> = retired
        .iter()
        .map(|(min, pool)| (pool.id.clone(), *min))
        .collect();
    let pools: Vec<PoolFile> = retired
        .into_iter()
        .map(|(_, pool)| pool)
        .chain(rest)
        .collect();
    let defer = defer && mins.is_empty();
    if mins.is_empty() {
        let bands: Vec<&str> = pools
            .iter()
            .filter(|pool| matches!(pool.band, Some(BandFile::Flag(true))))
            .map(|pool| pool.id.as_str())
            .collect();
        let count = bands.len() as f64;
        mins = if bands.is_empty() {
            SEED_LEVEL_MINS
                .iter()
                .map(|(id, min)| (id.to_string(), *min))
                .collect()
        } else {
            bands
                .iter()
                .enumerate()
                .map(|(index, id)| (id.to_string(), (count - 1.0 - index as f64) / count))
                .collect()
        };
    }
    let band_at = |level: f64| band_in(&mins, level);
    let mut deferred: RetiredLevels = Vec::new();
    let ladder = ladder
        .into_iter()
        .map(|rung| {
            let band = match (rung.band, rung.level) {
                (Some(band), _) => Some(band),
                (None, Some(level)) if defer => {
                    deferred.push((rung.model.clone(), level.value()));
                    None
                }
                (None, level) => level.and_then(|level| band_at(level.value())),
            };
            Rung {
                band,
                model: rung.model,
                options: rung.options,
            }
        })
        .collect();
    let pools = pools
        .into_iter()
        .map(Pool::try_from)
        .collect::<Result<_, _>>()?;
    Ok((pools, ladder, deferred))
}

/// The band whose `[min, next min)` holds `level` in `mins` (highest first),
/// a level below every min falling to the lowest band.
fn band_in(mins: &[(String, f64)], level: f64) -> Option<String> {
    mins.iter()
        .find(|(_, min)| level >= *min)
        .or_else(|| mins.last())
        .map(|(id, _)| id.clone())
}

/// Whether a `models` value (workspace key or project overlay) still holds
/// the retired numeric shape: a band pool with `band: {min}`, or a ladder
/// entry with a `level`. Reading converts it either way; this is what says
/// the file on disk should be rewritten, or a write refused.
pub fn holds_retired_levels(models: &serde_json::Value) -> bool {
    let listed = |key: &str| {
        models
            .get(key)
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
    };
    listed("pools").any(|pool| pool.get("band").is_some_and(serde_json::Value::is_object))
        || listed("ladder").any(|rung| rung.get("level").is_some())
}

/// One entry of an allotment: a pool, or one model on one provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AllotmentEntry {
    Pool(String),
    Model(ModelSelection),
}

impl AllotmentEntry {
    /// Parse one entry. An entry with a `/` is `provider/model`, split at the
    /// first `/` (so `openrouter/anthropic/claude-sonnet-4.5` names an
    /// OpenRouter model); one without is a pool id. Whether the pool exists is
    /// [`ModelsConfig::check_allotment`]'s question.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err("an allotment entry is empty".to_string());
        }
        if raw.contains('/') {
            parse_model_ref(raw).map(Self::Model)
        } else {
            Ok(Self::Pool(raw.to_string()))
        }
    }
}

impl fmt::Display for AllotmentEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pool(id) => f.write_str(id),
            Self::Model(selection) => f.write_str(&model_ref(selection)),
        }
    }
}

impl Serialize for AllotmentEntry {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for AllotmentEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// The definition keys `models` replaced. Each is refused by name rather than
/// ignored, because an ignored `tier: lg` would quietly run on the workspace
/// default.
pub const RETIRED_MODEL_KEYS: &[&str] = &["tier", "model", "backend"];

/// The instruction for a definition that still names a retired model key, or
/// `None` when `key` is not one.
pub fn retired_model_key(key: &str) -> Option<String> {
    let instruction = match key {
        "tier" => "`tier:` was replaced by `models: [...]`, a list of pools (sm, md, lg) and provider/model pairs",
        "model" => "`model:` was replaced by `models: [...]`; name a model as provider/model (for example claude/opus), or name pools",
        "backend" => "`backend:` was retired; to run on one provider, name its model in `models: [provider/model]`",
        _ => return None,
    };
    Some(format!(
        "{instruction}; see docs/backends.md#model-selection"
    ))
}

/// A recipe node's constraints on its own selection, each naming an upstream
/// agent node whose stored selection it reads.
///
/// `differentMakerFrom` is absolute: a model by the same maker, or by a maker
/// that is unknown (a difference that cannot be proven), is never chosen.
/// `sameBandAs` may be relaxed within the node's allotment, to the nearest
/// band above and then below, and every relaxation is written into provenance.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeConstraints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub same_band_as: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub different_maker_from: Option<String>,
}

impl NodeConstraints {
    pub fn is_empty(&self) -> bool {
        self.same_band_as.is_none() && self.different_maker_from.is_none()
    }

    /// Every node this one depends on, each once.
    pub fn references(&self) -> Vec<&str> {
        let mut nodes: Vec<&str> = Vec::new();
        for node in [&self.same_band_as, &self.different_maker_from]
            .into_iter()
            .flatten()
        {
            if !nodes.contains(&node.as_str()) {
                nodes.push(node);
            }
        }
        nodes
    }

    /// Refuse a constraint naming anything but an upstream agent node.
    pub fn check_references(
        &self,
        node: &str,
        is_upstream_agent: impl Fn(&str) -> bool,
    ) -> Result<(), String> {
        for (name, target) in [
            ("sameBandAs", &self.same_band_as),
            ("differentMakerFrom", &self.different_maker_from),
        ] {
            if let Some(target) = target {
                if target == node || !is_upstream_agent(target) {
                    return Err(format!(
                        "node '{node}': {name} names '{target}', which is not an agent node upstream of it; a constraint can only read a model already chosen"
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Parse an authored allotment. An empty list is refused: it would select
/// nothing, and "use the workspace default" is said by omitting the key.
pub fn parse_allotment<S: AsRef<str>>(raw: &[S]) -> Result<Vec<AllotmentEntry>, String> {
    if raw.is_empty() {
        return Err(
            "`models` is empty; name at least one pool or provider/model, or omit the key to use the workspace default"
                .to_string(),
        );
    }
    raw.iter()
        .map(|entry| AllotmentEntry::parse(entry.as_ref()))
        .collect()
}

/// `provider/model`, split at the first `/`.
pub fn parse_model_ref(raw: &str) -> Result<ModelSelection, String> {
    match raw.trim().split_once('/') {
        Some((provider, model)) if !provider.is_empty() && !model.is_empty() => Ok(
            ModelSelection::new(provider.to_string(), Model::new(model.to_string())),
        ),
        _ => Err(format!(
            "'{raw}' is not provider/model (for example claude/opus or openrouter/anthropic/claude-sonnet-4.5)"
        )),
    }
}

pub fn model_ref(selection: &ModelSelection) -> String {
    format!("{}/{}", selection.backend, selection.model.as_str())
}

fn serialize_model_ref<S: Serializer>(
    selection: &ModelSelection,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&model_ref(selection))
}

fn deserialize_model_ref<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<ModelSelection, D::Error> {
    let raw = String::deserialize(deserializer)?;
    parse_model_ref(&raw).map_err(serde::de::Error::custom)
}

/// One band of the ladder.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Band {
    pub id: String,
    /// What a person reads: the pool's `name`, else its id.
    pub name: String,
}

/// How a candidate came to be in its band.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BandSource {
    /// Its ladder entry names the band.
    Ladder,
    /// It has no ladder band, and the shipped benchmark fit suggested one.
    /// Never stored: a suggestion places a candidate for one selection only.
    Benchmarks,
}

/// One model an allotment can run, where it sits, and how it launches.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Candidate {
    #[serde(serialize_with = "serialize_model_ref")]
    pub model: ModelSelection,
    /// Its band. `None` for a model in no band, which counts as the top of
    /// the allotment that names it.
    pub band: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub band_source: Option<BandSource>,
    /// Named directly in the allotment rather than reached through a pool.
    pub named: bool,
    #[serde(skip)]
    pub rung: Option<Rung>,
}

/// An allotment expanded against the workspace's pools and ladder.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpandedAllotment {
    pub entries: Vec<AllotmentEntry>,
    /// Every model the allotment can run, each once: models in no band
    /// first, then by band, highest first, then by `provider/model`.
    pub candidates: Vec<Candidate>,
    /// The bands its candidates occupy, highest first.
    pub bands: Vec<Band>,
}

impl ExpandedAllotment {
    /// The allotment's highest band, `None` when no candidate is in a band
    /// (every candidate is then the top).
    pub fn top(&self) -> Option<&Band> {
        self.bands.first()
    }

    /// The candidates in `band` (an allotment band id, or `None` for the
    /// top when no candidate is in a band). Models in no band belong to the
    /// top.
    pub fn in_band(&self, band: Option<&str>) -> Vec<&Candidate> {
        let top = self.top().map(|top| top.id.as_str());
        self.candidates
            .iter()
            .filter(|candidate| match (&candidate.band, band) {
                (Some(own), Some(band)) => own == band,
                (None, band) => band == top,
                (Some(_), None) => false,
            })
            .collect()
    }

    /// The bands to try after `band` when nothing in it satisfies a
    /// constraint: each nearer band above, then each nearer band below.
    pub fn relaxations_from(&self, band: &str) -> Vec<&Band> {
        let Some(index) = self.bands.iter().position(|known| known.id == band) else {
            return Vec::new();
        };
        let above = self.bands[..index].iter().rev();
        let below = self.bands[index + 1..].iter();
        above.chain(below).collect()
    }
}

/// The suggestion lookup for [`ModelsConfig::expand`] when nothing beyond
/// the ladder suggests bands.
pub fn unplaced(_: &ModelSelection) -> Option<String> {
    None
}

impl ModelsConfig {
    pub fn pool(&self, id: &str) -> Option<&Pool> {
        self.pools.iter().find(|pool| pool.id == id)
    }

    /// The band pools, highest first.
    pub fn bands(&self) -> Vec<Band> {
        self.pools
            .iter()
            .filter(|pool| pool.kind == PoolKind::Band)
            .map(|pool| Band {
                id: pool.id.clone(),
                name: pool.label().to_string(),
            })
            .collect()
    }

    /// Whether `id` is a band pool.
    pub fn is_band(&self, id: &str) -> bool {
        self.pool(id)
            .is_some_and(|pool| pool.kind == PoolKind::Band)
    }

    pub fn rung(&self, model: &ModelSelection) -> Option<&Rung> {
        self.ladder.iter().find(|rung| rung.model == *model)
    }

    /// Refuse an allotment naming a pool this workspace does not have.
    pub fn check_allotment(&self, allotment: &[AllotmentEntry]) -> Result<(), String> {
        if allotment.is_empty() {
            return parse_allotment::<&str>(&[]).map(|_| ());
        }
        for entry in allotment {
            if let AllotmentEntry::Pool(id) = entry {
                if self.pool(id).is_none() {
                    let known: Vec<&str> = self.pools.iter().map(|pool| pool.id.as_str()).collect();
                    return Err(format!(
                        "'{id}' is not a pool in this workspace (pools: {}); name a model as provider/model, for example claude/{id}",
                        if known.is_empty() { "none".to_string() } else { known.join(", ") }
                    ));
                }
            }
        }
        Ok(())
    }

    /// Expand an allotment into its candidates and bands.
    ///
    /// A model's band is its ladder entry's. `suggest` names a band for a
    /// model the allotment reaches by name or through a set pool that has no
    /// ladder band (the shipped benchmark fit); a ladder band always wins,
    /// and band pools grow only from the ladder itself. Pass [`unplaced`]
    /// when nothing suggests bands.
    pub fn expand(
        &self,
        allotment: &[AllotmentEntry],
        suggest: &dyn Fn(&ModelSelection) -> Option<String>,
    ) -> Result<ExpandedAllotment, String> {
        self.check_allotment(allotment)?;
        let mut candidates: Vec<Candidate> = Vec::new();
        let mut add = |model: &ModelSelection, named: bool| {
            if let Some(existing) = candidates.iter_mut().find(|known| known.model == *model) {
                existing.named |= named;
                return;
            }
            let rung = self.rung(model).cloned();
            let stored = rung
                .as_ref()
                .and_then(|rung| rung.band.clone())
                .filter(|band| self.is_band(band));
            let (band, band_source) = match stored {
                Some(band) => (Some(band), Some(BandSource::Ladder)),
                None => match suggest(model).filter(|band| self.is_band(band)) {
                    Some(band) => (Some(band), Some(BandSource::Benchmarks)),
                    None => (None, None),
                },
            };
            candidates.push(Candidate {
                model: model.clone(),
                band,
                band_source,
                named,
                rung,
            });
        };
        for entry in allotment {
            match entry {
                AllotmentEntry::Model(model) => add(model, true),
                AllotmentEntry::Pool(id) => match &self.pool(id).expect("checked").kind {
                    PoolKind::Set { members } => members.iter().for_each(|model| add(model, false)),
                    PoolKind::Band => {
                        for rung in &self.ladder {
                            if rung.band.as_deref() == Some(id.as_str()) {
                                add(&rung.model, false);
                            }
                        }
                    }
                },
            }
        }
        let bands = self.bands();
        let rank = |band: &Option<String>| {
            band.as_ref()
                .and_then(|band| bands.iter().position(|known| known.id == *band))
                .map_or(0, |index| index + 1)
        };
        candidates.sort_by(|left, right| {
            rank(&left.band)
                .cmp(&rank(&right.band))
                .then_with(|| model_ref(&left.model).cmp(&model_ref(&right.model)))
        });
        let occupied: Vec<Band> = bands
            .iter()
            .filter(|band| {
                candidates
                    .iter()
                    .any(|c| c.band.as_deref() == Some(&band.id))
            })
            .cloned()
            .collect();
        Ok(ExpandedAllotment {
            entries: allotment.to_vec(),
            candidates,
            bands: occupied,
        })
    }

    /// Refuse a config whose pools or ladder cannot be read one way.
    pub fn validate(&self) -> Result<(), String> {
        let mut ids: Vec<&str> = Vec::new();
        for pool in &self.pools {
            let id = pool.id.trim();
            if id.is_empty() || id.contains('/') || id.contains(char::is_whitespace) {
                return Err(format!(
                    "pool id '{}' must be a non-empty word with no '/' or spaces",
                    pool.id
                ));
            }
            if ids.contains(&id) {
                return Err(format!("two pools are named '{id}'"));
            }
            ids.push(id);
        }
        let bands: Vec<String> = self.bands().into_iter().map(|band| band.id).collect();
        let mut models: Vec<&ModelSelection> = Vec::new();
        for rung in &self.ladder {
            if models.contains(&&rung.model) {
                return Err(format!("{} is on the ladder twice", model_ref(&rung.model)));
            }
            models.push(&rung.model);
            if let Some(band) = &rung.band {
                if !bands.contains(band) {
                    return Err(format!(
                        "{} is in band '{band}', which is not a band pool (bands: {})",
                        model_ref(&rung.model),
                        if bands.is_empty() {
                            "none".to_string()
                        } else {
                            bands.join(", ")
                        }
                    ));
                }
            }
        }
        self.check_allotment(&self.default_models)
            .map_err(|error| format!("defaultModels: {error}"))
    }

    /// Lay a project overlay over this workspace config: pools merge by id
    /// and ladder entries by model, the overlay winning; a band pool the
    /// workspace lacks ranks below its bands. A `defaultModels` the overlay
    /// sets replaces the workspace's.
    pub fn overlay(&mut self, overlay: &ModelsOverlay) {
        for pool in &overlay.pools {
            match self.pools.iter_mut().find(|known| known.id == pool.id) {
                Some(known) => *known = pool.clone(),
                None => self.pools.push(pool.clone()),
            }
        }
        for rung in &overlay.ladder {
            match self
                .ladder
                .iter_mut()
                .find(|known| known.model == rung.model)
            {
                Some(known) => *known = rung.clone(),
                None => self.ladder.push(rung.clone()),
            }
        }
        if let Some(default_models) = &overlay.default_models {
            self.default_models = default_models.clone();
        }
    }

    /// Drop every ladder entry and set-pool member on `provider`, returning
    /// what was dropped as `provider/model` strings.
    pub fn drop_provider(&mut self, provider: &str) -> Vec<String> {
        let mut dropped: Vec<String> = Vec::new();
        self.ladder.retain(|rung| {
            let keep = rung.model.backend != provider;
            if !keep {
                dropped.push(model_ref(&rung.model));
            }
            keep
        });
        for pool in &mut self.pools {
            if let PoolKind::Set { members } = &mut pool.kind {
                members.retain(|model| {
                    let keep = model.backend != provider;
                    if !keep && !dropped.contains(&model_ref(model)) {
                        dropped.push(model_ref(model));
                    }
                    keep
                });
            }
        }
        dropped
    }
}

/// A project's `models` key: additions and replacements over the workspace's.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", try_from = "ModelsOverlayFile")]
pub struct ModelsOverlay {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pools: Vec<Pool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ladder: Vec<Rung>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_models: Option<Vec<AllotmentEntry>>,
    /// Retired levels the overlay's own file could not place, having no band
    /// mins of its own; their entries are in `ladder` with no band until
    /// [`Self::resolve_retired_levels`] places them. Never written.
    #[serde(skip)]
    pub retired_levels: RetiredLevels,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelsOverlayFile {
    #[serde(default)]
    pools: Vec<PoolFile>,
    #[serde(default)]
    ladder: Vec<RungFile>,
    #[serde(default)]
    default_models: Option<Vec<AllotmentEntry>>,
}

impl TryFrom<ModelsOverlayFile> for ModelsOverlay {
    type Error = String;

    fn try_from(file: ModelsOverlayFile) -> Result<Self, String> {
        let (pools, ladder, retired_levels) = read_models(file.pools, file.ladder, true)?;
        Ok(Self {
            pools,
            ladder,
            default_models: file.default_models,
            retired_levels,
        })
    }
}

impl ModelsOverlay {
    pub fn is_empty(&self) -> bool {
        self.pools.is_empty() && self.ladder.is_empty() && self.default_models.is_none()
    }

    /// Place the retired levels this overlay could not place alone, against
    /// the band table it was written over: `archived` (the workspace's band
    /// mins from before levels were retired, as (band id, min)) restricted to
    /// bands that still exist, else the workspace's and this overlay's bands
    /// spaced evenly, highest first. Call it before [`ModelsConfig::overlay`].
    pub fn resolve_retired_levels(&mut self, workspace: &ModelsConfig, archived: &[(String, f64)]) {
        if self.retired_levels.is_empty() {
            return;
        }
        let mut bands: Vec<String> = workspace.bands().into_iter().map(|band| band.id).collect();
        for pool in &self.pools {
            if pool.kind == PoolKind::Band && !bands.contains(&pool.id) {
                bands.push(pool.id.clone());
            }
        }
        let mut mins: Vec<(String, f64)> = archived
            .iter()
            .filter(|(id, _)| bands.contains(id))
            .cloned()
            .collect();
        mins.sort_by(|left, right| right.1.total_cmp(&left.1));
        if mins.is_empty() {
            let count = bands.len() as f64;
            mins = bands
                .iter()
                .enumerate()
                .map(|(index, id)| (id.clone(), (count - 1.0 - index as f64) / count))
                .collect();
        }
        for (model, level) in std::mem::take(&mut self.retired_levels) {
            if let Some(rung) = self
                .ladder
                .iter_mut()
                .find(|rung| rung.model == model && rung.band.is_none())
            {
                rung.band = band_in(&mins, level);
            }
        }
    }

    /// The overlay that turns `base` into `target` under
    /// [`ModelsConfig::overlay`]: every pool and ladder entry that differs or
    /// is new. An overlay cannot delete, so an entry `base` has and `target`
    /// lacks comes back with its band cleared, which takes it out of every
    /// band while keeping how it launches.
    pub fn between(base: &ModelsConfig, target: &ModelsConfig) -> Self {
        let pools = target
            .pools
            .iter()
            .filter(|pool| base.pool(&pool.id) != Some(*pool))
            .cloned()
            .collect();
        let mut ladder: Vec<Rung> = target
            .ladder
            .iter()
            .filter(|rung| base.rung(&rung.model) != Some(*rung))
            .cloned()
            .collect();
        for rung in &base.ladder {
            if rung.band.is_some() && target.rung(&rung.model).is_none() {
                ladder.push(Rung {
                    band: None,
                    ..rung.clone()
                });
            }
        }
        let default_models =
            (base.default_models != target.default_models).then(|| target.default_models.clone());
        Self {
            pools,
            ladder,
            default_models,
            retired_levels: Vec::new(),
        }
    }
}

// === Seeded pools ===

/// The pools a workspace starts with, and that the tiers of the same names
/// convert to, as (id, name, description). Seeds only: the user owns them
/// from the first save.
pub const SEED_BANDS: &[(&str, &str, &str)] = &[
    (
        "sm",
        "Small",
        "Mechanical or local work: lookups, exploration, summaries, single-file edits.",
    ),
    (
        "md",
        "Medium",
        "Routine engineering: a feature or fix in a defined scope, across a few files.",
    ),
    (
        "lg",
        "Large",
        "Open-ended or high-stakes work: planning, architecture, review, subtle debugging, migrations.",
    ),
];

/// The display name of a seeded band id (`lg` is `Large`), including `xl`,
/// which a four-tier grid converted to.
pub fn seed_band_name(id: &str) -> Option<&'static str> {
    if id == "xl" {
        return Some("XL");
    }
    SEED_BANDS
        .iter()
        .find(|(seeded, _, _)| *seeded == id)
        .map(|(_, name, _)| *name)
}

// === One-time conversion from the tier x provider grid ===

/// The retired tier configuration, as the effective (shipped defaults merged
/// with the user's file) grid a workspace resolved against.
pub struct LegacyTiers<'a> {
    pub tiers: &'a [String],
    pub tier_defaults: &'a HashMap<String, String>,
    pub backends: &'a HashMap<String, HashMap<String, Preset>>,
}

/// The outcome of converting a tier grid.
#[derive(Debug, Clone, PartialEq)]
pub struct Conversion {
    pub models: ModelsConfig,
    /// The converted `decisionModel`, when there was one.
    pub decision_model: Option<String>,
    /// Everything that did not carry over exactly, in plain sentences.
    pub notes: Vec<String>,
}

/// Convert a tier grid into pools and ladder entries.
///
/// - A grid's `tiers` list was always an ordered capability list, lowest
///   first, so every tier becomes a band pool and the pools list them
///   highest first. A seeded id (`sm`, `md`, `lg`, `xl`) carries the seeded
///   name, and `sm`, `md` and `lg` the seeded description; any other tier
///   says what it was converted from and which tier it sat above. Nothing in
///   a grid expresses a reserved model, so no set pool is produced.
/// - Every cell on an installed provider becomes a ladder entry in its
///   tier's band; a model in several tiers keeps the highest tier's band and
///   options.
/// - A cell's `reasoningEffort` is not carried over: effort comes from the
///   work a launch is for, else the provider's default. Other options move
///   across unchanged.
/// - A `decisionModel` naming a tier becomes that pool; `provider/tier`
///   becomes the model of that cell.
pub fn convert_tiers(
    legacy: &LegacyTiers<'_>,
    enabled: &[String],
    decision_model: Option<&str>,
) -> Conversion {
    let mut notes: Vec<String> = Vec::new();
    let mut tiers: Vec<&str> = Vec::new();
    for tier in legacy.tiers {
        if !tiers.contains(&tier.as_str()) {
            tiers.push(tier);
        }
    }
    let pools: Vec<Pool> = tiers
        .iter()
        .enumerate()
        .rev()
        .map(|(index, id)| Pool {
            id: id.to_string(),
            name: seed_band_name(id).map(str::to_string),
            description: band_description(id, index.checked_sub(1).map(|below| tiers[below])),
            kind: PoolKind::Band,
        })
        .collect();

    let cell = |backend: &str, tier: &str| -> Option<&Preset> {
        legacy
            .backends
            .get(backend)
            .and_then(|tiers| tiers.get(tier))
    };
    let options_of = |preset: &Preset| -> BTreeMap<String, PresetOptionValue> {
        preset
            .options
            .iter()
            .filter(|(key, _)| key.as_str() != EFFORT_OPTION)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    };

    // Lowest tier first, so a higher tier's cell replaces a lower one's.
    let mut ladder: Vec<(usize, Rung, Vec<String>)> = Vec::new();
    for (rank, tier) in tiers.iter().enumerate() {
        for backend in enabled {
            let Some(preset) = cell(backend, tier) else {
                continue;
            };
            let selection = ModelSelection::new(backend.clone(), preset.model.clone());
            let rung = Rung {
                model: selection.clone(),
                band: Some(tier.to_string()),
                options: options_of(preset),
            };
            let here = format!("{backend}/{tier}");
            match ladder
                .iter_mut()
                .find(|(_, known, _)| known.model == selection)
            {
                Some(existing) if rank > existing.0 => {
                    let previous = format!("{backend}/{}", tiers[existing.0]);
                    existing.2.push(previous);
                    existing.0 = rank;
                    existing.1 = rung;
                }
                Some(existing) => existing.2.push(here),
                None => ladder.push((rank, rung, Vec::new())),
            }
        }
    }
    for (rank, rung, others) in &ladder {
        if !others.is_empty() {
            notes.push(format!(
                "{} was in several tiers; it sits in {} and keeps that cell's options (also in {})",
                model_ref(&rung.model),
                tiers[*rank],
                others.join(", ")
            ));
        }
    }
    for tier in &tiers {
        let providers: Vec<&String> = enabled
            .iter()
            .filter(|backend| cell(backend, tier).is_some())
            .collect();
        if let Some(default) = legacy.tier_defaults.get(*tier) {
            if providers.len() > 1 && providers.contains(&default) {
                notes.push(format!(
                    "{tier} defaulted to {default}; its models on every installed provider now share the {tier} band, and the one with the cheapest supply right now runs"
                ));
            }
        }
    }

    let decision_model = decision_model.map(|raw| {
        let converted = convert_decision_model(raw, legacy, &pools);
        if converted != raw {
            notes.push(format!("decisionModel '{raw}' is now '{converted}'"));
        }
        converted
    });

    let default_models = if pools.iter().any(|pool| pool.id == "md") {
        default_default_models()
    } else {
        pools
            .first()
            .map(|band| vec![AllotmentEntry::Pool(band.id.clone())])
            .unwrap_or_else(default_default_models)
    };

    Conversion {
        models: ModelsConfig {
            pools,
            ladder: ladder.into_iter().map(|(_, rung, _)| rung).collect(),
            default_models,
            conversion_notes: notes.clone(),
        },
        decision_model,
        notes,
    }
}

/// The description of the band a tier converts to: the seeded one for a
/// seeded id, else where the tier came from and what it sat above, for the
/// operator to rewrite.
fn band_description(tier: &str, below: Option<&str>) -> String {
    if let Some((_, _, seeded)) = SEED_BANDS.iter().find(|(id, _, _)| *id == tier) {
        return seeded.to_string();
    }
    match below {
        Some(below) => format!("Converted from the {tier} tier, above {below}."),
        None => format!("Converted from the {tier} tier, the lowest."),
    }
}

/// A `decisionModel` in the vocabulary of `pools`: a pool id stays, a
/// `provider/tier` becomes that cell's model, anything else is unchanged.
pub fn convert_decision_model(raw: &str, legacy: &LegacyTiers<'_>, pools: &[Pool]) -> String {
    if pools.iter().any(|pool| pool.id == raw) {
        return raw.to_string();
    }
    if let Some((backend, tier)) = raw.split_once('/') {
        if legacy.tiers.iter().any(|known| known == tier) {
            if let Some(preset) = legacy
                .backends
                .get(backend)
                .and_then(|tiers| tiers.get(tier))
            {
                return format!("{backend}/{}", preset.model.as_str());
            }
        }
    }
    raw.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(id: &str) -> Pool {
        Pool {
            id: id.into(),
            name: None,
            description: format!("{id} work"),
            kind: PoolKind::Band,
        }
    }

    fn rung(model: &str, band: &str) -> Rung {
        Rung {
            model: parse_model_ref(model).unwrap(),
            band: Some(band.into()),
            options: BTreeMap::new(),
        }
    }

    fn config() -> ModelsConfig {
        ModelsConfig {
            pools: vec![
                pool("lg"),
                pool("md"),
                Pool {
                    id: "pinned".into(),
                    name: None,
                    description: "hand-picked for the work that names it".into(),
                    kind: PoolKind::Set {
                        members: vec![parse_model_ref("claude/fable").unwrap()],
                    },
                },
                pool("sm"),
            ],
            ladder: vec![
                rung("claude/haiku", "sm"),
                rung("codex/gpt-5.6-luna", "sm"),
                rung("claude/sonnet", "md"),
                rung("opencode-go/glm-5.3", "md"),
                rung("claude/opus", "lg"),
                rung("codex/gpt-5.6-sol", "lg"),
            ],
            ..ModelsConfig::default()
        }
    }

    fn entries(raw: &[&str]) -> Vec<AllotmentEntry> {
        parse_allotment(raw).unwrap()
    }

    fn refs(candidates: &[&Candidate]) -> Vec<String> {
        candidates.iter().map(|c| model_ref(&c.model)).collect()
    }

    #[test]
    fn grammar_splits_at_the_first_slash_and_refuses_empties() {
        assert_eq!(
            AllotmentEntry::parse("openrouter/anthropic/claude-sonnet-4.5").unwrap(),
            AllotmentEntry::Model(ModelSelection::new(
                "openrouter",
                Model::new("anthropic/claude-sonnet-4.5")
            ))
        );
        assert_eq!(
            AllotmentEntry::parse("lg").unwrap(),
            AllotmentEntry::Pool("lg".into())
        );
        assert!(AllotmentEntry::parse("claude/").is_err());
        assert!(AllotmentEntry::parse("/opus").is_err());
        assert!(parse_allotment::<&str>(&[])
            .unwrap_err()
            .contains("omit the key"));
    }

    #[test]
    fn an_unknown_pool_or_bare_model_is_refused_with_the_pools_named() {
        config().check_allotment(&entries(&["sonnet"])).unwrap_err();
        config()
            .check_allotment(&entries(&["sm", "claude/fable"]))
            .unwrap();
    }

    /// Bands rank by their place in `pools`, highest first, with set pools
    /// between them counting for nothing; a band reads as its name.
    #[test]
    fn bands_rank_by_their_place_in_pools() {
        let mut models = config();
        models.pools[0].name = Some("Large".into());
        let bands: Vec<(String, String)> = models
            .bands()
            .into_iter()
            .map(|band| (band.id, band.name))
            .collect();
        assert_eq!(
            bands,
            [
                ("lg".to_string(), "Large".to_string()),
                ("md".to_string(), "md".to_string()),
                ("sm".to_string(), "sm".to_string())
            ]
        );
        assert!(models.is_band("md"));
        assert!(!models.is_band("pinned"));
    }

    #[test]
    fn a_model_in_no_band_is_the_top_of_its_allotment() {
        let expanded = config()
            .expand(&entries(&["sm", "md", "pinned"]), &unplaced)
            .unwrap();
        assert_eq!(expanded.top().unwrap().id, "md");
        assert_eq!(
            refs(&expanded.in_band(Some("md"))),
            ["claude/fable", "claude/sonnet", "opencode-go/glm-5.3"]
        );
        assert_eq!(
            refs(&expanded.in_band(Some("sm"))),
            ["claude/haiku", "codex/gpt-5.6-luna"]
        );
        let alone = config()
            .expand(&entries(&["claude/fable"]), &unplaced)
            .unwrap();
        assert!(alone.top().is_none());
        assert_eq!(alone.in_band(None).len(), 1);
        assert!(alone.candidates[0].named);
    }

    #[test]
    fn a_suggested_band_places_only_a_model_with_no_ladder_band() {
        let models = config();
        // Every model would be suggested into lg: only the band-less one is.
        let everywhere = |_: &ModelSelection| Some("lg".to_string());
        let expanded = models
            .expand(&entries(&["pinned", "claude/sonnet"]), &everywhere)
            .unwrap();
        let by = |name: &str| {
            expanded
                .candidates
                .iter()
                .find(|c| model_ref(&c.model) == name)
                .unwrap()
        };
        let fable = by("claude/fable");
        assert_eq!(fable.band.as_deref(), Some("lg"));
        assert_eq!(fable.band_source, Some(BandSource::Benchmarks));
        let sonnet = by("claude/sonnet");
        assert_eq!(sonnet.band.as_deref(), Some("md"));
        assert_eq!(sonnet.band_source, Some(BandSource::Ladder));
        // A band pool grows only from the ladder: a suggestion adds nobody to lg.
        let lg = models.expand(&entries(&["lg"]), &everywhere).unwrap();
        let members: Vec<String> = lg.candidates.iter().map(|c| model_ref(&c.model)).collect();
        assert_eq!(members, ["claude/opus", "codex/gpt-5.6-sol"]);
        // A suggestion naming no band places nothing.
        let nowhere = |_: &ModelSelection| Some("pinned".to_string());
        let fable = models.expand(&entries(&["pinned"]), &nowhere).unwrap();
        assert_eq!(fable.candidates[0].band, None);
    }

    #[test]
    fn relaxation_goes_up_then_down() {
        let expanded = config()
            .expand(&entries(&["sm", "md", "lg"]), &unplaced)
            .unwrap();
        let order: Vec<&str> = expanded
            .relaxations_from("md")
            .iter()
            .map(|b| b.id.as_str())
            .collect();
        assert_eq!(order, ["lg", "sm"]);
    }

    #[test]
    fn validation_refuses_duplicates_and_unknown_bands() {
        let mut twice = config();
        twice.ladder.push(rung("claude/haiku", "md"));
        assert!(twice.validate().unwrap_err().contains("twice"));
        let mut unknown = config();
        unknown.ladder[0].band = Some("pinned".into());
        let error = unknown.validate().unwrap_err();
        assert!(
            error.contains("not a band pool (bands: lg, md, sm)"),
            "{error}"
        );
        let mut same = config();
        same.pools.push(pool("md"));
        assert!(same.validate().unwrap_err().contains("two pools"));
        let mut slash = config();
        slash.pools.push(pool("a/b"));
        assert!(slash.validate().is_err());
        let mut loose = config();
        loose.ladder[0].band = None;
        loose.validate().unwrap();
        config().validate().unwrap();
    }

    #[test]
    fn the_yaml_shape_round_trips() {
        let yaml = r#"
pools:
  - id: lg
    name: Large
    band: true
  - id: sm
    description: small
    band: true
  - id: pinned
    description: hand-picked
    members: [claude/fable]
ladder:
  - model: openrouter/anthropic/claude-sonnet-4.5
    band: sm
    options: { serviceTier: priority }
  - model: claude/opus
defaultModels: [sm]
"#;
        let parsed: ModelsConfig = serde_yaml::from_str(yaml).unwrap();
        parsed.validate().unwrap();
        assert_eq!(parsed.ladder[0].model.backend, "openrouter");
        assert_eq!(parsed.ladder[0].band.as_deref(), Some("sm"));
        assert_eq!(parsed.ladder[1].band, None);
        assert_eq!(parsed.pools[0].label(), "Large");
        assert_eq!(
            parsed.ladder[0].option_extras().service_tier.as_deref(),
            Some("priority")
        );
        let written = serde_yaml::to_string(&parsed).unwrap();
        assert!(written.contains("band: true"), "{written}");
        let again: ModelsConfig = serde_yaml::from_str(&written).unwrap();
        assert_eq!(again, parsed);
        let both = "pools: [{id: x, band: true, members: [claude/opus]}]";
        assert!(serde_yaml::from_str::<ModelsConfig>(both).is_err());
        // A lone pool in the retired shape is refused with the new one named.
        let retired = serde_yaml::from_str::<Pool>("{id: x, band: {min: 0.5}}").unwrap_err();
        assert!(retired.to_string().contains("band: true"), "{retired}");
    }

    /// The operator's shape: four band pools with mins, levels bare and
    /// sourced, options. Every model is kept, in the band its level fell in,
    /// and what is written back holds no number.
    #[test]
    fn retired_levels_read_as_bands_and_nothing_is_lost() {
        let yaml = r#"
pools:
  - {id: sm, description: small, band: {min: 0.0}}
  - {id: md, description: medium, band: {min: 0.25}}
  - {id: lg, description: large, band: {min: 0.5}}
  - {id: xl, band: {min: 0.75}}
  - {id: pinned, members: [claude/fable]}
ladder:
  - {model: claude/fable, level: {value: 0.9, source: set}}
  - {model: claude/opus, level: 0.62}
  - {model: codex/gpt-6.1-sol, level: {value: 0.5, source: seeded, from: converted from the lg tier}, options: {fastMode: false}}
  - {model: claude/sonnet, level: 0.49}
  - {model: claude/haiku, level: 0.05}
  - {model: local/tiny, level: -0.1}
  - {model: or/kimi, band: md, level: 0.99}
  - {model: or/loose, options: {serviceTier: flex}}
defaultModels: [md]
"#;
        let raw: serde_json::Value = serde_yaml::from_str(yaml).unwrap();
        assert!(holds_retired_levels(&raw));
        let models: ModelsConfig = serde_yaml::from_str(yaml).unwrap();
        models.validate().unwrap();
        let order: Vec<(&str, &str)> = models
            .pools
            .iter()
            .map(|pool| (pool.id.as_str(), pool.label()))
            .collect();
        assert_eq!(
            order,
            [
                ("xl", "XL"),
                ("lg", "Large"),
                ("md", "Medium"),
                ("sm", "Small"),
                ("pinned", "pinned")
            ]
        );
        assert_eq!(models.pool("lg").unwrap().description, "large");
        let band = |model: &str| {
            models
                .rung(&parse_model_ref(model).unwrap())
                .unwrap()
                .band
                .clone()
        };
        assert_eq!(models.ladder.len(), 8);
        assert_eq!(band("claude/fable").as_deref(), Some("xl"));
        assert_eq!(band("claude/opus").as_deref(), Some("lg"));
        assert_eq!(band("codex/gpt-6.1-sol").as_deref(), Some("lg"));
        assert_eq!(band("claude/sonnet").as_deref(), Some("md"));
        assert_eq!(band("claude/haiku").as_deref(), Some("sm"));
        assert_eq!(band("local/tiny").as_deref(), Some("sm"));
        // An entry's own band wins over a level it still carries.
        assert_eq!(band("or/kimi").as_deref(), Some("md"));
        assert_eq!(band("or/loose"), None);
        let sol = models
            .rung(&parse_model_ref("codex/gpt-6.1-sol").unwrap())
            .unwrap();
        assert_eq!(
            sol.options.get("fastMode"),
            Some(&PresetOptionValue::Bool(false))
        );

        let written = serde_yaml::to_string(&models).unwrap();
        assert!(!written.contains("level"), "{written}");
        assert!(!written.contains("min"), "{written}");
        let rewritten: serde_json::Value = serde_yaml::from_str(&written).unwrap();
        assert!(!holds_retired_levels(&rewritten));
        // Reading the converted shape again changes nothing.
        assert_eq!(
            serde_yaml::from_str::<ModelsConfig>(&written).unwrap(),
            models
        );
    }

    /// An overlay that only moved models by level has no band table of its
    /// own: its levels wait for the workspace's, then resolve against the
    /// workspace's archived mins (custom ids and thresholds), else its bands
    /// spaced evenly. An overlay with mins of its own resolves alone.
    #[test]
    fn an_overlay_of_levels_alone_resolves_against_the_workspaces_bands() {
        let yaml = "ladder:\n- {model: claude/opus, level: 0.7}\n- {model: claude/haiku, level: 0.3}\n- {model: claude/sonnet, band: routine, level: 0.9}\n";
        let overlay: ModelsOverlay = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(overlay.retired_levels.len(), 2);
        assert!(overlay.ladder[..2].iter().all(|rung| rung.band.is_none()));
        assert_eq!(overlay.ladder[2].band.as_deref(), Some("routine"));

        let workspace = ModelsConfig {
            pools: vec![pool("expert"), pool("routine")],
            ..ModelsConfig::default()
        };
        let archived = vec![("routine".to_string(), 0.0), ("expert".to_string(), 0.6)];
        let mut against_archive = overlay.clone();
        against_archive.resolve_retired_levels(&workspace, &archived);
        let bands: Vec<Option<&str>> = against_archive
            .ladder
            .iter()
            .map(|rung| rung.band.as_deref())
            .collect();
        assert_eq!(bands, [Some("expert"), Some("routine"), Some("routine")]);
        assert!(against_archive.retired_levels.is_empty());
        let mut merged = workspace.clone();
        merged.overlay(&against_archive);
        let expert = merged
            .expand(&[AllotmentEntry::Pool("expert".into())], &unplaced)
            .unwrap();
        assert_eq!(model_ref(&expert.candidates[0].model), "claude/opus");

        // No archive: the workspace's bands, evenly spaced (expert from 0.5).
        let mut spaced = overlay.clone();
        spaced.resolve_retired_levels(&workspace, &[]);
        assert_eq!(spaced.ladder[0].band.as_deref(), Some("expert"));
        assert_eq!(spaced.ladder[1].band.as_deref(), Some("routine"));

        // Mins of its own: resolved as it is read.
        let own: ModelsOverlay = serde_yaml::from_str(
            "pools:\n- {id: hi, band: {min: 0.8}}\n- {id: lo, band: {min: 0.0}}\nladder:\n- {model: claude/opus, level: 0.7}\n",
        )
        .unwrap();
        assert!(own.retired_levels.is_empty());
        assert_eq!(own.ladder[0].band.as_deref(), Some("lo"));
    }

    #[test]
    fn an_overlay_merges_pools_by_id_and_rungs_by_model() {
        let mut base = config();
        base.overlay(&ModelsOverlay {
            pools: vec![
                Pool {
                    description: "project md".into(),
                    ..pool("md")
                },
                pool("xs"),
            ],
            ladder: vec![rung("claude/sonnet", "lg"), rung("claude/fable", "xs")],
            default_models: Some(entries(&["lg"])),
            retired_levels: Vec::new(),
        });
        assert_eq!(base.pool("md").unwrap().description, "project md");
        assert_eq!(base.pools.len(), 5);
        // A band the workspace lacks ranks below its own.
        let bands: Vec<String> = base.bands().into_iter().map(|band| band.id).collect();
        assert_eq!(bands, ["lg", "md", "sm", "xs"]);
        assert_eq!(
            base.rung(&parse_model_ref("claude/sonnet").unwrap())
                .unwrap()
                .band
                .as_deref(),
            Some("lg")
        );
        assert_eq!(base.ladder.len(), 7);
        assert_eq!(base.default_models, entries(&["lg"]));
        base.validate().unwrap();
    }

    #[test]
    fn an_overlay_between_two_configs_clears_the_band_of_a_removed_entry() {
        let base = config();
        let mut target = config();
        target
            .ladder
            .retain(|rung| rung.model.model.as_str() != "opus");
        let overlay = ModelsOverlay::between(&base, &target);
        assert_eq!(overlay.ladder.len(), 1);
        assert_eq!(model_ref(&overlay.ladder[0].model), "claude/opus");
        assert_eq!(overlay.ladder[0].band, None);
    }

    // === Conversion fixtures ===

    fn preset(model: &str, effort: Option<&str>) -> Preset {
        let mut options = HashMap::new();
        if let Some(effort) = effort {
            options.insert(
                EFFORT_OPTION.to_string(),
                PresetOptionValue::Str(effort.into()),
            );
        }
        Preset {
            model: Model::new(model),
            options,
        }
    }

    fn grid(
        cells: &[(&str, &str, &str, Option<&str>)],
    ) -> HashMap<String, HashMap<String, Preset>> {
        let mut backends: HashMap<String, HashMap<String, Preset>> = HashMap::new();
        for (backend, tier, model, effort) in cells {
            backends
                .entry(backend.to_string())
                .or_default()
                .insert(tier.to_string(), preset(model, *effort));
        }
        backends
    }

    fn strings(raw: &[&str]) -> Vec<String> {
        raw.iter().map(|s| s.to_string()).collect()
    }

    fn convert(
        tiers: &[&str],
        defaults: &[(&str, &str)],
        cells: &[(&str, &str, &str, Option<&str>)],
        enabled: &[&str],
        decision: Option<&str>,
    ) -> Conversion {
        let tiers = strings(tiers);
        let tier_defaults: HashMap<String, String> = defaults
            .iter()
            .map(|(t, b)| (t.to_string(), b.to_string()))
            .collect();
        let backends = grid(cells);
        convert_tiers(
            &LegacyTiers {
                tiers: &tiers,
                tier_defaults: &tier_defaults,
                backends: &backends,
            },
            &strings(enabled),
            decision,
        )
    }

    fn band_models(models: &ModelsConfig, band: &str) -> Vec<String> {
        models
            .expand(&[AllotmentEntry::Pool(band.into())], &unplaced)
            .unwrap()
            .candidates
            .iter()
            .map(|c| model_ref(&c.model))
            .collect()
    }

    /// MD defaults to OpenCode Go's glm while MD/Anthropic still says sonnet,
    /// plus a MYTH tier above LG.
    #[test]
    fn every_md_cell_lands_in_the_md_band() {
        let converted = convert(
            &["sm", "md", "lg", "myth"],
            &[
                ("sm", "claude"),
                ("md", "opencode-go"),
                ("lg", "codex"),
                ("myth", "claude"),
            ],
            &[
                ("claude", "sm", "haiku", None),
                ("claude", "md", "sonnet", Some("high")),
                ("claude", "lg", "opus", Some("high")),
                ("claude", "myth", "fable", Some("max")),
                ("codex", "sm", "gpt-5.6-luna", Some("low")),
                ("codex", "md", "gpt-5.6-terra", Some("medium")),
                ("codex", "lg", "gpt-5.6-sol", Some("ultra")),
                ("opencode-go", "md", "glm-5.3", Some("high")),
                (
                    "openrouter",
                    "md",
                    "~anthropic/claude-sonnet-latest",
                    Some("medium"),
                ),
            ],
            &["claude", "codex", "opencode-go"],
            Some("codex/lg"),
        );
        let models = &converted.models;
        models.validate().unwrap();
        assert_eq!(
            band_models(models, "md"),
            [
                "claude/sonnet",
                "codex/gpt-5.6-terra",
                "opencode-go/glm-5.3"
            ]
        );
        assert_eq!(
            band_models(models, "lg"),
            ["claude/opus", "codex/gpt-5.6-sol"]
        );
        // OpenRouter is not installed, so its cell is not carried over.
        assert!(models
            .ladder
            .iter()
            .all(|rung| rung.model.backend != "openrouter"));
        // MYTH is the band above LG, and fable sits in it.
        assert_eq!(band_models(models, "myth"), ["claude/fable"]);
        let bands: Vec<(String, String)> = models
            .bands()
            .into_iter()
            .map(|band| (band.id, band.name))
            .collect();
        assert_eq!(
            bands,
            [
                ("myth".to_string(), "myth".to_string()),
                ("lg".to_string(), "Large".to_string()),
                ("md".to_string(), "Medium".to_string()),
                ("sm".to_string(), "Small".to_string())
            ]
        );
        assert_eq!(
            converted.decision_model.as_deref(),
            Some("codex/gpt-5.6-sol")
        );
        assert_eq!(models.default_models, entries(&["md"]));
        assert_eq!(models.conversion_notes, converted.notes);
    }

    #[test]
    fn a_collision_keeps_the_highest_cells_options() {
        let converted = convert(
            &["sm", "md", "lg"],
            &[],
            &[
                ("claude", "md", "sonnet", Some("low")),
                ("claude", "lg", "sonnet", Some("xhigh")),
            ],
            &["claude"],
            None,
        );
        let sonnet = &converted.models.ladder[0];
        assert_eq!(converted.models.ladder.len(), 1);
        assert_eq!(sonnet.band.as_deref(), Some("lg"));
    }

    /// Effort belongs to the work, not the model: a cell's effort, on or off
    /// its model's scale, leaves nothing on the ladder entry and needs no
    /// note, while the cell's other options carry over.
    #[test]
    fn a_cells_effort_is_not_carried_onto_the_ladder() {
        let mut backends = grid(&[
            ("claude", "lg", "opus", Some("max")),
            ("codex", "md", "gpt-5.6-terra", Some("high")),
        ]);
        backends
            .get_mut("codex")
            .unwrap()
            .get_mut("md")
            .unwrap()
            .options
            .insert("fastMode".into(), PresetOptionValue::Bool(true));
        let tiers = strings(&["sm", "md", "lg"]);
        let converted = convert_tiers(
            &LegacyTiers {
                tiers: &tiers,
                tier_defaults: &HashMap::new(),
                backends: &backends,
            },
            &strings(&["claude", "codex"]),
            None,
        );
        assert!(converted.notes.is_empty(), "{:?}", converted.notes);
        let terra = converted
            .models
            .rung(&parse_model_ref("codex/gpt-5.6-terra").unwrap())
            .unwrap();
        assert_eq!(
            terra.options.keys().collect::<Vec<_>>(),
            ["fastMode"],
            "only the non-effort option carries over"
        );
        let written = serde_yaml::to_string(&converted.models).unwrap();
        assert!(!written.contains("effort"), "{written}");
    }

    #[test]
    fn a_decision_model_tier_becomes_its_pool() {
        let cells = [("claude", "sm", "haiku", None)];
        let pool = convert(&["sm", "md", "lg"], &[], &cells, &["claude"], Some("sm"));
        assert_eq!(pool.decision_model.as_deref(), Some("sm"));
        let concrete = convert(
            &["sm", "md", "lg"],
            &[],
            &cells,
            &["claude"],
            Some("typesafe/jev-1"),
        );
        assert_eq!(concrete.decision_model.as_deref(), Some("typesafe/jev-1"));
        assert!(concrete.notes.is_empty());
    }

    #[test]
    fn dropping_a_provider_removes_its_rungs_and_members() {
        let mut base = config();
        let dropped = base.drop_provider("claude");
        assert_eq!(
            dropped,
            [
                "claude/haiku",
                "claude/sonnet",
                "claude/opus",
                "claude/fable"
            ]
        );
        assert!(base
            .ladder
            .iter()
            .all(|rung| rung.model.backend != "claude"));
        assert!(
            matches!(&base.pool("pinned").unwrap().kind, PoolKind::Set { members } if members.is_empty())
        );
    }
}
