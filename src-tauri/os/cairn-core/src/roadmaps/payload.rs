use cairn_domain::roadmap::{is_roadmap_slug, RoadmapStatus};
use serde_json::{Map, Value};

const MAX_TITLE_BYTES: usize = 200;
const MAX_TEXT_BYTES: usize = 4_000;
const MAX_REASON_BYTES: usize = 500;
const MAX_SEQ: i64 = 1_000_000;
const MAX_IDLE_HOURS: f64 = 24.0 * 365.0;
pub(super) const DEFAULT_IDLE_SECONDS: i64 = 86_400;

#[derive(Debug, Clone, PartialEq)]
pub struct RoadmapSpec {
    pub slug: String,
    pub title: String,
    pub goal: String,
    pub lead: Option<String>,
    pub idle_after_seconds: Option<i64>,
    pub slices: Vec<SliceSpec>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoadmapPatch {
    pub title: Option<String>,
    pub goal: Option<String>,
    pub lead: Option<String>,
    pub idle_after_seconds: Option<i64>,
    pub status: Option<RoadmapStatus>,
    pub expected_status: Option<RoadmapStatus>,
    pub reason: Option<String>,
    pub slices: Vec<SliceSpec>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SliceSpec {
    pub slug: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub seq: Option<i64>,
    pub after: Option<Vec<String>>,
    pub issues: Vec<String>,
    pub attach: Vec<String>,
    pub detach: Vec<String>,
    pub dropped: Option<bool>,
    pub reason: Option<String>,
}

const CREATE_KEYS: &[&str] = &[
    "slug",
    "title",
    "goal",
    "lead",
    "idle_after_hours",
    "slices",
];
const PATCH_KEYS: &[&str] = &[
    "title",
    "goal",
    "lead",
    "idle_after_hours",
    "status",
    "reason",
    "slices",
];
const SLICE_KEYS: &[&str] = &[
    "slug",
    "title",
    "description",
    "owner",
    "seq",
    "after",
    "issues",
    "attach",
    "detach",
    "dropped",
    "reason",
];

fn object<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>, String> {
    value
        .as_object()
        .ok_or_else(|| format!("{what} is an object"))
}

fn refuse_unknown(map: &Map<String, Value>, known: &[&str], what: &str) -> Result<(), String> {
    match map.keys().find(|key| !known.contains(&key.as_str())) {
        Some(key) => Err(format!(
            "{what} does not take `{key}`; its keys are {}",
            known.join(", ")
        )),
        None => Ok(()),
    }
}

fn text(map: &Map<String, Value>, key: &str, max: usize) -> Result<Option<String>, String> {
    match map.get(key) {
        None => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => {
            let value = value.trim();
            if value.len() > max {
                return Err(format!("{key} is {} bytes; at most {max}", value.len()));
            }
            Ok(Some(value.to_string()))
        }
        Some(_) => Err(format!("{key} is a non-empty string")),
    }
}

fn strings(map: &Map<String, Value>, key: &str) -> Result<Option<Vec<String>>, String> {
    let Some(value) = map.get(key) else {
        return Ok(None);
    };
    let mut out: Vec<String> = Vec::new();
    for entry in value
        .as_array()
        .ok_or_else(|| format!("{key} is a list of strings"))?
    {
        let entry = entry
            .as_str()
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .ok_or_else(|| format!("{key} is a list of strings"))?;
        if !out.iter().any(|seen| seen == entry) {
            out.push(entry.to_string());
        }
    }
    Ok(Some(out))
}

fn slug(map: &Map<String, Value>, what: &str) -> Result<String, String> {
    let slug = text(map, "slug", MAX_TITLE_BYTES)?.ok_or_else(|| format!("{what} needs a slug"))?;
    if is_roadmap_slug(&slug) {
        Ok(slug)
    } else {
        Err(format!(
            "slug `{slug}` is not lowercase letters and digits in runs joined by single hyphens, at most 64 bytes"
        ))
    }
}

fn idle(map: &Map<String, Value>) -> Result<Option<i64>, String> {
    match map.get("idle_after_hours") {
        None => Ok(None),
        Some(value) => value
            .as_f64()
            .filter(|hours| *hours > 0.0 && *hours <= MAX_IDLE_HOURS)
            .map(|hours| Some(((hours * 3_600.0).round() as i64).max(1)))
            .ok_or_else(|| {
                format!("idle_after_hours is a number above 0 and at most {MAX_IDLE_HOURS}")
            }),
    }
}

fn slices(map: &Map<String, Value>) -> Result<Vec<SliceSpec>, String> {
    let Some(value) = map.get("slices") else {
        return Ok(Vec::new());
    };
    let list = value.as_array().ok_or("slices is a list of objects")?;
    let mut out: Vec<SliceSpec> = Vec::new();
    for entry in list {
        let map = object(entry, "each slice")?;
        let slug = slug(map, "each slice")?;
        let within = |error: String| format!("slice `{slug}`: {error}");
        for key in ["status", "state"] {
            if map.contains_key(key) {
                return Err(within(format!(
                    "`{key}` is never written: a slice's state follows its issues and the slices it waits on. Attach the issue that does the work, or set dropped:true with a reason to cut it"
                )));
            }
        }
        refuse_unknown(map, SLICE_KEYS, "a slice").map_err(within)?;
        if out.iter().any(|seen| seen.slug == slug) {
            return Err(within("named twice".to_string()));
        }
        let dropped = match map.get("dropped") {
            None => None,
            Some(Value::Bool(dropped)) => Some(*dropped),
            Some(_) => return Err(within("dropped is true or false".to_string())),
        };
        let reason = text(map, "reason", MAX_REASON_BYTES).map_err(within)?;
        if reason.is_some() && dropped != Some(true) {
            return Err(within("reason goes with dropped:true".to_string()));
        }
        let seq = match map.get("seq") {
            None => None,
            Some(value) => Some(
                value
                    .as_i64()
                    .filter(|seq| (0..=MAX_SEQ).contains(seq))
                    .ok_or_else(|| within(format!("seq is a whole number from 0 to {MAX_SEQ}")))?,
            ),
        };
        let list = |key: &str| {
            strings(map, key)
                .map(Option::unwrap_or_default)
                .map_err(within)
        };
        out.push(SliceSpec {
            title: text(map, "title", MAX_TITLE_BYTES).map_err(within)?,
            description: text(map, "description", MAX_TEXT_BYTES).map_err(within)?,
            owner: text(map, "owner", MAX_TEXT_BYTES).map_err(within)?,
            seq,
            after: strings(map, "after").map_err(within)?,
            issues: list("issues")?,
            attach: list("attach")?,
            detach: list("detach")?,
            dropped,
            reason,
            slug,
        });
    }
    Ok(out)
}

pub fn parse_create(payload: &Value) -> Result<RoadmapSpec, String> {
    let map = object(payload, "a roadmap")?;
    refuse_unknown(map, CREATE_KEYS, "a new roadmap")?;
    Ok(RoadmapSpec {
        slug: slug(map, "a roadmap")?,
        title: text(map, "title", MAX_TITLE_BYTES)?.ok_or("a roadmap needs a title")?,
        goal: text(map, "goal", MAX_TEXT_BYTES)?.ok_or("a roadmap needs a goal")?,
        lead: text(map, "lead", MAX_TEXT_BYTES)?,
        idle_after_seconds: idle(map)?,
        slices: slices(map)?,
    })
}

pub fn parse_patch(payload: &Value) -> Result<RoadmapPatch, String> {
    let map = object(payload, "a roadmap patch")?;
    refuse_unknown(map, PATCH_KEYS, "a roadmap patch")?;
    let patch = RoadmapPatch {
        title: text(map, "title", MAX_TITLE_BYTES)?,
        goal: text(map, "goal", MAX_TEXT_BYTES)?,
        lead: text(map, "lead", MAX_TEXT_BYTES)?,
        idle_after_seconds: idle(map)?,
        status: text(map, "status", MAX_TITLE_BYTES)?
            .map(|status| RoadmapStatus::parse(&status))
            .transpose()?,
        expected_status: None,
        reason: text(map, "reason", MAX_REASON_BYTES)?,
        slices: slices(map)?,
    };
    if patch.reason.is_some() && patch.status.is_none() {
        return Err("reason goes with status: it says why the roadmap changes status".to_string());
    }
    if patch == RoadmapPatch::default() {
        return Err(format!(
            "the patch changes nothing; its keys are {}",
            PATCH_KEYS.join(", ")
        ));
    }
    Ok(patch)
}
