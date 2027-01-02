use super::super::corpus::*;
use super::super::sanitize::Sanitizer;
use super::attribution::{command, index_claims, CommandCache};
use super::capture::CaptureFacts;
use super::rows::*;
use super::ExtractOptions;
use cairn_common::executor_protocol::PlacementWorkClass;
use cairn_db::turso::Value;
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct ProfileSource {
    pub(super) identity: String,
    pub(super) context: String,
    pub(super) os: String,
    pub(super) arch: String,
    pub(super) toolchain: String,
    pub(super) class: PlacementWorkClass,
    pub(super) at: u64,
    pub(super) finished: u64,
    pub(super) duration: u64,
    pub(super) warm: Option<bool>,
}
pub(super) type ProfileKey<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str, bool);
pub(super) type ProfileIndex<'a> = BTreeMap<ProfileKey<'a>, Vec<&'a ProfileSource>>;

pub(super) fn index_profile_sources(sources: &[ProfileSource]) -> ProfileIndex<'_> {
    let mut index = ProfileIndex::new();
    for source in sources {
        if let Some(warm) = source.warm {
            index
                .entry((
                    &source.identity,
                    &source.context,
                    &source.os,
                    &source.arch,
                    &source.toolchain,
                    warm,
                ))
                .or_default()
                .push(source);
        }
    }
    for bucket in index.values_mut() {
        bucket.sort_by_key(|v| (v.finished, v.at));
    }
    index
}

pub(super) fn profile_sources(
    o: &ExtractOptions,
    facts: &CaptureFacts,
    history: &[Historical],
    cache: &mut CommandCache,
) -> Vec<ProfileSource> {
    let claims = index_claims(history);
    let mut capacity_by_machine = BTreeMap::new();
    for machine in &o.capacity_snapshot.machines {
        capacity_by_machine
            .entry(machine.id.as_str())
            .or_insert(machine);
    }
    let mut profile_sources = Vec::new();
    for obs in &facts.observations {
        let (Some(device), Some(toolchain)) = (&obs.device, &obs.toolchain) else {
            continue;
        };
        let Some(machine) = capacity_by_machine.get(obs.machine.as_str()) else {
            continue;
        };
        let Some(i) = claims
            .get(&(obs.machine.as_str(), obs.generation))
            .and_then(|series| series.first(obs.at))
        else {
            continue;
        };
        let Some(identity) = command(
            o,
            &facts.repos,
            cache,
            &obs.project,
            &obs.revision,
            &obs.suite,
        )
        .and_then(|resolved| resolved.identity) else {
            continue;
        };
        profile_sources.push(ProfileSource {
            identity,
            context: format!("{device}:{}", obs.machine),
            os: machine.os.clone(),
            arch: machine.arch.clone(),
            toolchain: toolchain.clone(),
            class: history[i].arrival.work_class,
            at: obs.at,
            finished: if obs.finished > 0 {
                obs.finished
            } else {
                obs.at.saturating_add(obs.duration)
            },
            duration: obs.duration,
            warm: obs.warm,
        });
    }
    profile_sources
}

pub(super) fn add_profile_evidence(
    profiles: &[Vec<Value>],
    start: u64,
    end: u64,
    sources: &ProfileIndex<'_>,
    evidence: &mut Vec<ServiceEvidence>,
    s: &mut Sanitizer,
) -> Res<()> {
    let direct_classes = warmth_classes(evidence);
    for r in profiles {
        let identity = text(&r[0])?;
        let context = text(&r[1])?;
        let warm = match text(&r[2])?.as_str() {
            "preparedWarmSlot" => true,
            "cold" | "repositoryOnly" => false,
            _ => continue,
        };
        let updated = int(&r[3])?;
        if updated < start || updated > end {
            continue;
        }
        let durations: Vec<u64> = serde_json::from_str(&text(&r[4])?).map_err(|e| e.to_string())?;
        if durations.is_empty() {
            continue;
        }
        let os = text(&r[5])?;
        let arch = text(&r[6])?;
        let toolchain = text(&r[7])?;
        let key = (
            identity.as_str(),
            context.as_str(),
            os.as_str(),
            arch.as_str(),
            toolchain.as_str(),
            warm,
        );
        let Some(matching) = sources.get(&key) else {
            continue;
        };
        let cutoff = matching.partition_point(|v| v.finished <= updated);
        let Some(first) = cutoff.checked_sub(durations.len()) else {
            continue;
        };
        let tail = &matching[first..cutoff];
        if tail
            .iter()
            .zip(&durations)
            .any(|(v, d)| v.duration != *d || v.at < start || v.finished > end)
        {
            continue;
        }
        if tail
            .last()
            .is_none_or(|v| v.finished.abs_diff(updated) > 2000)
        {
            continue;
        }
        let class = tail[0].class;
        if direct_classes.contains(class.as_str()) {
            continue;
        }
        if tail.iter().any(|v| v.class != class) {
            continue;
        }
        let group = s.token(&format!(
            "profile:{identity}:{context}:{os}:{arch}:{toolchain}"
        ));
        s.source(
            &group,
            "command_duration_profiles",
            &format!("{identity}:{context}:{}", text(&r[2])?),
            PROFILE,
        );
        for duration in durations {
            evidence.push(ServiceEvidence {
                machine: group.clone(),
                work_class: class,
                duration_ms: duration,
                warm: Some(warm),
            });
        }
    }
    Ok(())
}

pub(super) fn warmth_classes(evidence: &[ServiceEvidence]) -> BTreeSet<String> {
    let mut pairs: BTreeMap<(&str, &str), u8> = BTreeMap::new();
    for e in evidence {
        let mask = match e.warm {
            Some(true) => 1,
            Some(false) => 2,
            None => 0,
        };
        *pairs
            .entry((&e.machine, e.work_class.as_str()))
            .or_default() |= mask;
    }
    pairs
        .into_iter()
        .filter(|(_, mask)| *mask == 3)
        .map(|((_, class), _)| class.into())
        .collect()
}
