use std::collections::BTreeMap;

use super::fetch::{cached_snapshot, cached_weight_path};
use crate::control::Refusal;
use crate::deployment::Deployment;
use crate::machine::MachineName;
use crate::profile::{placeholders, InferenceProfile};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineAt {
    pub name: MachineName,
    pub address: Option<String>,
    pub listen: Option<String>,
    pub link: Option<String>,
}

pub const EVERY_INTERFACE: &str = "0.0.0.0";

pub(super) fn listen_where(text: &str, address: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let part_of_address = |c: char| c.is_ascii_digit() || c == '.';
    while let Some(at) = rest.find(EVERY_INTERFACE) {
        let end = at + EVERY_INTERFACE.len();
        let whole = !out
            .chars()
            .chain(rest[..at].chars())
            .next_back()
            .is_some_and(part_of_address)
            && !rest[end..].chars().next().is_some_and(part_of_address);
        out.push_str(&rest[..at]);
        out.push_str(if whole { address } else { EVERY_INTERFACE });
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

pub(super) fn no_listen_address(machine: &MachineName) -> String {
    format!(
        "machine {machine} has no address for its server to listen on: a server listens on the IP address the orch reaches its machine at, its machine record's or else the one its executor connects from, never on every interface, and {machine} has neither (a record naming a host rather than an IP address does not count); add a machine record with its IP address"
    )
}

pub fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

pub use cairn_models_types::inference_container_name as container_name;

pub fn rank_order(deployment: &Deployment) -> Vec<&MachineName> {
    std::iter::once(&deployment.head)
        .chain(
            deployment
                .machines
                .iter()
                .filter(|machine| **machine != deployment.head),
        )
        .collect()
}

pub fn engine_names_on(deployment: &Deployment, machine: &str) -> Vec<String> {
    rank_order(deployment)
        .into_iter()
        .enumerate()
        .filter(|(_, at)| at.as_str() == machine)
        .map(|(rank, _)| container_name(deployment.id.as_str(), rank))
        .collect()
}

// WHY: these mirror cairn-common's `executor_paths`, which this facet cannot depend on;
// a test holds the two equal.
pub const INFERENCE_DIR_ENV: &str = "CAIRN_INFERENCE_DIR";

pub(super) struct Ranks<'a> {
    pub(super) machines: Vec<&'a MachineAt>,
}

impl<'a> Ranks<'a> {
    pub(super) fn of(
        profile: &InferenceProfile,
        deployment: &Deployment,
        machines: &'a [MachineAt],
    ) -> Result<Self, Refusal> {
        let find = |name: &MachineName| {
            machines.iter().find(|m| &m.name == name).ok_or_else(|| {
                Refusal(format!(
                    "machine {name} of deployment {} was not given to the renderer",
                    deployment.id
                ))
            })
        };
        let ordered = rank_order(deployment)
            .into_iter()
            .map(find)
            .collect::<Result<Vec<_>, _>>()?;
        if ordered.len() != profile.requirements.machines as usize {
            return Err(Refusal(format!(
                "profile {} runs on {} machines but deployment {} places it on {}",
                profile.id,
                profile.requirements.machines,
                deployment.id,
                ordered.len()
            )));
        }
        for peer in &ordered[1..] {
            if peer.address.is_none() {
                return Err(Refusal(format!(
                    "machine {}'s address is unknown, so the head cannot reach it over ssh: it has no address on the pool's link, no attached executor of that name and no machine record",
                    peer.name
                )));
            }
        }
        Ok(Self { machines: ordered })
    }
}

pub(super) fn values(
    profile: &InferenceProfile,
    cache: Option<&str>,
    deployment: &Deployment,
    ranks: &Ranks<'_>,
    rank: usize,
) -> BTreeMap<&'static str, Option<String>> {
    let (model, revision) = profile.model.weights_source();
    let first = cache.zip(profile.model.weights.first());
    let weights = first.map(|(cache, weight)| cached_weight_path(cache, weight));
    let snapshot =
        first.map(|(cache, weight)| cached_snapshot(cache, &weight.repo, &weight.revision));
    BTreeMap::from([
        ("host", ranks.machines[rank].listen.clone()),
        ("cache", cache.map(str::to_string)),
        ("snapshot", snapshot),
        ("port", Some(deployment.api_port.to_string())),
        ("servedName", Some(profile.served_name.clone())),
        ("model", Some(model.to_string())),
        ("revision", revision.map(str::to_string)),
        ("rank", Some(rank.to_string())),
        ("machines", Some(ranks.machines.len().to_string())),
        ("head.link", ranks.machines[0].link.clone()),
        ("self.link", ranks.machines[rank].link.clone()),
        ("weights", weights),
    ])
}

fn why_unfilled(name: &str, ranks: &Ranks<'_>, rank: usize) -> String {
    match name {
        "host" => no_listen_address(&ranks.machines[rank].name),
        "revision" => "the profile pins no weight file".into(),
        "head.link" => format!(
            "the head {} has no link address: it reports no fast link joining it to a pool",
            ranks.machines[0].name
        ),
        "self.link" => format!(
            "machine {} has no link address: it reports no fast link joining it to a pool",
            ranks.machines[rank].name
        ),
        "weights" | "snapshot" => {
            "the profile mounts no Hugging Face cache or pins no weight file".into()
        }
        "cache" => "the profile mounts no Hugging Face cache".into(),
        _ => "it has no value".into(),
    }
}

pub(super) fn fill(
    profile: &InferenceProfile,
    text: &str,
    values: &BTreeMap<&'static str, Option<String>>,
    ranks: &Ranks<'_>,
    rank: usize,
) -> Result<String, Refusal> {
    let text = listen_where(text, "{host}");
    let mut out = text.clone();
    for name in placeholders(&text) {
        let value = match values.get(name) {
            Some(Some(value)) => value,
            Some(None) => {
                return Err(Refusal(format!(
                    "profile {} uses {{{name}}}, which cannot be filled in: {}",
                    profile.id,
                    why_unfilled(name, ranks, rank)
                )));
            }
            None => {
                return Err(Refusal(format!(
                    "profile {} uses unknown placeholder {{{name}}}",
                    profile.id
                )));
            }
        };
        out = out.replace(&format!("{{{name}}}"), value);
    }
    Ok(out)
}

pub(super) fn listening<'a>(ranks: &Ranks<'a>, rank: usize) -> Result<&'a str, Refusal> {
    let machine = ranks.machines[rank];
    machine
        .listen
        .as_deref()
        .ok_or_else(|| Refusal(no_listen_address(&machine.name)))
}

pub(super) fn no_newline(profile: &InferenceProfile, value: &str) -> Result<(), Refusal> {
    if value.contains('\n') {
        return Err(Refusal(format!(
            "profile {} has a value holding a newline, which Cairn does not put in a script: {value:?}",
            profile.id
        )));
    }
    Ok(())
}
