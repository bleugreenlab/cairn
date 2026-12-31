use cairn_core::internal::orchestrator::inference_records::Heads;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use cairn_common::executor_protocol::{BlobGrant, BlobRoot, BlobToken, PeerBlobSource};
use cairn_inference::render::cache_dir;
use cairn_inference::InferenceProfile;

use cairn_fleet::model_room::{Holdings, PeerHolder};

pub(crate) const HOLDERS_PER_FILE: usize = 2;
const ACK_WAIT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Wanted {
    pub sha256: String,
    pub repo: String,
    pub revision: String,
    pub path: String,
    pub size: u64,
}

#[doc(hidden)]
pub fn wanted(profile: &InferenceProfile) -> Vec<Wanted> {
    let configs = profile.model.pinned_config_files().filter_map(|file| {
        Some(Wanted {
            sha256: file.sha256.clone()?,
            repo: file.repo.clone(),
            revision: file.revision.clone(),
            path: file.path.clone(),
            size: file.size?,
        })
    });
    let weights = profile.model.pinned_weights().filter_map(|file| {
        Some(Wanted {
            sha256: file.sha256.clone(),
            repo: file.repo.clone(),
            revision: file.revision.clone(),
            path: file.path.clone(),
            size: file.size?,
        })
    });
    configs.chain(weights).collect()
}

fn holds(holdings: &Holdings, file: &Wanted) -> Option<String> {
    holdings
        .snapshot_of(&file.repo, &file.revision, &file.path, file.size)
        .map(|snapshot| {
            format!(
                "{}/snapshots/{snapshot}/{}",
                cache_dir(&file.repo).trim_start_matches("hub/"),
                file.path
            )
        })
}

#[doc(hidden)]
pub fn choose(
    wanted: &[Wanted],
    own: Option<&Holdings>,
    holders: &[PeerHolder],
    busy: &BTreeSet<String>,
) -> Vec<(usize, Vec<(usize, String)>)> {
    let missing: Vec<usize> = (0..wanted.len())
        .filter(|&file| own.is_none_or(|own| holds(own, &wanted[file]).is_none()))
        .collect();
    let counts: Vec<usize> = holders
        .iter()
        .map(|holder| {
            missing
                .iter()
                .filter(|&&file| holds(&holder.holdings, &wanted[file]).is_some())
                .count()
        })
        .collect();
    let mut order: Vec<usize> = (0..holders.len())
        .filter(|&holder| counts[holder] > 0 && !busy.contains(&holders[holder].name))
        .collect();
    order.sort_by(|&a, &b| {
        counts[b]
            .cmp(&counts[a])
            .then(
                holders[b]
                    .holdings
                    .reported_at_ms
                    .cmp(&holders[a].holdings.reported_at_ms),
            )
            .then(holders[a].name.cmp(&holders[b].name))
    });
    missing
        .into_iter()
        .filter_map(|file| {
            let offered: Vec<(usize, String)> = order
                .iter()
                .filter_map(|&holder| {
                    holds(&holders[holder].holdings, &wanted[file]).map(|path| (holder, path))
                })
                .take(HOLDERS_PER_FILE)
                .collect();
            (!offered.is_empty()).then_some((file, offered))
        })
        .collect()
}

fn token() -> String {
    rand::random::<[u8; 32]>()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(crate) async fn sources_for(
    heads: &dyn Heads,
    profile: &InferenceProfile,
    target: &str,
    busy: &BTreeSet<String>,
    command_id: &str,
    timeout_secs: u64,
    now_ms: u64,
) -> Vec<PeerBlobSource> {
    let Some((own, holders)) = heads.peer_holders(target) else {
        return Vec::new();
    };
    let wanted = wanted(profile);
    let chosen = choose(&wanted, own.as_deref(), &holders, busy);
    if chosen.is_empty() {
        return Vec::new();
    }
    let expires_at_unix_ms = now_ms + timeout_secs * 1_000;
    let mut minted: BTreeMap<usize, Vec<(usize, BlobGrant)>> = BTreeMap::new();
    for (file, offered) in &chosen {
        for (holder, rel_path) in offered {
            let grant = BlobGrant {
                grant_id: uuid::Uuid::new_v4().to_string(),
                sha256: wanted[*file].sha256.clone(),
                token: BlobToken::new(token()),
                requester: target.to_string(),
                root: BlobRoot::WeightCache,
                rel_path: rel_path.clone(),
                size: wanted[*file].size,
                expires_at_unix_ms,
            };
            minted.entry(*holder).or_default().push((*file, grant));
        }
    }
    let mut sent = Vec::new();
    let mut waits = Vec::new();
    for (holder, grants) in &minted {
        let name = holders[*holder].name.clone();
        let Some(answer) = heads.grant_blobs(
            &name,
            grants.iter().map(|(_, grant)| grant.clone()).collect(),
        ) else {
            continue;
        };
        sent.push((
            name,
            grants
                .iter()
                .map(|(_, grant)| grant.grant_id.clone())
                .collect::<Vec<_>>(),
        ));
        waits.push((*holder, answer));
    }
    heads.remember_grants(command_id, sent);
    let deadline = tokio::time::Instant::now() + ACK_WAIT;
    let mut granted: BTreeMap<(usize, usize), PeerBlobSource> = BTreeMap::new();
    for (holder, answer) in waits {
        let answer = tokio::time::timeout_at(deadline, answer).await;
        let Ok(Ok(ack)) = answer else {
            log::info!(
                "inference: {} did not answer its weight grants for {target} in time",
                holders[holder].name
            );
            continue;
        };
        let Some(serving) = ack.serving else {
            continue;
        };
        for (file, grant) in &minted[&holder] {
            if ack.accepted.contains(&grant.grant_id) {
                granted.insert(
                    (*file, holder),
                    PeerBlobSource {
                        sha256: grant.sha256.clone(),
                        holder: holders[holder].name.clone(),
                        endpoints: serving.endpoints.clone(),
                        spki_sha256: serving.spki_sha256.clone(),
                        token: grant.token.clone(),
                    },
                );
            }
        }
    }
    chosen
        .iter()
        .flat_map(|(file, offered)| {
            offered
                .iter()
                .filter_map(|(holder, _)| granted.remove(&(*file, *holder)))
                .collect::<Vec<_>>()
        })
        .collect()
}
