//! Which LAN peers serve a start's pinned files, and the grants that let them
//! (cairn/8318).
//!
//! Just before a start is sent to its head, every pinned file the head does
//! not already hold is matched against what the other attached machines
//! report holding ([`crate::fleet::inference::Holdings`]): the same repo,
//! revision (or a ref resolving to the held commit) and path, at exactly the
//! pinned size. Holders are ranked by how many of the start's files they
//! hold, so one holder serves most of them and one reach probe covers them,
//! then by how recently they reported; each file keeps its first
//! [`HOLDERS_PER_FILE`]. A holder that is itself starting a model is passed
//! over, its disk and network already busy and its own files possibly still
//! partial.
//!
//! Each (file, holder) pair gets its own grant: a 32-byte random bearer for
//! this requester, expiring with the start's bound. Holders answer within
//! [`ACK_WAIT`] with where they serve, or are dropped. What they accepted
//! travels to the head as the start's `peer_sources`, in preference order, and
//! is revoked when the start ends. The holder never proves the bytes: the
//! head checks every file against its pin, and falls back to Hugging Face.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use cairn_common::executor_protocol::{BlobGrant, BlobRoot, BlobToken, PeerBlobSource};
use cairn_inference::render::cache_dir;
use cairn_inference::InferenceProfile;

use super::inference_control::Heads;
use crate::fleet::inference::{Holdings, PeerHolder};

/// How many holders each file is offered from.
pub(crate) const HOLDERS_PER_FILE: usize = 2;
/// How long a holder has to acknowledge its grants.
const ACK_WAIT: Duration = Duration::from_secs(3);

/// A pinned file a peer could serve: one pinned by sha256 with a known size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Wanted {
    pub sha256: String,
    pub repo: String,
    pub revision: String,
    pub path: String,
    pub size: u64,
}

/// The profile's files a peer could serve, in the order the start fetches
/// them. A file pinned only by git blob, or with no size, comes from Hugging
/// Face.
pub(crate) fn wanted(profile: &InferenceProfile) -> Vec<Wanted> {
    let configs = profile.model.config_files.iter().filter_map(|file| {
        Some(Wanted {
            sha256: file.sha256.clone()?,
            repo: file.repo.clone(),
            revision: file.revision.clone(),
            path: file.path.clone(),
            size: file.size?,
        })
    });
    let weights = profile.model.weights.iter().filter_map(|file| {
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

/// For each of `wanted` that `own` lacks, the holders to offer it from, best
/// first, each with the file's path under its hub. Files no holder has are
/// left out.
pub(crate) fn choose(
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

/// The peer sources of a start of `profile` headed by `target`, granted for
/// `timeout_secs` from `now_ms`. Empty when the head cannot take them or no
/// peer holds anything it lacks. The grants are remembered under
/// `command_id`, so the start's end revokes them.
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
    // Holder, then (file, grant).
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
    // Every holder was asked at once, so one deadline bounds them all.
    let deadline = tokio::time::Instant::now() + ACK_WAIT;
    // (file, holder) to the source a holder that answered serves it as.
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{HeldWeight, HeldWeightRef};
    use std::sync::Arc;

    fn file(path: &str) -> Wanted {
        Wanted {
            sha256: format!("{path}-sha"),
            repo: "org/model".into(),
            revision: "main".into(),
            path: path.into(),
            size: 100,
        }
    }

    fn holder(name: &str, paths: &[&str], reported_at_ms: u64) -> PeerHolder {
        PeerHolder {
            name: name.into(),
            holdings: Arc::new(Holdings {
                files: paths
                    .iter()
                    .map(|path| HeldWeight {
                        repo: "org/model".into(),
                        revision: "c1".into(),
                        path: (*path).into(),
                        size: 100,
                    })
                    .collect(),
                refs: vec![HeldWeightRef {
                    repo: "org/model".into(),
                    name: "main".into(),
                    revision: "c1".into(),
                }],
                reported_at_ms,
                ..Holdings::default()
            }),
        }
    }

    fn names(holders: &[PeerHolder], chosen: &[(usize, Vec<(usize, String)>)]) -> Vec<Vec<String>> {
        chosen
            .iter()
            .map(|(_, offered)| {
                offered
                    .iter()
                    .map(|(holder, _)| holders[*holder].name.clone())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn the_holder_with_the_most_files_is_offered_first_and_a_ref_matches_its_commit() {
        let wanted = [file("a"), file("b"), file("c")];
        let holders = [
            holder("few", &["a"], 9),
            holder("most", &["a", "b", "c"], 1),
            holder("some", &["a", "b"], 5),
        ];
        let chosen = choose(&wanted, None, &holders, &BTreeSet::new());
        assert_eq!(
            names(&holders, &chosen),
            [vec!["most", "some"], vec!["most", "some"], vec!["most"],]
        );
        assert_eq!(
            chosen[0].1[0].1, "models--org--model/snapshots/c1/a",
            "main resolves to the commit the files are held under"
        );
    }

    #[test]
    fn what_the_target_holds_a_busy_holder_and_another_size_are_left_out() {
        let wanted = [file("a"), file("b")];
        let own = holder("target", &["a"], 0);
        let mut resized = holder("resized", &["b"], 0);
        Arc::make_mut(&mut resized.holdings).files[0].size = 99;
        let holders = [holder("starting", &["b"], 0), resized];
        let busy = BTreeSet::from(["starting".to_string()]);
        assert!(choose(&wanted, Some(&own.holdings), &holders, &busy).is_empty());
        let chosen = choose(&wanted, Some(&own.holdings), &holders, &BTreeSet::new());
        assert_eq!(names(&holders, &chosen), [vec!["starting"]]);
        assert_eq!(chosen[0].0, 1, "only the file the target lacks");
    }
}
