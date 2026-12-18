//! The fleet's half of inference deployments: the commands sent to a
//! deployment's head, the reports that come back, and the batches on a gang's
//! machines that placement's model pass drains for a loading model
//! ([`super::models`]). Machines are named by executor public name, which is
//! how a deployment names its machines.

use std::collections::BTreeSet;
use std::sync::Arc;

use cairn_fleet::execution_lifetime::Preemption;
use cairn_fleet::model_room::Holdings;
use cairn_inference::hf::WeightSource;

use super::{Fleet, RequestIdentity};
use cairn_fleet::execution_lifetime::CancelCause;

/// How much of one build a machine holds, and where.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildPresence {
    pub machine: String,
    pub files: usize,
    pub of: usize,
    /// Where the held files are: `its Hugging Face cache`, or directories.
    pub places: Vec<String>,
}

impl BuildPresence {
    pub fn complete(&self) -> bool {
        self.files == self.of
    }

    /// `already on bginf-studio (all 7 files, in /Users/dev/models/x)`.
    pub fn sentence(&self) -> String {
        let held = if self.complete() {
            format!("all {} files", self.of)
        } else {
            format!("{} of {} files", self.files, self.of)
        };
        format!(
            "already on {} ({held}, in {})",
            self.machine,
            self.places.join(" and ")
        )
    }
}

/// Each machine in `holders` that holds any of `source`'s files.
pub fn build_presence(
    holders: &[(String, Arc<Holdings>)],
    source: &WeightSource,
) -> Vec<BuildPresence> {
    holders
        .iter()
        .filter_map(|(machine, holdings)| {
            let mut places = BTreeSet::new();
            let files = source
                .files
                .iter()
                .filter_map(|file| {
                    holdings.place_of(
                        &source.repo,
                        &source.revision,
                        &file.path,
                        file.size,
                        &file.sha256,
                    )
                })
                .map(|place| places.insert(place))
                .count();
            (files > 0).then(|| BuildPresence {
                machine: machine.clone(),
                files,
                of: source.files.len(),
                places: places.into_iter().collect(),
            })
        })
        .collect()
}

impl Fleet {
    /// Stop one running batch to make room for an inference deployment. The
    /// cause travels to whoever waits on it, so a check ends as preempted, not
    /// as a failure. False when the attempt is no longer bound to a machine.
    pub(crate) fn preempt(&self, request: RequestIdentity, preemption: Preemption) -> bool {
        if self.queue.binding_of(&request).is_none() {
            return false;
        }
        log::info!(
            "inference: preempting request {} attempt {}: {}",
            request.0,
            request.1,
            preemption.sentence()
        );
        self.retire_item(&request, CancelCause::Preempted(Arc::new(preemption)));
        true
    }
}
