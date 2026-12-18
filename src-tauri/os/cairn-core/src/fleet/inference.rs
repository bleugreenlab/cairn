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

#[cfg(test)]
mod adapter_stage_tests {
    use std::time::Duration;

    use cairn_common::adapter_bundle::GrantUrl;
    use cairn_common::executor_protocol::{
        AdapterStageOutcome, ExecutorMessage, PeerFeature, PeerProtocol, StageFile,
    };
    use tokio::sync::mpsc;

    use crate::fleet::listener::ExecutorDisconnectOrigin;
    use crate::fleet::{executor_public_name, Fleet, COLOCATED_EXECUTOR_ID};
    use cairn_fleet::model_room::AdapterStageRequest;

    fn request() -> AdapterStageRequest {
        AdapterStageRequest {
            deployment: "inkling".into(),
            content_key: "bucket-0123456789abcdef".into(),
            files: vec![StageFile {
                relpath: "adapter_config.json".into(),
                sha256: "a".repeat(64),
                size: 1,
                url: GrantUrl::new("https://s3.example/x?X-Amz-Signature=secret"),
                authorization: None,
            }],
            deadline_ms: 1_000,
        }
    }

    fn attached() -> (Fleet, u64, String, mpsc::UnboundedReceiver<ExecutorMessage>) {
        let fleet = Fleet::default();
        let (sender, machine) = mpsc::unbounded_channel();
        let generation = fleet.attach_executor(sender);
        let name =
            executor_public_name(fleet.lock_connections().get(COLOCATED_EXECUTOR_ID).unwrap());
        (fleet, generation, name, machine)
    }

    fn sent_request_id(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> String {
        std::iter::from_fn(|| machine.try_recv().ok())
            .find_map(|message| match message {
                ExecutorMessage::StageAdapter { request_id, .. } => Some(request_id),
                _ => None,
            })
            .expect("a stage frame was sent")
    }

    #[tokio::test]
    async fn the_heads_answer_reaches_its_waiter_and_only_from_that_head() {
        let (fleet, _, name, mut machine) = attached();
        let wait = fleet.stage_adapter(&name, request()).unwrap();
        let id = sent_request_id(&mut machine);
        let staged = AdapterStageOutcome::Staged {
            already_present: false,
            bytes: 1,
        };
        fleet.deliver_adapter_staged("someone-else", &id, staged.clone());
        assert_eq!(fleet.adapter_stages_waiting(), 1);
        fleet.deliver_adapter_staged(COLOCATED_EXECUTOR_ID, &id, staged.clone());
        assert_eq!(wait.outcome(Duration::from_secs(1)).await, Ok(staged));
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    #[tokio::test]
    async fn a_timed_out_or_abandoned_stage_leaves_no_waiter() {
        let (fleet, _, name, _machine) = attached();
        let wait = fleet.stage_adapter(&name, request()).unwrap();
        let refused = wait.outcome(Duration::from_millis(10)).await.unwrap_err();
        assert!(refused.contains("did not finish staging"), "{refused}");
        assert_eq!(fleet.adapter_stages_waiting(), 0);
        drop(fleet.stage_adapter(&name, request()).unwrap());
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    #[tokio::test]
    async fn a_dropped_link_fails_its_waiters() {
        let (fleet, generation, name, _machine) = attached();
        let wait = fleet.stage_adapter(&name, request()).unwrap();
        fleet.end_link_generation(
            COLOCATED_EXECUTOR_ID,
            generation,
            &ExecutorDisconnectOrigin::PeerOrIo,
        );
        let refused = wait.outcome(Duration::from_secs(1)).await.unwrap_err();
        assert!(refused.contains("dropped while staging"), "{refused}");
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    #[tokio::test]
    async fn an_older_head_is_refused_and_sent_nothing() {
        let (fleet, _, name, mut machine) = attached();
        let feature = PeerFeature::AdapterStaging;
        fleet
            .lock_connections()
            .get_mut(COLOCATED_EXECUTOR_ID)
            .unwrap()
            .peer_protocol = PeerProtocol::accept(feature.since() - 1).unwrap();
        let refused = fleet.stage_adapter(&name, request()).err().unwrap();
        assert!(
            refused.contains(&format!(
                "this needs v{} for bucket adapter staging",
                feature.since()
            )),
            "{refused}"
        );
        assert!(!std::iter::from_fn(|| machine.try_recv().ok())
            .any(|message| matches!(message, ExecutorMessage::StageAdapter { .. })));
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }
}
