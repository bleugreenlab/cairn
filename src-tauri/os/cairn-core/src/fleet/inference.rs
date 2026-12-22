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
        AdapterStageOutcome, ExecutorMessage, HostHealth, MachineRole, PeerFeature, PeerProtocol,
        RemotePlatform, StageFile,
    };
    use cairn_config::fleet::{FleetConfig, InferenceHostBinding, RemoteExecutorConfig};
    use tokio::sync::mpsc;

    use crate::fleet::listener::ExecutorDisconnectOrigin;
    use crate::fleet::{executor_public_name, Fleet, COLOCATED_EXECUTOR_ID};
    use cairn_fleet::model_room::{
        AdapterStageRequest, AdapterStageTarget, ColocatedEnrollment, DedicatedStageTarget,
    };

    const HOST: &str = "linux-head";
    const SERVING: &str = "linux-serving";

    fn enroll(config: &mut FleetConfig, id: &str, role: MachineRole) {
        let mut executor: RemoteExecutorConfig = serde_json::from_value(serde_json::json!({
            "host": HOST, "sshUser": id,
            "binaryPath": "/opt/cairn-exec", "cairnHome": format!("/home/{id}/.cairn"),
            "executorId": id, "deviceId": format!("{id}-device"),
            "displayName": id, "projectIds": []
        }))
        .unwrap();
        executor.platform = RemotePlatform::LinuxX86_64;
        config.remote_executors.insert(id.into(), executor);
        config
            .remote_host_identities
            .insert(id.into(), "physical-host".into());
        config.set_machine_role(id, role);
    }

    fn paired(extra: &[(&str, MachineRole)]) -> FleetConfig {
        let mut config = FleetConfig::default();
        enroll(&mut config, HOST, MachineRole::General);
        enroll(&mut config, SERVING, MachineRole::InferenceOnly);
        for (id, role) in extra {
            enroll(&mut config, id, *role);
        }
        config.inference_host_bindings.insert(
            HOST.into(),
            InferenceHostBinding {
                general_device_id: format!("{HOST}-device"),
                inference_executor_id: SERVING.into(),
                inference_device_id: format!("{SERVING}-device"),
                host_identity: "physical-host".into(),
            },
        );
        config
    }

    fn link(
        fleet: &Fleet,
        id: &str,
        role: MachineRole,
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        fleet.seed_host_for_test(id, HostHealth::default());
        let (sender, machine) = mpsc::unbounded_channel();
        let mut connections = fleet.lock_connections();
        let entry = connections.get_mut(id).unwrap();
        entry.machine_role = role;
        entry.identity.device_id = format!("{id}-device");
        entry.peer_protocol = PeerProtocol::CURRENT;
        entry.executor_build_id = Some("build".into());
        entry.sender = sender;
        machine
    }

    fn dedicated(fleet: &Fleet) -> DedicatedStageTarget {
        match fleet.adapter_stage_target(HOST) {
            Ok(AdapterStageTarget::Dedicated(target)) => target,
            other => panic!("{other:?}"),
        }
    }

    fn sent_stage(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> bool {
        std::iter::from_fn(|| machine.try_recv().ok())
            .any(|message| matches!(message, ExecutorMessage::StageAdapter { .. }))
    }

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
        let (fleet, generation, name, mut machine) = attached();
        let wait = fleet.stage_adapter(&name, request()).unwrap();
        let id = sent_request_id(&mut machine);
        let staged = AdapterStageOutcome::Staged {
            already_present: false,
            bytes: 1,
        };
        fleet.deliver_adapter_staged("someone-else", generation, &id, staged.clone());
        assert_eq!(fleet.adapter_stages_waiting(), 1);
        fleet.deliver_adapter_staged(COLOCATED_EXECUTOR_ID, generation, &id, staged.clone());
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
    async fn a_paired_host_stages_only_on_its_inference_session_and_hears_only_that_session() {
        let fleet = Fleet::default();
        fleet.hydrate_inference_routes(&paired(&[("linux-ci", MachineRole::General)]));
        let mut general = link(&fleet, HOST, MachineRole::General);
        let mut serving = link(&fleet, SERVING, MachineRole::InferenceOnly);
        let target = dedicated(&fleet);
        assert_eq!(target.session.executor_id, SERVING);
        assert_eq!(
            target.general,
            ColocatedEnrollment {
                executor_id: HOST.into(),
                device_id: format!("{HOST}-device"),
            }
        );
        let group: Vec<_> = target
            .group
            .iter()
            .map(|member| member.executor_id.as_str())
            .collect();
        assert_eq!(
            group,
            vec!["linux-ci", HOST],
            "every colocated non-inference enrollment"
        );

        let wait = fleet.stage_dedicated_adapter(&target, request()).unwrap();
        let id = sent_request_id(&mut serving);
        assert!(
            !sent_stage(&mut general),
            "the General is never sent a stage"
        );
        let staged = AdapterStageOutcome::Staged {
            already_present: false,
            bytes: 1,
        };
        let generation = target.session.generation;
        let general_generation = fleet.lock_connections().get(HOST).unwrap().generation;
        fleet.deliver_adapter_staged(HOST, general_generation, &id, staged.clone());
        fleet.deliver_adapter_staged(SERVING, generation + 1, &id, staged.clone());
        assert_eq!(
            fleet.adapter_stages_waiting(),
            1,
            "only the gated session answers"
        );
        fleet.deliver_adapter_staged(SERVING, generation, &id, staged.clone());
        assert_eq!(wait.outcome(Duration::from_secs(1)).await, Ok(staged));

        let refused = fleet.stage_adapter(HOST, request()).err().unwrap();
        assert!(refused.contains("inference-only enrollment"), "{refused}");
        assert!(!sent_stage(&mut general), "no General fallback by name");
    }

    #[test]
    fn a_missing_ambiguous_detached_or_older_pairing_fails_closed() {
        let refusal = |fleet: &Fleet| match fleet.adapter_stage_target(HOST) {
            Err(reason) => reason,
            other => panic!("{other:?}"),
        };

        let detached = Fleet::default();
        detached.hydrate_inference_routes(&paired(&[]));
        let _general = link(&detached, HOST, MachineRole::General);
        assert!(refusal(&detached).contains("is not attached"));

        let older = Fleet::default();
        older.hydrate_inference_routes(&paired(&[]));
        let _serving = link(&older, SERVING, MachineRole::InferenceOnly);
        let feature = PeerFeature::DedicatedAdapterStaging;
        older
            .lock_connections()
            .get_mut(SERVING)
            .unwrap()
            .peer_protocol = PeerProtocol::accept(feature.since() - 1).unwrap();
        assert!(refusal(&older).contains(feature.describe()));

        let ambiguous = Fleet::default();
        ambiguous
            .hydrate_inference_routes(&paired(&[("linux-serving-2", MachineRole::InferenceOnly)]));
        let _serving = link(&ambiguous, SERVING, MachineRole::InferenceOnly);
        assert!(refusal(&ambiguous).contains("more than one inference-only enrollment"));

        let invalid = Fleet::default();
        let mut config = paired(&[]);
        config.set_machine_role(SERVING, MachineRole::General);
        invalid.hydrate_inference_routes(&config);
        let _serving = link(&invalid, SERVING, MachineRole::InferenceOnly);
        assert!(refusal(&invalid).contains("binding is not valid"));
    }

    #[test]
    fn a_session_replaced_after_its_gate_is_sent_nothing_and_never_retargeted() {
        let fleet = Fleet::default();
        fleet.hydrate_inference_routes(&paired(&[]));
        let mut general = link(&fleet, HOST, MachineRole::General);
        let mut serving = link(&fleet, SERVING, MachineRole::InferenceOnly);
        let target = dedicated(&fleet);
        fleet
            .lock_connections()
            .get_mut(SERVING)
            .unwrap()
            .generation += 1;
        let refused = fleet
            .stage_dedicated_adapter(&target, request())
            .err()
            .unwrap();
        assert!(
            refused.contains("changed after its containment was checked"),
            "{refused}"
        );
        assert!(!sent_stage(&mut serving));
        assert!(!sent_stage(&mut general));
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    #[test]
    fn a_host_group_that_grows_after_its_gate_is_sent_nothing() {
        let fleet = Fleet::default();
        fleet.hydrate_inference_routes(&paired(&[]));
        let mut general = link(&fleet, HOST, MachineRole::General);
        let mut serving = link(&fleet, SERVING, MachineRole::InferenceOnly);
        let target = dedicated(&fleet);
        fleet.hydrate_inference_routes(&paired(&[("linux-ci", MachineRole::General)]));
        let refused = fleet
            .stage_dedicated_adapter(&target, request())
            .err()
            .unwrap();
        assert!(refused.contains("host group changed"), "{refused}");
        fleet.hydrate_inference_routes(&paired(&[("linux-serving-2", MachineRole::InferenceOnly)]));
        assert!(fleet.stage_dedicated_adapter(&target, request()).is_err());
        assert!(!sent_stage(&mut serving));
        assert!(!sent_stage(&mut general));
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }
}
