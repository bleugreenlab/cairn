use super::*;
use crate::executor_protocol_ledger::{
    older_executor_line, version_paragraphs, OlderExecutors, ANCHOR,
};

#[test]
fn every_gate_line_names_one_variant_at_its_own_version() {
    let source = include_str!("../executor_protocol.rs");
    let mut named = Vec::new();
    for (version, label, paragraph) in version_paragraphs(source, ANCHOR).unwrap() {
        let Some(OlderExecutors::Gate(name)) = older_executor_line(&paragraph).unwrap() else {
            continue;
        };
        let since = PeerFeature::ALL
            .into_iter()
            .find_map(|feature| (feature.name() == name).then(|| feature.since()))
            .unwrap_or_else(|| {
                panic!("Version {label} is gated by `PeerFeature::{name}`, which does not exist")
            });
        assert_eq!(
            u64::from(since),
            version,
            "PeerFeature::{name} says it arrived in {since}, but Version {label} names it"
        );
        assert!(u64::from(MIN_SUPPORTED_EXECUTOR_PROTOCOL) < version);
        named.push(name);
    }
    for feature in PeerFeature::ALL {
        assert_eq!(
            named.iter().filter(|seen| **seen == feature.name()).count(),
            1,
            "PeerFeature::{} must be named by exactly one `Older executors:` line",
            feature.name()
        );
        assert!(feature.since() > MIN_SUPPORTED_EXECUTOR_PROTOCOL);
        assert!(feature.since() <= EXECUTOR_PROTOCOL_VERSION);
    }
}

#[test]
fn an_unsandboxed_act_is_a_batch_mode_and_an_older_outcome_has_no_refusal() {
    assert_eq!(
        PolicyMode::of(ProcessSandboxMode::OperatorUnsandboxed),
        PolicyMode::Unconfined
    );
    let item = |mode: Option<ProcessSandboxMode>| {
        let mut item: ProcessBatchItem = serde_json::from_value(serde_json::json!({
            "header": "act", "streamId": "s", "program": "/bin/bash", "timeoutMs": 1,
            "environment": "operatorLoginShell"
        }))
        .unwrap();
        item.sandbox_mode = mode;
        item
    };
    let unsandboxed = ProcessSandboxMode::OperatorUnsandboxed;
    assert_eq!(
        item(None).effective_sandbox_mode(unsandboxed),
        Ok(unsandboxed)
    );
    for (own, batch) in [
        (Some(unsandboxed), ProcessSandboxMode::CredentialFloor),
        (Some(unsandboxed), unsandboxed),
        (Some(ProcessSandboxMode::BranchCode), unsandboxed),
    ] {
        assert!(
            item(own).effective_sandbox_mode(batch).is_err(),
            "{own:?} in {batch:?}"
        );
    }

    let older = serde_json::json!({
        "header": "h", "body": "log: Cannot run while sandboxed", "succeeded": false,
        "suspended": false, "exitCode": 64, "startedAtUnixMs": 1,
        "finishedAtUnixMs": 2, "durationMs": 1
    });
    let outcome: ProcessBatchItemOutcome = serde_json::from_value(older).unwrap();
    assert_eq!(outcome.profile_refusal, None);
    let encoded = serde_json::to_value(&outcome).unwrap();
    assert!(encoded.get("profileRefusal").is_none(), "{encoded}");
    assert!(encoded.get("withheldLoginProvider").is_none(), "{encoded}");
    let mut outcome = outcome;
    outcome.withheld_login_provider = Some("github".into());
    let encoded = serde_json::to_value(&outcome).unwrap();
    assert_eq!(encoded["withheldLoginProvider"], "github");
    let decoded: ProcessBatchItemOutcome = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded.withheld_login_provider.as_deref(), Some("github"));
}

#[test]
fn the_range_and_each_gate_hold_at_their_edges() {
    assert!(PeerProtocol::accept(MIN_SUPPORTED_EXECUTOR_PROTOCOL).is_some());
    assert!(PeerProtocol::accept(EXECUTOR_PROTOCOL_VERSION).is_some());
    assert!(PeerProtocol::accept(MIN_SUPPORTED_EXECUTOR_PROTOCOL - 1).is_none());
    assert!(PeerProtocol::accept(EXECUTOR_PROTOCOL_VERSION + 1).is_none());
    for feature in PeerFeature::ALL {
        let before = PeerProtocol::accept(feature.since() - 1).unwrap();
        let at = PeerProtocol::accept(feature.since()).unwrap();
        assert!(!before.supports(feature), "{}", feature.name());
        assert!(at.supports(feature), "{}", feature.name());
        assert!(PeerProtocol::CURRENT.supports(feature));
    }
}

fn captured_frame(document: &str) -> String {
    let document: serde_json::Value = serde_json::from_str(document).unwrap();
    document["frame"].to_string()
}

#[test]
fn peer_wire_boundary_admits_current_and_rejects_captured_v210() {
    let hello = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v210/hello.json"
    ));
    let claim = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v210/claim_report.json"
    ));
    let result = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v210/process_batch_result.json"
    ));
    let ExecutorMessage::Hello {
        protocol_version, ..
    } = decode_executor_message(&hello).unwrap()
    else {
        panic!("a v210 Hello decodes as a Hello");
    };
    assert_eq!(protocol_version, 210);
    assert!(PeerProtocol::accept(protocol_version).is_none());
    let mut current: serde_json::Value = serde_json::from_str(&hello).unwrap();
    current["protocol_version"] = serde_json::json!(EXECUTOR_PROTOCOL_VERSION);
    let ExecutorMessage::Hello {
        protocol_version, ..
    } = decode_executor_message(&current.to_string()).unwrap()
    else {
        panic!("a current Hello decodes as a Hello");
    };
    assert_eq!(
        PeerProtocol::accept(protocol_version),
        Some(PeerProtocol::CURRENT)
    );
    assert!(matches!(
        decode_executor_message(&claim).unwrap(),
        ExecutorMessage::Claim { entry_id } if entry_id == "entry-v210"
    ));
    let ExecutorMessage::Result {
        outcome: CellOutcome::Completed { output, .. },
        ..
    } = decode_executor_message(&result).unwrap()
    else {
        panic!("a v210 batch Result decodes as a completed outcome");
    };
    let items: Vec<ProcessBatchItemOutcome> = serde_json::from_str(&output).unwrap();
    assert_eq!(items.len(), 1);
    assert!(items[0].succeeded);
}

#[test]
fn peer_wire_boundary_rejects_retired_v205_hello() {
    let hello = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v205/hello.json"
    ));
    let ExecutorMessage::Hello {
        protocol_version, ..
    } = decode_executor_message(&hello).unwrap()
    else {
        panic!("a v205 Hello decodes as a Hello");
    };
    assert_eq!(protocol_version, 205);
    assert!(PeerProtocol::accept(protocol_version).is_none());
}

#[test]
fn peer_wire_boundary_rejects_retired_v206_hello() {
    let hello = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v206/hello.json"
    ));
    let ExecutorMessage::Hello {
        protocol_version, ..
    } = decode_executor_message(&hello).unwrap()
    else {
        panic!("a v206 Hello decodes as a Hello");
    };
    assert_eq!(protocol_version, 206);
    assert!(PeerProtocol::accept(protocol_version).is_none());
}

#[test]
fn peer_wire_boundary_rejects_retired_v207_hello() {
    let hello = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v207/hello.json"
    ));
    let ExecutorMessage::Hello {
        protocol_version, ..
    } = decode_executor_message(&hello).unwrap()
    else {
        panic!("a v207 Hello decodes as a Hello");
    };
    assert_eq!(protocol_version, 207);
    assert!(PeerProtocol::accept(protocol_version).is_none());
}

#[test]
fn peer_wire_boundary_rejects_retired_v208_hello() {
    let hello = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v208/hello.json"
    ));
    let ExecutorMessage::Hello {
        protocol_version, ..
    } = decode_executor_message(&hello).unwrap()
    else {
        panic!("a v208 Hello decodes as a Hello");
    };
    assert_eq!(protocol_version, 208);
    assert!(PeerProtocol::accept(protocol_version).is_none());
}

#[test]
fn peer_wire_boundary_rejects_retired_v209_hello() {
    let hello = captured_frame(include_str!(
        "../../../../../fixtures/executor-protocol-peers/v209/hello.json"
    ));
    let ExecutorMessage::Hello {
        protocol_version, ..
    } = decode_executor_message(&hello).unwrap()
    else {
        panic!("a v209 Hello decodes as a Hello");
    };
    assert_eq!(protocol_version, 209);
    assert!(PeerProtocol::accept(protocol_version).is_none());
}

#[test]
fn an_unknown_runner_frame_is_one_the_executor_cannot_decode() {
    let from_a_newer_runner = r#"{"type":"aVariantFromANewerRunner","detail":1}"#;
    assert!(serde_json::from_str::<ExecutorMessage>(from_a_newer_runner).is_err());
    let known = serde_json::to_string(&ExecutorMessage::Lost {
        entry_id: "entry".into(),
    })
    .unwrap();
    assert!(serde_json::from_str::<ExecutorMessage>(&known).is_ok());
}
