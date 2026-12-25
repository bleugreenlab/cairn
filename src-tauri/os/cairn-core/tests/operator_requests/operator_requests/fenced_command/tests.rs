use cairn_common::adjustment::Adjustment;
use cairn_common::executor_protocol::{EdgeDisposition, EdgeId, ProcessSandboxMode};
use cairn_common::requests::{
    DeclaredCommandTarget, ExecutorFloorWitness, FencedCommandAcceptance, FencedCommandAct,
    FencedCommandSandbox, FencedCommandTarget,
};
use cairn_common::run_contract::RUN_BATCH_CEILING_MS;
use cairn_core::operator_requests::fenced_command::*;
use serde_json::json;
use serde_json::Value;

fn accepted_act() -> FencedCommandAcceptance {
    FencedCommandAcceptance {
        act: act("make", "cairn://p/p/1/1/builder"),
        witness: ExecutorFloorWitness {
            connection_generation: 4,
            executor_build_id: "build-9".into(),
            boot_generation: "boot-1".into(),
            floor_fingerprint: "f".repeat(64),
            floor_measured_at_unix_ms: 1,
        },
        scratch_head: Some("c".repeat(40)),
    }
}

#[test]
fn a_fenced_command_acceptance_keeps_its_digest() {
    let digest = cairn_core::operator_requests::registry::act_digest(
        cairn_common::requests::RequestKind::FencedCommand,
        Some("cairn://p/p/1/1/builder"),
        Some(&accepted_act()),
        None,
        None,
    );
    assert_eq!(
        digest.unsalted_hex(),
        "fda143b80a7725e6b847d6797b67fe4b69746cf192a91a6aed2f6c583d062e96"
    );
}

fn live(accepted: &FencedCommandAcceptance) -> ExecutorFloor {
    ExecutorFloor {
        executor_id: accepted.act.executor_id.clone(),
        device_id: accepted.act.device_id.clone(),
        name: "mac".into(),
        os: "macos".into(),
        online: true,
        witness: accepted.witness.clone(),
    }
}

#[test]
fn the_claim_refuses_a_changed_device_measurement_connection_or_scratch() {
    let accepted = accepted_act();
    let mut head = cairn_core::internal::node_scratch::NodeScratch {
        id: "scratch".into(),
        project_id: accepted.act.project_id.clone(),
        owner_uri: accepted.act.node.clone(),
        thread_id: None,
        issue_id: None,
        head_commit: accepted.scratch_head.clone(),
        manifest_digest: Some("a".repeat(64)),
        head_bytes: 10,
        head_seq: 1,
        written_bytes: 10,
        head_executor_id: None,
        closed_at: None,
    };
    assert!(check_live(&accepted, &live(&accepted), Some(&head)).is_ok());
    let mut current = accepted.clone();
    current.scratch_head = head.manifest_digest.clone();
    assert!(check_live(&current, &live(&current), Some(&head)).is_ok());

    let mut other_device = live(&accepted);
    other_device.device_id = "device-2".into();
    assert!(check_live(&accepted, &other_device, Some(&head))
        .unwrap_err()
        .contains("executor identity changed"));

    let mut reconnected = live(&accepted);
    reconnected.witness.connection_generation = 5;
    let mut remeasured = live(&accepted);
    remeasured.witness.floor_fingerprint = "0".repeat(64);
    let mut rebuilt = live(&accepted);
    rebuilt.witness.executor_build_id = "build-10".into();
    for moved in [reconnected, remeasured, rebuilt] {
        let error = check_live(&accepted, &moved, Some(&head)).unwrap_err();
        assert!(error.contains("must accept again"), "{error}");
        assert!(!error.contains("()"), "names what moved: {error}");
    }

    let mut offline = live(&accepted);
    offline.online = false;
    assert!(check_live(&accepted, &offline, Some(&head))
        .unwrap_err()
        .contains("not online"));

    head.head_commit = Some("d".repeat(40));
    assert_eq!(
        check_live(&accepted, &live(&accepted), Some(&head)).unwrap_err(),
        SCRATCH_MOVED
    );
    assert_eq!(
        check_live(&accepted, &live(&accepted), None).unwrap_err(),
        SCRATCH_MOVED
    );
    let mut empty = accepted_act();
    empty.scratch_head = None;
    assert!(check_live(&empty, &live(&empty), None).is_ok());
}

#[test]
fn only_a_declared_card_carries_a_consequence() {
    let accepted = accepted_act();
    let raw = card(&accepted.act, &live(&accepted), None);
    assert_eq!(raw.consequence, None);
    let encoded = serde_json::to_value(&raw).unwrap();
    assert!(encoded.get("consequence").is_none(), "{encoded}");

    let mut declared = accepted.act.clone();
    declared.declaration = Some(cairn_common::requests::DeclaredAct {
        name: "bump".into(),
        label: "Bump the version".into(),
        consequence: "Lands 1.2.4.".into(),
        params: vec![],
        defined_by_commit: "b".repeat(40),
        declaration_digest: "e".repeat(64),
        lands: None,
        then: None,
        action: None,
    });
    let consequence = card(&declared, &live(&accepted), None).consequence.unwrap();
    assert!(
        consequence.starts_with("Lands 1.2.4. Runs agent/x's own `bump` once on mac"),
        "{consequence}"
    );

    let mut action = declared.clone();
    if let Some(declared) = action.declaration.as_mut() {
        declared.consequence = "Publishes 1.2.4.".into();
        declared.action = Some(cairn_common::requests::DeclaredPublish {
            kind: "desktopRelease".into(),
            version: "1.2.4".into(),
            rehearsal: false,
            channel: None,
            release_version: None,
        });
    }
    let consequence = card(&action, &live(&accepted), None).consequence.unwrap();
    assert!(
        consequence.starts_with("Publishes 1.2.4. Starts ")
            && consequence.contains("desktopRelease 1.2.4 when you accept")
            && consequence.contains("The release builds on Cairn's publisher machines")
            && consequence.contains("no shell command runs on acceptance"),
        "{consequence}"
    );

    if let Some(declared) = action.declaration.as_mut() {
        declared.consequence = "Rehearses 1.2.4.".into();
        declared.action.as_mut().unwrap().rehearsal = true;
    }
    let consequence = card(&action, &live(&accepted), None).consequence.unwrap();
    assert!(
        consequence.contains("Starts a rehearsal of ")
            && consequence.contains("in shadow mode and publishes nothing")
            && !consequence.contains("The release builds"),
        "{consequence}"
    );

    if let Some(declared) = action.declaration.as_mut() {
        declared.consequence = "Rehearses main.".into();
        declared.action.as_mut().unwrap().version = "main".into();
    }
    let consequence = card(&action, &live(&accepted), None).consequence.unwrap();
    let snapshot = format!("{}@{}", action.branch, "b".repeat(12));
    assert!(
            consequence.contains(&format!(
                "Starts a rehearsal of {}'s desktopRelease at {snapshot}, at the version that commit's package.json names"
            , action.project_id))
                && consequence.contains("publishes nothing")
                && !consequence.contains("desktopRelease main"),
            "{consequence}"
        );
}

#[test]
fn the_scratch_head_is_part_of_what_an_acceptance_binds() {
    let accepted = accepted_act();
    let mut other = accepted_act();
    other.scratch_head = Some("d".repeat(40));
    let digest = |fenced: &FencedCommandAcceptance| {
        cairn_core::operator_requests::registry::act_digest(
            cairn_common::requests::RequestKind::FencedCommand,
            Some("target"),
            Some(fenced),
            None,
            None,
        )
    };
    assert_ne!(digest(&accepted), digest(&other));
}

#[test]
fn cwd_stays_inside_the_checkout() {
    assert_eq!(normalize_cwd(None).unwrap(), "");
    assert_eq!(normalize_cwd(Some(" . ")).unwrap(), "");
    assert_eq!(
        normalize_cwd(Some("src-tauri/./os/")).unwrap(),
        "src-tauri/os"
    );
    for outside in [
        "/tmp",
        "..",
        "a/../../b",
        "C:\\Users",
        "\\\\server\\share",
        "a/..",
    ] {
        assert!(normalize_cwd(Some(outside)).is_err(), "{outside}");
    }
}

fn lifted(mut payload: Value) -> (Result<FilingTarget, String>, Vec<Adjustment>) {
    match lift_filing(&mut payload) {
        Ok(adjustments) => (parse_target(payload.get("target")), adjustments),
        Err(error) => (Err(error), Vec::new()),
    }
}

fn filing(extra: Value) -> Value {
    let mut payload = json!({"kind":"fenced_command","rationale":"r"});
    payload
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    payload
}

#[test]
fn the_target_is_typed_bounded_and_never_carries_a_commit() {
    let (ok, _) = lifted(filing(json!({"command":"ls"})));
    assert!(matches!(
        ok.unwrap(),
        FilingTarget::Raw(FencedCommandTarget {
            sandbox: None,
            timeout: None,
            executor: None,
            ..
        })
    ));
    for forged in ["commit", "executorId", "deviceId", "node", "branch"] {
        let mut raw = json!({"command":"ls"});
        raw[forged] = json!("forged");
        assert!(parse_target(Some(&raw)).is_err(), "{forged}");
    }
    assert!(lifted(filing(json!({"command":"  "}))).0.is_err());
    assert!(parse_target(Some(&json!("ls"))).is_err());
    let (missing, _) = lifted(filing(json!({})));
    assert!(missing.unwrap_err().contains("command, rationale"));
    assert!(lifted(filing(json!({"command":"ls","timeout":0})))
        .0
        .is_err());
    let over = u64::from(RUN_BATCH_CEILING_MS) + 1;
    assert!(lifted(filing(json!({"command":"ls","timeout":over})))
        .0
        .is_err());
    let blank = lifted(filing(json!({"command":"ls","executor":" "}))).0;
    assert!(blank.unwrap_err().contains("omit it"));
    let long = "x".repeat(MAX_COMMAND_BYTES + 1);
    assert!(lifted(filing(json!({ "command": long }))).0.is_err());
    assert!(lifted(filing(json!({"command":"ls","declared":"bump"})))
        .0
        .is_err());
}

#[test]
fn a_nested_target_is_mapped_and_reported() {
    let (target, adjustments) = lifted(filing(json!({"target":{
        "executor":"local","command":"ls","cwd":"src","timeoutMs":5_000
    }})));
    assert_eq!(
        target.unwrap(),
        FilingTarget::Raw(FencedCommandTarget {
            executor: Some("local".into()),
            command: "ls".into(),
            cwd: Some("src".into()),
            sandbox: None,
            timeout: Some(5_000),
        })
    );
    assert_eq!(adjustments.len(), 1);
    assert!(adjustments[0].to_string().contains("`payload.target`"));
    let (same, _) = lifted(filing(json!({"command":"ls","target":{"command":"ls"}})));
    assert!(same.is_ok());
    let (flat_timeout, adjustments) = lifted(filing(json!({"command":"ls","timeoutMs":9})));
    assert!(matches!(
        flat_timeout.unwrap(),
        FilingTarget::Raw(FencedCommandTarget {
            sandbox: None,
            timeout: Some(9),
            ..
        })
    ));
    assert!(adjustments[0].to_string().contains("`timeoutMs`"));
}

#[test]
fn conflicting_flat_and_nested_values_are_refused() {
    let error = lifted(filing(
        json!({"command":"ls","target":{"command":"pwd","executor":"local"}}),
    ))
    .0
    .unwrap_err();
    assert!(error.contains("different values"), "{error}");
    let (equal, _) = lifted(filing(
        json!({"command":"ls","timeout":"900ms","timeoutMs":900}),
    ));
    assert!(matches!(
        equal.unwrap(),
        FilingTarget::Raw(FencedCommandTarget {
            timeout: Some(900),
            ..
        })
    ));
    let (nested, _) = lifted(filing(
        json!({"timeout":"90s","target":{"command":"ls","timeoutMs":90_000}}),
    ));
    assert!(matches!(
        nested.unwrap(),
        FilingTarget::Raw(FencedCommandTarget {
            timeout: Some(90_000),
            ..
        })
    ));
    let error = lifted(filing(
        json!({"command":"ls","timeout":"1ms","timeoutMs":2}),
    ))
    .0
    .unwrap_err();
    assert!(error.contains("different timeouts"), "{error}");
    let error = lifted(filing(json!({"target":{"command":"ls","shell":"zsh"}})))
        .0
        .unwrap_err();
    assert!(error.contains("`target.shell`"), "{error}");
    assert!(lifted(filing(json!({"target":"ls"}))).0.is_err());
}

#[test]
fn a_drifted_floor_is_refused_until_the_executor_re_measures_it() {
    use cairn_common::executor_protocol::{
        ContainmentObservations, EdgeFingerprint, EdgeObservation, EffectClass, Fingerprint,
        FingerprintAlgorithm, ObservedEffect, PositiveScope, ProbeVersion, RemotePlatform,
    };
    let edge = EdgeId::OperatorCredentialRead;
    let definition = edge.definition();
    let fingerprint = |digest: &str| Fingerprint {
        algorithm: FingerprintAlgorithm::Sha256,
        digest: digest.into(),
        inputs: definition.invalidation_inputs.to_vec(),
    };
    let floor = |probed: &str, current: &str| ContainmentObservations {
        signed_in_accounts: Vec::new(),
        executor_build_id: "b".into(),
        boot_generation: "g".into(),
        platform: Some(RemotePlatform::DarwinArm64),
        current_fingerprints: vec![EdgeFingerprint {
            edge,
            fingerprint: Some(fingerprint(current)),
        }],
        observations: vec![EdgeObservation {
            edge,
            disposition: EdgeDisposition::Refused {
                scope: PositiveScope {
                    executor_build_id: "b".into(),
                    boot_generation: "g".into(),
                    platform: RemotePlatform::DarwinArm64,
                    process_class: definition.key.process_class,
                    carrier: definition.key.carrier,
                    policy_mode: definition.key.policy_mode,
                    probe_version: ProbeVersion::V1,
                    claim_revision: definition.claim_revision,
                    invalidation_fingerprint: fingerprint(probed),
                },
                observed: ObservedEffect {
                    effect: EffectClass::Read,
                    positive_control_passed: true,
                    detail: "refused".into(),
                },
            },
            observed_at_unix_ms: 1,
        }],
    };
    let mut desktop =
        cairn_core::internal::resource_support::executors::testing::attached_machine("local", true);
    let capabilities = &mut std::sync::Arc::make_mut(&mut desktop.advertisement).capabilities;
    capabilities.os = "macos".into();
    capabilities.containment = Some(floor("before the mount", "after the mount"));
    let refused = floor_of(&desktop).unwrap_err();
    assert!(
        refused.contains("changed since that measurement")
            && refused.contains("re-measures it on its own"),
        "{refused}"
    );

    std::sync::Arc::make_mut(&mut desktop.advertisement)
        .capabilities
        .containment = Some(floor("after the mount", "after the mount"));
    let accepted = floor_of(&desktop).unwrap();
    assert_eq!(accepted.witness.floor_fingerprint, "after the mount");
}

#[test]
fn a_filing_may_ask_for_no_sandbox_and_nothing_else() {
    let none = raw(filing(
        json!({"command":"log show --last 5m","sandbox":"none"}),
    ));
    assert_eq!(none.sandbox, Some(FencedCommandSandbox::Unsandboxed));
    let nested = raw(filing(
        json!({"target":{"command":"log show --last 5m","sandbox":"none"}}),
    ));
    assert_eq!(nested.sandbox, Some(FencedCommandSandbox::Unsandboxed));
    for bad in [json!("off"), json!(true), json!("None"), json!(null)] {
        let given = filing(json!({"command":"ls","sandbox":bad.clone()}));
        if bad.is_null() {
            assert_eq!(raw(given).sandbox, None);
            continue;
        }
        let error = lifted(given).0.unwrap_err();
        assert!(error.contains("sandbox?: \"none\""), "{bad}: {error}");
    }
    let declared = lifted(filing(json!({"declared":"bump","sandbox":"none"})))
        .0
        .unwrap_err();
    assert_eq!(declared, DECLARED_TAKES_NO_SANDBOX);

    let unsandboxed = derive_act(none, context()).unwrap();
    assert_eq!(unsandboxed.sandbox, Some(FencedCommandSandbox::Unsandboxed));
    assert_eq!(
        filed_sandbox(&unsandboxed),
        ProcessSandboxMode::OperatorUnsandboxed
    );
    let floored = derive_act(
        raw(filing(json!({"command":"log show --last 5m"}))),
        context(),
    )
    .unwrap();
    assert_eq!(filed_sandbox(&floored), ProcessSandboxMode::CredentialFloor);
    let floored_encoding = encode_act(&floored).unwrap();
    assert!(!floored_encoding.contains("sandbox"), "{floored_encoding}");
    let unsandboxed_encoding = encode_act(&unsandboxed).unwrap();
    assert!(unsandboxed_encoding.contains("\"sandbox\":\"none\""));
    assert_eq!(
        decode_act(Some(&unsandboxed_encoding)).unwrap(),
        unsandboxed
    );
    assert_ne!(
        coalescing_key(&floored_encoding),
        coalescing_key(&unsandboxed_encoding)
    );
}

#[cfg(unix)]
#[test]
fn a_failed_cd_runs_no_part_of_the_command() {
    let rewritten =
        |cwd: &str, command: &str| match lifted(filing(json!({"command":command,"cwd":cwd})))
            .0
            .unwrap()
        {
            FilingTarget::Raw(target) => target.command,
            other => panic!("{other:?}"),
        };
    let bash = |script: &str| {
        std::process::Command::new(
            cairn_core::internal::fleet::operator_act::OPERATOR_ACT_INTERPRETER,
        )
        .args(["-c", script])
        .output()
        .unwrap()
    };
    let commands = [
        "printf first; printf second",
        "printf first\nprintf second",
        "if true; then printf first; fi; printf second",
        "{ printf first; }; printf second",
        "false && printf first || printf second",
    ];
    let missing = std::env::temp_dir().join(format!("cairn-no-such-dir-{}", std::process::id()));
    for command in commands {
        let run = bash(&rewritten(missing.to_str().unwrap(), command));
        assert!(!run.status.success(), "{command}");
        assert!(
            run.stdout.is_empty(),
            "{command}: {:?}",
            String::from_utf8_lossy(&run.stdout)
        );
    }
    let present = std::env::temp_dir().join(format!("cairn cd test {}", std::process::id()));
    std::fs::create_dir_all(&present).unwrap();
    let present = present.canonicalize().unwrap();
    let run = bash(&rewritten(
        present.to_str().unwrap(),
        "printf first; pwd -P",
    ));
    let _ = std::fs::remove_dir(&present);
    assert!(run.status.success());
    assert_eq!(
        String::from_utf8_lossy(&run.stdout),
        format!("first{}\n", present.display())
    );
}

#[test]
fn a_cwd_outside_the_checkout_becomes_a_leading_cd() {
    let cases = [
        ("~/projects/x", "cd ~/projects/x || exit\nmake"),
        ("~", "cd ~ || exit\nmake"),
        ("/Users/op/My Repo", "cd '/Users/op/My Repo' || exit\nmake"),
        ("~/it's here", "cd ~/'it'\\''s here' || exit\nmake"),
        ("~alice/src", "cd ~alice/src || exit\nmake"),
    ];
    for (cwd, command) in cases {
        let (target, adjustments) = lifted(filing(json!({"command":"make","cwd":cwd})));
        assert_eq!(
            target.unwrap(),
            FilingTarget::Raw(FencedCommandTarget {
                executor: None,
                command: command.into(),
                cwd: None,
                sandbox: None,
                timeout: None,
            }),
            "{cwd}"
        );
        assert!(
            adjustments[0].to_string().contains("`payload.cwd`"),
            "{cwd}"
        );
    }
    let (inside, adjustments) = lifted(filing(json!({"command":"make","cwd":"web"})));
    assert!(adjustments.is_empty());
    assert!(matches!(
        inside.unwrap(),
        FilingTarget::Raw(FencedCommandTarget { cwd: Some(_), .. })
    ));
    let error = lifted(filing(json!({"declared":"bump","cwd":"~/x"})))
        .0
        .unwrap_err();
    assert!(error.contains("takes no cwd"), "{error}");
}

fn context() -> FilingContext {
    let accepted = accepted_act();
    let mut floor = live(&accepted);
    floor.executor_id = cairn_core::internal::fleet::desktop_executor().into();
    FilingContext {
        floor: Ok(floor),
        project_id: "project".into(),
        branch: "agent/x".into(),
        commit: "b".repeat(40),
        node: "cairn://p/p/1/1/builder".into(),
    }
}

fn raw(payload: Value) -> FencedCommandTarget {
    match lifted(payload).0.unwrap() {
        FilingTarget::Raw(target) => target,
        other => panic!("not a raw target: {other:?}"),
    }
}

#[test]
fn a_minimal_filing_lifts_and_derives_the_desktop_target() {
    let parsed = cairn_core::operator_requests::wait::split_filing(&json!({
        "kind":"fenced_command","command":"gh auth status","rationale":"r"
    }))
    .unwrap();
    assert!(parsed.wait);
    let target = match parse_target(parsed.input.target.as_ref()).unwrap() {
        FilingTarget::Raw(target) => target,
        other => panic!("{other:?}"),
    };
    assert_eq!(target.executor, None, "no executor means the desktop");
    let act = derive_act(target, context()).unwrap();
    assert_eq!(act.executor_id, "colocated");
    assert_eq!(act.device_id, "device-1");
    assert_eq!(act.branch, "agent/x");
    assert_eq!(act.commit, "b".repeat(40));
    assert_eq!(act.cwd, "");
    assert_eq!(act.command, "gh auth status");
    assert_eq!(act.timeout_ms, u64::from(RUN_BATCH_CEILING_MS));
    assert_eq!(act.node, "cairn://p/p/1/1/builder");
    assert_eq!(act.declaration, None);
}

#[test]
fn an_executor_that_cannot_take_the_act_is_named() {
    let target = || raw(filing(json!({"command":"gh auth status"})));
    assert!(derive_act(target(), context()).is_ok());
    let mut unavailable = context();
    unavailable.floor = Err("fenced_command is unavailable on linux-box".into());
    assert!(derive_act(target(), unavailable)
        .unwrap_err()
        .contains("linux-box"));
}

#[test]
fn a_declared_target_names_the_command_and_never_its_text() {
    let declared =
        parse_target(Some(&json!({"declared":"bump","params":{"version":"sm"}}))).unwrap();
    assert_eq!(
        declared,
        FilingTarget::Declared(DeclaredCommandTarget {
            declared: "bump".into(),
            params: [("version".to_string(), "sm".to_string())].into(),
            executor: None,
        })
    );
    for forged in ["command", "commit", "branch", "cwd", "timeout"] {
        let mut raw = json!({"declared":"bump","params":{"version":"sm"}});
        raw[forged] = json!("forged");
        assert!(parse_target(Some(&raw)).is_err(), "{forged}");
    }
    assert!(parse_target(Some(&json!({"declared":" "}))).is_err());
    assert!(parse_target(Some(&json!({"declared":"bump","executor":""}))).is_err());
}

fn act(command: &str, node: &str) -> FencedCommandAct {
    FencedCommandAct {
        executor_id: "exec-1".into(),
        device_id: "device-1".into(),
        project_id: "project".into(),
        branch: "agent/x".into(),
        commit: "a".repeat(40),
        cwd: String::new(),
        command: command.into(),
        timeout_ms: 1_000,
        node: node.into(),
        sandbox: None,
        declaration: None,
    }
}

#[test]
fn identical_acts_share_a_key_and_any_difference_including_the_node_opens_another() {
    let one = encode_act(&act("make", "cairn://p/p/1/1/builder")).unwrap();
    let same = encode_act(&act("make", "cairn://p/p/1/1/builder")).unwrap();
    let other_command = encode_act(&act("make install", "cairn://p/p/1/1/builder")).unwrap();
    let other_node = encode_act(&act("make", "cairn://p/p/2/1/builder")).unwrap();
    assert_eq!(coalescing_key(&one), coalescing_key(&same));
    assert_ne!(coalescing_key(&one), coalescing_key(&other_command));
    assert_ne!(coalescing_key(&one), coalescing_key(&other_node));
    assert_eq!(
        decode_act(Some(&one)).unwrap(),
        act("make", "cairn://p/p/1/1/builder")
    );
    let reordered = one.replacen("{\"executor_id\"", "{ \"executor_id\"", 1);
    assert!(decode_act(Some(&reordered)).is_err());
}
