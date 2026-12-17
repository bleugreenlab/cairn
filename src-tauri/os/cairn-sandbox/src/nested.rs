use crate::operator_credential::HeldCredentials;
use crate::{
    Confinement, LaneNestedSandboxRecord, NestedSandboxWriteProbe, OperatorCredentialFloor,
};
use cairn_common::executor_protocol::{
    NestedSandboxProbeContext, SandboxCapabilityEvidence, SandboxLauncherClass,
};
use sha2::{Digest, Sha256};
use std::sync::Mutex;

const KERNEL_RULE: &str =
    "outer profile inherited: a confined process cannot apply a second profile";

#[derive(Debug, Clone)]
struct LaneContext {
    launcher: SandboxLauncherClass,
    confinement: Confinement,
    credential_floor_rules: Option<String>,
    outer_profile: Option<String>,
    held_credentials: HeldCredentials,
    fully_read: bool,
}

impl LaneContext {
    fn current() -> Self {
        let floor = OperatorCredentialFloor::for_this_machine();
        let confinement = Confinement::for_branch_code_on(&floor);
        let outer_profile = confinement.seatbelt_profile();
        let credential_floor_rules = (matches!(confinement, Confinement::CredentialFloor)
            && outer_profile.is_some())
        .then(|| credential_floor_rules(&floor))
        .flatten();
        let launcher = launcher_class();
        Self {
            launcher,
            confinement,
            credential_floor_rules,
            outer_profile,
            held_credentials: floor.held_credentials(),
            fully_read: launcher != SandboxLauncherClass::Unknown && floor.family_is_listable(),
        }
    }

    fn fingerprint(&self) -> Option<String> {
        self.fully_read.then(|| {
            sha256(&format!(
                "launcher={:?}\u{1f}floor={}\u{1e}outer={}\u{1e}held={}",
                self.launcher,
                self.credential_floor_rules.as_deref().unwrap_or("none"),
                self.outer_profile.as_deref().unwrap_or("none"),
                self.held_credentials
                    .describe()
                    .as_deref()
                    .unwrap_or("none"),
            ))
        })
    }

    fn explain(&self, probe: &NestedSandboxWriteProbe) -> String {
        if !probe.apply_refused {
            return probe.detail.clone();
        }
        if self.launcher == SandboxLauncherClass::ConfinedDescendant {
            format!(
                "{KERNEL_RULE} (this executor itself runs under an inherited Seatbelt profile, so every command it spawns does too); {}",
                probe.detail
            )
        } else if self.credential_floor_rules.is_some() {
            let why = self.held_credentials.describe().unwrap_or_else(|| {
                "no Cairn home here holds a credential file, so it is carried for privileged rebuild state alone".to_string()
            });
            format!(
                "{KERNEL_RULE} (check-lane commands carry the non-relaxable operator credential floor, which also covers privileged rebuild state; {why}); {}",
                probe.detail
            )
        } else if self.outer_profile.is_some() {
            format!(
                "{KERNEL_RULE} (check-lane commands here are wrapped in a Seatbelt profile); {}",
                probe.detail
            )
        } else {
            probe.detail.clone()
        }
    }
}

#[cfg(target_os = "macos")]
fn credential_floor_rules(floor: &OperatorCredentialFloor) -> Option<String> {
    Some(floor.sbpl_rules())
}

#[cfg(not(target_os = "macos"))]
fn credential_floor_rules(_floor: &OperatorCredentialFloor) -> Option<String> {
    None
}

#[cfg(target_os = "macos")]
fn launcher_class() -> SandboxLauncherClass {
    match crate::macos::process_confinement() {
        Some(true) => SandboxLauncherClass::ConfinedDescendant,
        Some(false) => SandboxLauncherClass::Unconfined,
        None => SandboxLauncherClass::Unknown,
    }
}

#[cfg(not(target_os = "macos"))]
fn launcher_class() -> SandboxLauncherClass {
    SandboxLauncherClass::Unconfined
}

#[cfg(target_os = "macos")]
fn probe_under(outer: &Confinement) -> NestedSandboxWriteProbe {
    crate::macos::probe_nested_sandbox_write_under(outer)
}

#[cfg(not(target_os = "macos"))]
fn probe_under(_outer: &Confinement) -> NestedSandboxWriteProbe {
    crate::nested_probe_not_applicable()
}

pub(crate) fn sha256(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

pub(crate) fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

pub(crate) fn check_lane_nested_sandbox_evidence() -> SandboxCapabilityEvidence {
    evidence_for(&LaneContext::current(), &LAST, probe_under, unix_now_ms)
}

static LAST: Mutex<Option<SandboxCapabilityEvidence>> = Mutex::new(None);

pub fn lane_nested_sandbox_handoff(spawn: &Confinement) -> String {
    let held = LAST
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let evidence = held.unwrap_or_else(check_lane_nested_sandbox_evidence);
    LaneNestedSandboxRecord::for_spawn(&evidence, spawn).to_env_value()
}

fn evidence_for(
    context: &LaneContext,
    last: &Mutex<Option<SandboxCapabilityEvidence>>,
    probe: impl FnOnce(&Confinement) -> NestedSandboxWriteProbe,
    now_ms: impl FnOnce() -> u64,
) -> SandboxCapabilityEvidence {
    let fingerprint = context.fingerprint();
    // WHY: the lock spans the probe, so concurrent callers that see a moved fingerprint measure
    // once rather than racing two probes.
    let mut last = last.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let (Some(fingerprint), Some(previous)) = (&fingerprint, last.as_ref()) {
        let held = previous
            .nested_sandbox_write_context
            .as_ref()
            .and_then(|context| context.fingerprint.as_ref());
        if held == Some(fingerprint) {
            return previous.clone();
        }
    }
    let measured = probe(&context.confinement);
    let evidence = SandboxCapabilityEvidence {
        cairn_sandboxed_marker: std::env::var_os("CAIRN_SANDBOXED").is_some(),
        nested_sandbox_write_available: measured.available,
        nested_sandbox_write_detail: if measured.available {
            measured.detail.clone()
        } else {
            context.explain(&measured)
        },
        nested_sandbox_write_context: Some(NestedSandboxProbeContext {
            launcher: context.launcher,
            credential_floor_sha256: context.credential_floor_rules.as_deref().map(sha256),
            outer_profile_sha256: context.outer_profile.as_deref().map(sha256),
            fingerprint,
            measured_at_unix_ms: now_ms(),
        }),
        violation_recovery: None,
    };
    *last = Some(evidence.clone());
    evidence
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn context(launcher: SandboxLauncherClass, outer: Option<&str>) -> LaneContext {
        LaneContext {
            launcher,
            confinement: if outer.is_some() {
                Confinement::CredentialFloor
            } else {
                Confinement::Unconfined
            },
            credential_floor_rules: outer.map(|_| "(deny file-read-data ...)".to_string()),
            outer_profile: outer.map(str::to_string),
            held_credentials: HeldCredentials::default(),
            fully_read: launcher != SandboxLauncherClass::Unknown,
        }
    }

    fn refused() -> NestedSandboxWriteProbe {
        NestedSandboxWriteProbe {
            available: false,
            apply_refused: true,
            detail: "nested Seatbelt in-bounds temp write refused (exit Some(71)): sandbox-exec: sandbox_apply: Operation not permitted".into(),
        }
    }

    fn written() -> NestedSandboxWriteProbe {
        NestedSandboxWriteProbe {
            available: true,
            apply_refused: false,
            detail: "an in-bounds temp write succeeded under a nested Seatbelt profile".into(),
        }
    }

    fn measure(
        context: &LaneContext,
        last: &Mutex<Option<SandboxCapabilityEvidence>>,
        probes: &Cell<u32>,
        result: NestedSandboxWriteProbe,
    ) -> SandboxCapabilityEvidence {
        evidence_for(
            context,
            last,
            |_| {
                probes.set(probes.get() + 1);
                result
            },
            || 1,
        )
    }

    #[test]
    fn a_measurement_is_reused_only_while_its_fingerprint_holds() {
        let last = Mutex::new(None);
        let probes = Cell::new(0);
        let unconfined = context(SandboxLauncherClass::Unconfined, None);

        let first = measure(&unconfined, &last, &probes, written());
        assert!(first.check_lane_can_nest());
        measure(&unconfined, &last, &probes, refused());
        assert_eq!(probes.get(), 1, "an unchanged context must not re-probe");

        let floored = context(
            SandboxLauncherClass::Unconfined,
            Some("(version 1) floor v1"),
        );
        let after = measure(&floored, &last, &probes, refused());
        assert_eq!(probes.get(), 2, "a moved outer profile must re-probe");
        assert!(!after.check_lane_can_nest());

        let revised = context(
            SandboxLauncherClass::Unconfined,
            Some("(version 1) floor v2"),
        );
        measure(&revised, &last, &probes, refused());
        assert_eq!(probes.get(), 3, "a revised floor is a new outer profile");

        let descendant = context(
            SandboxLauncherClass::ConfinedDescendant,
            Some("(version 1) floor v2"),
        );
        measure(&descendant, &last, &probes, refused());
        assert_eq!(
            probes.get(),
            4,
            "identical policy text under a different launcher is a different context"
        );
    }

    #[test]
    fn an_input_that_cannot_be_read_re_probes_every_time() {
        let last = Mutex::new(None);
        let probes = Cell::new(0);
        let unknown = context(SandboxLauncherClass::Unknown, None);
        let evidence = measure(&unknown, &last, &probes, written());
        measure(&unknown, &last, &probes, written());
        assert_eq!(probes.get(), 2);
        assert_eq!(
            evidence
                .nested_sandbox_write_context
                .as_ref()
                .and_then(|context| context.fingerprint.as_ref()),
            None,
            "a context with an unread input has no fingerprint to reuse it by"
        );
    }

    #[test]
    fn a_refusal_names_the_kernel_rule_and_what_confined_the_lane() {
        let last = Mutex::new(None);
        let probes = Cell::new(0);
        let floored = context(SandboxLauncherClass::Unconfined, Some("(version 1) floor"));
        let evidence = measure(&floored, &last, &probes, refused());
        let recorded = evidence.nested_sandbox_write_context.unwrap();
        assert_eq!(
            recorded.outer_profile_sha256.as_deref(),
            Some(sha256("(version 1) floor").as_str())
        );
    }

    #[test]
    fn a_floor_refusal_names_the_credential_file_and_its_home() {
        let os_home = tempfile::tempdir().unwrap();
        let home = os_home.path().join(".cairn");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join(cairn_common::auth::MCP_SECRET_FILE), [0u8; 32]).unwrap();
        let floor = OperatorCredentialFloor::new(Some(os_home.path().into()), []);
        let mut floored = context(SandboxLauncherClass::Unconfined, Some("(version 1) floor"));
        floored.held_credentials = floor.held_credentials();
        let (last, probes) = (Mutex::new(None), Cell::new(0));
        measure(&floored, &last, &probes, refused());

        std::fs::remove_file(home.join(cairn_common::auth::MCP_SECRET_FILE)).unwrap();
        floored.held_credentials = floor.held_credentials();
        measure(&floored, &last, &probes, refused());
        assert_eq!(probes.get(), 2, "a removed secret must re-probe");
    }

    #[test]
    fn evidence_without_a_context_does_not_place_a_lane() {
        let mut evidence = measure(
            &context(SandboxLauncherClass::Unconfined, None),
            &Mutex::new(None),
            &Cell::new(0),
            written(),
        );
        assert!(evidence.check_lane_can_nest());
        evidence.nested_sandbox_write_context = None;
        assert!(
            !evidence.check_lane_can_nest(),
            "an executor-process measurement says nothing about a lane"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_nested_apply_under_the_credential_floor_is_refused_live() {
        let floor = OperatorCredentialFloor::for_this_machine();
        let rules = floor.sbpl_rules();
        if rules.is_empty() {
            eprintln!("no home directory, so the credential floor applies no profile here");
            return;
        }
        let lane = LaneContext {
            launcher: launcher_class(),
            confinement: Confinement::CredentialFloor,
            credential_floor_rules: Some(rules),
            outer_profile: Confinement::CredentialFloor.seatbelt_profile(),
            held_credentials: floor.held_credentials(),
            fully_read: true,
        };
        assert!(lane.outer_profile.is_some());
        let evidence = evidence_for(&lane, &Mutex::new(None), probe_under, || 1);
        assert!(
            !evidence.nested_sandbox_write_available,
            "a nested profile applied under the credential floor: {}",
            evidence.nested_sandbox_write_detail
        );
    }

    #[test]
    fn the_handoff_parses_back_to_the_evidence_it_was_built_from() {
        let floored = context(SandboxLauncherClass::Unconfined, Some("(version 1) floor"));
        let evidence = measure(&floored, &Mutex::new(None), &Cell::new(0), refused());
        for spawn in [Confinement::Unconfined, Confinement::for_branch_code()] {
            let record = LaneNestedSandboxRecord::parse(
                &LaneNestedSandboxRecord::for_spawn(&evidence, &spawn).to_env_value(),
            )
            .unwrap();
            assert_eq!(record.available, evidence.nested_sandbox_write_available);
            assert_eq!(record.detail, evidence.nested_sandbox_write_detail);
            assert_eq!(record.context, evidence.nested_sandbox_write_context);
            assert_eq!(
                record.spawn_outer_profile_sha256,
                spawn.seatbelt_profile().as_deref().map(sha256)
            );
        }
    }

    #[test]
    fn the_live_context_is_the_check_lane_confinement() {
        let lane = LaneContext::current();
        assert_eq!(
            lane.outer_profile,
            Confinement::for_branch_code().seatbelt_profile()
        );
    }
}
