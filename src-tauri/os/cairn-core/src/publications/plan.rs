use crate::execution::checks::CheckExecutionFailure;
use crate::execution::checks::SubstrateFailureShape;
use crate::fleet::{KnownMachinePlatform, MachineRole, PlacementWorkClass, PublicationCustody};
use crate::runs::batches::checks::CheckExecResult;
use cairn_common::executor_protocol::{PublicationKind, PublishIsolationVerdict};
use serde_json::Value;

// WHY: `scripts/publish-leg.ts` emits this stdout marker.
pub(crate) const LEG_RESULT_MARKER: &str = "CAIRN_LEG_RESULT ";
// WHY: `scripts/plan-executor-publication.ts` emits this stdout marker.
pub(crate) const PLAN_RESULT_MARKER: &str = "CAIRN_PLAN_RESULT ";
// WHY: `publish-leg.ts` uses sysexits EX_TEMPFAIL and EX_NOPERM for deferred and refused rows.
pub(crate) const EXIT_DEFERRED: i32 = 75;
pub(crate) const EXIT_REFUSED: i32 = 77;

pub(crate) const ALL_TARGETS: &str = "all";

const RUST: &str = "rust";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TargetSpec {
    pub triple: &'static str,
    pub os: &'static str,
    pub builder_arch: &'static str,
}

// WHY: Keep the target order in sync with `PUBLISHED_TARGETS` in `scripts/build-executor-manifest.ts`.
pub(crate) const EXECUTOR_TARGETS: [TargetSpec; 4] = [
    TargetSpec {
        triple: "aarch64-apple-darwin",
        os: "macos",
        builder_arch: "aarch64",
    },
    TargetSpec {
        triple: "aarch64-unknown-linux-gnu",
        os: "linux",
        builder_arch: "x86_64",
    },
    TargetSpec {
        triple: "x86_64-pc-windows-msvc",
        os: "windows",
        builder_arch: "x86_64",
    },
    TargetSpec {
        triple: "x86_64-unknown-linux-gnu",
        os: "linux",
        builder_arch: "x86_64",
    },
];

pub(crate) fn target_spec(triple: &str) -> Option<TargetSpec> {
    EXECUTOR_TARGETS
        .iter()
        .copied()
        .find(|spec| spec.triple == triple)
}

pub(crate) const WINDOWS_SIGNING_REFUSAL: &str = "the Windows executor is signed with Azure Trusted Signing through GitHub's OIDC credential (azure/login), which no Cairn builder can present; it stays with GitHub Actions until the Azure credential moves, and a Windows leg never falls back to an unsigned build";

pub(crate) const WINDOWS_LIVE_REFUSAL: &str = "Windows signing needs the Azure act (cairn/7055)";

pub(crate) fn validate_live_targets(declared: &[String]) -> Result<Vec<String>, String> {
    for triple in declared {
        match target_spec(triple) {
            None => {
                return Err(format!(
                    "publish.liveTargets names unknown target `{triple}`; expected one of {}",
                    EXECUTOR_TARGETS.map(|spec| spec.triple).join(", ")
                ))
            }
            Some(spec) if spec.os == "windows" => {
                return Err(format!(
                    "publish.liveTargets cannot name {triple}: {WINDOWS_LIVE_REFUSAL}"
                ))
            }
            Some(_) => {}
        }
    }
    Ok(EXECUTOR_TARGETS
        .iter()
        .map(|spec| spec.triple)
        .filter(|triple| declared.iter().any(|declared| declared == triple))
        .map(str::to_string)
        .collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Builders {
    pub eligible: Vec<String>,
    pub avoid: Vec<String>,
    pub same_os: Vec<String>,
    pub refusals: Vec<String>,
}

pub(crate) fn builders_for(
    spec: TargetSpec,
    machines: &[KnownMachinePlatform],
    custody: PublicationCustody,
    now_unix_ms: u64,
) -> Builders {
    let mut builders = Builders {
        eligible: Vec::new(),
        avoid: Vec::new(),
        same_os: Vec::new(),
        refusals: Vec::new(),
    };
    for machine in machines.iter().filter(|machine| machine.os == spec.os) {
        builders.same_os.push(format!(
            "{} ({}/{})",
            machine.name, machine.os, machine.arch
        ));
        if machine.arch != spec.builder_arch || !has_rust(machine) {
            builders.avoid.push(machine.executor_id.clone());
            continue;
        }
        match cairn_fleet::eligibility::publication_role_rejection(
            machine.role,
            cairn_fleet::eligibility::PublicationIsolation {
                raw: machine.publish_isolation.as_ref(),
                effective: machine.effective_isolation.as_ref(),
            },
            &machine.publish_kinds,
            Some(custody),
            PlacementWorkClass::ReviewChecks,
            false,
            now_unix_ms,
        ) {
            None => builders.eligible.push(machine.executor_id.clone()),
            Some(refusal) => {
                builders
                    .refusals
                    .push(format!("{} {}", machine.name, refusal.describe()));
                builders.avoid.push(machine.executor_id.clone());
            }
        }
    }
    builders.avoid.sort();
    builders.avoid.dedup();
    builders.same_os.sort();
    builders.refusals.sort();
    builders
}

pub(crate) fn settling_publishers(
    spec: TargetSpec,
    machines: &[KnownMachinePlatform],
    custody: PublicationCustody,
) -> Vec<String> {
    if !custody.publisher_required {
        return Vec::new();
    }
    let mut names: Vec<String> = machines
        .iter()
        .filter(|machine| machine.os == spec.os && machine.arch == spec.builder_arch)
        .filter(|machine| has_rust(machine))
        .filter(|machine| machine.role == MachineRole::PublishOnly)
        .filter(|machine| {
            cairn_fleet::eligibility::publish_kind_refusal(
                machine.role,
                &machine.publish_kinds,
                custody.kind,
            )
            .is_none()
        })
        .filter(|machine| {
            match machine
                .publish_isolation
                .as_ref()
                .map(|evidence| &evidence.verdict)
            {
                None => machine.toolchains.is_none(),
                Some(PublishIsolationVerdict::Unmeasured { .. }) => true,
                Some(_) => false,
            }
        })
        .map(|machine| machine.name.clone())
        .collect();
    names.sort();
    names.dedup();
    names
}

fn has_rust(machine: &KnownMachinePlatform) -> bool {
    machine
        .toolchains
        .as_ref()
        .is_none_or(|toolchains| toolchains.iter().any(|toolchain| toolchain == RUST))
}

pub(crate) fn deferred_no_builder(triple: &str, why: &str) -> String {
    format!("deferred: no eligible builder for {triple}: {why}")
}

pub(crate) fn no_builder_reason(spec: TargetSpec, builders: &Builders) -> String {
    if !builders.refusals.is_empty() {
        return deferred_no_builder(
            spec.triple,
            &format!(
                "no {}/{} machine with the {RUST} toolchain may take this leg: {}",
                spec.os,
                spec.builder_arch,
                builders.refusals.join("; ")
            ),
        );
    }
    let wanted = format!(
        "no machine the fleet knows of is {}/{} with the {RUST} toolchain",
        spec.os, spec.builder_arch
    );
    let have = if builders.same_os.is_empty() {
        format!("it knows no {} machine at all", spec.os)
    } else {
        format!(
            "its {} machines are {}",
            spec.os,
            builders.same_os.join(", ")
        )
    };
    deferred_no_builder(spec.triple, &format!("{wanted}; {have}"))
}

pub(crate) fn custody_for(live: bool) -> PublicationCustody {
    PublicationCustody {
        publisher_required: live,
        kind: PublicationKind::Executor,
    }
}

pub(crate) fn eligible_targets_csv(
    machines: &[KnownMachinePlatform],
    live_targets: &[String],
    now_unix_ms: u64,
) -> String {
    EXECUTOR_TARGETS
        .iter()
        .filter(|spec| spec.os != "windows")
        .filter(|spec| {
            let live = live_targets.iter().any(|live| live == spec.triple);
            !builders_for(**spec, machines, custody_for(live), now_unix_ms)
                .eligible
                .is_empty()
        })
        .map(|spec| spec.triple)
        .collect::<Vec<_>>()
        .join(",")
}

// WHY: Leg commands interpolate Cairn-generated publication IDs, fixed or
// allowlisted targets, and resolved hex commit IDs without shell escaping.
fn out_dir(publication: &str, target: &str) -> String {
    format!("\"${{TMPDIR:-/tmp}}/cairn-publication-{publication}-{target}\"")
}

// WHY: Placement transfers the plan through the environment, not through files on the runner.
pub(crate) const PLAN_ENV: &str = "CAIRN_PUBLICATION_PLAN";

fn with_plan_file(publication: &str, target: &str) -> String {
    let out = out_dir(publication, target);
    format!("out={out}; mkdir -p \"$out\" && printf '%s' \"${PLAN_ENV}\" > \"$out/plan.json\"")
}

pub(crate) fn plan_command(publication: &str, eligible_csv: &str, force: &[String]) -> String {
    let out = out_dir(publication, ALL_TARGETS);
    let force = if force.is_empty() {
        String::new()
    } else {
        format!(" --force-targets={}", force.join(","))
    };
    format!(
        "out={out}; mkdir -p \"$out\" && bun scripts/plan-executor-publication.ts --require-full-history --eligible-targets={eligible_csv}{force} --json-out \"$out/plan.json\""
    )
}

pub(crate) fn build_command(publication: &str, target: &str, commit: &str) -> String {
    let common =
        format!("--target {target} --publication {publication} --out \"$out\" --commit {commit}");
    format!(
        "{} && bun scripts/publish-leg.ts build {common} --plan \"$out/plan.json\" && bun scripts/publish-leg.ts manifest {common}",
        with_plan_file(publication, target)
    )
}

pub(crate) fn live_build_command(publication: &str, target: &str, commit: &str) -> String {
    let common =
        format!("--target {target} --publication {publication} --out \"$out\" --commit {commit}");
    format!(
        "{} && bun scripts/publish-leg.ts publish {common}",
        build_command(publication, target, commit)
    )
}

pub(crate) fn combine_command(publication: &str, commit: &str) -> String {
    let out = out_dir(publication, "combine");
    format!(
        "out={out}; mkdir -p \"$out\" && bun scripts/publish-leg.ts combine --publication {publication} --out \"$out\" --commit {commit}"
    )
}

pub(crate) fn combined_verify_command(
    publication: &str,
    commit: &str,
    expect_sha256: &str,
) -> String {
    let out = out_dir(publication, ALL_TARGETS);
    format!(
        "out={out}; mkdir -p \"$out\" && bun scripts/publish-leg.ts verify --combined --publication {publication} --out \"$out\" --commit {commit} --after-publish --expect-sha256 {expect_sha256}"
    )
}

pub(crate) fn verify_command(
    publication: &str,
    target: &str,
    commit: &str,
    published_sha256: Option<&str>,
) -> String {
    let after = published_sha256
        .map(|sha256| format!(" --after-publish --expect-sha256 {sha256}"))
        .unwrap_or_default();
    format!(
        "{} && bun scripts/publish-leg.ts verify --target {target} --publication {publication} --out \"$out\" --commit {commit} --plan \"$out/plan.json\"{after}",
        with_plan_file(publication, target)
    )
}

pub(crate) fn tool_verify_command(tool: &str) -> String {
    format!("bun run scripts/tool-pin.ts {tool} verify")
}

pub(crate) fn marked_documents(output: &str, marker: &str) -> Vec<Value> {
    output
        .lines()
        .filter_map(|line| line.trim_end().strip_prefix(marker))
        .filter_map(|json| serde_json::from_str(json).ok())
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlannedTarget {
    pub triple: String,
    pub deferred: bool,
    pub reason: String,
}

pub(crate) fn planned_targets(plan: &Value) -> Vec<PlannedTarget> {
    plan["plans"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|target| target["publish"] == true || target["deferred"] == true)
        .filter_map(|target| {
            Some(PlannedTarget {
                triple: target["target"].as_str()?.to_string(),
                deferred: target["deferred"] == true,
                reason: target["reason"].as_str().unwrap_or_default().to_string(),
            })
        })
        .collect()
}

pub(crate) fn combined_live(plan: &Value) -> Option<bool> {
    plan["combinedLive"].as_bool()
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum LegVerdict {
    Succeeded,
    Failed(String),
    Deferred(String),
    Refused(String),
}

impl LegVerdict {
    pub(crate) fn state(&self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed(_) => "failed",
            Self::Deferred(_) => "deferred",
            Self::Refused(_) => "refused",
        }
    }

    pub(crate) fn reason(&self) -> Option<&str> {
        match self {
            Self::Succeeded => None,
            Self::Failed(reason) | Self::Deferred(reason) | Self::Refused(reason) => Some(reason),
        }
    }
}

fn last_line(output: &str) -> String {
    output
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with(LEG_RESULT_MARKER))
        .unwrap_or("no output")
        .chars()
        .take(400)
        .collect()
}

pub(crate) fn completed_verdict(result: &CheckExecResult, documents: &[Value]) -> LegVerdict {
    let last = documents.last();
    let field = |key: &str| {
        last.and_then(|document| document[key].as_str())
            .map(str::to_string)
    };
    if result.timed_out {
        return LegVerdict::Failed("the leg timed out".into());
    }
    match result.exit_code {
        Some(0) => LegVerdict::Succeeded,
        Some(EXIT_DEFERRED) => LegVerdict::Deferred(
            field("deferred").unwrap_or_else(|| "deferred: the leg is waiting on a fact".into()),
        ),
        Some(EXIT_REFUSED) => LegVerdict::Refused(
            field("refused").unwrap_or_else(|| "the builder declined the leg".into()),
        ),
        code => {
            let code = code.map_or("no exit code (killed)".to_string(), |code| {
                format!("exit {code}")
            });
            let detail = field("error")
                .or_else(|| {
                    last.and_then(|document| document["verifier"]["detail"].as_str())
                        .filter(|_| {
                            last.is_some_and(|document| document["verifier"]["result"] == "fail")
                        })
                        .map(str::to_string)
                })
                .unwrap_or_else(|| last_line(&result.output));
            LegVerdict::Failed(format!("{code}: {detail}"))
        }
    }
}

pub(crate) fn failure_verdict(target: &str, failure: &CheckExecutionFailure) -> LegVerdict {
    match failure {
        CheckExecutionFailure::NotPlaceable(why) => {
            LegVerdict::Deferred(deferred_no_builder(target, why))
        }
        CheckExecutionFailure::Substrate(failure)
            if matches!(
                failure.shape(),
                SubstrateFailureShape::NoMachine
                    | SubstrateFailureShape::NoReachableMachine
                    | SubstrateFailureShape::Draining
            ) =>
        {
            LegVerdict::Deferred(deferred_no_builder(target, failure.diagnostic()))
        }
        CheckExecutionFailure::Substrate(failure) => LegVerdict::Failed(format!(
            "the substrate failed ({:?}): {}",
            failure.shape(),
            failure.diagnostic()
        )),
        CheckExecutionFailure::Process(error) | CheckExecutionFailure::UnknownExecutorName(error) => LegVerdict::Failed(error.clone()),
        CheckExecutionFailure::Suppressed(_) => LegVerdict::Failed(
            "submission declined: this leg's retry budget at this commit is spent".into(),
        ),
        CheckExecutionFailure::ConfigUnreadable(why) | CheckExecutionFailure::BaseCompileHeld(why) => {
            LegVerdict::Failed(format!("the project's execution policy does not load: {why}"))
        }
        CheckExecutionFailure::Cancelled(cause) => {
            LegVerdict::Failed(format!("cancelled: {cause:?}"))
        }
        CheckExecutionFailure::LeftRunning(_) => LegVerdict::Failed(
            "the runner stopped waiting while the builder still owned the leg; its outcome is unknown".into(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn machine(
        id: &str,
        os: &str,
        arch: &str,
        toolchains: Option<&[&str]>,
    ) -> KnownMachinePlatform {
        KnownMachinePlatform {
            executor_id: id.into(),
            name: id.into(),
            os: os.into(),
            arch: arch.into(),
            toolchains: toolchains.map(|t| t.iter().map(|s| s.to_string()).collect()),
            role: crate::fleet::MachineRole::General,
            publish_isolation: None,
            effective_isolation: None,
            publish_kinds: PublicationKind::PUBLISHER_DEFAULT.to_vec(),
        }
    }

    fn ran(exit: Option<i32>, output: &str) -> CheckExecResult {
        CheckExecResult {
            exit_code: exit,
            output: output.into(),
            timed_out: false,
            duration_ms: None,
            provenance: None,
            publication: None,
            unapplied_changes: Vec::new(),
        }
    }

    #[test]
    fn linux_targets_build_on_x86_64_with_rust_and_steer_the_rest_away() {
        let fleet = [
            machine("fedora", "linux", "x86_64", Some(&["rust", "bun"])),
            machine("bginf-sp1", "linux", "aarch64", Some(&["rust"])),
            machine("bare", "linux", "x86_64", Some(&["bun"])),
            machine("bbs", "linux", "x86_64", None),
            machine("mac", "macos", "aarch64", Some(&["rust"])),
        ];
        let shadow = custody_for(false);
        let arm = builders_for(
            target_spec("aarch64-unknown-linux-gnu").unwrap(),
            &fleet,
            shadow,
            0,
        );
        assert_eq!(arm.eligible, ["fedora", "bbs"]);
        assert_eq!(arm.avoid, ["bare", "bginf-sp1"]);
        let mac = builders_for(
            target_spec("aarch64-apple-darwin").unwrap(),
            &fleet,
            shadow,
            0,
        );
        assert_eq!(mac.eligible, ["mac"]);
        assert!(mac.avoid.is_empty());
        assert_eq!(
            eligible_targets_csv(&fleet, &[], 0),
            "aarch64-apple-darwin,aarch64-unknown-linux-gnu,x86_64-unknown-linux-gnu"
        );
        assert_eq!(
            eligible_targets_csv(&fleet, &["x86_64-unknown-linux-gnu".into()], 0),
            "aarch64-apple-darwin,aarch64-unknown-linux-gnu",
            "a live target needs a publisher, and this fleet has none"
        );
    }

    #[test]
    fn a_live_target_is_built_only_by_a_measured_publisher() {
        use cairn_common::executor_protocol::{PublishIsolationEvidence, PublishIsolationVerdict};
        let now = 10_000_000_000;
        let mut publisher = machine("cairn-publish", "linux", "x86_64", Some(&["rust"]));
        publisher.role = crate::fleet::MachineRole::PublishOnly;
        let fleet = [
            machine("fedora", "linux", "x86_64", Some(&["rust"])),
            publisher.clone(),
        ];
        for triple in ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"] {
            let spec = target_spec(triple).unwrap();
            let unmeasured = builders_for(spec, &fleet, custody_for(true), now);
            assert!(unmeasured.eligible.is_empty());
            publisher.publish_isolation = Some(PublishIsolationEvidence {
                verdict: PublishIsolationVerdict::Pass,
                measured_at_unix_ms: now - 60_000,
                windows_owner_gap: None,
                lines: Vec::new(),
            });
            let fleet = [
                machine("fedora", "linux", "x86_64", Some(&["rust"])),
                publisher.clone(),
            ];
            let measured = builders_for(spec, &fleet, custody_for(true), now);
            assert_eq!(measured.eligible, ["cairn-publish"]);
            assert_eq!(measured.avoid, ["fedora"]);
            assert_eq!(
                builders_for(spec, &fleet, custody_for(false), now).eligible,
                ["fedora", "cairn-publish"],
                "a shadow build may go to either"
            );
        }
    }

    #[test]
    fn settling_publishers_names_only_publishers_that_may_yet_pass() {
        use cairn_common::executor_protocol::PublishIsolationEvidence;
        let now = 10_000_000_000;
        let spec = target_spec("x86_64-unknown-linux-gnu").unwrap();
        let evidence = |verdict: PublishIsolationVerdict, at: u64| {
            Some(PublishIsolationEvidence {
                verdict,
                measured_at_unix_ms: at,
                windows_owner_gap: None,
                lines: Vec::new(),
            })
        };
        let publisher = |isolation: Option<PublishIsolationEvidence>| {
            let mut machine = machine("p", "linux", "x86_64", Some(&["rust"]));
            machine.role = MachineRole::PublishOnly;
            machine.publish_isolation = isolation;
            machine
        };
        let unattached = {
            let mut machine = publisher(None);
            machine.toolchains = None;
            machine
        };
        let unmeasured = PublishIsolationVerdict::Unmeasured {
            reason: "probe pending".into(),
        };
        let fail = PublishIsolationVerdict::Fail {
            reason: "home is open".into(),
        };
        let desktop_only = {
            let mut machine = unattached.clone();
            machine.publish_kinds = vec![PublicationKind::DesktopRelease];
            machine
        };
        let general = {
            let mut machine = unattached.clone();
            machine.role = MachineRole::General;
            machine
        };
        let wrong_arch = {
            let mut machine = unattached.clone();
            machine.arch = "aarch64".into();
            machine
        };
        let without_rust = {
            let mut machine = publisher(evidence(unmeasured.clone(), now));
            machine.toolchains = Some(vec!["bun".into()]);
            machine
        };
        let cases = [
            ("unattached", unattached.clone(), true),
            (
                "attached, probe pending",
                publisher(evidence(unmeasured.clone(), now)),
                true,
            ),
            (
                "attached, not started as a publisher",
                publisher(None),
                false,
            ),
            ("FAIL", publisher(evidence(fail, now)), false),
            (
                "stale PASS",
                publisher(evidence(PublishIsolationVerdict::Pass, 0)),
                false,
            ),
            (
                "fresh PASS",
                publisher(evidence(PublishIsolationVerdict::Pass, now)),
                false,
            ),
            ("another kind", desktop_only, false),
            ("general role", general, false),
            ("wrong arch", wrong_arch, false),
            ("attached without rust", without_rust, false),
        ];
        for (case, machine, settling) in cases {
            let names = settling_publishers(spec, &[machine], custody_for(true));
            assert_eq!(names == ["p"], settling, "{case}: {names:?}");
        }
        assert!(
            settling_publishers(spec, &[unattached], custody_for(false)).is_empty(),
            "a shadow leg waits for no publisher"
        );
    }

    #[test]
    fn live_targets_refuse_windows_and_unknown_triples() {
        assert_eq!(
            validate_live_targets(&[
                "x86_64-unknown-linux-gnu".into(),
                "aarch64-unknown-linux-gnu".into(),
                "x86_64-unknown-linux-gnu".into(),
            ]),
            Ok(vec![
                "aarch64-unknown-linux-gnu".to_string(),
                "x86_64-unknown-linux-gnu".to_string()
            ])
        );
        validate_live_targets(&["x86_64-pc-windows-msvc".into()]).unwrap_err();
        validate_live_targets(&["mips-unknown-linux-gnu".into()]).unwrap_err();
    }

    #[test]
    fn a_fleet_without_an_x86_64_linux_builder_defers_both_linux_targets_by_name() {
        let fleet = [machine("bginf-sp1", "linux", "aarch64", Some(&["rust"]))];
        assert_eq!(eligible_targets_csv(&fleet, &[], 0), "");
    }

    #[test]
    fn the_build_leg_is_release_build_work_and_the_others_are_not() {
        use cairn_common::executor_protocol::CellCommandClass;
        let commit = "a".repeat(40);
        let build = build_command("p1", "x86_64-unknown-linux-gnu", &commit);
        assert_eq!(
            CellCommandClass::classify(&build),
            CellCommandClass::ReleaseBuild
        );
        assert!(
            build.contains("publish-leg.ts manifest"),
            "the manifest is assembled in the build's cell"
        );
        let live = live_build_command("p1", "x86_64-unknown-linux-gnu", &commit);
        assert_eq!(
            CellCommandClass::classify(&live),
            CellCommandClass::ReleaseBuild,
            "the publisher's build-and-publish batch is counted compile-class"
        );
        assert!(live.ends_with(&format!(
            "publish-leg.ts publish --target x86_64-unknown-linux-gnu --publication p1 --out \"$out\" --commit {commit}"
        )));
        for other in [
            verify_command("p1", "x86_64-unknown-linux-gnu", &commit, None),
            verify_command(
                "p1",
                "x86_64-unknown-linux-gnu",
                &commit,
                Some(&"d".repeat(64)),
            ),
            plan_command("p1", "", &[]),
            tool_verify_command("codex"),
            combine_command("p1", &commit),
            combined_verify_command("p1", &commit, &"e".repeat(64)),
        ] {
            assert_eq!(
                CellCommandClass::classify(&other),
                CellCommandClass::Other,
                "{other}"
            );
        }
        assert!(plan_command("p1", "a,b", &["c".into()])
            .contains("--eligible-targets=a,b --force-targets=c"));
    }

    #[test]
    fn the_plan_document_names_the_targets_with_work() {
        let plan = json!({"plans": [
            {"target": "x86_64-unknown-linux-gnu", "publish": true, "deferred": false, "reason": "build"},
            {"target": "aarch64-unknown-linux-gnu", "publish": false, "deferred": true, "reason": "no online runner"},
            {"target": "aarch64-apple-darwin", "publish": false, "deferred": false, "reason": "live"}
        ]});
        let output = format!("noise\n{PLAN_RESULT_MARKER}{plan}\n");
        let documents = marked_documents(&output, PLAN_RESULT_MARKER);
        assert_eq!(documents, std::slice::from_ref(&plan));
        let targets = planned_targets(&documents[0]);
        assert_eq!(
            targets
                .iter()
                .map(|t| (t.triple.as_str(), t.deferred))
                .collect::<Vec<_>>(),
            [
                ("x86_64-unknown-linux-gnu", false),
                ("aarch64-unknown-linux-gnu", true)
            ]
        );
    }

    #[test]
    fn exit_codes_and_result_documents_decide_the_row() {
        assert_eq!(
            completed_verdict(&ran(Some(77), ""), &[json!({"refused": "wrong host"})]),
            LegVerdict::Refused("wrong host".into())
        );
        let shape_fail = json!({"verifier": {"check": "manifest-shape", "result": "fail", "detail": "key x differs"}});
        assert_eq!(
            completed_verdict(&ran(Some(1), ""), &[shape_fail]),
            LegVerdict::Failed("exit 1: key x differs".into())
        );
        assert_eq!(
            completed_verdict(&ran(Some(101), "compiling\nerror: linker failed\n"), &[]),
            LegVerdict::Failed("exit 101: error: linker failed".into())
        );
    }

    #[test]
    fn a_fleet_that_can_never_place_the_leg_defers_it_and_other_failures_fail_it() {
        let not_placeable =
            CheckExecutionFailure::NotPlaceable("no machine matches os linux".into());
        assert_eq!(
            failure_verdict("x86_64-unknown-linux-gnu", &not_placeable),
            LegVerdict::Deferred("deferred: no eligible builder for x86_64-unknown-linux-gnu: no machine matches os linux".into())
        );
        let none =
            CheckExecutionFailure::substrate(SubstrateFailureShape::NoMachine, "nothing matches");
        assert_eq!(failure_verdict("t", &none).state(), "deferred");
        let lost = CheckExecutionFailure::substrate(
            SubstrateFailureShape::MachineUnreachable,
            "link lost",
        );
        assert_eq!(failure_verdict("t", &lost).state(), "failed");
    }
}
