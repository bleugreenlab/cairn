use crate::{Confinement, NestedSandboxWriteProbe};
use cairn_common::executor_protocol::{NestedSandboxProbeContext, SandboxCapabilityEvidence};
use serde_json::Value;
use std::sync::OnceLock;

pub const LANE_NESTED_SANDBOX_ENV: &str = "CAIRN_LANE_NESTED_SANDBOX";

pub const NESTED_SANDBOX_DISAGREEMENT: &str = "nested-sandbox-cross-check-disagreed";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneNestedSandboxRecord {
    pub available: bool,
    pub detail: String,
    pub context: Option<NestedSandboxProbeContext>,
    pub spawn_outer_profile_sha256: Option<String>,
}

impl LaneNestedSandboxRecord {
    pub fn for_spawn(evidence: &SandboxCapabilityEvidence, spawn: &Confinement) -> Self {
        Self {
            available: evidence.nested_sandbox_write_available,
            detail: evidence.nested_sandbox_write_detail.clone(),
            context: evidence.nested_sandbox_write_context.clone(),
            spawn_outer_profile_sha256: spawn
                .seatbelt_profile()
                .as_deref()
                .map(crate::nested::sha256),
        }
    }

    pub fn to_env_value(&self) -> String {
        serde_json::json!({
            "available": self.available,
            "detail": self.detail,
            "context": self.context,
            "spawnOuterProfileSha256": self.spawn_outer_profile_sha256,
        })
        .to_string()
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let value: Value =
            serde_json::from_str(text).map_err(|error| format!("not JSON: {error}"))?;
        let available = value
            .get("available")
            .and_then(Value::as_bool)
            .ok_or("no boolean `available`")?;
        let detail = value
            .get("detail")
            .and_then(Value::as_str)
            .ok_or("no string `detail`")?
            .to_string();
        let context = match value.get("context") {
            None | Some(Value::Null) => None,
            Some(context) => Some(
                serde_json::from_value(context.clone())
                    .map_err(|error| format!("unreadable `context`: {error}"))?,
            ),
        };
        let spawn_outer_profile_sha256 = match value.get("spawnOuterProfileSha256") {
            None | Some(Value::Null) => None,
            Some(Value::String(sha)) => Some(sha.clone()),
            Some(_) => return Err("`spawnOuterProfileSha256` is not a string".into()),
        };
        Ok(Self {
            available,
            detail,
            context,
            spawn_outer_profile_sha256,
        })
    }

    fn incomparable(&self) -> Option<String> {
        let Some(context) = &self.context else {
            return Some("the record names no context it was measured in".into());
        };
        if context.fingerprint.is_none() {
            return Some("the record has no fingerprint: an input to it could not be read".into());
        }
        if context.outer_profile_sha256 != self.spawn_outer_profile_sha256 {
            return Some(format!(
                "this process was spawned under outer profile {}, and the record measured a lane under {}",
                short_sha(self.spawn_outer_profile_sha256.as_deref()),
                short_sha(context.outer_profile_sha256.as_deref()),
            ));
        }
        None
    }
}

fn short_sha(sha: Option<&str>) -> String {
    sha.map(|sha| sha.chars().take(12).collect())
        .unwrap_or_else(|| "none (nothing applied)".into())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CrossCheck {
    Agrees(LaneNestedSandboxRecord),
    Disagrees(LaneNestedSandboxRecord),
    NotComparable {
        record: LaneNestedSandboxRecord,
        why: String,
    },
    NoRecord,
    Unreadable(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NestedSandboxHere {
    NotApplicable,
    Measured {
        available: bool,
        detail: String,
        cross_check: CrossCheck,
    },
}

impl NestedSandboxHere {
    pub fn available(&self) -> bool {
        matches!(
            self,
            Self::Measured {
                available: true,
                ..
            }
        )
    }

    pub fn declines(&self) -> bool {
        matches!(
            self,
            Self::Measured {
                available: false,
                ..
            }
        )
    }

    pub fn detail(&self) -> String {
        match self {
            Self::NotApplicable => format!("not applicable on {}", std::env::consts::OS),
            Self::Measured { detail, .. } => detail.clone(),
        }
    }

    pub fn disagreement(&self) -> Option<String> {
        let Self::Measured {
            available,
            detail,
            cross_check: CrossCheck::Disagrees(record),
        } = self
        else {
            return None;
        };
        Some(format!(
            "in-process {} ({detail}), executor record {} ({})",
            verdict(*available),
            verdict(record.available),
            record.detail
        ))
    }

    pub fn report(&self, now_ms: u64) -> String {
        let Self::Measured {
            available,
            detail,
            cross_check,
        } = self
        else {
            return self.detail();
        };
        let cross = match cross_check {
            CrossCheck::Agrees(record) => format!(
                "executor record {}{} — agrees",
                verdict(record.available),
                measured_ago(record, now_ms)
            ),
            CrossCheck::Disagrees(record) => format!(
                "executor record DISAGREES (in-process {}, record {}{}: {})",
                verdict(*available),
                verdict(record.available),
                measured_ago(record, now_ms),
                record.detail
            ),
            CrossCheck::NotComparable { record, why } => format!(
                "executor record {}{} not comparable: {why}",
                verdict(record.available),
                measured_ago(record, now_ms)
            ),
            CrossCheck::NoRecord => "no record handed down".into(),
            CrossCheck::Unreadable(why) => format!("executor record unreadable: {why}"),
        };
        format!(
            "{}: {detail}; source: probe (this process); {cross}",
            verdict(*available)
        )
    }
}

fn verdict(available: bool) -> &'static str {
    if available {
        "AVAILABLE"
    } else {
        "UNAVAILABLE"
    }
}

fn measured_ago(record: &LaneNestedSandboxRecord, now_ms: u64) -> String {
    record
        .context
        .as_ref()
        .map(|context| {
            let seconds = now_ms.saturating_sub(context.measured_at_unix_ms) / 1000;
            let age = match seconds {
                s if s < 60 => format!("{s}s"),
                s if s < 3600 => format!("{}m", s / 60),
                s if s < 86_400 => format!("{}h", s / 3600),
                s => format!("{}d", s / 86_400),
            };
            format!(" measured {age} ago")
        })
        .unwrap_or_default()
}

// WHY: the handed record is advisory: this process's own measurement decides, so a forged
// environment value opens nothing.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn decide(probe: NestedSandboxWriteProbe, handed: Option<&str>) -> NestedSandboxHere {
    let cross_check = match handed {
        None => CrossCheck::NoRecord,
        Some(text) => match LaneNestedSandboxRecord::parse(text) {
            Err(why) => CrossCheck::Unreadable(why),
            Ok(record) => match record.incomparable() {
                Some(why) => CrossCheck::NotComparable { record, why },
                None if record.available == probe.available => CrossCheck::Agrees(record),
                None => CrossCheck::Disagrees(record),
            },
        },
    };
    NestedSandboxHere::Measured {
        available: probe.available,
        detail: probe.detail,
        cross_check,
    }
}

// WHY: CAIRN_SANDBOXED is not consulted: it records the fence's decision, and a lane under the
// credential floor is confined with it unset.
#[cfg(target_os = "macos")]
fn measure_here() -> NestedSandboxHere {
    let handed =
        std::env::var_os(LANE_NESTED_SANDBOX_ENV).map(|value| value.to_string_lossy().into_owned());
    decide(
        crate::macos::probe_nested_sandbox_write_under(&Confinement::Unconfined),
        handed.as_deref(),
    )
}

#[cfg(not(target_os = "macos"))]
fn measure_here() -> NestedSandboxHere {
    NestedSandboxHere::NotApplicable
}

pub fn nested_sandbox_here() -> &'static NestedSandboxHere {
    static HERE: OnceLock<NestedSandboxHere> = OnceLock::new();
    HERE.get_or_init(|| {
        let here = measure_here();
        if let Some(disagreement) = here.disagreement() {
            eprintln!("nested-sandbox cross-check disagreed: {disagreement}");
            cairn_common::skip_ledger::record_observation(
                NESTED_SANDBOX_DISAGREEMENT,
                &disagreement,
            );
        }
        here
    })
}

// WHY: the skip census matches the test name as a string literal, so callers pass it literally.
pub fn skip_without_nested_sandbox(test: &str) -> bool {
    let here = nested_sandbox_here();
    if !here.declines() {
        return false;
    }
    eprintln!(
        "skipping {test}: this process cannot apply a nested Seatbelt profile ({})",
        here.detail()
    );
    cairn_common::skip_ledger::record_skip(test, "nested-sandbox-exec");
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::SandboxLauncherClass;

    fn probe(available: bool) -> NestedSandboxWriteProbe {
        NestedSandboxWriteProbe {
            available,
            apply_refused: !available,
            detail: if available {
                "an in-bounds temp write succeeded under a nested Seatbelt profile".into()
            } else {
                "nested Seatbelt in-bounds temp write refused (exit Some(71)): sandbox-exec: sandbox_apply: Operation not permitted".into()
            },
        }
    }

    fn record(
        available: bool,
        outer: Option<&str>,
        spawn: Option<&str>,
    ) -> LaneNestedSandboxRecord {
        LaneNestedSandboxRecord {
            available,
            detail: if available {
                "lane nests".into()
            } else {
                "outer profile inherited".into()
            },
            context: Some(NestedSandboxProbeContext {
                launcher: SandboxLauncherClass::Unconfined,
                credential_floor_sha256: outer.map(|_| "cc9f3dca006d".into()),
                outer_profile_sha256: outer.map(str::to_string),
                fingerprint: Some("8638bb2f93da".into()),
                measured_at_unix_ms: 1_000,
            }),
            spawn_outer_profile_sha256: spawn.map(str::to_string),
        }
    }

    fn cross_check(here: &NestedSandboxHere) -> &CrossCheck {
        match here {
            NestedSandboxHere::Measured { cross_check, .. } => cross_check,
            NestedSandboxHere::NotApplicable => panic!("decide always measures"),
        }
    }

    #[test]
    fn a_comparable_record_that_disagrees_is_reported_and_the_process_still_decides() {
        let handed = record(false, Some("bd409cbaa10a"), Some("bd409cbaa10a")).to_env_value();
        let here = decide(probe(true), Some(&handed));
        assert!(
            here.available(),
            "the in-process measurement decides, not the record"
        );
        assert!(!here.declines());
        assert!(matches!(cross_check(&here), CrossCheck::Disagrees(_)));
        here.disagreement()
            .expect("a disagreement names both answers");
    }

    #[test]
    fn a_record_from_another_outer_profile_is_not_compared() {
        let handed = record(true, Some("bd409cbaa10a"), Some("0fe2c4d1aa77")).to_env_value();
        let here = decide(probe(false), Some(&handed));
        assert!(here.declines(), "the in-process measurement still decides");
        assert_eq!(
            here.disagreement(),
            None,
            "not comparable is not a disagreement"
        );
    }

    #[test]
    fn a_record_without_a_fingerprint_is_not_compared() {
        let mut unfingerprinted = record(true, Some("bd409cbaa10a"), Some("bd409cbaa10a"));
        unfingerprinted.context.as_mut().unwrap().fingerprint = None;
        let here = decide(probe(false), Some(&unfingerprinted.to_env_value()));
        assert!(matches!(
            cross_check(&here),
            CrossCheck::NotComparable { why, .. } if why.contains("no fingerprint")
        ));
    }

    #[test]
    fn an_unconfined_lane_record_compares_with_an_unconfined_spawn() {
        let handed = record(true, None, None).to_env_value();
        assert!(matches!(
            cross_check(&decide(probe(true), Some(&handed))),
            CrossCheck::Agrees(_)
        ));
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn off_macos_nothing_nests_and_nothing_declines() {
        assert_eq!(nested_sandbox_here(), &NestedSandboxHere::NotApplicable);
        assert!(!nested_sandbox_here().declines());
        assert!(!nested_sandbox_here().available());
    }
}
