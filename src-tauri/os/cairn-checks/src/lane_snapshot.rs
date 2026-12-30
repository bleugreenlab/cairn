#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneSnapshot {
    pub execution: Option<ExecutionAtResolution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub landed_head: Option<String>,
    pub systematic_checks: Vec<LaneAtResolution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unverified: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credited: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credit_unread: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unread: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform_gaps: Option<Vec<crate::platform_gaps::PlatformGap>>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "reason", rename_all = "camelCase")]
pub enum NoVerdict {
    NeverRan,
    Queued,
    Running,
    Ended {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Unsupported {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MainOwn {
    BaseCompileHold {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    RedAtBase {
        base: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        observation: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        platform: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    OpenIncidents {
        incidents: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base_observation: Option<String>,
    },
}

impl MainOwn {
    pub fn is_red(&self) -> bool {
        !matches!(self, Self::BaseCompileHold { .. })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionAtResolution {
    pub id: Option<String>,
    pub execution_status: Option<String>,
    pub jobs: Vec<JobAtResolution>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JobAtResolution {
    #[serde(default)]
    pub node: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CarryCredit {
    pub head: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub passed: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation: Option<LaneObservation>,
    pub carries: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub earlier_base: Option<String>,
    pub carried_onto: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_own: Option<MainOwn>,
}

impl CarryCredit {
    pub fn verdict(&self) -> String {
        verdict_with_counts(self.state.clone(), self.passed, self.failed, self.skipped)
    }

    pub fn red(&self) -> bool {
        self.state == "failed"
    }

    pub fn red_of_its_own(&self) -> bool {
        self.red() && self.main_own.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EarlierReading {
    pub head: String,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneAtResolution {
    pub name: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ran_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_on: Option<LaneHead>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<LaneObservation>,
    #[serde(skip)]
    pub failure: Option<ObservedFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_verdict: Option<NoVerdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credited_from: Option<CarryCredit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier_reading: Option<EarlierReading>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_own: Option<MainOwn>,
}

pub const CANCELLED_BY_RESOLUTION: &str = "cancelled by this resolution";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObservedFailure {
    pub kind: Option<String>,
    pub names: Vec<String>,
    pub total: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LaneObservation {
    Cited {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        uri: Option<String>,
    },
    Absent {
        reason: String,
    },
}

impl LaneObservation {
    pub fn cell(observation: Option<&Self>) -> String {
        match observation {
            Some(Self::Cited { uri: Some(uri), .. }) => uri.clone(),
            Some(Self::Cited { id, uri: None }) => format!("observation `{id}`"),
            Some(Self::Absent { reason }) => format!("none: {reason}"),
            None => "not recorded".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LaneHead {
    pub head: String,
}

impl LaneAtResolution {
    pub fn has_verdict(&self) -> bool {
        !matches!(self.state.as_str(), "pending" | "running")
    }

    pub fn applies_to_branch(&self) -> bool {
        matches!(self.when.as_deref(), Some("write" | "review"))
            && (self.no_verdict.is_some() || self.state != "notApplicable")
    }

    pub fn red_on_head(&self) -> bool {
        self.state == "failed" && self.no_verdict.is_none()
    }

    pub fn unverified(&self) -> bool {
        self.applies_to_branch()
            && self.no_verdict.is_some()
            && self.main_own.is_none()
            && !self.credited()
    }

    pub fn credited(&self) -> bool {
        self.credited_from.is_some()
    }

    pub fn verdict(&self) -> String {
        if let Some(credit) = &self.credited_from {
            return format!(
                "no verdict on this head; judged on `{}` (same patch): {}",
                short_head(&credit.head),
                credit.verdict()
            );
        }
        let mut state = match (self.state.as_str(), self.cancelled_by.as_deref()) {
            ("pending" | "running", Some(attempt)) => format!(
                "{}, no verdict; {CANCELLED_BY_RESOLUTION} (wave `{attempt}`)",
                self.state
            ),
            ("pending" | "running", None) => format!("{}, no verdict", self.state),
            ("notApplicable", _) => "not applicable".to_string(),
            (state, _) => state.to_string(),
        };
        if !self.has_verdict() {
            return state;
        }
        if let Some(kind) = self
            .failure
            .as_ref()
            .and_then(|failure| failure.kind.as_ref())
        {
            state.push_str(&format!(" ({kind})"));
        }
        verdict_with_counts(state, self.passed, self.failed, self.skipped)
    }
}

fn verdict_with_counts(
    state: String,
    passed: Option<usize>,
    failed: Option<usize>,
    skipped: Option<usize>,
) -> String {
    let counts = [(passed, "passed"), (failed, "failed"), (skipped, "skipped")]
        .into_iter()
        .filter_map(|(count, label)| count.filter(|n| *n > 0).map(|n| format!("{n} {label}")))
        .collect::<Vec<_>>();
    if counts.is_empty() {
        state
    } else {
        format!("{state} ({})", counts.join(", "))
    }
}

pub fn short_head(head: &str) -> &str {
    head.get(..12).unwrap_or(head)
}

pub const LANE_SNAPSHOT_BOUND: std::time::Duration = std::time::Duration::from_secs(20);

fn json_part<T: serde::de::DeserializeOwned>(value: &serde_json::Value, key: &str) -> Option<T> {
    value
        .get(key)
        .cloned()
        .and_then(|part| serde_json::from_value(part).ok())
}

fn json_list<T: serde::de::DeserializeOwned>(value: &serde_json::Value, key: &str) -> Vec<T> {
    value
        .get(key)
        .and_then(serde_json::Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| serde_json::from_value(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}

impl LaneSnapshot {
    pub fn platform_gap_merge_lines(&self) -> String {
        self.platform_gaps
            .iter()
            .flatten()
            .flat_map(crate::platform_gaps::merge_lines)
            .map(|line| format!("\n{line}"))
            .collect()
    }

    pub fn parse(stored: &str) -> Self {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(stored) else {
            return Self::default();
        };
        let execution = value
            .get("execution")
            .filter(|execution| execution.is_object())
            .map(|execution| ExecutionAtResolution {
                id: json_part(execution, "id"),
                execution_status: json_part(execution, "executionStatus"),
                jobs: json_list(execution, "jobs"),
            })
            .filter(|execution| {
                execution.id.is_some()
                    || execution.execution_status.is_some()
                    || !execution.jobs.is_empty()
            });
        Self {
            execution,
            head: json_part(&value, "head"),
            landed_head: json_part(&value, "landedHead"),
            systematic_checks: json_list(&value, "systematicChecks"),
            unverified: json_part(&value, "unverified"),
            credited: json_part(&value, "credited"),
            credit_unread: json_part(&value, "creditUnread"),
            unread: json_part(&value, "unread"),
            platform_gaps: json_part(&value, "platformGaps"),
        }
    }

    pub fn unverified_lanes(&self) -> Vec<String> {
        self.systematic_checks
            .iter()
            .filter(|lane| lane.unverified())
            .map(|lane| lane.name.clone())
            .collect()
    }

    pub fn credited_lanes(&self) -> Vec<String> {
        self.systematic_checks
            .iter()
            .filter(|lane| lane.credited())
            .map(|lane| lane.name.clone())
            .collect()
    }

    pub fn unread(head: Option<String>, reason: String) -> Self {
        Self {
            head,
            unread: Some(reason),
            ..Self::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_earlier_wave_head_parses_with_and_without_its_legacy_base() {
        for verified_on in [
            serde_json::json!({"head": "0123456789abcdef"}),
            serde_json::json!({"head": "0123456789abcdef", "base": "basebase"}),
        ] {
            let stored = serde_json::json!({
                "systematicChecks": [
                    {"name": "lint", "state": "passed", "verifiedOn": verified_on}
                ]
            });
            let snapshot = LaneSnapshot::parse(&stored.to_string());
            assert_eq!(
                snapshot.systematic_checks[0].verified_on,
                Some(LaneHead {
                    head: "0123456789abcdef".to_string(),
                }),
                "{stored}"
            );
        }
    }
}
