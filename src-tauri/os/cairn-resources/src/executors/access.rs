use cairn_common::executor_protocol::{ExecutorCapabilities, MachineRole};

use super::text::{age, one_line};

pub(super) fn github_credential_summary(
    capabilities: &ExecutorCapabilities,
    captured_at_unix_ms: u64,
) -> String {
    use cairn_common::executor_protocol::GithubCredentialState;
    let Some(evidence) = &capabilities.github_credential else {
        return "unmeasured (this executor has not reported a probe; an executor build that \
                predates the probe never will)"
            .to_string();
    };
    let measured = age(captured_at_unix_ms.saturating_sub(evidence.measured_at_unix_ms));
    match &evidence.state {
        GithubCredentialState::Available {
            account,
            verified_against,
            note,
        } => {
            let account = account
                .as_ref()
                .map(|account| format!(" as {account}"))
                .unwrap_or_default();
            let checked = match (verified_against, note) {
                (Some(repository), _) => format!("verified against {repository}, {measured}"),
                (None, Some(note)) => format!("{}, {measured}", one_line(note)),
                (None, None) => format!("a credential helper answers, {measured}"),
            };
            format!("available{account} ({checked})")
        }
        GithubCredentialState::Absent { reason } => {
            format!("no credential ({}, {measured})", one_line(reason))
        }
        GithubCredentialState::Unmeasured { reason } => {
            format!("unmeasured ({}, {measured})", one_line(reason))
        }
    }
}

pub(super) fn github_access_summary(
    access: &cairn_common::executor_protocol::GithubRepositoryAccess,
) -> String {
    use cairn_common::executor_protocol::GithubRepositoryAccess;
    match access {
        GithubRepositoryAccess::Public { note: None } => "public".into(),
        GithubRepositoryAccess::Public { note: Some(note) } => {
            format!("public, but fetching it fails now ({})", one_line(note))
        }
        GithubRepositoryAccess::Readable => "private, readable".into(),
        GithubRepositoryAccess::Refused { reason } => {
            format!("not readable by this account ({})", one_line(reason))
        }
        GithubRepositoryAccess::Unsettled { reason } => {
            format!("not settled ({})", one_line(reason))
        }
    }
}

pub(super) const PUBLISH_CUSTODY_LINE: &str = "  - Custody: the release secret lives in this account's home (~/.config/cairn-publish/release.env). A publication leg runs in an ordinary cell whose fence restricts writes, not reads, so the account boundary measured here, not the fence, is what keeps the secret\n";

pub(super) fn publishes_line(
    role: MachineRole,
    kinds: &[cairn_common::executor_protocol::PublicationKind],
) -> String {
    use cairn_common::executor_protocol::PublicationKind;
    if role != MachineRole::PublishOnly {
        return String::new();
    }
    let kinds = if kinds.is_empty() {
        &PublicationKind::PUBLISHER_DEFAULT[..]
    } else {
        kinds
    };
    let names: Vec<&str> = kinds.iter().map(|kind| kind.as_str()).collect();
    format!("- Publishes: {}\n", names.join(", "))
}

pub(super) fn publish_isolation_summary(
    role: MachineRole,
    capabilities: &ExecutorCapabilities,
    effective: Option<&cairn_common::executor_protocol::EffectivePublishIsolation>,
    captured_at_unix_ms: u64,
) -> Option<String> {
    use cairn_common::executor_protocol::{EffectivePublishIsolation, PublishIsolationVerdict};
    match effective {
        Some(EffectivePublishIsolation::WindowsCrossCheckPass) => {
            return Some("PASS (same-host cross-check; local probe UNMEASURED)".into());
        }
        Some(EffectivePublishIsolation::Refused(why)) => {
            return Some(format!(
                "UNMEASURED (local probe); refused: {}",
                one_line(why)
            ));
        }
        _ => {}
    }
    let evidence = capabilities.publish_isolation.as_ref();
    if role != MachineRole::PublishOnly && evidence.is_none() {
        return None;
    }
    let Some(evidence) = evidence else {
        return Some("unmeasured: executor not started as a publisher".to_string());
    };
    let measured = age(captured_at_unix_ms.saturating_sub(evidence.measured_at_unix_ms));
    let mut summary = match &evidence.verdict {
        PublishIsolationVerdict::Pass => format!("PASS (measured {measured})"),
        PublishIsolationVerdict::Fail { reason } => {
            format!("FAIL: {} (measured {measured})", one_line(reason))
        }
        PublishIsolationVerdict::Unmeasured { reason } => {
            format!("unmeasured: {} (measured {measured})", one_line(reason))
        }
    };
    if role != MachineRole::PublishOnly {
        summary.push_str(&format!(
            "; refused all work: started as a publisher but enrolled as {}",
            role.as_str()
        ));
    } else if matches!(evidence.verdict, PublishIsolationVerdict::Pass) {
        if let Some(why) = cairn_fleet::eligibility::publisher_ineligibility(
            role,
            Some(evidence),
            captured_at_unix_ms,
        ) {
            summary.push_str(&format!("; refused: {why}"));
        }
    }
    Some(summary)
}
