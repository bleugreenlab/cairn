use cairn_common::executor_protocol::{
    ReachCandidateOutcome, ReachCandidateReport, ReachHistory, ReachReportSource,
};

use super::text::{age, one_line};

fn reach_endpoint(endpoint: &str) -> String {
    one_line(
        endpoint
            .split_once("://")
            .map_or(endpoint, |(_, rest)| rest)
            .split('/')
            .next()
            .unwrap_or(endpoint),
    )
}

pub(super) fn reach_warning(history: Option<&ReachHistory>) -> String {
    let Some(history) = history else {
        return String::new();
    };
    if history.answered_endpoints.len() != 1 {
        return String::new();
    }
    format!(
        "- single path: this machine reaches the runner only via {}; if that path fails it cannot reattach (only answering endpoint in stored reports; unmeasured alternatives are not proven failures)\n",
        reach_endpoint(&history.answered_endpoints[0])
    )
}

fn reach_candidate(candidate: &ReachCandidateReport) -> String {
    let mut endpoint = reach_endpoint(&candidate.endpoint);
    if !candidate.resolved_addresses.is_empty() {
        endpoint.push_str(&format!(
            " = {}",
            candidate
                .resolved_addresses
                .iter()
                .map(|address| one_line(address))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    let mut facts = Vec::new();
    if let Some(address) = candidate
        .resolved_addresses
        .first()
        .and_then(|address| address.parse::<std::net::SocketAddr>().ok())
    {
        facts.push(
            if cairn_common::link_transport::is_tunnel_address(address.ip()) {
                "tailnet".to_string()
            } else {
                "direct".to_string()
            },
        );
    }
    facts.push(match candidate.outcome {
        ReachCandidateOutcome::Connected if candidate.won || candidate.pinned => "connected".into(),
        ReachCandidateOutcome::Connected => "TCP connected; pinned runner not verified".into(),
        ReachCandidateOutcome::Refused => "refused".into(),
        ReachCandidateOutcome::TimedOut => candidate.bound_ms.map_or_else(
            || "connection or handshake did not complete within bound".into(),
            |bound| {
                format!(
                    "connection or handshake did not complete within {} s",
                    bound as f64 / 1000.0
                )
            },
        ),
        ReachCandidateOutcome::DidNotResolve => "did not resolve".into(),
        ReachCandidateOutcome::PinMismatch => "TLS pin mismatch".into(),
        ReachCandidateOutcome::Unmeasured => "unmeasured".into(),
        ReachCandidateOutcome::Failed => "failed".into(),
    });
    if let Some(latency) = candidate.latency_ms {
        facts.push(format!("{latency} ms"));
    }
    if candidate.won {
        facts.push("won".into());
    }
    if !candidate.detail.is_empty() {
        facts.push(one_line(&candidate.detail));
    }
    format!("{endpoint} ({})", facts.join(", "))
}

pub(super) fn render_reach(history: Option<&ReachHistory>, captured_at_unix_ms: u64) -> String {
    let Some(history) = history else {
        return "- Reach: unmeasured (no reach report received)\n".into();
    };
    let latest = &history.latest;
    let when = i64::try_from(latest.received_at_unix_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| format!("{} ms since epoch", latest.received_at_unix_ms));
    let source = match latest.source {
        ReachReportSource::Attach => "last attach",
        ReachReportSource::Bootstrap => "bootstrap probe",
    };
    let mut out = format!(
        "- Reach reported: {source} {when} ({})\n",
        age(captured_at_unix_ms.saturating_sub(latest.received_at_unix_ms))
    );
    let mut candidates = latest
        .report
        .candidates
        .iter()
        .map(reach_candidate)
        .collect::<Vec<_>>();
    {
        use cairn_common::executor_protocol::ReachOutcome;
        candidates.extend(latest.legacy_bootstrap_verdicts.iter().map(|verdict| {
            format!(
                "{} ({}; addresses and latency unmeasured{})",
                reach_endpoint(&verdict.endpoint),
                match verdict.outcome {
                    ReachOutcome::Reached => "connected",
                    ReachOutcome::Unreachable => "unreachable",
                    ReachOutcome::PinRefused => "TLS pin mismatch",
                },
                if verdict.detail.is_empty() {
                    String::new()
                } else {
                    format!("; {}", one_line(&verdict.detail))
                }
            )
        }));
    }
    out.push_str(&format!(
        "- Reach: {}\n",
        if candidates.is_empty() {
            "unmeasured (report contains no candidate measurements)".into()
        } else {
            candidates.join(" · ")
        }
    ));
    out.push_str(&reach_warning(Some(history)));
    out
}
