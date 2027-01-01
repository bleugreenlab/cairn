use cairn_common::query::QueryParam;
use cairn_core::channels::{
    ledger, ConversationAddress, ConversationProvider, OperatorPresence, OperatorPresenceStatus,
};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::paging::ReadLimits;

use crate::channels::{
    at_ms, bounded_limit, delivery_state, outbound_sender, provider_named, transport_status,
    TransportStatus,
};

pub(crate) struct Destination {
    pub enabled: bool,
    pub address: Result<ConversationAddress, String>,
}

pub(crate) fn destination(orch: &Orchestrator, provider: ConversationProvider) -> Destination {
    let settings = cairn_core::config::settings::load_settings(&orch.config_dir).channels;
    let (enabled, address) = match provider {
        ConversationProvider::IMessage => (
            settings.imessage.enabled,
            ConversationAddress::imessage(settings.imessage.to.trim()),
        ),
        ConversationProvider::Telegram => (
            settings.telegram.enabled,
            ConversationAddress::telegram(settings.telegram.chat_id.trim()),
        ),
    };
    Destination {
        enabled,
        address: address.map_err(|error| error.to_string()),
    }
}

async fn sender_home(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<String>, String> {
    if request.is_desktop_operator() {
        return Ok(None);
    }
    if request.run_id.as_deref().is_none_or(str::is_empty) || request.speaks_for_no_run() {
        return Err("Operator history is available to the desktop operator and to live agents reading their own messages.".into());
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(|error| {
            format!("Could not authenticate the reader of operator history: {error}")
        })?;
    Ok(Some(agent.home))
}

fn elapsed(ms: i64) -> Option<String> {
    let minutes = ms / 60_000;
    match minutes {
        ..=0 => None,
        1..=59 => Some(format!("{minutes}m")),
        60..=1_439 => Some(format!("{}h {}m", minutes / 60, minutes % 60)),
        _ => Some(format!("{}d {}h", minutes / 1_440, minutes % 1_440 / 60)),
    }
}

fn presence_line(status: &OperatorPresenceStatus, now_ms: i64) -> String {
    let at_desk = status.presence == OperatorPresence::Present;
    let details: Vec<String> = status
        .since_ms
        .and_then(|since| elapsed(now_ms.saturating_sub(since)))
        .into_iter()
        .chain((at_desk && status.screen_locked == Some(true)).then(|| "screen locked".into()))
        .collect();
    let mut line = format!("- presence: {}", if at_desk { "at desk" } else { "away" });
    if !details.is_empty() {
        line.push_str(&format!(" ({})", details.join(", ")));
    }
    match status.source.as_deref() {
        Some(source) => line.push_str(&format!(" · {source}")),
        None if !at_desk => line.push_str(" · nothing is reporting"),
        None => {}
    }
    line
}

async fn preferred_line(
    orch: &Orchestrator,
    home: Option<&str>,
    transports: &[(ConversationProvider, Destination, TransportStatus)],
) -> Result<String, String> {
    let home = home.and_then(cairn_uri::parse_uri);
    let project = home.as_ref().and_then(|home| home.project());
    let Some((preferred, source)) =
        cairn_core::channels::preferred_transport::effective(orch, project).await?
    else {
        return Ok("- preferred transport: none set".into());
    };
    let mut line = format!(
        "- preferred transport: {} · cairn://operator/{preferred} · {}",
        preferred.display_name(),
        source.label()
    );
    let problem = transports
        .iter()
        .find(|(provider, ..)| *provider == preferred)
        .and_then(|(_, _, status)| status.problem.as_deref());
    if let Some(problem) = problem {
        line.push_str(&format!(" · {problem}"));
    }
    Ok(line)
}

pub async fn render_operator(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let status = cairn_core::channels::operator_presence_status().await;
    let presence = presence_line(&status, chrono::Utc::now().timestamp_millis());
    render(
        orch,
        request,
        &ConversationProvider::ALL,
        "cairn://operator",
        Some(&presence),
        params,
        limits,
    )
    .await
}

pub async fn render_transport(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    provider: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let uri = format!("cairn://operator/{provider}");
    let provider = provider_named(provider)?;
    render(orch, request, &[provider], &uri, None, params, limits).await
}

async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    providers: &[ConversationProvider],
    uri: &str,
    presence: Option<&str>,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    if let Some(param) = params.iter().find(|param| param.key != "limit") {
        return Err(format!(
            "Unsupported query parameter '{}' for {uri}",
            param.key
        ));
    }
    let limit = bounded_limit(params, uri, limits, 20, 200)?;
    let home = sender_home(orch, request).await?;
    let mut out = String::from("# Operator\n\nAppend {content} to a transport address to send the operator a direct message.\n");
    let mut transports = Vec::with_capacity(providers.len());
    for &provider in providers {
        let destination = destination(orch, provider);
        let status = transport_status(orch, provider, &destination).await;
        transports.push((provider, destination, status));
    }
    if let Some(presence) = presence {
        let preferred = preferred_line(orch, home.as_deref(), &transports).await?;
        out.push_str(&format!("\n{presence}\n{preferred}\n"));
    }
    for (provider, destination, status) in transports {
        out.push_str(&format!(
            "\n## {} · cairn://operator/{}\n\n- status: {}\n",
            provider.display_name(),
            provider.id(),
            status.line,
        ));
        let Ok(address) = destination.address else {
            continue;
        };
        out.push_str("\n### Recent messages\n\n");
        let messages = ledger::conversation_messages(
            &orch.db.local,
            provider.id(),
            &address.to_string(),
            0,
            ledger::DirectionFilter::All,
            limit,
            ledger::HistoryScope::Operator {
                sender_home: home.as_deref(),
            },
        )
        .await?;
        if messages.is_empty() {
            out.push_str("None.\n");
        }
        for message in messages.iter().rev() {
            let (direction, detail) = match message.direction {
                ledger::MessageDirection::Out => (
                    "outbound",
                    format!("{} · {}", outbound_sender(message), delivery_state(message)),
                ),
                ledger::MessageDirection::In => (
                    "inbound",
                    match message.state.as_deref() {
                        Some(reason) => format!("{} · {reason}", message.sender),
                        None => message.sender.clone(),
                    },
                ),
            };
            out.push_str(&format!(
                "- {direction} {} · {} · {detail}\n",
                message.id,
                at_ms(message.at),
            ));
            for line in message.text.lines() {
                out.push_str(&format!("  > {line}\n"));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::channels::OperatorPresenceMode;

    #[test]
    fn presence_is_one_line_with_only_what_was_observed() {
        const MINUTE: i64 = 60_000;
        let now = 1_800_000_000_000;
        let line = |presence, source: Option<&str>, screen_locked, minutes: Option<i64>| {
            let status = OperatorPresenceStatus {
                mode: OperatorPresenceMode::Auto,
                presence,
                source: source.map(str::to_string),
                screen_locked,
                since_ms: minutes.map(|minutes| now - minutes * MINUTE),
            };
            presence_line(&status, now)
        };
        use OperatorPresence::{Away, Present};
        let sensor = Some("home-assistant");
        for (rendered, expected) in [
            (
                line(Present, Some("desktop"), Some(false), None),
                "- presence: at desk · desktop",
            ),
            (
                line(Present, sensor, None, Some(14)),
                "- presence: at desk (14m) · home-assistant",
            ),
            (
                line(Present, sensor, Some(true), None),
                "- presence: at desk (screen locked) · home-assistant",
            ),
            (
                line(Present, sensor, Some(true), Some(14)),
                "- presence: at desk (14m, screen locked) · home-assistant",
            ),
            (
                line(Away, Some("manual"), Some(true), Some(0)),
                "- presence: away · manual",
            ),
            (
                line(Away, sensor, None, Some(125)),
                "- presence: away (2h 5m) · home-assistant",
            ),
            (
                line(Away, sensor, None, Some(3_000)),
                "- presence: away (2d 2h) · home-assistant",
            ),
            (
                line(Away, None, None, None),
                "- presence: away · nothing is reporting",
            ),
        ] {
            assert_eq!(rendered, expected);
        }
    }
}
