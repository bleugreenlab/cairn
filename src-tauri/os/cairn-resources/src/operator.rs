use cairn_common::query::QueryParam;
use cairn_core::channels::{ledger, ConversationAddress, ConversationProvider};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::paging::ReadLimits;

use crate::channels::{
    at_ms, bounded_limit, delivery_state, outbound_sender, provider_named, transport_status,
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

pub async fn render_operator(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    render(
        orch,
        request,
        &ConversationProvider::ALL,
        "cairn://operator",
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
    render(orch, request, &[provider], &uri, params, limits).await
}

async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    providers: &[ConversationProvider],
    uri: &str,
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
    for &provider in providers {
        let destination = destination(orch, provider);
        let status = transport_status(orch, provider, &destination).await;
        out.push_str(&format!(
            "\n## {} · cairn://operator/{}\n\n- status: {status}\n",
            provider.display_name(),
            provider.id(),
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
