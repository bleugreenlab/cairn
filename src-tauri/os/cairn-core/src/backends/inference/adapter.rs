use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionReply, CompletionWire,
};
use cairn_models::turn::{ChatFamily, Reroute};
use serde_json::{json, Map};

use super::{INFERENCE_BACKEND_KEY, INFERENCE_BACKEND_NAME};
use crate::backends::http_loop::{Connection, WireAdapter};
use crate::backends::openai_compat::http::{ChatDialect, ChatReasoning, Endpoint};
use crate::backends::openai_compat::wire::{ChatContent, ChatMessage};
use crate::backends::openai_compat::{completion_body, conversation};
use crate::backends::session_login::{LoginRefusal, SessionLogin};
use crate::backends::{CompletionError, CompletionOutcome, CompletionRequest, SessionConfig};
use crate::credentials::DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS;
use crate::messages::transcript::insert_system_message_sync;
use crate::orchestrator::inference_route::{ready_blocking, Route};
use crate::orchestrator::Orchestrator;

fn authorization(route: &Route) -> Option<(String, String)> {
    route
        .api_key
        .as_ref()
        .map(|key| ("authorization".to_string(), key.bearer()))
}

pub fn endpoint(route: &Route) -> Endpoint {
    let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
    headers.extend(authorization(route));
    Endpoint {
        provider_name: INFERENCE_BACKEND_NAME.to_string(),
        backend_key: INFERENCE_BACKEND_KEY.to_string(),
        chat_url: route.chat_url(),
        headers,
        withdrawal: Some(route.withdrawal.clone()),
    }
}

pub(crate) fn segments_endpoint(
    route: &Route,
) -> cairn_models::wire::decisions::http::DecisionsEndpoint {
    let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
    headers.extend(authorization(route));
    cairn_models::wire::decisions::http::DecisionsEndpoint {
        provider_name: INFERENCE_BACKEND_NAME.to_string(),
        backend_key: INFERENCE_BACKEND_KEY.to_string(),
        url: format!("{}/systemone", route.api_base),
        headers,
        context_limits: None,
        connect_timeout: None,
        extras: Default::default(),
        withdrawal: Some(route.withdrawal.clone()),
    }
}

const PACKER_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

// WHY: a packer is a separate server that takes no key, so the deployment's key must not
// reach it.
pub(crate) fn packer_endpoints(
    route: &Route,
) -> Vec<cairn_models::wire::decisions::http::DecisionsEndpoint> {
    route
        .segment_packers
        .iter()
        .map(
            |packer| cairn_models::wire::decisions::http::DecisionsEndpoint {
                provider_name: format!("Segment packer {packer}"),
                backend_key: INFERENCE_BACKEND_KEY.to_string(),
                url: format!("{packer}/v1/systemone"),
                headers: vec![("content-type".to_string(), "application/json".to_string())],
                context_limits: None,
                connect_timeout: Some(PACKER_CONNECT_TIMEOUT),
                extras: Default::default(),
                withdrawal: Some(route.withdrawal.clone()),
            },
        )
        .collect()
}

#[doc(hidden)]
pub fn decision_route(
    route: &Route,
    offered: Option<&cairn_models::types::decision::DecideCapabilities>,
) -> cairn_models::interface::decide::DecisionRoute {
    use cairn_inference::profile::DecideWire;
    use cairn_models::interface::decide::DecisionRoute;
    use cairn_models::types::decision::DecideCapabilities;
    match route.decide_wire {
        DecideWire::OpenAiChat => DecisionRoute::Logprobs(endpoint(route)),
        DecideWire::SystemOne => DecisionRoute::SystemOne {
            capabilities: DecideCapabilities {
                measured_by: route.decide_measured_by,
                ..offered
                    .cloned()
                    .unwrap_or_else(|| DecideCapabilities::measured(route.decide_measured_by))
            },
            endpoint: segments_endpoint(route),
            packers: packer_endpoints(route),
        },
    }
}

pub fn embed_route(route: &Route) -> cairn_models::interface::embed::EmbedRoute {
    let mut embed = cairn_models::embed::openai::route_for(
        INFERENCE_BACKEND_KEY,
        INFERENCE_BACKEND_NAME,
        &route.api_base,
        route.api_key.as_ref().map(|key| key.expose()),
        &[],
    );
    if let cairn_models::interface::embed::EmbedRoute::OpenAi(endpoint) = &mut embed {
        endpoint.withdrawal = Some(route.withdrawal.clone());
    }
    embed
}

#[doc(hidden)]
pub fn relay_route(route: &Route, model: &str) -> cairn_models::interface::relay::RelayRoute {
    cairn_models::interface::relay::RelayRoute {
        base_url: route.api_base.clone(),
        headers: authorization(route).into_iter().collect(),
        backend_key: INFERENCE_BACKEND_KEY.to_string(),
        provider_name: INFERENCE_BACKEND_NAME.to_string(),
        sent_model: route.served_name.clone(),
        reply_model: Some(model.to_string()),
        account_id: None,
        withdrawal: Some(route.withdrawal.clone()),
    }
}

fn chat_family(route: &Route) -> ChatFamily {
    ChatFamily {
        endpoint: endpoint(route),
        dialect: ChatDialect {
            max_tokens: Some(DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS),
            include_usage: true,
            reasoning: ChatReasoning::Effort,
            response_format: false,
        },
        extras: Map::new(),
    }
}

#[doc(hidden)]
pub fn complete(
    llm: &dyn Complete,
    route: &Route,
    mut request: CompletionRequest,
    ids: &cairn_models::decide::segments::SegmentIds,
) -> Result<CompletionOutcome, CompletionError> {
    let requested = std::mem::replace(&mut request.model, route.served_name.clone());
    let family = chat_family(route);
    let body = completion_body(&request, &family)?;
    let started = Instant::now();
    use cairn_models::decide::segments::{SegmentMount, SegmentTarget};
    let endpoint = segments_endpoint(route);
    let packers = packer_endpoints(route);
    let timeout = || {
        request
            .timeout
            .checked_sub(started.elapsed())
            .ok_or(CompletionError::Timeout)
    };
    let mut stats = cairn_models::decide::segments::SegmentStats::default();
    let mut eviction_usage = cairn_models::types::usage::MeteredUsage::default();
    let response = SegmentMount {
        target: SegmentTarget {
            endpoint: &endpoint,
            packers: &packers,
            model: &request.model,
            codec: request.segment_codec.as_deref(),
            frame: request.segment_frame.as_deref(),
        },
        sources: &request.segments,
        ids,
        max_rebuilds: 1,
    }
    .send(
        llm,
        &timeout,
        |attempt| stats.add(attempt),
        |usage| {
            eviction_usage = std::mem::take(&mut eviction_usage)
                .combine(cairn_models::decide::systemone_usage(usage).metered);
        },
        |segments| {
            let mut body = body.clone();
            if !segments.is_empty() {
                body["segments"] = json!(segments);
                if let Some(frame) = &request.segment_frame {
                    body["segment_frame"] = json!(frame);
                }
            }
            llm.complete(CompletionCall::whole(
                CompletionWire::Chat(&family.endpoint),
                body,
                timeout()?,
            ))
        },
    )
    .and_then(CompletionReply::into_chat)?;
    let text = response
        .choices
        .first()
        .and_then(|choice| choice.message.content.as_ref())
        .and_then(ChatContent::as_text)
        .ok_or_else(|| CompletionError::InvalidResponse("missing text choice".to_string()))?
        .to_string();
    Ok(CompletionOutcome {
        text,
        reasoning: cairn_models::interface::complete::chat_reasoning_text(&response),
        parsed: None,
        usage: eviction_usage.combine(
            response
                .usage
                .as_ref()
                .map(cairn_models::usage::metered)
                .unwrap_or_default()
                .with_cost(None),
        ),
        model: requested,
        latency_ms: started.elapsed().as_millis() as u64,
        account_id: None,
        segment_stats: (!request.segments.is_empty()).then_some(stats),
    })
}

fn tell(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    content: &str,
    raw: serde_json::Value,
) {
    if let Err(error) =
        insert_system_message_sync(orch, run_id, Some(session_id), None, content, raw)
    {
        log::warn!("inference: could not record a model wait in run {run_id}: {error}");
    }
}

fn ready_for_turn(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    model: &str,
    requester: &str,
    cancel: &AtomicBool,
) -> Result<Route, String> {
    let waited = Cell::new(false);
    let route = ready_blocking(
        orch,
        model,
        cairn_models::types::catalog::VerbKind::Session,
        requester,
        None,
        || cancel.load(Ordering::SeqCst),
        |said| {
            waited.set(true);
            tell(
                orch,
                run_id,
                session_id,
                &format!("Waiting for {model}: {said}"),
                json!({"inference": {"model": model, "waiting": said}}),
            );
        },
    )?;
    if waited.get() {
        tell(
            orch,
            run_id,
            session_id,
            &format!("{model} is ready on deployment {}", route.deployment),
            json!({"inference": {"model": model, "ready": route.deployment.as_str()}}),
        );
    }
    Ok(route)
}

const CAPACITY_BACKOFF: [Duration; 3] = [
    Duration::from_secs(10),
    Duration::from_secs(30),
    Duration::from_secs(60),
];

const MAX_CAPACITY_WAIT: Duration = Duration::from_secs(5 * 60);

const CAPACITY_POLL: Duration = Duration::from_millis(100);

fn wait_for_capacity(cancel: &AtomicBool, wait: Duration) -> Result<(), String> {
    let until = Instant::now() + wait;
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err("interrupted while waiting for capacity".to_string());
        }
        let now = Instant::now();
        if now >= until {
            return Ok(());
        }
        std::thread::sleep(CAPACITY_POLL.min(until - now));
    }
}

pub(super) struct InferenceAdapter {
    model: String,
    requester: String,
    route: Option<Route>,
}

impl InferenceAdapter {
    pub(super) fn new(config: &SessionConfig) -> Self {
        Self {
            model: config
                .model
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            requester: config.home_uri.clone(),
            route: None,
        }
    }

    fn route(&self) -> Result<&Route, String> {
        self.route
            .as_ref()
            .ok_or_else(|| format!("{} was not readied for this turn", self.model))
    }
}

impl WireAdapter for InferenceAdapter {
    type Family = ChatFamily;

    fn backend_key(&self) -> &str {
        INFERENCE_BACKEND_KEY
    }

    fn backend_name(&self) -> &str {
        INFERENCE_BACKEND_NAME
    }

    fn default_model(&self) -> &'static str {
        ""
    }

    fn connection(
        &self,
        _: &Orchestrator,
        _: SessionLogin<'_>,
    ) -> Result<Connection, LoginRefusal> {
        Ok(Connection { api_key: None })
    }

    fn prepare_turn(
        &mut self,
        orch: &Orchestrator,
        config: &SessionConfig,
        session_id: &str,
        cancel: &AtomicBool,
    ) -> Result<(), String> {
        if self.model.trim().is_empty() {
            return Err(
                "Cairn inference has no default model; name the model a deployment serves"
                    .to_string(),
            );
        }
        self.route = Some(ready_for_turn(
            orch,
            &config.run_id,
            session_id,
            &self.model,
            &self.requester,
            cancel,
        )?);
        Ok(())
    }

    fn rerouter(
        &self,
        orch: &Orchestrator,
        config: &SessionConfig,
        session_id: &str,
        cancel: &Arc<AtomicBool>,
    ) -> Option<Reroute<ChatFamily>> {
        let orch = orch.clone();
        let model = self.model.clone();
        let requester = self.requester.clone();
        let run_id = config.run_id.clone();
        let session_id = session_id.to_string();
        let cancel = Arc::clone(cancel);
        Some(Box::new(move |error: &CompletionError, resent: usize| {
            match error {
                CompletionError::Http {
                    message,
                    retry_after,
                    ..
                } => {
                    let wait = retry_after.map_or_else(
                        || CAPACITY_BACKOFF[resent.min(CAPACITY_BACKOFF.len() - 1)],
                        |asked| asked.min(MAX_CAPACITY_WAIT),
                    );
                    let said = format!("{message}; sending again in {}s", wait.as_secs());
                    tell(
                        &orch,
                        &run_id,
                        &session_id,
                        &format!("Waiting for {model}: {said}"),
                        json!({"inference": {"model": model, "waiting": said}}),
                    );
                    wait_for_capacity(&cancel, wait)?;
                }
                withdrawn => {
                    let why = withdrawn.to_string();
                    tell(
                        &orch,
                        &run_id,
                        &session_id,
                        &format!("{why}. Asking for {model} again."),
                        json!({"inference": {"model": model, "withdrawn": why}}),
                    );
                }
            }
            let route = ready_for_turn(&orch, &run_id, &session_id, &model, &requester, &cancel)?;
            Ok((chat_family(&route), route.served_name))
        }))
    }

    fn wire_model(&self, model: &str) -> String {
        self.route
            .as_ref()
            .map_or_else(|| model.to_string(), |route| route.served_name.clone())
    }

    fn family(&self, _: &Connection) -> Result<ChatFamily, String> {
        Ok(chat_family(self.route()?))
    }

    fn build_conversation(
        &self,
        orch: &Orchestrator,
        config: &SessionConfig,
        session_id: &str,
        system_prompt: &str,
    ) -> Result<Vec<ChatMessage>, String> {
        conversation::build_conversation_messages(orch, config, session_id, system_prompt)
    }

    fn context_window(&self, orch: &Orchestrator, model: &str) -> Option<i64> {
        self.route
            .as_ref()
            .and_then(|route| route.context_length)
            .and_then(|tokens| i64::try_from(tokens).ok())
            .or_else(|| orch.context_window_for_context_tokens(INFERENCE_BACKEND_KEY, Some(model)))
    }
}
