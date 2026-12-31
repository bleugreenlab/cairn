use std::collections::BTreeSet;
use std::time::Duration;

use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_inference::verify::{self, ChatSample, DecideSample, EmbedSample};
use cairn_inference::{DeploymentId, InferenceProfile, Network};

use super::{Act, Failure, Pending};
use cairn_core::internal::fleet::models::{self, PinTarget};
use cairn_core::internal::orchestrator::inference::load_inventory;
use cairn_core::internal::orchestrator::inference_keys::Keyed as _;
use cairn_fleet::pools::PoolKey;

fn request_failed(what: &str, error: reqwest::Error) -> Failure {
    let reason = format!("the {what} benchmark request failed: {error}");
    match error.status() {
        Some(status)
            if status == reqwest::StatusCode::UNAUTHORIZED
                || status == reqwest::StatusCode::FORBIDDEN =>
        {
            Failure::infrastructure(format!(
                "{reason}; the server on its port refused the key Cairn gave this deployment, so it is not the server this deployment started"
            ))
        }
        _ => Failure::profile(reason),
    }
}

#[doc(hidden)]
pub fn decide_questions() -> Vec<cairn_models::wire::decisions::wire::WireQuestion> {
    use cairn_models::wire::decisions::wire::{WireChoice, WireQuestion};
    let choice = |value: &str| WireChoice {
        value: value.into(),
        description: None,
    };
    vec![
        WireQuestion::Predicate {
            name: "marks_a_path".into(),
            instructions: "Does the passage say a cairn marks a path?".into(),
        },
        WireQuestion::Choice {
            name: "material".into(),
            instructions: "What is a cairn made of?".into(),
            choices: vec![choice("stone"), choice("wood"), choice("cloth")],
        },
    ]
}

#[doc(hidden)]
pub fn answered(
    questions: &[cairn_models::wire::decisions::wire::WireQuestion],
    reply: &cairn_models::wire::systemone::wire::SystemOneResponse,
) -> usize {
    use cairn_models::wire::decisions::wire::WireQuestion;
    use cairn_models::wire::systemone::wire::SystemOneAnswer;
    questions
        .iter()
        .filter(|question| {
            let (WireQuestion::Predicate { name, .. }
            | WireQuestion::Choice { name, .. }
            | WireQuestion::Score { name, .. }) = question;
            matches!(
                reply.answers.get(name),
                Some(
                    SystemOneAnswer::Noul { .. }
                        | SystemOneAnswer::Choice { .. }
                        | SystemOneAnswer::Score { .. }
                )
            )
        })
        .count()
}

pub struct Live {
    pub orch: cairn_core::internal::orchestrator::Orchestrator,
    pub client: reqwest::Client,
}

impl Live {
    pub fn new(orch: cairn_core::internal::orchestrator::Orchestrator) -> Result<Self, String> {
        let client = cairn_tls::client_builder()
            .timeout(Duration::from_secs(300))
            .build()
            .map_err(|error| format!("could not build an HTTP client: {error}"))?;
        Ok(Self { orch, client })
    }
}

impl Act for Live {
    fn pin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            models::pin(
                &self.orch,
                PinTarget::Deployment(DeploymentId::new(deployment)),
                &holder,
            )
            .await
        })
    }

    fn unload(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            models::unload(&self.orch, &DeploymentId::new(deployment), &holder).await
        })
    }

    fn request(
        &self,
        deployment: String,
        model: String,
        pool: String,
        requester: String,
    ) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            let inventory = load_inventory(&self.orch.db.local).await?;
            let profile = &inventory
                .deployments
                .get(&DeploymentId::from(deployment.as_str()))
                .ok_or("the verified deployment is gone")?
                .profile;
            let handle = models::request_profile(
                &self.orch,
                &model,
                Some(profile.as_str()),
                &requester,
                &PoolKey::from(pool.as_str()),
            )
            .await?;
            if handle.deployment.as_str() != deployment {
                let _ = models::cancel(&self.orch, handle.id, &requester).await;
                return Err(format!(
                    "placement leased {} for {model}, not {deployment}",
                    handle.deployment
                ));
            }
            Ok(handle.status(&self.orch).await?.describe())
        })
    }

    fn unpin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            let target = PinTarget::Deployment(DeploymentId::new(deployment.clone()));
            match models::release(&self.orch, target, &holder, false).await {
                Err(why) if why == models::NOTHING_PINNED => {
                    Ok(format!("{deployment} is not pinned"))
                }
                said => said,
            }
        })
    }

    fn get(&self, url: String, key: Option<DeploymentApiKey>) -> Pending<'_, Option<String>> {
        Box::pin(async move {
            let response = self
                .client
                .get(&url)
                .keyed(key.as_ref())
                .timeout(Duration::from_secs(10))
                .send()
                .await
                .ok()?;
            if !response.status().is_success() {
                return None;
            }
            response.text().await.ok()
        })
    }

    fn chat(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<ChatSample, Failure>> {
        Box::pin(async move {
            use futures_util::StreamExt;
            let body = serde_json::json!({
                "model": model,
                "messages": [{"role": "user", "content": verify::chat_prompt()}],
                "max_tokens": 256,
                "temperature": 0,
                "stream": true,
                "stream_options": {"include_usage": true},
            });
            let started = std::time::Instant::now();
            let response = self
                .client
                .post(format!("{api_base}/chat/completions"))
                .keyed(key.as_ref())
                .json(&body)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|error| request_failed("chat", error))?;
            let mut stream = response.bytes_stream();
            let mut buffer = String::new();
            let mut first: Option<f64> = None;
            let mut usage: Option<(u64, u64)> = None;
            let mut chunks = 0u64;
            while let Some(bytes) = stream.next().await {
                let bytes = bytes
                    .map_err(|error| Failure::profile(format!("the chat stream broke: {error}")))?;
                buffer.push_str(&String::from_utf8_lossy(&bytes));
                while let Some(end) = buffer.find('\n') {
                    let line: String = buffer.drain(..=end).collect();
                    let Some(data) = line.trim().strip_prefix("data:") else {
                        continue;
                    };
                    let Ok(event) = serde_json::from_str::<serde_json::Value>(data.trim()) else {
                        continue;
                    };
                    let delta = &event["choices"][0]["delta"];
                    let produced = ["content", "reasoning_content", "reasoning"]
                        .iter()
                        .any(|key| delta[key].as_str().is_some_and(|s| !s.is_empty()));
                    if produced {
                        chunks += 1;
                        first.get_or_insert(started.elapsed().as_secs_f64() * 1000.0);
                    }
                    if let (Some(p), Some(c)) = (
                        event["usage"]["prompt_tokens"].as_u64(),
                        event["usage"]["completion_tokens"].as_u64(),
                    ) {
                        usage = Some((p, c));
                    }
                }
            }
            let total = started.elapsed().as_secs_f64() * 1000.0;
            let (prompt_tokens, completion_tokens) = usage.unwrap_or((0, chunks));
            Ok(ChatSample {
                ttft_ms: first.unwrap_or(total),
                total_ms: total,
                prompt_tokens,
                completion_tokens,
            })
        })
    }

    fn embed(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<EmbedSample, Failure>> {
        Box::pin(async move {
            let started = std::time::Instant::now();
            let answer: serde_json::Value = self
                .client
                .post(format!("{api_base}/embeddings"))
                .keyed(key.as_ref())
                .json(&serde_json::json!({"model": model, "input": verify::embed_batch()}))
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|error| request_failed("embeddings", error))?
                .json()
                .await
                .map_err(|error| {
                    Failure::profile(format!("the embeddings answer is not JSON: {error}"))
                })?;
            let total_ms = started.elapsed().as_secs_f64() * 1000.0;
            let vectors = answer["data"].as_array().cloned().unwrap_or_default();
            let dims: BTreeSet<usize> = vectors
                .iter()
                .map(|v| v["embedding"].as_array().map_or(0, Vec::len))
                .collect();
            if vectors.len() != verify::embed_batch().len() || dims.len() != 1 || dims.contains(&0)
            {
                return Err(Failure::profile(format!(
                    "the embeddings answer held {} vectors of dimensions {dims:?} for {} inputs",
                    vectors.len(),
                    verify::embed_batch().len()
                )));
            }
            Ok(EmbedSample {
                total_ms,
                tokens: answer["usage"]["prompt_tokens"].as_u64().unwrap_or(0),
            })
        })
    }

    fn decide(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<DecideSample, Failure>> {
        Box::pin(async move {
            use cairn_models::wire::systemone::http;
            let questions = decide_questions();
            let body = http::build_body(
                &model,
                verify::decide_state().into(),
                &questions,
                &http::SystemOneOptions::default(),
            );
            let started = std::time::Instant::now();
            let text = self
                .client
                .post(format!("{api_base}/systemone"))
                .keyed(key.as_ref())
                .json(&body)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|error| request_failed("decision", error))?
                .text()
                .await
                .map_err(|error| {
                    Failure::profile(format!("the decision answer broke off: {error}"))
                })?;
            let total_ms = started.elapsed().as_secs_f64() * 1000.0;
            let reply = http::read(&text).map_err(|error| Failure::profile(error.to_string()))?;
            Ok(DecideSample {
                total_ms,
                asked: questions.len(),
                answered: answered(&questions, &reply),
            })
        })
    }

    fn sleep(&self, ms: u64) -> Pending<'_, ()> {
        Box::pin(tokio::time::sleep(Duration::from_millis(ms)))
    }

    fn now_ms(&self) -> i64 {
        cairn_fleet::unix_time_ms() as i64
    }

    fn network(&self) -> Network {
        self.orch.fleet.network()
    }

    fn declare_capabilities(&self, profile: &mut InferenceProfile) {
        let settings = cairn_core::config::settings::load_inference(&self.orch.config_dir);
        if let Some(declared) = settings.profiles.get(profile.id.as_str()) {
            cairn_fleet::models::rules::declare_profile(profile, declared);
        }
    }

    fn settled(&self, verification: String) -> Pending<'_, ()> {
        Box::pin(async move {
            crate::inference_generate::settlement::settle(&self.orch, &verification).await;
        })
    }

    fn runs_changed(&self) -> Pending<'_, ()> {
        Box::pin(async move {
            cairn_core::internal::orchestrator::inference_catalog::invalidate(&self.orch);
            crate::inference_run::spawn_reconcile(&self.orch);
        })
    }

    fn replay_settlements(&self) -> Pending<'_, ()> {
        Box::pin(async move { crate::inference_generate::settlement::replay(&self.orch).await })
    }
}
