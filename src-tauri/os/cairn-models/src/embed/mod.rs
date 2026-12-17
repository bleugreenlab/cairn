pub(crate) mod admit;
pub mod families;
mod fit;
pub mod gateway;
pub mod openai;
mod split;
#[cfg(test)]
mod tests;

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cairn_models_types::embedding::{BatchLimits, PurposeHandling};
use cairn_models_types::usage::{Charge, Measure, Meter, MeteredUsage};

use crate::interface::complete::{Complete, CompletionCall, CompletionError};
use crate::interface::embed::{EmbedCall, EmbedError, EmbedRoute, Embeddings, Purpose};
use crate::wire::embeddings::{gateway as gateway_wire, openai as openai_wire};

pub fn local_server_limits(max_input_tokens: Option<u32>) -> BatchLimits {
    BatchLimits {
        max_texts: Some(32),
        max_chars: Some(32_000),
        max_input_tokens,
    }
}

const ATTEMPTS: u32 = 3;
const FIRST_RETRY_DELAY: Duration = Duration::from_secs(2);
const MAX_IN_CALL_WAIT: Duration = Duration::from_secs(30);

fn cancelled(cancel: Option<&AtomicBool>) -> bool {
    cancel.is_some_and(|cancel| cancel.load(Ordering::SeqCst))
}

fn with_retry<T>(
    sleep: &dyn Fn(Duration),
    cancel: Option<&AtomicBool>,
    attempts: u32,
    mut attempt: impl FnMut() -> Result<T, CompletionError>,
) -> Result<T, EmbedError> {
    let mut tried = 1;
    loop {
        if cancelled(cancel) {
            return Err(EmbedError::Cancelled);
        }
        let error = match attempt() {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let asked = error.retry_after().unwrap_or_default();
        if !error.is_transient()
            || matches!(error, CompletionError::Withdrawn(_))
            || tried >= attempts
            || asked > MAX_IN_CALL_WAIT
            || cancelled(cancel)
        {
            return Err(error.into());
        }
        sleep((FIRST_RETRY_DELAY * 2u32.pow(tried - 1)).max(asked));
        tried += 1;
    }
}

pub fn request_ranges(
    texts: &[String],
    purpose: Purpose,
    capabilities: &cairn_models_types::embedding::EmbeddingCapabilities,
) -> Result<Vec<std::ops::Range<usize>>, EmbedError> {
    split::batches(
        &with_purpose(texts, purpose, &capabilities.purpose),
        &capabilities.limits,
    )
}

pub fn embed(complete: &dyn Complete, call: EmbedCall<'_>) -> Result<Embeddings, EmbedError> {
    embed_with(complete, call, &std::thread::sleep, ATTEMPTS)
}

pub fn embed_once(complete: &dyn Complete, call: EmbedCall<'_>) -> Result<Embeddings, EmbedError> {
    embed_with(complete, call, &std::thread::sleep, 1)
}

fn embed_with(
    complete: &dyn Complete,
    call: EmbedCall<'_>,
    sleep: &dyn Fn(Duration),
    attempts: u32,
) -> Result<Embeddings, EmbedError> {
    let EmbedCall {
        route,
        model,
        capabilities,
        request,
        timeout,
        cancel,
    } = call;
    if request.texts.is_empty() {
        return Err(EmbedError::InvalidRequest(
            "there are no texts to embed".into(),
        ));
    }
    if let Some(index) = request.texts.iter().position(String::is_empty) {
        return Err(EmbedError::InvalidRequest(format!(
            "text {index} is empty; every text must have content"
        )));
    }
    let dimensions = admit::admit(capabilities, request.width)?;
    let mut texts = with_purpose(&request.texts, request.purpose, &capabilities.purpose);
    let declared_limit = capabilities.limits.max_input_tokens;
    let mut truncated = vec![false; texts.len()];
    if let Some(limit) = declared_limit {
        for (text, cut) in texts.iter_mut().zip(truncated.iter_mut()) {
            *cut = fit::cut(text, fit::estimated_bytes(limit));
        }
    }
    let batches = split::batches(&texts, &capabilities.limits)?;

    let mut width = dimensions.or(capabilities.native_dims);
    let mut vectors: Vec<Vec<f32>> = Vec::with_capacity(texts.len());
    let mut tokens = Tally::default();
    let mut cost = Tally::default();
    for range in batches {
        if cancelled(cancel) {
            return Err(EmbedError::Cancelled);
        }
        let first_text = range.start;
        let send = |batch: &[String]| {
            send_batch(
                complete,
                route,
                model,
                capabilities,
                request.purpose,
                dimensions,
                batch,
                timeout,
                cancel,
                sleep,
                attempts,
            )
        };
        let reply = match send(&texts[range.clone()]) {
            Err(EmbedError::Completion(CompletionError::ContextExceeded(refusal))) => {
                let limit = [
                    declared_limit,
                    crate::wire::embeddings::stated_input_limit(&refusal),
                ]
                .into_iter()
                .flatten()
                .min();
                let too_long = |refusal: String| {
                    EmbedError::InvalidRequest(format!(
                        "texts {first_text}..{} are longer than {model} accepts: {refusal}",
                        range.end
                    ))
                };
                let Some(limit) = limit else {
                    return Err(too_long(refusal));
                };
                let mut recut = false;
                for index in range.clone() {
                    if fit::cut(&mut texts[index], fit::guaranteed_bytes(limit)) {
                        truncated[index] = true;
                        recut = true;
                    }
                }
                if !recut {
                    return Err(too_long(refusal));
                }
                match send(&texts[range.clone()]) {
                    Err(EmbedError::Completion(CompletionError::ContextExceeded(refusal))) => {
                        return Err(too_long(refusal))
                    }
                    reply => reply?,
                }
            }
            reply => reply?,
        };
        if let Some(position) = reply.vectors.iter().position(Vec::is_empty) {
            return Err(EmbedError::Completion(CompletionError::InvalidResponse(
                format!(
                    "{} returned an empty vector for text {}",
                    route.provider_name(),
                    first_text + position
                ),
            )));
        }
        let expected = *width.get_or_insert_with(|| {
            reply
                .vectors
                .first()
                .map_or(0, |vector| vector.len() as u32)
        });
        if let Some(wrong) = reply
            .vectors
            .iter()
            .find(|vector| vector.len() as u32 != expected)
        {
            return Err(EmbedError::WidthMismatch {
                admitted: dimensions.or(capabilities.native_dims),
                got: wrong.len() as u32,
            });
        }
        tokens.add(reply.input_tokens);
        cost.add(reply.cost_usd);
        vectors.extend(reply.vectors);
    }

    let mut usage = MeteredUsage::default();
    if let Some(quantity) = tokens.total() {
        usage.measures.push(Measure {
            meter: Meter::tokens(Charge::Input),
            quantity,
        });
    }
    usage.cost_usd = cost.total();
    Ok(Embeddings {
        vectors,
        provider: route.backend_key().to_string(),
        model: model.to_string(),
        dims: width.unwrap_or_default(),
        usage,
        truncated: truncated
            .iter()
            .enumerate()
            .filter_map(|(index, cut)| cut.then_some(index))
            .collect(),
    })
}

#[allow(clippy::too_many_arguments)]
fn send_batch(
    complete: &dyn Complete,
    route: &EmbedRoute,
    model: &str,
    capabilities: &cairn_models_types::embedding::EmbeddingCapabilities,
    purpose: Purpose,
    dimensions: Option<u32>,
    batch: &[String],
    timeout: Duration,
    cancel: Option<&AtomicBool>,
    sleep: &dyn Fn(Duration),
    attempts: u32,
) -> Result<Reply, EmbedError> {
    let wire = route.completion_wire();
    Ok(match route {
        EmbedRoute::OpenAi(endpoint) => {
            let input_type = matches!(capabilities.purpose, PurposeHandling::Native)
                .then(|| purpose.input_type());
            let mut body = openai_wire::build_body(model, batch, dimensions, input_type);
            crate::wire::merge_extras(&mut body, &endpoint.extras);
            let reply = with_retry(sleep, cancel, attempts, || {
                complete.complete(CompletionCall::whole(wire, body.clone(), timeout))
            })?
            .into_embeddings()?;
            openai::vectors(reply, batch.len(), route.provider_name())?
        }
        EmbedRoute::Gateway(_) => {
            let body = gateway_wire::build_body(batch, purpose.input_type());
            let reply = with_retry(sleep, cancel, attempts, || {
                complete.complete(CompletionCall::whole(wire, body.clone(), timeout))
            })?
            .into_gateway_embed()?;
            gateway::vectors(reply, batch.len())?
        }
    })
}

struct Reply {
    vectors: Vec<Vec<f32>>,
    input_tokens: Option<u64>,
    cost_usd: Option<f64>,
}

struct Tally<T> {
    sum: Option<T>,
    complete: bool,
}

impl<T> Default for Tally<T> {
    fn default() -> Self {
        Self {
            sum: None,
            complete: true,
        }
    }
}

impl<T: std::ops::Add<Output = T> + Copy> Tally<T> {
    fn add(&mut self, part: Option<T>) {
        match part {
            Some(part) => self.sum = Some(self.sum.map_or(part, |sum| sum + part)),
            None => self.complete = false,
        }
    }

    fn total(&self) -> Option<T> {
        self.sum.filter(|_| self.complete)
    }
}

fn with_purpose(texts: &[String], purpose: Purpose, handling: &PurposeHandling) -> Vec<String> {
    match handling {
        PurposeHandling::Prefix { document, query } => {
            let prefix = match purpose {
                Purpose::Document => document,
                Purpose::Query => query,
            };
            texts.iter().map(|text| format!("{prefix}{text}")).collect()
        }
        PurposeHandling::Native | PurposeHandling::Ignored => texts.to_vec(),
    }
}
