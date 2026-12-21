//! The four typed crossings.
//!
//! A crossing is a place where a value changes trust domain. Cairn has four that
//! matter for credential disclosure, and they do not share one seam: an
//! asynchronous backend event reaches the transcript without ever passing
//! through tool dispatch, and a tool result reaches the model without ever
//! becoming a transcript event. Each therefore gets its own type, and the type
//! is what makes the check unforgettable:
//!
//! - [`CheckedInvocation`] gates model-originated input *into* a handler.
//! - [`ObservedSafe`] gates observed output *out* to a model, a transcript row,
//!   or a frontend subscriber.
//!
//! Neither wrapper can be built from raw data by any other means, so a new
//! dispatch entry or transcript writer cannot silently opt out: it will not
//! compile without naming the constructor.

use std::ops::Deref;

use serde::Serialize;
use serde_json::Value;

use super::registry::Detections;
use super::sanitize::Sanitizer;
use super::secret::{MatchRule, SecretCategory, SecretId};

/// Where a value was inspected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Crossing {
    /// Model-originated tool input, before handler dispatch.
    Invocation,
    /// A dispatch result, before it reaches a backend or model.
    FinalResponse,
    /// A backend event, before it becomes a persisted transcript row.
    Transcript,
    /// A transcript or model event, before it reaches frontend subscribers.
    LiveEvent,
    /// Output read back from a process — a batch item, a terminal, a REPL, a
    /// workflow, or a remote executor's relay — before it reaches a buffer, a
    /// subscriber, or a result.
    ///
    /// Distinct from [`Self::FinalResponse`] because it is not a dispatch
    /// result: it crosses on its own schedule, often long after the call that
    /// started the process returned, and a detection here names a *process* that
    /// echoed a credential rather than a tool that returned one.
    ProcessOutput,
    /// A result, catalog, or error coming back from an external MCP server,
    /// before it reaches any Cairn code.
    ExternalTool,
    GrantDelivery,
    WorkspaceExport,
}

impl Crossing {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invocation => "invocation",
            Self::FinalResponse => "final-response",
            Self::Transcript => "transcript",
            Self::LiveEvent => "live-event",
            Self::ProcessOutput => "process-output",
            Self::ExternalTool => "external-tool",
            Self::GrantDelivery => "grant-delivery",
            Self::WorkspaceExport => "workspace-export",
        }
    }
}

/// A non-secret record that a registered credential was seen at a crossing.
///
/// Deliberately carries no value and no surrounding context: context around a
/// match is the value's immediate neighbourhood, and reporting it would leak
/// exactly what the report exists to protect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DetectionReport {
    pub secret_id: Option<SecretId>,
    pub category: Option<SecretCategory>,
    pub crossing: Crossing,
    pub rule: MatchRule,
    pub count: usize,
    pub run_id: Option<String>,
    /// Identity of the event or call the detection belongs to, when the crossing
    /// has one.
    pub event_ref: Option<String>,
}

impl DetectionReport {
    /// Build reports for one scrub pass.
    pub fn from_detections(
        detections: &Detections,
        crossing: Crossing,
        run_id: Option<&str>,
        event_ref: Option<&str>,
    ) -> Vec<Self> {
        detections
            .entries()
            .iter()
            .map(|entry| Self {
                secret_id: entry.secret_id.clone(),
                category: entry.category,
                crossing,
                rule: entry.rule,
                count: entry.count,
                run_id: run_id.map(str::to_string),
                event_ref: event_ref.map(str::to_string),
            })
            .collect()
    }

    /// Emit the operator-visible signal for a detection.
    ///
    /// Structural matches are routine on untrusted payloads and stay quiet; an
    /// exact match on a registered Cairn credential is an incident signal and is
    /// logged at warn.
    pub fn log(&self) {
        if !self.rule.is_exact() {
            return;
        }
        log::warn!(
            "secret_detection: crossing={} secret={} category={} rule={:?} count={} run={}",
            self.crossing.as_str(),
            self.secret_id
                .as_ref()
                .map(SecretId::as_str)
                .unwrap_or("<structural>"),
            self.category
                .map(SecretCategory::as_str)
                .unwrap_or("<none>"),
            self.rule,
            self.count,
            self.run_id.as_deref().unwrap_or("<none>"),
        );
    }
}

// ── Inbound invocation crossing ────────────────────────────────────────────

/// What a dispatch entry needs from a request to check it.
pub trait ModelInvocation {
    fn tool_name(&self) -> &str;
    fn tool_input(&self) -> &Value;
    fn run_identity(&self) -> Option<&str>;
}

/// A model-originated invocation that carried a registered credential.
#[derive(Debug, Clone)]
pub struct RejectedInvocation {
    pub tool: String,
    pub reports: Vec<DetectionReport>,
}

impl RejectedInvocation {
    /// What the caller sees instead of a tool result.
    ///
    /// Generic on purpose. Naming which secret matched, where in the payload it
    /// sat, or how much of it was recognized would hand an agent an oracle for
    /// probing the registry one byte at a time. The non-secret detail goes to
    /// the operator's log through [`DetectionReport::log`], not to the caller.
    pub fn refusal(&self) -> String {
        format!(
            "This `{}` call was refused: its input contains a credential this session is not \
             permitted to send. The call was rejected before any side effect — nothing was \
             written, previewed, or committed. Remove the credential from the request. Cairn \
             uses its own credentials on your behalf; a tool that needs one does not need you \
             to carry its value.",
            self.tool
        )
    }
}

/// A tool invocation that has passed the inbound crossing.
///
/// Handlers are reached only through this wrapper, so "was this input checked?"
/// is answered by the signature rather than by reviewer memory.
pub struct CheckedInvocation<'a, T> {
    request: &'a T,
}

impl<'a, T: ModelInvocation> CheckedInvocation<'a, T> {
    /// Check a model-originated invocation.
    ///
    /// There is no second constructor, and deliberately no origin parameter.
    /// Every caller of authenticated tool dispatch is an agent process, and the
    /// `_cairn_origin` marker a standalone CLI sets is not evidence of a human:
    /// an agent's own shell can invoke the `cairn` CLI, so honouring that marker
    /// would make this gate bypassable from inside a `run` item.
    /// Operator-authored content reaches the system through the desktop
    /// resource-mutation paths, which do not pass through tool dispatch at all.
    /// When the broker gives typed secret-store operations a genuine second
    /// origin (CAIRN-3825), it arrives as its own constructor — never as a flag
    /// on this one, which a caller could set to skip the check.
    ///
    /// Recursively inspects the parsed tool input for exact registered values.
    /// A match rejects; it never rewrites. Rewriting a model-authored write to
    /// make it safe would commit corrupted content under the agent's name, so
    /// the only honest answers are "run it" and "refuse it".
    ///
    /// Structural heuristics deliberately do not reject: a false positive here
    /// would block a legitimate write, which is a far worse failure than the
    /// speculative leak it would prevent.
    pub fn from_model(request: &'a T) -> Result<Self, RejectedInvocation> {
        let mut sanitizer = Sanitizer::exact();
        if !sanitizer.is_noop() {
            let mut probe = request.tool_input().clone();
            sanitizer.json(&mut probe);
            let detections = sanitizer.into_detections();
            if detections.has_exact() {
                let reports = DetectionReport::from_detections(
                    &detections,
                    Crossing::Invocation,
                    request.run_identity(),
                    Some(request.tool_name()),
                );
                for report in &reports {
                    report.log();
                }
                return Err(RejectedInvocation {
                    tool: request.tool_name().to_string(),
                    reports,
                });
            }
        }
        Ok(Self { request })
    }

    pub fn request(&self) -> &'a T {
        self.request
    }
}

// ── Observed-output crossings ──────────────────────────────────────────────

/// A value that has been sanitized for a specific crossing.
///
/// `Deref` gives read access, because reading an already-sanitized value is
/// safe by construction. The gate is on *making* one.
pub struct ObservedSafe<T> {
    value: T,
    crossing: Crossing,
    detections: Detections,
}

impl<T: Sanitize> ObservedSafe<T> {
    /// Sanitize a value for a crossing.
    ///
    /// Infallible by construction: the sanitizer replaces bytes in place and has
    /// no failure mode that could leave a partially-scrubbed value. Callers that
    /// serialize afterwards must fail closed on their own serialization errors.
    pub fn observe(value: T, crossing: Crossing) -> Self {
        Self::observe_with(value, crossing, Sanitizer::exact())
    }

    pub(crate) fn observe_with(
        mut value: T,
        crossing: Crossing,
        mut sanitizer: Sanitizer<'_>,
    ) -> Self {
        if !sanitizer.is_noop() {
            value.sanitize_observed(&mut sanitizer);
        }
        Self {
            value,
            crossing,
            detections: sanitizer.into_detections(),
        }
    }
}

pub const GRANT_DELIVERY_SLOT: &str = "cairn-grant-delivery-slot";

const DELIVERY_BLANKED_QUERY: [&str; 3] = [
    "X-Amz-Signature",
    "X-Amz-Credential",
    "X-Amz-Security-Token",
];

pub struct DeliveredGrant(url::Url);

impl DeliveredGrant {
    pub fn new(url: url::Url) -> Self {
        Self(url)
    }

    fn deliverable(&self) -> bool {
        let url = &self.0;
        let count = |name: &str| url.query_pairs().filter(|(key, _)| key == name).count();
        if count("X-Amz-Signature") != 1
            || count("X-Amz-Credential") != 1
            || count("X-Amz-Security-Token") > 1
            || url
                .as_str()
                .bytes()
                .any(|byte| byte == b'"' || byte == b'\\' || byte.is_ascii_control())
        {
            return false;
        }
        let (head, query) = url.as_str().split_once('?').unwrap_or((url.as_str(), ""));
        let mut blanked = format!("{head}?");
        for (index, pair) in query.split('&').enumerate() {
            if index > 0 {
                blanked.push('&');
            }
            match pair.split_once('=') {
                Some((key, _)) if DELIVERY_BLANKED_QUERY.contains(&key) => {
                    blanked.push_str(key);
                    blanked.push('=');
                }
                _ => blanked.push_str(pair),
            }
        }
        let mut sanitizer = Sanitizer::exact();
        let _ = sanitizer.text(&blanked);
        for (key, value) in url.query_pairs() {
            let _ = sanitizer.text(&key);
            if !DELIVERY_BLANKED_QUERY.contains(&key.as_ref()) {
                let _ = sanitizer.text(&value);
            }
        }
        !sanitizer.into_detections().has_exact()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndeliverableGrant;

impl std::fmt::Display for UndeliverableGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the transfer URL could not be delivered safely; nothing was sent")
    }
}

pub trait DeliverySlot {
    fn delivery_text(&mut self) -> &mut String;
}

impl DeliverySlot for String {
    fn delivery_text(&mut self) -> &mut String {
        self
    }
}

impl<T: Sanitize + DeliverySlot> ObservedSafe<T> {
    // WHY: a presigned URL's signature, its credential's access key id and any
    // session token are registered secrets the scrub would redact, so no
    // secret is exempted: the URL is absent while `value` is scrubbed and is
    // spliced in afterwards, once nothing outside those three query values
    // matches the registry.
    pub fn observe_delivering(
        value: T,
        delivered: DeliveredGrant,
    ) -> Result<Self, UndeliverableGrant> {
        let mut observed = Self::observe(value, Crossing::GrantDelivery);
        if !delivered.deliverable() {
            return Err(UndeliverableGrant);
        }
        let text = observed.value.delivery_text();
        if text.matches(GRANT_DELIVERY_SLOT).count() != 1 {
            return Err(UndeliverableGrant);
        }
        *text = text.replacen(GRANT_DELIVERY_SLOT, delivered.0.as_str(), 1);
        Ok(observed)
    }
}

impl<T> ObservedSafe<T> {
    pub fn crossing(&self) -> Crossing {
        self.crossing
    }

    pub fn detections(&self) -> &Detections {
        &self.detections
    }

    pub fn into_inner(self) -> T {
        self.value
    }

    /// Re-stamp an already-sanitized value for a downstream crossing.
    ///
    /// The live-event crossing must emit *the same* value persistence used;
    /// forwarding the wrapper rather than re-deriving from raw data is what
    /// prevents a raw/sanitized fork.
    pub fn forwarded(self, crossing: Crossing) -> Self {
        Self { crossing, ..self }
    }

    /// Non-secret reports for what this pass matched.
    pub fn reports(&self, run_id: Option<&str>, event_ref: Option<&str>) -> Vec<DetectionReport> {
        DetectionReport::from_detections(&self.detections, self.crossing, run_id, event_ref)
    }
}

impl<T> Deref for ObservedSafe<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for ObservedSafe<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservedSafe")
            .field("crossing", &self.crossing)
            .field("value", &self.value)
            .finish()
    }
}

impl<T: Clone> Clone for ObservedSafe<T> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            crossing: self.crossing,
            detections: self.detections.clone(),
        }
    }
}

/// Types that know how to scrub themselves for an observed-output crossing.
///
/// Implementations live in this module and in the two modules that own a guarded
/// payload type (`dispatch`, `agent_process::stream`). A source-level check keeps
/// that list closed, so a new type cannot become "safe" by implementing a no-op.
pub trait Sanitize {
    fn sanitize_observed(&mut self, sanitizer: &mut Sanitizer<'_>);
}

impl Sanitize for String {
    fn sanitize_observed(&mut self, sanitizer: &mut Sanitizer<'_>) {
        sanitizer.text_in_place(self);
    }
}

impl Sanitize for Value {
    fn sanitize_observed(&mut self, sanitizer: &mut Sanitizer<'_>) {
        sanitizer.json(self);
    }
}

impl<T: Sanitize> Sanitize for Option<T> {
    fn sanitize_observed(&mut self, sanitizer: &mut Sanitizer<'_>) {
        if let Some(value) = self.as_mut() {
            value.sanitize_observed(sanitizer);
        }
    }
}

impl<T: Sanitize> Sanitize for Vec<T> {
    fn sanitize_observed(&mut self, sanitizer: &mut Sanitizer<'_>) {
        for value in self.iter_mut() {
            value.sanitize_observed(sanitizer);
        }
    }
}

impl ModelInvocation for crate::protocol::CallbackRequest {
    fn tool_name(&self) -> &str {
        &self.tool
    }

    fn tool_input(&self) -> &serde_json::Value {
        &self.payload
    }

    fn run_identity(&self) -> Option<&str> {
        self.run_id.as_deref()
    }
}

#[cfg(test)]
mod delivery_tests {
    use super::*;
    use crate::security::registry::{registry, SecretGuard};
    use crate::security::{SecretCategory, SecretMaterial, REDACTED};

    const SIGNATURE: &str = "5f1c0a6e9b2d4c7a8e3f1b0d9c2a7e6f4b3d1c0e9a8f7b6c5d4e3f2a1b0c9d8e";
    const ACCESS_KEY: &str = "AKIDGRANTDELIVERY01";
    const SESSION_TOKEN: &str = "FwoGZXIvYXdzEGrantDeliverySessionToken";
    const DECOY: &str = "decoy-grant-delivery-Qx81Lm";
    const ENCODED_DECOY: &str = "pct-%41-grant-delivery-Lq7";

    fn register(id: &str, value: &str) -> SecretGuard<'static> {
        registry()
            .register(
                SecretId::new(id),
                SecretCategory::ProviderToken,
                "grant delivery test",
                SecretMaterial::from_string(value.to_string()),
            )
            .unwrap()
    }

    fn guards() -> Vec<SecretGuard<'static>> {
        vec![
            register("grant-delivery-signature", SIGNATURE),
            register("grant-delivery-access-key", ACCESS_KEY),
            register("grant-delivery-session-token", SESSION_TOKEN),
            register("grant-delivery-decoy", DECOY),
            register("grant-delivery-encoded-decoy", ENCODED_DECOY),
        ]
    }

    fn url(extra: &str) -> url::Url {
        url::Url::parse(&format!(
            "https://s3.test/cairn/staging/u-1?X-Amz-Algorithm=AWS4-HMAC-SHA256\
             &X-Amz-Credential={ACCESS_KEY}%2F20261217%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Date=20261217T220000Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host\
             &X-Amz-Signature={SIGNATURE}{extra}"
        ))
        .unwrap()
    }

    fn deliver(template: String, url: url::Url) -> Result<String, UndeliverableGrant> {
        ObservedSafe::observe_delivering(template, DeliveredGrant::new(url)).map(|safe| {
            assert_eq!(safe.crossing(), Crossing::GrantDelivery);
            safe.into_inner()
        })
    }

    #[test]
    fn a_registered_signature_is_delivered_while_the_template_stays_scrubbed() {
        let _guards = guards();
        let delivered = deliver(
            format!("{{\"url\":\"{GRANT_DELIVERY_SLOT}\",\"note\":\"{DECOY} {ACCESS_KEY}\"}}"),
            url(""),
        )
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&delivered).unwrap();
        assert_eq!(value["url"], url("").as_str());
        assert_eq!(value["note"], format!("{REDACTED} {REDACTED}"));

        let with_token = url(&format!("&X-Amz-Security-Token={SESSION_TOKEN}"));
        let delivered = deliver(GRANT_DELIVERY_SLOT.to_string(), with_token.clone()).unwrap();
        assert_eq!(delivered, with_token.as_str());
    }

    #[test]
    fn a_url_carrying_a_secret_elsewhere_or_lacking_its_signature_is_not_delivered() {
        let _guards = guards();
        let slot = || GRANT_DELIVERY_SLOT.to_string();
        for (case, refused) in [
            ("a decoy in another value", url(&format!("&x-id={DECOY}"))),
            (
                "a percent-encoded literal as sent",
                url(&format!("&x-id={ENCODED_DECOY}")),
            ),
            (
                "the access key outside its credential",
                url(&format!("&k={ACCESS_KEY}")),
            ),
            (
                "a session token outside its own value",
                url(&format!("&X-Amz-Security-Token=t&k={SESSION_TOKEN}")),
            ),
            (
                "a secret in the path",
                url::Url::parse(&url("").as_str().replace("/u-1?", &format!("/{DECOY}?"))).unwrap(),
            ),
            (
                "a second signature",
                url(&format!("&X-Amz-Signature={SIGNATURE}")),
            ),
            (
                "no signature",
                url::Url::parse(&url("").as_str().replace("X-Amz-Signature", "X-Amz-Other"))
                    .unwrap(),
            ),
            (
                "no credential",
                url::Url::parse(&url("").as_str().replace("X-Amz-Credential", "X-Amz-Other"))
                    .unwrap(),
            ),
        ] {
            assert_eq!(deliver(slot(), refused), Err(UndeliverableGrant), "{case}");
        }
        assert_eq!(deliver("{}".into(), url("")), Err(UndeliverableGrant));
        assert_eq!(
            deliver(
                format!("{GRANT_DELIVERY_SLOT}{GRANT_DELIVERY_SLOT}"),
                url("")
            ),
            Err(UndeliverableGrant)
        );
    }
}
