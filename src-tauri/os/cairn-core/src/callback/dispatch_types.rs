//! Callback output, observation sanitization and reminder budgeting.

use crate::security::Sanitize;

/// A dispatched tool call's result: the handler's `content` plus any
/// system-reminder bodies the augmentation layer collected for this run.
///
/// Augmentation is data-only — it never splices reminder text into `content`,
/// so a handler that returns structured JSON (the read-batch envelope, a change
/// report) stays parseable end-to-end. The CLI assembles the model-visible text
/// at the transport edge: `content` first, then each reminder wrapped in a
/// `<system-reminder>` block, in delivery order.
#[derive(Debug, Clone, Default)]
pub struct DispatchOutput {
    pub content: String,
    pub reminders: Vec<String>,
    /// Set when a fence refused the call before any handler ran, so nothing
    /// it asked for was done; `content` is then the refusal's sentence. It
    /// rides to the client as
    /// [`cairn_common::protocol::CallbackResponse::refusal`].
    pub refusal: Option<cairn_common::protocol::RefusalClass>,
}

impl DispatchOutput {
    /// A refusal no handler produced: the sentence, and its class.
    pub fn refused(content: String, class: cairn_common::protocol::RefusalClass) -> Self {
        Self {
            content,
            reminders: Vec::new(),
            refusal: Some(class),
        }
    }
}

impl Sanitize for DispatchOutput {
    fn sanitize_observed(&mut self, sanitizer: &mut crate::security::Sanitizer<'_>) {
        sanitize_content(&mut self.content, sanitizer);
        for reminder in &mut self.reminders {
            sanitizer.text_in_place(reminder);
        }
    }
}

impl crate::security::DeliverySlot for DispatchOutput {
    fn delivery_text(&mut self) -> &mut String {
        &mut self.content
    }
}

/// Sanitize a handler's `content` in place.
///
/// A `read` or `run` result is an envelope whose images sit at byte offsets
/// into its `text` (`ImageBlock::at`). A redaction shortens or lengthens that
/// text, so for an envelope with placed images the text is redacted through
/// `AnchoredText::sanitize`, which moves the offsets with it. Every other
/// string in the envelope is sanitized as a JSON value. Anything else is
/// sanitized as plain text. The first pass over the raw content records what
/// matched and is the only cost when nothing does.
fn sanitize_content(content: &mut String, sanitizer: &mut crate::security::Sanitizer<'_>) {
    let std::borrow::Cow::Owned(redacted) = sanitizer.text(content) else {
        return;
    };
    *content = resanitize_placed_envelope(content, sanitizer).unwrap_or(redacted);
}

/// `content` re-sanitized with its images' places in view, or `None` when it
/// is not an envelope with placed images.
fn resanitize_placed_envelope(
    content: &str,
    sanitizer: &crate::security::Sanitizer<'_>,
) -> Option<String> {
    use cairn_common::read::{AnchoredText, ImageBlock};
    let mut value: serde_json::Value = serde_json::from_str(content).ok()?;
    let envelope = value.as_object_mut()?;
    let text = envelope.get("text")?.as_str()?.to_string();
    let images: Vec<ImageBlock> = serde_json::from_value(envelope.get("images")?.clone()).ok()?;
    if images.iter().all(|image| image.at.is_none()) {
        return None;
    }
    // The pass over the raw content already recorded every match.
    let mut shadow = sanitizer.shadow();
    let mut placed = AnchoredText::new(text, images);
    placed.sanitize(&mut shadow);
    let (text, images) = placed.into_parts();
    envelope.insert("text".into(), serde_json::Value::String(text));
    envelope.insert("images".into(), serde_json::to_value(images).ok()?);
    shadow.json(&mut value);
    serde_json::to_string(&value).ok()
}

/// The framed reminder bytes one tool result may still claim at its boundary.
///
/// Reminders are claimed in delivery order while each fits `available`; the
/// first that does not, and every one after it, stays unclaimed for a later
/// boundary or the turn end. An item whose framed size exceeds
/// `inline_ceiling` could never fit any boundary of this run, so it is claimed
/// and delivered as a reference to its durable original, naming `limit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReminderBudget {
    /// Framed bytes still claimable; each claim subtracts its framed size.
    pub available: usize,
    /// The declared delivery limit, named in a reference.
    pub limit: usize,
    /// The framed size above which an item is delivered by reference.
    pub inline_ceiling: usize,
}

/// How a reminder that fits its budget is claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReminderFit {
    /// Whole, as rendered.
    Inline,
    /// As a reference to its durable original, which no boundary of this run
    /// could carry whole.
    Reference,
}

impl ReminderBudget {
    pub const UNBOUNDED: Self = Self {
        available: usize::MAX,
        limit: usize::MAX,
        inline_ceiling: usize::MAX,
    };

    /// How `body` can be claimed from what remains, or `None` when it must
    /// wait. An oversized body is claimable only by reference: `reference_bound`
    /// is the longest address its original could be recorded at, and without
    /// one it has no durable home to point to.
    pub(crate) fn fit(&self, body: &str, reference_bound: Option<&str>) -> Option<ReminderFit> {
        if !self.is_oversized(body) {
            return (cairn_common::delivery::framed_reminder_bytes(body) <= self.available)
                .then_some(ReminderFit::Inline);
        }
        let reference = self.reference(body, reference_bound?);
        (cairn_common::delivery::framed_reminder_bytes(&reference) <= self.available)
            .then_some(ReminderFit::Reference)
    }

    /// Whether `body` is larger than any boundary of this run could carry.
    pub(crate) fn is_oversized(&self, body: &str) -> bool {
        cairn_common::delivery::framed_reminder_bytes(body) > self.inline_ceiling
    }

    /// The reminder delivered in place of oversized `body`, recorded whole at
    /// `uri`.
    pub(crate) fn reference(&self, body: &str, uri: &str) -> String {
        cairn_common::delivery::oversized_reminder_reference(body.len(), self.limit, uri)
    }

    /// Subtract a claimed reminder's framed size.
    pub(crate) fn spend(&mut self, body: &str) {
        self.available = self
            .available
            .saturating_sub(cairn_common::delivery::framed_reminder_bytes(body));
    }
}
