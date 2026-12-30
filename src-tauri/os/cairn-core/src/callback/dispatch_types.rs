use crate::security::Sanitize;

#[derive(Debug, Clone, Default)]
pub struct DispatchOutput {
    pub content: String,
    pub reminders: Vec<String>,
    pub reminder_images: Vec<cairn_common::read::ImageBlock>,
    pub refusal: Option<cairn_common::protocol::RefusalClass>,
}

impl DispatchOutput {
    pub fn refused(content: String, class: cairn_common::protocol::RefusalClass) -> Self {
        Self {
            content,
            reminder_images: Vec::new(),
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

fn sanitize_content(content: &mut String, sanitizer: &mut crate::security::Sanitizer<'_>) {
    let std::borrow::Cow::Owned(redacted) = sanitizer.text(content) else {
        return;
    };
    *content = resanitize_placed_envelope(content, sanitizer).unwrap_or(redacted);
}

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
    let mut shadow = sanitizer.shadow();
    let mut placed = AnchoredText::new(text, images);
    placed.sanitize(&mut shadow);
    let (text, images) = placed.into_parts();
    envelope.insert("text".into(), serde_json::Value::String(text));
    envelope.insert("images".into(), serde_json::to_value(images).ok()?);
    shadow.json(&mut value);
    serde_json::to_string(&value).ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReminderBudget {
    pub available: usize,
    pub limit: usize,
    pub inline_ceiling: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReminderFit {
    Inline,
    Reference,
}

impl ReminderBudget {
    pub const UNBOUNDED: Self = Self {
        available: usize::MAX,
        limit: usize::MAX,
        inline_ceiling: usize::MAX,
    };

    pub(crate) fn fit(&self, body: &str, reference_bound: Option<&str>) -> Option<ReminderFit> {
        if !self.is_oversized(body) {
            return (cairn_common::delivery::framed_reminder_bytes(body) <= self.available)
                .then_some(ReminderFit::Inline);
        }
        let reference = self.reference(body, reference_bound?);
        (cairn_common::delivery::framed_reminder_bytes(&reference) <= self.available)
            .then_some(ReminderFit::Reference)
    }

    pub(crate) fn is_oversized(&self, body: &str) -> bool {
        cairn_common::delivery::framed_reminder_bytes(body) > self.inline_ceiling
    }

    pub(crate) fn reference(&self, body: &str, uri: &str) -> String {
        cairn_common::delivery::oversized_reminder_reference(body.len(), self.limit, uri)
    }

    pub(crate) fn spend(&mut self, body: &str) {
        self.available = self
            .available
            .saturating_sub(cairn_common::delivery::framed_reminder_bytes(body));
    }
}
