use cairn_common::read::{AnchoredText, ImageBlock, ReadSegment};
use cairn_core::internal::callback::final_delivery::{spend_tool_images, tool_image_room};
use cairn_core::internal::callback::image_fit::{fit, Wanted};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_image_shape::Limits;

pub use cairn_core::internal::callback::image_fit::off_thread;
pub(crate) use cairn_core::internal::callback::image_fit::{region_address, region_of};

pub(crate) async fn fit_segments(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    segments: &mut [ReadSegment],
) {
    if segments.iter().all(|segment| segment.images.is_empty()) {
        return;
    }
    if let Some(limits) = tool_image_room(orch, request).await {
        fit_segments_within(limits, segments).await;
    }
}

async fn fit_segments_within(limits: Limits, segments: &mut [ReadSegment]) {
    let mut wanted = Vec::new();
    let mut counts = Vec::with_capacity(segments.len());
    for segment in segments.iter_mut() {
        let cut = region_of(&segment.meta.uri);
        counts.push(segment.images.len());
        wanted.extend(
            std::mem::take(&mut segment.images)
                .into_iter()
                .map(|image| Wanted { image, cut }),
        );
    }
    if wanted.is_empty() {
        return;
    }
    let originals: Vec<Option<String>> = wanted
        .iter()
        .map(|wanted| wanted.image.uri.clone())
        .collect();
    let fitted = fit(limits, wanted).await;
    spend_tool_images(fitted.sent_bytes, fitted.sent_images).await;
    let mut summary = fitted.summary;
    let summarised = summary.is_some();
    let mut fitted = fitted.each.into_iter().zip(originals);
    for (segment, count) in segments.iter_mut().zip(counts) {
        for (one, original) in fitted.by_ref().take(count) {
            segment.meta.notes.extend(one.note);
            if one.blocks.is_empty() {
                segment.meta.notes.extend(summary.take());
                // WHY: the operator's chat renders the citation, whatever the model was shown. Many
                // of them would crowd out the text, and each section's heading names its image.
                if let Some(uri) = original.filter(|_| !summarised) {
                    if !segment.body.is_empty() {
                        segment.body.push('\n');
                    }
                    segment.body.push_str(&format!("![image]({uri})"));
                }
            }
            segment.images.extend(one.blocks);
        }
    }
}

pub(crate) async fn fit_result(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    content: String,
    text_bytes: usize,
) -> String {
    if !carries_images(&content) {
        return content;
    }
    match tool_image_room(orch, request).await {
        Some(limits) => fit_result_within(limits, content, text_bytes).await,
        None => content,
    }
}

fn carries_images(content: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct Carried {
        #[serde(default)]
        images: Vec<serde::de::IgnoredAny>,
    }
    serde_json::from_str::<Carried>(content).is_ok_and(|carried| !carried.images.is_empty())
}

async fn fit_result_within(limits: Limits, content: String, text_bytes: usize) -> String {
    macro_rules! fit_envelope {
        ($envelope:ty) => {
            if let Ok(mut envelope) = serde_json::from_str::<$envelope>(&content) {
                if envelope.images.is_empty() {
                    return content;
                }
                (envelope.text, envelope.images) =
                    fit_anchored(limits, envelope.text, envelope.images, text_bytes).await;
                return serde_json::to_string(&envelope).unwrap_or(envelope.text);
            }
        };
    }
    fit_envelope!(cairn_common::js_call::CellEnvelope);
    fit_envelope!(cairn_common::read::RunBatchEnvelope);
    content
}

async fn fit_anchored(
    limits: Limits,
    text: String,
    images: Vec<ImageBlock>,
    text_bytes: usize,
) -> (String, Vec<ImageBlock>) {
    let wanted = images.iter().cloned().map(Wanted::addressed).collect();
    let fitted = fit(limits, wanted).await;
    spend_tool_images(fitted.sent_bytes, fitted.sent_images).await;
    let summary = fitted.summary;
    let fitted = fitted.each;
    let summary = summary.map_or(String::new(), |summary| format!("\n{summary}"));
    let mut body = AnchoredText::new(text, images);
    let notes: Vec<Option<String>> = fitted
        .iter()
        .map(|one| one.note.as_ref().map(|note| format!("\n{note}\n")))
        .collect();
    let noted = summary.len() + notes.iter().flatten().map(String::len).sum::<usize>();
    if noted > 0 {
        // WHY: a result over its limit is cut in the middle afterwards, which could drop the one
        // line saying an image was not shown. The text makes room for the notes first.
        let blocks: usize = fitted.iter().map(|one| one.blocks.len()).sum();
        body.elide_tail_biased(text_bytes.saturating_sub(noted + blocks));
    }
    for (index, note) in notes.iter().enumerate() {
        if let Some(note) = note {
            body.insert_before_image(index, note);
        }
    }
    body.push_str(&summary);
    let (text, images) = body.into_parts();
    let images = images
        .into_iter()
        .zip(fitted)
        .flat_map(|(image, one)| {
            one.blocks.into_iter().map(move |block| ImageBlock {
                at: image.at,
                ..block
            })
        })
        .collect();
    (text, images)
}

#[cfg(test)]
mod tests;
