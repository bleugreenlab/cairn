use base64::Engine;
use cairn_common::read::{AnchoredText, ImageBlock, ReadSegment};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_image_shape::{not_shown_note, shape, Form, Limits, Region};
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::Semaphore;

// WHY: a note for each unseen image can outgrow the result it is meant to survive in, so past this
// many one summary names them all.
const SEPARATE_NOTES: usize = 4;
const SUMMARY_ADDRESS_BYTES: usize = 2_000;

// WHY: one image can decode to 160 MB and hold a core for about a second, and agents choose the
// images.
static WORKERS: Semaphore = Semaphore::const_new(2);

pub async fn off_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let permit = WORKERS.acquire().await.map_err(|error| error.to_string())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|error| error.to_string())
}

fn limits_for(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<Limits> {
    if !request.is_model_facing() {
        return None;
    }
    cairn_core::internal::backends::tool_result_image_limits_for_run(
        orch,
        request.run_id.as_deref(),
    )
}

struct Wanted {
    image: ImageBlock,
    cut: Option<Region>,
}

impl Wanted {
    // WHY: a cell names a part of an image by its address with `?region=`; the citation and the
    // notes need the stored image's own address.
    fn addressed(mut image: ImageBlock) -> Self {
        let cut = image.uri.as_deref().and_then(region_of);
        if let (Some(_), Some(uri)) = (cut, &mut image.uri) {
            uri.truncate(uri.find('?').unwrap_or(uri.len()));
        }
        Self { image, cut }
    }

    fn address(&self) -> Option<String> {
        let uri = self.image.uri.as_deref()?;
        Some(match self.cut {
            Some(cut) => region_address(uri, cut),
            None => uri.to_string(),
        })
    }
}

pub(crate) fn region_address(uri: &str, region: Region) -> String {
    format!("{uri}?region={region}")
}

struct Fitted {
    blocks: Vec<ImageBlock>,
    note: Option<String>,
}

impl Fitted {
    fn not_shown(reason: impl std::fmt::Display, address: Option<&str>) -> Self {
        Self {
            blocks: Vec::new(),
            note: Some(not_shown_note(reason, address)),
        }
    }
}

fn fit_all(limits: Limits, wanted: Vec<Wanted>) -> Vec<Fitted> {
    let engine = base64::engine::general_purpose::STANDARD;
    let count = wanted.len();
    let mut left = limits;
    wanted
        .into_iter()
        .enumerate()
        .map(|(index, wanted)| {
            let address = wanted.address();
            let Wanted { image, cut } = wanted;
            let bytes = match engine.decode(&image.data) {
                Ok(bytes) => bytes,
                Err(error) => return Fitted::not_shown(error, address.as_deref()),
            };
            let shaped = match shape(&bytes, &left.share(count - index)) {
                Ok(shaped) => shaped,
                Err(reason) => return Fitted::not_shown(reason, address.as_deref()),
            };
            left = left.after(&shaped);
            let note = shaped.note(image.uri.as_deref(), cut);
            if shaped.form == Form::Original {
                return Fitted {
                    blocks: vec![image],
                    note,
                };
            }
            // WHY: the first block alone carries the stored address, so the original is cited once.
            let blocks = shaped
                .pieces
                .into_iter()
                .enumerate()
                .map(|(index, piece)| ImageBlock {
                    mime_type: piece.image.media_type.to_string(),
                    data: engine.encode(&piece.image.bytes),
                    uri: image.uri.clone().filter(|_| index == 0),
                    at: image.at,
                })
                .collect();
            Fitted { blocks, note }
        })
        .collect()
}

async fn fit(limits: Limits, wanted: Vec<Wanted>) -> (Vec<Fitted>, Option<String>) {
    let addresses: Vec<Option<String>> = wanted.iter().map(Wanted::address).collect();
    let mut fitted = match off_thread(move || fit_all(limits, wanted)).await {
        Ok(fitted) => fitted,
        Err(error) => {
            log::error!("fitting images to a client's limits failed: {error}");
            addresses
                .iter()
                .map(|address| Fitted::not_shown("preparing it failed", address.as_deref()))
                .collect()
        }
    };
    let total = fitted.len();
    let mut unseen = Vec::new();
    for (one, address) in fitted.iter().zip(&addresses) {
        if one.blocks.is_empty() {
            unseen.push(address.as_deref());
        }
    }
    if unseen.len() <= SEPARATE_NOTES {
        return (fitted, None);
    }
    for one in fitted.iter_mut().filter(|one| one.blocks.is_empty()) {
        one.note = None;
    }
    (fitted, Some(unseen_summary(&unseen, total, limits.images)))
}

fn unseen_summary(unseen: &[Option<&str>], total: usize, at_once: usize) -> String {
    let mut numbered: BTreeMap<&str, BTreeSet<u32>> = BTreeMap::new();
    let mut others = BTreeSet::new();
    for address in unseen.iter().flatten() {
        match address
            .rsplit_once('/')
            .and_then(|(collection, number)| Some((collection, number.parse().ok()?)))
        {
            Some((collection, number)) => {
                numbered.entry(collection).or_default().insert(number);
            }
            None => {
                others.insert(*address);
            }
        }
    }
    let mut groups = Vec::new();
    let (mut room, mut unlisted) = (SUMMARY_ADDRESS_BYTES, 0);
    let mut fits = |entry: &str, count: usize| {
        let fits = entry.len() <= room;
        if fits {
            room -= entry.len();
        } else {
            unlisted += count;
        }
        fits
    };
    for (collection, numbers) in &numbered {
        let mut ranges: Vec<(u32, u32)> = Vec::new();
        for &number in numbers {
            match ranges.last_mut() {
                Some((_, last)) if *last + 1 == number => *last = number,
                _ => ranges.push((number, number)),
            }
        }
        let lead = format!("`{collection}/N` for N = ");
        if !fits(&lead, numbers.len()) {
            continue;
        }
        let listed: Vec<String> = ranges
            .into_iter()
            .filter_map(|(first, last)| {
                let range = if first == last {
                    first.to_string()
                } else {
                    format!("{first}-{last}")
                };
                fits(&format!("{range}, "), (last - first) as usize + 1).then_some(range)
            })
            .collect();
        if !listed.is_empty() {
            groups.push(format!("{lead}{}", listed.join(", ")));
        }
    }
    for address in others {
        if fits(address, 1) {
            groups.push(format!("`{address}`"));
        }
    }
    let mut summary = format!(
        "[{} of the {total} images in this result are not shown, because it has no room for them or \
         they could not be prepared. You have not seen them.",
        unseen.len()
    );
    if !groups.is_empty() {
        summary.push_str(&format!(
            " Read them at most {at_once} at a time: {}.",
            groups.join("; ")
        ));
    }
    if unlisted > 0 {
        summary.push_str(&format!(
            " {unlisted} more addresses do not fit here; repeat the call for fewer images at once \
             to see those."
        ));
    }
    let unstored = unseen.iter().filter(|address| address.is_none()).count();
    if unstored > 0 {
        summary.push_str(&format!(
            " {unstored} of them were not stored; repeat the call for fewer images at once to see \
             those."
        ));
    }
    summary.push(']');
    summary
}

pub(crate) fn region_of(target: &str) -> Option<Region> {
    cairn_common::query::split_target_query(target)
        .ok()?
        .params
        .iter()
        .rev()
        .find(|param| param.key == "region")?
        .value
        .parse()
        .ok()
}

pub(crate) async fn fit_segments(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    segments: &mut [ReadSegment],
) {
    if let Some(limits) = limits_for(orch, request) {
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
    let (fitted, mut summary) = fit(limits, wanted).await;
    let summarised = summary.is_some();
    let mut fitted = fitted.into_iter().zip(originals);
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
    match limits_for(orch, request) {
        Some(limits) => fit_result_within(limits, content, text_bytes).await,
        None => content,
    }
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
    let (fitted, summary) = fit(limits, wanted).await;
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
