use super::*;
use cairn_common::read::{
    BodyFormat, NaturalUnit, OrderedBlock, RunBatchEnvelope, SegmentKind, SegmentMeta,
};

const ADDRESS: &str = "cairn://p/x/1/images/4";

const ONE: Limits = Limits {
    image_bytes: 20_000,
    result_bytes: 20_000,
    images: 1,
};

fn noise(width: u32, height: u32) -> Vec<u8> {
    let mut state = 9u32;
    let mut bytes = Vec::new();
    let mut encoder = png::Encoder::new(&mut bytes, width, height);
    encoder.set_color(png::ColorType::Rgb);
    encoder.set_depth(png::BitDepth::Eight);
    let pixels: Vec<u8> = (0..width * height * 3)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect();
    let mut writer = encoder.write_header().unwrap();
    writer.write_image_data(&pixels).unwrap();
    writer.finish().unwrap();
    bytes
}

fn block(bytes: &[u8]) -> ImageBlock {
    let data = base64::engine::general_purpose::STANDARD.encode(bytes);
    ImageBlock::stored("image/png", data, ADDRESS)
}

fn segment(target: &str, bytes: &[u8]) -> ReadSegment {
    let mut segment = ReadSegment::text(
        "",
        SegmentMeta::new(
            target,
            SegmentKind::Resource,
            NaturalUnit::Line,
            BodyFormat::Image,
        ),
    );
    segment.images.push(block(bytes));
    segment
}

fn size_of(block: &ImageBlock) -> usize {
    base64::engine::general_purpose::STANDARD
        .decode(&block.data)
        .unwrap()
        .len()
}

#[tokio::test]
async fn an_image_within_the_limits_is_untouched() {
    let mut segments = [segment(ADDRESS, &noise(40, 40))];
    let before = segments.clone();
    fit_segments_within(ONE, &mut segments).await;
    assert_eq!(segments, before);
}

#[tokio::test]
async fn a_large_image_shrinks_and_its_original_stays_cited() {
    let mut segments = [segment(ADDRESS, &noise(400, 300))];
    fit_segments_within(ONE, &mut segments).await;
    let [shown] = &segments[0].images[..] else {
        panic!("{:?}", segments[0].images.len());
    };
    assert!(size_of(shown) <= ONE.image_bytes);
    assert_eq!(shown.uri.as_deref(), Some(ADDRESS));
    let note = &segments[0].meta.notes[0];
    assert!(note.contains("400×300") && note.contains(&format!("{ADDRESS}?region=")));
}

#[tokio::test]
async fn a_region_over_the_limit_asks_for_a_smaller_part() {
    let target = format!("{ADDRESS}?region=100,50,400,300");
    let mut segments = [segment(&target, &noise(400, 300))];
    fit_segments_within(ONE, &mut segments).await;
    assert_eq!(segments[0].images.len(), 1);
    let note = &segments[0].meta.notes[0];
    assert!(note.contains("read a smaller part"), "{note}");
}

#[tokio::test]
async fn an_image_crowded_out_or_unreadable_leaves_a_note_and_its_citation() {
    let mut segments = [
        segment(ADDRESS, &noise(400, 300)),
        segment("cairn://p/x/1/images/5", &noise(400, 300)),
        segment("file:drawing.svg", b"<svg/>"),
    ];
    fit_segments_within(ONE, &mut segments).await;
    assert_eq!(segments[0].images.len(), 1);
    for (index, reason) in [(1, "in a call of its own"), (2, "not a PNG, JPEG")] {
        let segment = &segments[index];
        assert!(segment.images.is_empty());
        let note = &segment.meta.notes[0];
        assert!(note.contains("You have not seen this image"), "{note}");
        assert!(note.contains(reason), "{note}");
        assert_eq!(segment.body, format!("![image]({ADDRESS})"));
    }
}

#[tokio::test]
async fn a_run_results_note_sits_directly_before_the_image_it_describes() {
    let text = format!("captured\n![image]({ADDRESS})\nafterwards");
    let at = text.find("\nafterwards").unwrap();
    let mut envelope = RunBatchEnvelope::text(text);
    envelope.images = vec![block(&noise(400, 300)).placed_at(at)];
    let content = serde_json::to_string(&envelope).unwrap();
    let tiled = Limits {
        image_bytes: 30_000,
        result_bytes: 900_000,
        images: 12,
    };
    let fitted: RunBatchEnvelope =
        serde_json::from_str(&fit_result_within(tiled, content, 10_000).await).unwrap();
    assert!(fitted.images.len() > 1);
    let placed = AnchoredText::new(fitted.text, fitted.images);
    let blocks = placed.blocks();
    let OrderedBlock::Text(before) = blocks[0] else {
        panic!("text comes first");
    };
    assert!(before.contains("is shown as"), "{before}");
    let images = placed.images().len();
    assert!(blocks[1..=images]
        .iter()
        .all(|block| matches!(block, OrderedBlock::Image(_))));
    let OrderedBlock::Text(after) = blocks[images + 1] else {
        panic!("text follows");
    };
    assert!(after.contains("afterwards"));
}

#[tokio::test]
async fn a_result_without_images_is_returned_as_it_came() {
    let content = serde_json::to_string(&RunBatchEnvelope::text("plain".to_string())).unwrap();
    assert_eq!(fit_result_within(ONE, content.clone(), 1).await, content);
    assert_eq!(
        fit_result_within(ONE, "not json".to_string(), 1).await,
        "not json"
    );
}

#[tokio::test]
async fn a_run_with_more_images_than_notes_can_fit_says_how_many_were_unseen_and_where_they_are() {
    const TEXT_BYTES: usize = 10_000;
    let mut text = String::new();
    let mut images = Vec::new();
    for number in (1..=80).chain([200, 202]) {
        let address = format!("cairn://p/x/1/images/{number}");
        text.push_str(&format!("![image]({address})\nitem {number} finished\n"));
        let data = base64::engine::general_purpose::STANDARD.encode(noise(40, 40));
        images.push(ImageBlock::stored("image/png", data, address).placed_at(text.len()));
    }
    let mut envelope = RunBatchEnvelope::text(text);
    envelope.images = images;
    let limits = Limits {
        images: 8,
        result_bytes: 160_000,
        ..ONE
    };
    let content = serde_json::to_string(&envelope).unwrap();
    let fitted: RunBatchEnvelope =
        serde_json::from_str(&fit_result_within(limits, content, TEXT_BYTES).await).unwrap();
    assert_eq!(fitted.images.len(), 8);
    let bytes = cairn_common::delivery::delivered_text_bytes(&fitted.text, &fitted.images);
    assert!(bytes <= TEXT_BYTES, "{bytes}");
    for part in [
        "74 of the 82 images in this result are not shown",
        "You have not seen them",
        "at most 8 at a time: `cairn://p/x/1/images/N` for N = 9-80, 200, 202.",
    ] {
        assert!(fitted.text.contains(part), "{part}: {}", fitted.text);
    }
}

#[test]
fn a_summary_stays_bounded_and_counts_what_it_could_not_list() {
    let addresses: Vec<String> = (0..4_000)
        .map(|number| format!("cairn://p/x/1/images/{}", number * 2))
        .collect();
    let mut unseen: Vec<Option<&str>> = addresses.iter().map(|one| Some(one.as_str())).collect();
    unseen.push(None);
    let summary = unseen_summary(&unseen, 4_009, 8);
    assert!(
        summary.len() < SUMMARY_ADDRESS_BYTES + 600,
        "{}",
        summary.len()
    );
    let listed = summary
        .split_once("N = ")
        .and_then(|(_, rest)| rest.split_once('.'))
        .map(|(numbers, _)| numbers.split(", ").count())
        .unwrap();
    assert!(
        summary.contains(&format!("{} more addresses do not fit", 4_000 - listed)),
        "{summary}"
    );
    assert!(summary.contains("1 of them were not stored"), "{summary}");
}

#[tokio::test]
async fn a_cells_region_keeps_its_place_in_the_stored_image() {
    let mut envelope = RunBatchEnvelope::text("part".to_string());
    let mut part = block(&noise(400, 300));
    part.uri = Some(format!("{ADDRESS}?region=1000,500,400,300"));
    envelope.images = vec![part];
    let content = serde_json::to_string(&envelope).unwrap();
    let tiled = Limits {
        image_bytes: 30_000,
        result_bytes: 900_000,
        images: 12,
    };
    let fitted: RunBatchEnvelope =
        serde_json::from_str(&fit_result_within(tiled, content, 10_000).await).unwrap();
    assert_eq!(fitted.images[0].uri.as_deref(), Some(ADDRESS));
    assert!(fitted.text.contains("2: 1000,500,"), "{}", fitted.text);
}

#[tokio::test]
async fn a_long_run_result_makes_room_for_the_note_about_an_unseen_image() {
    const TEXT_BYTES: usize = 2_000;
    let lines = "a line of build output\n".repeat(TEXT_BYTES / 23);
    let text = format!("{lines}![image]({ADDRESS})\n{lines}");
    let at = lines.len() + ADDRESS.len() + "![image]()".len();
    let mut envelope = RunBatchEnvelope::text(text);
    envelope.images = vec![block(b"<svg/>").placed_at(at)];
    let content = serde_json::to_string(&envelope).unwrap();
    let fitted: RunBatchEnvelope =
        serde_json::from_str(&fit_result_within(ONE, content, TEXT_BYTES).await).unwrap();
    assert!(fitted.images.is_empty());
    assert!(fitted.text.len() <= TEXT_BYTES, "{}", fitted.text.len());
    assert!(
        fitted.text.contains("You have not seen this image") && fitted.text.contains(ADDRESS),
        "{}",
        fitted.text
    );
}
