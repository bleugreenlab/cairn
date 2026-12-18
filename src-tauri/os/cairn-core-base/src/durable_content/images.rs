use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use base64::Engine;
use cairn_common::read::{AnchoredText, ImageBlock, ReadSegment};

use crate::db::DbState;
use crate::storage::LocalDb;
use cairn_common::protocol::CallbackRequest;

type StoreFuture<'a> = Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>>;

trait ImageStore: Sync {
    fn store<'a>(&'a self, bytes: Vec<u8>) -> StoreFuture<'a>;
}

struct ProjectStore {
    db: Arc<LocalDb>,
    scope: crate::attachments::AttachmentScope,
}

impl ImageStore for ProjectStore {
    fn store<'a>(&'a self, bytes: Vec<u8>) -> StoreFuture<'a> {
        Box::pin(async move {
            crate::attachments::store_attachment_bytes(
                &self.db,
                &self.scope,
                bytes,
                "image",
                None,
                &crate::attachments::AttachmentProvenance::default(),
            )
            .await
            .map(|stored| stored.uri)
            .map_err(|error| error.to_string())
        })
    }
}

fn has_promotable_images(images: &[ImageBlock]) -> bool {
    images
        .iter()
        .any(|image| image.uri.is_none() && !image.data.is_empty())
}

pub async fn promote_read_images(
    dbs: &DbState,
    request: &CallbackRequest,
    segments: &mut [ReadSegment],
) {
    for segment in segments {
        let mut body = AnchoredText::new(
            std::mem::take(&mut segment.body),
            std::mem::take(&mut segment.images),
        );
        store_images(dbs, request, &mut body).await;
        (segment.body, segment.images) = body.into_parts();
    }
}

pub async fn promote_images(dbs: &DbState, request: &CallbackRequest, body: &mut AnchoredText) {
    store_images(dbs, request, body).await;
    cite_stored_images(body);
}

async fn store_images(dbs: &DbState, request: &CallbackRequest, body: &mut AnchoredText) {
    if has_promotable_images(body.images()) {
        match crate::run_context::lookup_run_routed(dbs, request).await {
            Ok((run, db)) => {
                promote_with(
                    &ProjectStore {
                        db,
                        scope: crate::attachments::AttachmentScope::new(
                            run.project_id,
                            run.project_key,
                        )
                        .in_issue(run.issue_number),
                    },
                    body,
                )
                .await;
            }
            Err(error) => {
                log::debug!("images were not promoted (no routed run): {error}");
            }
        }
    }
}

pub fn cite_stored_images(body: &mut AnchoredText) {
    for index in 0..body.images().len() {
        let image = &body.images()[index];
        let Some(uri) = image.uri.as_deref() else {
            continue;
        };
        let citation = format!("![image]({uri})");
        if body.text().contains(&citation) {
            continue;
        }
        match image.at {
            Some(at) => {
                let text = body.text().as_bytes();
                let opens_line = at == 0 || text[at - 1] == b'\n';
                let closes_line = at == text.len() || text[at] == b'\n';
                let line = format!(
                    "{}{citation}{}",
                    if opens_line { "" } else { "\n" },
                    if closes_line { "" } else { "\n" },
                );
                body.insert_before_image(index, &line);
            }
            None => {
                if !body.is_empty() {
                    body.push_str("\n");
                }
                body.push_str(&citation);
            }
        }
    }
}

async fn promote_with(store: &dyn ImageStore, body: &mut AnchoredText) {
    let mut notes: Vec<String> = Vec::new();
    for image in body.images_mut() {
        if image.uri.is_some() || image.data.is_empty() {
            continue;
        }
        let bytes = match base64::engine::general_purpose::STANDARD.decode(&image.data) {
            Ok(bytes) => bytes,
            Err(error) => {
                notes.push(format!("[image not stored: malformed base64: {error}]"));
                continue;
            }
        };
        match store.store(bytes).await {
            Ok(uri) => image.uri = Some(uri),
            Err(error) => notes.push(format!("[image not stored: {error}]")),
        }
    }
    if !notes.is_empty() {
        log::warn!("image promotion failed: {}", notes.join(" "));
        for note in notes {
            if !body.is_empty() {
                body.push_str("\n");
            }
            body.push_str(&note);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::read::{ImageBlock, NaturalUnit, SegmentKind, SegmentMeta};
    use std::sync::Mutex;

    const STORED: &str = "cairn://p/cairn/3242/images/1";

    struct Fake {
        failure: Option<String>,
        stored: Mutex<Vec<Vec<u8>>>,
    }

    impl Fake {
        fn ok() -> Self {
            Self {
                failure: None,
                stored: Mutex::new(Vec::new()),
            }
        }
        fn failing(message: &str) -> Self {
            Self {
                failure: Some(message.to_string()),
                stored: Mutex::new(Vec::new()),
            }
        }
    }

    impl ImageStore for Fake {
        fn store<'a>(&'a self, bytes: Vec<u8>) -> StoreFuture<'a> {
            Box::pin(async move {
                match &self.failure {
                    Some(message) => Err(message.clone()),
                    None => {
                        self.stored.lock().unwrap().push(bytes);
                        Ok(STORED.to_string())
                    }
                }
            })
        }
    }

    fn image_segment(target: &str, data: &str) -> ReadSegment {
        let mut segment = ReadSegment::text(
            String::new(),
            SegmentMeta::new(
                target,
                SegmentKind::Image,
                NaturalUnit::Line,
                cairn_common::read::BodyFormat::Image,
            ),
        );
        segment.images.push(ImageBlock::inline("image/png", data));
        segment
    }

    fn png_base64() -> String {
        base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nfixture")
    }

    async fn promote_segment(store: &Fake, segment: &mut ReadSegment) {
        let mut body = AnchoredText::new(
            std::mem::take(&mut segment.body),
            std::mem::take(&mut segment.images),
        );
        promote_with(store, &mut body).await;
        (segment.body, segment.images) = body.into_parts();
    }

    #[tokio::test]
    async fn promotes_each_block_and_leaves_the_body_alone() {
        let store = Fake::ok();
        let mut segments = [image_segment("file:plot.png", &png_base64())];
        promote_segment(&store, &mut segments[0]).await;

        assert_eq!(segments[0].images[0].uri.as_deref(), Some(STORED));
        assert!(segments[0].body.is_empty());
    }

    #[tokio::test]
    async fn an_already_promoted_block_is_not_stored_twice() {
        let mut segments = [image_segment("file:plot.png", &png_base64())];
        segments[0].images[0].uri = Some(STORED.to_string());

        let store = Fake::ok();
        promote_segment(&store, &mut segments[0]).await;
        assert!(store.stored.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_storage_refusal_is_reported_in_the_body_not_swallowed() {
        let store = Fake::failing("image exceeds the 5 MiB limit (6000000 bytes)");
        let mut segments = [image_segment("file:huge.png", &png_base64())];
        promote_segment(&store, &mut segments[0]).await;

        assert!(segments[0].images[0].uri.is_none());
        assert_eq!(
            segments[0].body,
            "[image not stored: image exceeds the 5 MiB limit (6000000 bytes)]"
        );
    }

    #[tokio::test]
    async fn a_refusal_note_appends_after_an_existing_body() {
        let store = Fake::failing("unsupported image format");
        let mut segments = [image_segment("cairn:~/browser?screenshot", &png_base64())];
        segments[0].body = "Browser: https://example.com".to_string();
        promote_segment(&store, &mut segments[0]).await;

        assert_eq!(
            segments[0].body,
            "Browser: https://example.com\n[image not stored: unsupported image format]"
        );
    }

    #[tokio::test]
    async fn a_run_outcome_image_is_promoted_and_cited_in_its_body() {
        let store = Fake::ok();
        let mut body = AnchoredText::new(
            "Axon captured the desktop",
            vec![ImageBlock::inline("image/png", png_base64())],
        );

        promote_with(&store, &mut body).await;
        cite_stored_images(&mut body);

        assert_eq!(body.images()[0].uri.as_deref(), Some(STORED));
        assert_eq!(
            body.text(),
            format!("Axon captured the desktop\n![image]({STORED})")
        );
        assert_eq!(body.images()[0].at, None);
    }

    fn stored_at(at: usize) -> ImageBlock {
        ImageBlock::stored("image/png", "b64", STORED).placed_at(at)
    }

    fn text_before_the_image(body: &AnchoredText) -> String {
        let blocks = body.blocks();
        let image = blocks
            .iter()
            .position(|block| matches!(block, cairn_common::read::OrderedBlock::Image(_)))
            .expect("an image block");
        match blocks[..image].last() {
            Some(cairn_common::read::OrderedBlock::Text(text)) => text.to_string(),
            other => panic!("expected text before the image, got {other:?}"),
        }
    }

    #[test]
    fn an_anchored_image_is_cited_in_place_immediately_before_it() {
        let mut first = AnchoredText::new("its description", vec![stored_at(0)]);
        cite_stored_images(&mut first);
        assert_eq!(first.text(), format!("![image]({STORED})\nits description"));
        assert_eq!(text_before_the_image(&first), format!("![image]({STORED})"));

        let mut between = AnchoredText::new("before\nafter", vec![stored_at(7)]);
        cite_stored_images(&mut between);
        assert_eq!(between.text(), format!("before\n![image]({STORED})\nafter"));
        assert!(text_before_the_image(&between).ends_with(&format!("![image]({STORED})")));
        let at = between.images()[0].at.unwrap();
        assert!(between.text()[at..].starts_with("after"));

        let mut inline = AnchoredText::new("ab", vec![stored_at(1)]);
        cite_stored_images(&mut inline);
        assert_eq!(inline.text(), format!("a\n![image]({STORED})\nb"));
    }

    #[test]
    fn an_existing_citation_is_not_duplicated() {
        let cited = format!("![image]({STORED})\nits description");
        let mut body = AnchoredText::new(cited.clone(), vec![stored_at(0)]);
        cite_stored_images(&mut body);
        assert_eq!(body.text(), cited);
    }
}
