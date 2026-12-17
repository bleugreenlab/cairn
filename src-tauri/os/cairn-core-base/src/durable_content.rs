//! Durable normalization of path-shaped image references.

pub mod images;

use crate::attachments;
use regex::Regex;
use serde_json::Value;
use std::{future::Future, pin::Pin, sync::OnceLock};

pub type ReadFuture<'a> = Pin<Box<dyn Future<Output = Option<Vec<u8>>> + Send + 'a>>;
pub type StoreFuture<'a> = Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>>;

pub trait DurableImageAuthority: Sync {
    fn read<'a>(&'a self, path: &'a str) -> ReadFuture<'a>;
    fn store<'a>(&'a self, bytes: Vec<u8>, file_name: String) -> StoreFuture<'a>;
}

fn candidate_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r#"(?i)(?:/|\.\.?/)?[^\s<>\"'()\[\]]+\.(?:png|jpe?g|gif|webp)"#).unwrap()
    })
}

pub async fn normalize_text_with(
    authority: &dyn DurableImageAuthority,
    input: &str,
) -> Result<String, String> {
    let mut output = String::with_capacity(input.len());
    let mut cursor = 0;
    for found in candidate_regex().find_iter(input) {
        output.push_str(&input[cursor..found.start()]);
        let path = found.as_str();
        if path.starts_with("http://")
            || path.starts_with("https://")
            || path.starts_with("cairn://")
        {
            output.push_str(path);
        } else if let Some(bytes) = authority.read(path).await {
            let file_name = attachments::sanitize_attachment_name(path);
            if attachments::measure_media_type(&bytes, &file_name).starts_with("image/") {
                if bytes.len() > attachments::MAX_ATTACHMENT_BYTES {
                    return Err(format!(
                        "Durable image exceeds the {} byte limit",
                        attachments::MAX_ATTACHMENT_BYTES
                    ));
                }
                let uri = authority.store(bytes, file_name).await?;
                output.push_str(&uri);
            } else {
                output.push_str(path);
            }
        } else {
            output.push_str(path);
        }
        cursor = found.end();
    }
    output.push_str(&input[cursor..]);
    Ok(output)
}

pub fn normalize_json_with<'a>(
    authority: &'a dyn DurableImageAuthority,
    value: &'a mut Value,
) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
    Box::pin(async move {
        match value {
            Value::String(text) => *text = normalize_text_with(authority, text).await?,
            Value::Array(values) => {
                for value in values {
                    normalize_json_with(authority, value).await?;
                }
            }
            Value::Object(values) => {
                for value in values.values_mut() {
                    normalize_json_with(authority, value).await?;
                }
            }
            _ => {}
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Fake {
        reads: std::collections::HashMap<String, Option<Vec<u8>>>,
        fail_store: bool,
        stored: Mutex<Vec<Vec<u8>>>,
    }
    impl DurableImageAuthority for Fake {
        fn read<'a>(&'a self, path: &'a str) -> ReadFuture<'a> {
            Box::pin(async move { self.reads.get(path).cloned().flatten() })
        }
        fn store<'a>(&'a self, bytes: Vec<u8>, _file_name: String) -> StoreFuture<'a> {
            Box::pin(async move {
                if self.fail_store {
                    Err("store failed".into())
                } else {
                    self.stored.lock().unwrap().push(bytes);
                    Ok("cairn://p/cairn/images/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into())
                }
            })
        }
    }
    fn png() -> Vec<u8> {
        b"\x89PNG\r\n\x1a\nimage".to_vec()
    }
    fn fake(entries: &[(&str, Option<Vec<u8>>)]) -> Fake {
        Fake {
            reads: entries
                .iter()
                .map(|(p, b)| (p.to_string(), b.clone()))
                .collect(),
            fail_store: false,
            stored: Mutex::new(Vec::new()),
        }
    }

    #[tokio::test]
    async fn preserves_non_promotable_and_remote_references_byte_for_byte() {
        let input = "missing.png reclaimed.jpg note.gif https://example.com/remote.webp";
        let authority = fake(&[
            ("missing.png", None),
            ("reclaimed.jpg", None),
            ("note.gif", Some(b"prose".to_vec())),
        ]);
        assert_eq!(normalize_text_with(&authority, input).await.unwrap(), input);
        assert!(authority.stored.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn promotes_supported_images_and_nested_json_strings() {
        let authority = fake(&[("plot.png", Some(png())), ("nested.webp", Some(png()))]);
        let mut value = serde_json::json!({"body":"![plot](plot.png)","nested":[{"path":"nested.webp"}],"number":3});
        normalize_json_with(&authority, &mut value).await.unwrap();
        assert!(value["body"]
            .as_str()
            .unwrap()
            .contains("cairn://p/cairn/images/"));
        assert!(value["nested"][0]["path"]
            .as_str()
            .unwrap()
            .starts_with("cairn://"));
        assert_eq!(authority.stored.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn store_failure_is_fail_closed_after_image_classification() {
        let authority = Fake {
            fail_store: true,
            ..fake(&[("plot.png", Some(png()))])
        };
        assert_eq!(
            normalize_text_with(&authority, "plot.png")
                .await
                .unwrap_err(),
            "store failed"
        );
    }

    #[tokio::test]
    async fn oversized_supported_image_is_fail_closed() {
        let mut bytes = png();
        bytes.resize(attachments::MAX_ATTACHMENT_BYTES + 1, 0);
        let authority = fake(&[("plot.png", Some(bytes))]);
        normalize_text_with(&authority, "plot.png")
            .await
            .unwrap_err();
    }
}
