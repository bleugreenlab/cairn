use super::*;
use serde::Deserialize;
fn validate(bytes: &[u8]) -> Result<(), StorageError> {
    use quick_xml::events::Event;
    let mut reader = quick_xml::Reader::from_reader(bytes);
    let mut depth = 0usize;
    let mut roots = 0usize;
    loop {
        match reader
            .read_event()
            .map_err(|_| StorageError::Protocol("malformed XML"))?
        {
            Event::Start(_) => {
                if depth == 0 {
                    roots += 1;
                }
                depth += 1;
                if depth > 128 {
                    return Err(StorageError::Protocol("XML nesting limit"));
                }
            }
            Event::Empty(_) => {
                if depth == 0 {
                    roots += 1;
                }
            }
            Event::End(_) => {
                depth = depth
                    .checked_sub(1)
                    .ok_or(StorageError::Protocol("malformed XML"))?;
            }
            Event::DocType(_) => return Err(StorageError::Protocol("XML document type")),
            Event::Text(t) if depth == 0 && !t.iter().all(u8::is_ascii_whitespace) => {
                return Err(StorageError::Protocol("trailing XML data"));
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if depth != 0 || roots != 1 {
        return Err(StorageError::Protocol("truncated XML"));
    }
    Ok(())
}
fn parse<T: serde::de::DeserializeOwned>(bytes: &[u8], root: &[u8]) -> Result<T, StorageError> {
    validate(bytes)?;
    let mut reader = quick_xml::Reader::from_reader(bytes);
    loop {
        match reader
            .read_event()
            .map_err(|_| StorageError::Protocol("XML root"))?
        {
            quick_xml::events::Event::Start(e) | quick_xml::events::Event::Empty(e) => {
                if e.local_name().as_ref() != root {
                    return Err(StorageError::Protocol("XML root"));
                }
                break;
            }
            quick_xml::events::Event::Eof => return Err(StorageError::Protocol("XML root")),
            _ => {}
        }
    }
    let text = std::str::from_utf8(bytes).map_err(|_| StorageError::Protocol("XML encoding"))?;
    quick_xml::de::from_str(text).map_err(|_| StorageError::Protocol("malformed XML"))
}
#[derive(Deserialize)]
struct ErrorBody {
    #[serde(rename = "Code")]
    code: String,
}
pub(super) fn error_code(bytes: &[u8]) -> Option<String> {
    parse::<ErrorBody>(bytes, b"Error").ok().map(|e| e.code)
}
#[derive(Deserialize)]
struct Created {
    #[serde(rename = "UploadId")]
    id: String,
}
pub(super) fn upload_id(bytes: &[u8]) -> Result<String, StorageError> {
    let id = parse::<Created>(bytes, b"InitiateMultipartUploadResult")?.id;
    if id.is_empty() || id.len() > 4096 || id.chars().any(char::is_control) {
        return Err(StorageError::Protocol("upload ID"));
    }
    Ok(id)
}
pub(super) fn complete(bytes: &[u8]) -> Result<(), StorageError> {
    #[derive(Deserialize)]
    struct Completed {
        #[serde(rename = "ETag")]
        _etag: String,
    }
    if error_code(bytes).is_some() {
        return Err(StorageError::Protocol("multipart completion error"));
    }
    parse::<Completed>(bytes, b"CompleteMultipartUploadResult").map(|_| ())
}
// WHY: S3 can answer a copy with 200 and an `<Error>` body.
pub(super) fn copied(bytes: &[u8], root: &[u8]) -> Result<String, StorageError> {
    #[derive(Deserialize)]
    struct Copied {
        #[serde(rename = "ETag")]
        etag: String,
    }
    if error_code(bytes).is_some() {
        return Err(StorageError::Protocol("copy error"));
    }
    let etag = parse::<Copied>(bytes, root)?.etag;
    if etag.is_empty() || etag.len() > 1024 || etag.chars().any(char::is_control) {
        return Err(StorageError::Protocol("copy ETag"));
    }
    Ok(etag)
}
pub(super) fn escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
pub(super) fn list(bytes: &[u8]) -> Result<ListPage, StorageError> {
    #[derive(Deserialize)]
    struct Listing {
        #[serde(rename = "IsTruncated")]
        truncated: bool,
        #[serde(rename = "NextContinuationToken")]
        token: Option<String>,
        #[serde(rename = "Contents", default)]
        entries: Vec<Entry>,
    }
    #[derive(Deserialize)]
    struct Entry {
        #[serde(rename = "Key")]
        key: String,
        #[serde(rename = "Size")]
        size: u64,
        #[serde(rename = "ETag")]
        etag: Option<String>,
        #[serde(rename = "LastModified")]
        last_modified: Option<String>,
    }
    let list: Listing = parse(bytes, b"ListBucketResult")?;
    if list.truncated && list.token.as_ref().is_none_or(String::is_empty) {
        return Err(StorageError::Protocol("missing continuation token"));
    }
    Ok(ListPage {
        entries: list
            .entries
            .into_iter()
            .map(|e| ListEntry {
                key: e.key,
                meta: BlobMeta {
                    length: e.size,
                    etag: e.etag,
                    metadata: BTreeMap::new(),
                },
                last_modified: e
                    .last_modified
                    .as_deref()
                    .and_then(|text| chrono::DateTime::parse_from_rfc3339(text).ok())
                    .map(|time| time.with_timezone(&chrono::Utc)),
            })
            .collect(),
        next_token: if list.truncated {
            list.token
                .map(ContinuationToken::new)
                .transpose()
                .map_err(|_| StorageError::Protocol("invalid continuation token"))?
        } else {
            None
        },
    })
}

pub(super) fn list_parts(bytes: &[u8]) -> Result<(Vec<UploadedPart>, Option<u32>), StorageError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Listing {
        is_truncated: bool,
        next_part_number_marker: Option<u32>,
        #[serde(rename = "Part", default)]
        parts: Vec<UploadedPart>,
    }

    let listing: Listing = parse(bytes, b"ListPartsResult")?;
    let next = if listing.is_truncated {
        Some(
            listing
                .next_part_number_marker
                .ok_or(StorageError::Protocol("missing part marker"))?,
        )
    } else {
        None
    };
    Ok((listing.parts, next))
}
