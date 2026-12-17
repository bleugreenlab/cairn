use super::{CODEC_NONE, CODEC_ZSTD_V1};

pub const ARCHIVED_SYSTEM_PROMPT: &str = "system_prompt";
pub const ARCHIVED_SYSTEM_INIT: &str = "system_init";

pub const INIT_TOOLS_TAG: &str = "raw.tools";

// WHY: serialized JSON escapes control characters, so a raw NUL never appears in it and a
// placeholder cannot collide with skeleton content.
pub fn init_placeholder(tag: &str) -> String {
    format!("\0{tag}\0")
}

const MODE_FULL: &str = "full";
const MODE_ZSTD: &str = "zstd";
const MODE_GITCOORD: &str = "gitcoord";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArchivedShape {
    Full {
        data: String,
    },
    Zstd {
        data: String,
        blob: Vec<u8>,
    },
    GitcoordRead {
        commit: String,
        render_sha: String,
        data: String,
    },
    GitcoordWrite {
        commit: String,
        data: String,
        blob: Vec<u8>,
    },
    HybridRead {
        commit: String,
        render_sha: String,
        data: String,
        blob: Vec<u8>,
    },
    Blobbed {
        render_sha: String,
        data: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EventColumns {
    pub storage_mode: Option<String>,
    pub content_commit: Option<String>,
    pub content_render_sha: Option<String>,
    pub data: String,
    pub data_blob: Option<Vec<u8>>,
    pub codec: Option<String>,
}

impl ArchivedShape {
    pub fn encode(&self) -> EventColumns {
        match self {
            ArchivedShape::Full { data } => EventColumns {
                storage_mode: Some(MODE_FULL.to_string()),
                content_commit: None,
                content_render_sha: None,
                data: data.clone(),
                data_blob: None,
                codec: None,
            },
            ArchivedShape::Zstd { data, blob } => EventColumns {
                storage_mode: Some(MODE_ZSTD.to_string()),
                content_commit: None,
                content_render_sha: None,
                data: data.clone(),
                data_blob: Some(blob.clone()),
                codec: Some(CODEC_ZSTD_V1.to_string()),
            },
            ArchivedShape::GitcoordRead {
                commit,
                render_sha,
                data,
            } => EventColumns {
                storage_mode: Some(MODE_GITCOORD.to_string()),
                content_commit: Some(commit.clone()),
                content_render_sha: Some(render_sha.clone()),
                data: data.clone(),
                data_blob: None,
                codec: Some(CODEC_NONE.to_string()),
            },
            ArchivedShape::GitcoordWrite { commit, data, blob } => EventColumns {
                storage_mode: Some(MODE_GITCOORD.to_string()),
                content_commit: Some(commit.clone()),
                content_render_sha: None,
                data: data.clone(),
                data_blob: Some(blob.clone()),
                codec: Some(CODEC_ZSTD_V1.to_string()),
            },
            ArchivedShape::HybridRead {
                commit,
                render_sha,
                data,
                blob,
            } => EventColumns {
                storage_mode: Some(MODE_GITCOORD.to_string()),
                content_commit: Some(commit.clone()),
                content_render_sha: Some(render_sha.clone()),
                data: data.clone(),
                data_blob: Some(blob.clone()),
                codec: Some(CODEC_ZSTD_V1.to_string()),
            },
            ArchivedShape::Blobbed { render_sha, data } => EventColumns {
                storage_mode: Some(MODE_GITCOORD.to_string()),
                content_commit: None,
                content_render_sha: Some(render_sha.clone()),
                data: data.clone(),
                data_blob: None,
                codec: Some(CODEC_NONE.to_string()),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError(String);

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub(crate) fn decode(cols: &EventColumns) -> Result<ArchivedShape, DecodeError> {
    match (cols.data_blob.is_some(), cols.codec.as_deref()) {
        (true, Some(CODEC_ZSTD_V1)) => {}
        (true, other) => {
            return Err(DecodeError(format!(
                "compressed row has codec {other:?}, expected {CODEC_ZSTD_V1}"
            )))
        }
        (false, None | Some(CODEC_NONE)) => {}
        (false, Some(other)) => {
            return Err(DecodeError(format!("uncompressed row has codec {other:?}")))
        }
    }

    let mode = cols.storage_mode.as_deref().unwrap_or(MODE_FULL);
    match mode {
        MODE_FULL => {
            if cols.content_commit.is_some() {
                return Err(DecodeError("full row carries a content_commit".to_string()));
            }
            if cols.data_blob.is_some() {
                return Err(DecodeError("full row carries a data_blob".to_string()));
            }
            Ok(ArchivedShape::Full {
                data: cols.data.clone(),
            })
        }
        MODE_ZSTD => {
            if cols.content_commit.is_some() {
                return Err(DecodeError("zstd row carries a content_commit".to_string()));
            }
            let blob = cols
                .data_blob
                .clone()
                .ok_or_else(|| DecodeError("zstd row has no data_blob".to_string()))?;
            Ok(ArchivedShape::Zstd {
                data: cols.data.clone(),
                blob,
            })
        }
        MODE_GITCOORD => {
            let Some(commit) = cols.content_commit.clone() else {
                return Ok(ArchivedShape::Blobbed {
                    render_sha: cols.content_render_sha.clone().unwrap_or_default(),
                    data: cols.data.clone(),
                });
            };
            match cols.data_blob.clone() {
                Some(blob) => match cols.content_render_sha.clone() {
                    Some(render_sha) => Ok(ArchivedShape::HybridRead {
                        commit,
                        render_sha,
                        data: cols.data.clone(),
                        blob,
                    }),
                    None => Ok(ArchivedShape::GitcoordWrite {
                        commit,
                        data: cols.data.clone(),
                        blob,
                    }),
                },
                None => Ok(ArchivedShape::GitcoordRead {
                    commit,
                    render_sha: cols.content_render_sha.clone().unwrap_or_default(),
                    data: cols.data.clone(),
                }),
            }
        }
        other => Err(DecodeError(format!("unknown storage_mode: {other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::compress;
    use crate::storage::event_fixture as fx;

    #[test]
    fn every_shape_round_trips() {
        let shapes = vec![
            ArchivedShape::Full {
                data: fx::assistant_text("thinking out loud"),
            },
            ArchivedShape::Zstd {
                data: "{\"archived\":\"zstd\"}".to_string(),
                blob: compress(fx::user_text("zephyr needle").as_bytes()).unwrap(),
            },
            ArchivedShape::GitcoordRead {
                commit: "a".repeat(40),
                render_sha: "b".repeat(64),
                data: fx::read_stub("r1", &["file:a.txt"]),
            },
            ArchivedShape::GitcoordWrite {
                commit: "c".repeat(40),
                data: "{\"archived\":\"gitcoord_write\"}".to_string(),
                blob: compress(fx::assistant_write_remainder("w1").as_bytes()).unwrap(),
            },
            ArchivedShape::HybridRead {
                commit: "f".repeat(40),
                render_sha: "a".repeat(64),
                data: fx::hybrid_read_stub("h1", &["file:a.txt", "cairn://p/P/1"], &[0]),
                blob: compress(b"skeleton with a placeholder").unwrap(),
            },
            ArchivedShape::Blobbed {
                render_sha: "d".repeat(64),
                data: "{\"archived\":\"system_prompt\",\"segments\":[]}".to_string(),
            },
        ];
        for shape in shapes {
            let decoded = decode(&shape.encode()).expect("shape decodes");
            assert_eq!(decoded, shape, "shape must survive encode/decode");
        }
    }

    // WHY: existing write rows carry no content_render_sha, so its absence must keep decoding as
    // GitcoordWrite.
    #[test]
    fn commit_and_blob_discriminate_hybrid_from_write_by_render_sha() {
        let blob = compress(b"skeleton").unwrap();
        let hybrid = decode(&EventColumns {
            storage_mode: Some(MODE_GITCOORD.to_string()),
            content_commit: Some("a".repeat(40)),
            content_render_sha: Some("b".repeat(64)),
            data: "{\"archived\":\"hybrid_read\"}".to_string(),
            data_blob: Some(blob.clone()),
            codec: Some(CODEC_ZSTD_V1.to_string()),
        })
        .unwrap();
        assert!(matches!(hybrid, ArchivedShape::HybridRead { .. }));

        let write = decode(&EventColumns {
            storage_mode: Some(MODE_GITCOORD.to_string()),
            content_commit: Some("a".repeat(40)),
            content_render_sha: None,
            data: "{}".to_string(),
            data_blob: Some(blob),
            codec: Some(CODEC_ZSTD_V1.to_string()),
        })
        .unwrap();
        assert!(matches!(write, ArchivedShape::GitcoordWrite { .. }));
    }

    #[test]
    fn invalid_combinations_are_rejected() {
        assert!(decode(&EventColumns {
            storage_mode: Some(MODE_ZSTD.to_string()),
            ..Default::default()
        })
        .is_err());
        assert!(decode(&EventColumns {
            storage_mode: Some(MODE_ZSTD.to_string()),
            data_blob: Some(vec![1, 2, 3]),
            codec: Some(CODEC_NONE.to_string()),
            ..Default::default()
        })
        .is_err());
        assert!(decode(&EventColumns {
            storage_mode: Some(MODE_FULL.to_string()),
            data_blob: Some(compress(b"x").unwrap()),
            codec: Some(CODEC_ZSTD_V1.to_string()),
            ..Default::default()
        })
        .is_err());
        assert!(decode(&EventColumns {
            storage_mode: Some("sometime_future_shape".to_string()),
            ..Default::default()
        })
        .is_err());
    }
}
