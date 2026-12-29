use std::collections::{BTreeMap, BTreeSet};

use cairn_common::executor_paths::is_portable_node_scratch_path;
use cairn_common::executor_protocol::{BUCKET_PROJECTION_MAX_BYTES, BUCKET_PROJECTION_MAX_ENTRIES};
use cairn_uri::CairnResource;

use super::{gc, int, text, BucketActor, BucketError, BucketService, RowExt};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RunBucketProjection {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#as: Option<String>,
}

pub struct BucketProjectionSnapshot {
    pub id: String,
    pub aliases: Vec<String>,
    pub files: Vec<BucketProjectionSnapshotFile>,
}

pub struct BucketProjectionSnapshotFile {
    pub alias: String,
    pub path: String,
    pub sha256: String,
    pub size: u64,
}

#[derive(Clone)]
struct Prefix {
    alias: String,
    bucket: String,
    path: String,
}

impl BucketService<'_> {
    pub async fn snapshot_projection(
        &self,
        actor: &BucketActor,
        request_id: &str,
        requests: &[RunBucketProjection],
        expires_at: i64,
    ) -> Result<BucketProjectionSnapshot, BucketError> {
        if requests.len() > BUCKET_PROJECTION_MAX_ENTRIES {
            return Err(limit_error(requests.len(), 0));
        }
        let mut prefixes = Vec::with_capacity(requests.len());
        let mut aliases = BTreeSet::new();
        for request in requests {
            let Some(CairnResource::ThreadBucket {
                project,
                home,
                bucket,
                path,
            }) = cairn_uri::parse_uri(&request.uri)
                .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
            else {
                return Err(BucketError::Invalid(format!(
                    "{} is not a thread bucket prefix URI",
                    request.uri
                )));
            };
            let alias = request
                .r#as
                .as_ref()
                .or_else(|| path.last())
                .unwrap_or(&bucket);
            if alias.contains('/')
                || alias.len() > 255
                || !is_portable_node_scratch_path(alias)
                || !aliases.insert(alias.to_lowercase())
            {
                return Err(BucketError::Invalid(format!(
                    "invalid or duplicate bucket projection alias {alias:?}; set as to a unique path component"
                )));
            }
            let id = self.resolve(&project, &home, &bucket).await?;
            self.authorize_read(actor, &id, &path).await?;
            prefixes.push(Prefix {
                alias: alias.clone(),
                bucket: id,
                path: path.join("/"),
            });
        }
        let id = uuid::Uuid::new_v4().to_string();
        let request_id = request_id.to_owned();
        self.db()
            .exclusive(move |conn| {
                let prefixes = prefixes.clone();
                let id = id.clone();
                let request_id = request_id.clone();
                Box::pin(async move {
                    let mut files = Vec::new();
                    let mut total = 0u64;
                    let mut hashes = BTreeMap::new();
                    for prefix in &prefixes {
                        let mut rows = conn.query(
                            "SELECT o.path, o.sha256, o.size_bytes
                               FROM bucket_objects o JOIN buckets b ON b.id = o.bucket_id
                              WHERE o.bucket_id = ?1 AND b.deleted_at IS NULL
                                AND o.superseded_by IS NULL AND o.kind = 'binding'
                                AND (o.path = ?2 OR substr(o.path, 1, length(?3)) = ?3)
                              ORDER BY o.path LIMIT ?4",
                            vec![
                                text(&prefix.bucket),
                                text(&prefix.path),
                                text(&if prefix.path.is_empty() {
                                    String::new()
                                } else {
                                    format!("{}/", prefix.path)
                                }),
                                int((BUCKET_PROJECTION_MAX_ENTRIES + 1 - files.len()) as i64),
                            ],
                        ).await?;
                        let mut names = BTreeMap::new();
                        let start = files.len();
                        while let Some(row) = rows.next().await? {
                            let stored = row.text(0)?;
                            if stored == prefix.path {
                                return Ok(Err(BucketError::Invalid(format!(
                                    "{stored:?} is a bucket object; project its parent prefix or use cairn bucket get"
                                ))));
                            }
                            let path = if prefix.path.is_empty() {
                                stored.as_str()
                            } else {
                                &stored[prefix.path.len() + 1..]
                            };
                            let size = row.i64(2)? as u64;
                            total = total.saturating_add(size);
                            if files.len() == BUCKET_PROJECTION_MAX_ENTRIES || total > BUCKET_PROJECTION_MAX_BYTES {
                                return Ok(Err(limit_error(files.len() + 1, total)));
                            }
                            if !is_portable_node_scratch_path(path) || !insert_path(&mut names, path) {
                                return Ok(Err(BucketError::Invalid(format!(
                                    "{stored:?} cannot be projected as a unique portable file path"
                                ))));
                            }
                            let sha256 = row.text(1)?;
                            if hashes.insert(sha256.clone(), size).is_some_and(|previous| previous != size) {
                                return Ok(Err(BucketError::Unavailable("bucket content has inconsistent sizes".into())));
                            }
                            files.push(BucketProjectionSnapshotFile {
                                alias: prefix.alias.clone(),
                                path: path.to_owned(),
                                sha256,
                                size,
                            });
                        }
                        if files.len() == start && !prefix.path.is_empty() {
                            return Ok(Err(BucketError::NotFound(format!(
                                "no bucket files found under {:?}",
                                prefix.path
                            ))));
                        }
                    }
                    if !gc::pin_projection_conn(conn, &id, &request_id, &hashes, expires_at).await? {
                        return Ok(Err(BucketError::Retry(
                            "projection content is unavailable; resolve the bucket prefix again".into(),
                        )));
                    }
                    Ok(Ok(BucketProjectionSnapshot {
                        id,
                        aliases: prefixes.iter().map(|prefix| prefix.alias.clone()).collect(),
                        files,
                    }))
                })
            })
            .await?
    }

    pub async fn stream_projection_blob(
        &self,
        request_id: &str,
        token: &str,
        sha256: &str,
    ) -> Result<
        (
            u64,
            impl futures_util::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send,
        ),
        BucketError,
    > {
        use futures_util::StreamExt as _;

        let size = self
            .db()
            .query_opt_i64(
                "SELECT b.size_bytes FROM bucket_projection_pins p
                   JOIN bucket_blobs b ON b.sha256 = p.sha256
                  WHERE p.projection_id = ?1 AND p.request_id = ?2 AND p.sha256 = ?3
                    AND p.expires_at >= ?4 AND b.state = 'present'",
                vec![
                    text(token),
                    text(request_id),
                    text(sha256),
                    int(super::now_ms()),
                ],
            )
            .await?
            .ok_or_else(|| {
                BucketError::Refused("no active projection grants that digest".into())
            })?;
        let stream = self
            .store()
            .backend()
            .get_stream(&self.store().blob_key(sha256)?)
            .await?
            .ok_or_else(|| {
                BucketError::Unavailable("pinned projection content is missing".into())
            })?;
        Ok((
            size as u64,
            stream.map(|chunk| chunk.map_err(|error| std::io::Error::other(error.to_string()))),
        ))
    }

    pub async fn release_projection(&self, id: &str) -> Result<(), BucketError> {
        Ok(gc::release_projection(self.db(), id).await?)
    }
}

fn limit_error(files: usize, bytes: u64) -> BucketError {
    BucketError::Invalid(format!(
        "bucket projection observed {files} entries and {bytes} logical bytes; the batch cap is 1,024 files and 16 GiB. Use a narrower prefix or selective cairn bucket get."
    ))
}

fn insert_path(names: &mut BTreeMap<String, (String, bool)>, path: &str) -> bool {
    for (index, _) in path
        .match_indices('/')
        .chain(std::iter::once((path.len(), "")))
    {
        let name = &path[..index];
        let is_dir = index < path.len();
        match names.entry(name.to_lowercase()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((name.to_owned(), is_dir));
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                if !is_dir || entry.get() != &(name.to_owned(), true) {
                    return false;
                }
            }
        }
    }
    true
}
