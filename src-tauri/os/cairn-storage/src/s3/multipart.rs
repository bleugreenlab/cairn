use super::*;
const MAX_OBJECT: u64 = 5 * 1024 * 1024 * 1024 * 1024;
const MAX_PARTS: usize = 10_000;

/// Cleanup owns the upload ID across cancellation. Runtime/process death still
/// requires server lifecycle cleanup. Explicit failures await abort first.
struct Cleanup {
    backend: S3Backend,
    key: String,
    id: Option<String>,
}
impl Cleanup {
    async fn abort(&mut self) -> Result<(), StorageError> {
        if let Some(id) = self.id.as_ref() {
            let result = self.backend.abort(&self.key, id).await;
            self.id = None;
            return result;
        }
        Ok(())
    }
}
impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    let backend = self.backend.clone();
                    let key = self.key.clone();
                    runtime.spawn(async move {
                        if backend.abort(&key, &id).await.is_err() {
                            log::warn!("cancelled multipart cleanup failed; server lifecycle cleanup is required");
                        }
                    });
                }
                Err(_) => log::warn!(
                    "multipart cleanup has no live runtime; server lifecycle cleanup is required"
                ),
            }
        }
    }
}
struct Input {
    stream: ByteStream,
    pending: Bytes,
    digest: Sha256,
    length: u64,
    eof: bool,
    maximum: u64,
}
impl Input {
    async fn read(&mut self, limit: usize) -> Result<Bytes, StorageError> {
        let mut buffer = BytesMut::with_capacity(limit.min(8 * 1024 * 1024));
        while buffer.len() < limit {
            if !self.pending.is_empty() {
                let count = (limit - buffer.len()).min(self.pending.len());
                buffer.extend_from_slice(&self.pending.split_to(count));
                continue;
            }
            if self.eof {
                break;
            }
            match self.stream.next().await {
                Some(Ok(bytes)) => {
                    self.length = self
                        .length
                        .checked_add(bytes.len() as u64)
                        .ok_or(StorageError::InvalidInput("object size"))?;
                    if self.length > self.maximum {
                        return Err(StorageError::InvalidInput("object size"));
                    }
                    self.digest.update(&bytes);
                    self.pending = bytes;
                }
                Some(Err(_)) => return Err(StorageError::InputStream),
                None => self.eof = true,
            }
        }
        Ok(buffer.freeze())
    }
    fn validate(&self, key: &str, length: Option<u64>) -> Result<(), StorageError> {
        if length.is_some_and(|n| n != self.length) {
            return Err(StorageError::InvalidInput("declared length"));
        }
        if blob_hash(key).is_some_and(|h| format!("{:x}", self.digest.clone().finalize()) != h) {
            return Err(StorageError::Integrity);
        }
        Ok(())
    }
}
impl S3Backend {
    pub(super) async fn abort(&self, key: &str, id: &str) -> Result<(), StorageError> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let response = self
                .request(
                    Method::DELETE,
                    key,
                    &[("uploadId", id.into())],
                    HeaderMap::new(),
                    Bytes::new(),
                    true,
                )
                .await?;
            self.optional(response, StorageOperation::Delete).await?;
            Ok(())
        })
        .await
        .map_err(|_| StorageError::Protocol("multipart cleanup deadline"))?
    }
    pub(super) async fn upload(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        object_key(key)?;
        self.url(key, &[])?;
        if length.is_some_and(|n| n > MAX_OBJECT) {
            return Err(StorageError::InvalidInput("object size"));
        }
        let mut input = Input {
            stream,
            pending: Bytes::new(),
            digest: Sha256::new(),
            length: 0,
            eof: false,
            maximum: length.unwrap_or(
                (self.options.part_size as u64)
                    .saturating_mul(MAX_PARTS as u64)
                    .min(MAX_OBJECT),
            ),
        };
        let threshold = self.options.multipart_threshold;
        let prefix = input
            .read(
                threshold
                    .checked_add(1)
                    .ok_or(StorageError::InvalidInput("threshold"))?,
            )
            .await?;
        if input.eof {
            input.validate(key, length)?;
            let response = self
                .request(Method::PUT, key, &[], HeaderMap::new(), prefix, true)
                .await?;
            self.checked(response, StorageOperation::Put).await?;
            return Ok(());
        }
        let part_size = self.part_size(length)? as usize;
        let (id, cleanup) = self.create(key).await?;
        let result = self
            .parts(key, &id, &mut input, prefix, part_size, length)
            .await;
        Self::finish(cleanup, result).await
    }
    /// The configured part size, raised so `length` fits in the part limit.
    fn part_size(&self, length: Option<u64>) -> Result<u64, StorageError> {
        let part_size = length
            .map(|n| n.div_ceil(MAX_PARTS as u64))
            .unwrap_or(0)
            .max(self.options.part_size as u64);
        if part_size > 5 * 1024 * 1024 * 1024 {
            return Err(StorageError::InvalidInput("part size"));
        }
        Ok(part_size)
    }
    /// Creates a multipart upload, never replayed: a lost response would
    /// leave an upload no client cleanup can name.
    async fn create(&self, key: &str) -> Result<(String, Cleanup), StorageError> {
        let response = self
            .request(
                Method::POST,
                key,
                &[("uploads", String::new())],
                HeaderMap::new(),
                Bytes::new(),
                false,
            )
            .await?;
        let bytes = self
            .bounded(self.checked(response, StorageOperation::Post).await?)
            .await
            .map_err(|_| StorageError::AmbiguousOutcome)?;
        let id = xml::upload_id(&bytes).map_err(|_| StorageError::AmbiguousOutcome)?;
        let cleanup = Cleanup {
            backend: self.clone(),
            key: key.into(),
            id: Some(id.clone()),
        };
        Ok((id, cleanup))
    }
    /// Releases a completed upload from cleanup, or aborts a failed one.
    async fn finish(
        mut cleanup: Cleanup,
        result: Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        match result {
            Ok(()) => {
                cleanup.id = None;
                Ok(())
            }
            Err(error) => match cleanup.abort().await {
                Ok(()) => Err(error),
                Err(_) => Err(StorageError::CleanupFailed {
                    primary: Box::new(error),
                }),
            },
        }
    }
    async fn parts(
        &self,
        key: &str,
        id: &str,
        input: &mut Input,
        mut prefix: Bytes,
        part_size: usize,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        let mut etags = Vec::new();
        loop {
            let mut part = BytesMut::with_capacity(part_size.min(8 * 1024 * 1024));
            if !prefix.is_empty() {
                let n = prefix.len().min(part_size);
                part.extend_from_slice(&prefix.split_to(n));
            }
            if part.len() < part_size {
                part.extend_from_slice(&input.read(part_size - part.len()).await?);
            }
            if part.is_empty() {
                break;
            }
            if etags.len() == MAX_PARTS {
                return Err(StorageError::InvalidInput("multipart part count"));
            }
            let number = (etags.len() + 1).to_string();
            let response = self
                .request(
                    Method::PUT,
                    key,
                    &[("uploadId", id.into()), ("partNumber", number)],
                    HeaderMap::new(),
                    part.freeze(),
                    true,
                )
                .await?;
            let response = self.checked(response, StorageOperation::Put).await?;
            let etag = response
                .headers()
                .get("etag")
                .and_then(|h| h.to_str().ok())
                .filter(|s| !s.is_empty() && s.len() <= 1024)
                .ok_or(StorageError::Protocol("part ETag"))?;
            etags.push(etag.to_owned());
        }
        input.validate(key, length)?;
        self.complete(key, id, &etags).await
    }
    /// Completes an upload from its parts' ETags, never replayed.
    async fn complete(&self, key: &str, id: &str, etags: &[String]) -> Result<(), StorageError> {
        let mut body = String::from("<CompleteMultipartUpload>");
        for (index, etag) in etags.iter().enumerate() {
            body.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                index + 1,
                xml::escape(etag)
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        let response = self
            .request(
                Method::POST,
                key,
                &[("uploadId", id.into())],
                HeaderMap::new(),
                Bytes::from(body),
                false,
            )
            .await?;
        let bytes = self
            .bounded(self.checked(response, StorageOperation::Post).await?)
            .await
            .map_err(|_| StorageError::AmbiguousOutcome)?;
        if xml::error_code(&bytes).is_some() {
            return Err(StorageError::Protocol("multipart completion error"));
        }
        xml::complete(&bytes).map_err(|_| StorageError::AmbiguousOutcome)
    }
    /// A server-side copy within this bucket: one CopyObject up to
    /// `copy_threshold`, UploadPartCopy parts above it. Both are idempotent
    /// and replayed; the multipart create and complete are not. The bytes are
    /// never read, so a content-key destination is not re-hashed.
    pub(super) async fn copy_object(&self, src: &str, dst: &str) -> Result<(), StorageError> {
        object_key(dst)?;
        self.url(dst, &[])?;
        let headers = self.copy_source(src)?;
        let Some(meta) = self.head(src).await? else {
            return Err(StorageError::not_found(StorageOperation::Head));
        };
        if meta.length > MAX_OBJECT {
            return Err(StorageError::InvalidInput("object size"));
        }
        if meta.length <= self.options.copy_threshold {
            return self.copy_whole(dst, headers).await;
        }
        let part_size = self.part_size(Some(meta.length))?;
        let (id, cleanup) = self.create(dst).await?;
        let result = self
            .copy_parts(dst, &id, headers, meta.length, part_size)
            .await;
        Self::finish(cleanup, result).await
    }
    /// The `x-amz-copy-source` naming `src` in this bucket; a copy never
    /// reaches another bucket.
    pub(super) fn copy_source(&self, src: &str) -> Result<HeaderMap, StorageError> {
        object_key(src)?;
        let source =
            crate::keys::encode_key(src).map_err(|_| StorageError::InvalidInput("object key"))?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-amz-copy-source",
            format!("/{}/{source}", self.bucket)
                .parse()
                .map_err(|_| StorageError::InvalidInput("object key"))?,
        );
        Ok(headers)
    }
    /// One CopyObject. A source deleted since its HEAD answers 404
    /// NoSuchKey, which `checked` reports as not-found.
    pub(super) async fn copy_whole(
        &self,
        dst: &str,
        source: HeaderMap,
    ) -> Result<(), StorageError> {
        let response = self
            .request(Method::PUT, dst, &[], source, Bytes::new(), true)
            .await?;
        let bytes = self
            .bounded(self.checked(response, StorageOperation::Put).await?)
            .await?;
        xml::copied(&bytes, b"CopyObjectResult").map(|_| ())
    }
    async fn copy_parts(
        &self,
        key: &str,
        id: &str,
        source: HeaderMap,
        length: u64,
        part_size: u64,
    ) -> Result<(), StorageError> {
        let mut etags = Vec::new();
        let mut start = 0u64;
        while start < length {
            if etags.len() == MAX_PARTS {
                return Err(StorageError::InvalidInput("multipart part count"));
            }
            let end = start.saturating_add(part_size).min(length) - 1;
            let mut headers = source.clone();
            headers.insert(
                "x-amz-copy-source-range",
                format!("bytes={start}-{end}")
                    .parse()
                    .map_err(|_| StorageError::InvalidInput("byte range"))?,
            );
            let number = (etags.len() + 1).to_string();
            let response = self
                .request(
                    Method::PUT,
                    key,
                    &[("uploadId", id.into()), ("partNumber", number)],
                    headers,
                    Bytes::new(),
                    true,
                )
                .await?;
            let bytes = self
                .bounded(self.checked(response, StorageOperation::Put).await?)
                .await?;
            // The part's ETag is in the body, not a header as for UploadPart.
            etags.push(xml::copied(&bytes, b"CopyPartResult")?);
            start = end + 1;
        }
        self.complete(key, id, &etags).await
    }
}
