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
        let part_size = length
            .map(|n| n.div_ceil(MAX_PARTS as u64) as usize)
            .unwrap_or(self.options.part_size)
            .max(self.options.part_size);
        if part_size as u64 > 5 * 1024 * 1024 * 1024 {
            return Err(StorageError::InvalidInput("part size"));
        }
        // Create and complete are intentionally never replayed.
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
        let mut cleanup = Cleanup {
            backend: self.clone(),
            key: key.into(),
            id: Some(id.clone()),
        };
        let result = self
            .parts(key, &id, &mut input, prefix, part_size, length)
            .await;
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
}
