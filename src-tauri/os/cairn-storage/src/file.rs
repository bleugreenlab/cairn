use crate::backend::*;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const STAGING: &str = ".staging";
const READ_CHUNK: usize = 64 * 1024;

pub struct FileBackend {
    root: PathBuf,
    confined: bool,
}

pub(crate) struct StagedFile(PathBuf);

impl Drop for StagedFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn io(error: std::io::Error) -> StorageError {
    log::warn!("file storage I/O failed: {}", error.kind());
    StorageError::Offline
}

fn absent(error: &std::io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

pub(crate) async fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    #[cfg(unix)]
    tokio::fs::File::open(dir)
        .await
        .map_err(io)?
        .sync_all()
        .await
        .map_err(io)?;
    // WHY: This file-handle directory sync is a Unix operation.
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn file_stream(file: tokio::fs::File) -> ByteStream {
    Box::pin(futures_util::stream::unfold(
        Some(file),
        |file| async move {
            let mut file = file?;
            let mut buffer = BytesMut::zeroed(READ_CHUNK);
            match file.read(&mut buffer).await {
                Ok(0) => None,
                Ok(n) => {
                    buffer.truncate(n);
                    Some((Ok(buffer.freeze()), Some(file)))
                }
                Err(error) => Some((Err(io(error)), None)),
            }
        },
    ))
}

impl FileBackend {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            confined: false,
        }
    }

    // WHY: a backup folder is a place a person also writes to; a symlink
    // planted below its root would send reads and writes outside it, so a
    // confined backend never traverses one.
    pub fn confined(root: PathBuf) -> Self {
        Self {
            root,
            confined: true,
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn no_symlink_below_root(&self, path: &Path) -> Result<(), StorageError> {
        if !self.confined {
            return Ok(());
        }
        let Ok(rest) = path.strip_prefix(&self.root) else {
            return Err(StorageError::InvalidInput("object key"));
        };
        let mut current = self.root.clone();
        for component in rest.components() {
            current.push(component);
            match std::fs::symlink_metadata(&current) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(StorageError::InvalidInput("symlink in a confined store"))
                }
                Ok(_) => {}
                Err(error) if absent(&error) => return Ok(()),
                Err(error) => return Err(io(error)),
            }
        }
        Ok(())
    }

    fn path(&self, key: &str) -> Result<PathBuf, StorageError> {
        let path = self.unchecked_path(key)?;
        self.no_symlink_below_root(&path)?;
        Ok(path)
    }

    fn unchecked_path(&self, key: &str) -> Result<PathBuf, StorageError> {
        Self::validate_key(key)?;
        Ok(self.root.join(key))
    }

    pub(crate) fn validate_key(key: &str) -> Result<(), StorageError> {
        let invalid = StorageError::InvalidInput("object key");
        crate::keys::encode_key(key).map_err(|_| StorageError::InvalidInput("object key"))?;
        if key.contains('\\') || key.split('/').next() == Some(STAGING) {
            return Err(invalid);
        }
        for segment in key.split('/') {
            let mut components = Path::new(segment).components();
            match (components.next(), components.next()) {
                (Some(Component::Normal(name)), None) if name == segment => {}
                _ => return Err(invalid),
            }
        }
        Ok(())
    }

    pub(crate) async fn delete_durable_batch(&self, keys: &[&String]) -> Result<(), StorageError> {
        let mut dirs = BTreeSet::new();
        for key in keys {
            let path = self.path(key)?;
            let parent = path.parent().expect("a key path lies beneath the root");
            match std::fs::symlink_metadata(&path) {
                Ok(meta) if meta.is_file() => {
                    // WHY: An asynchronous unlink can finish after cancellation
                    // releases the CAS authority gate.
                    match std::fs::remove_file(&path) {
                        Ok(()) => {}
                        Err(error) if absent(&error) => {}
                        Err(error) => return Err(io(error)),
                    }
                }
                Ok(meta) if meta.is_dir() => continue,
                Ok(_) => return Err(StorageError::Offline),
                Err(error) if absent(&error) => {}
                Err(error) => return Err(io(error)),
            }
            if !dirs.contains(parent) {
                match tokio::fs::metadata(parent).await {
                    Ok(_) => dirs.extend(
                        parent
                            .ancestors()
                            .take_while(|dir| dir.starts_with(&self.root))
                            .map(Path::to_owned),
                    ),
                    Err(error) if absent(&error) => {}
                    Err(error) => return Err(io(error)),
                }
            }
        }
        for dir in dirs.iter().rev() {
            sync_dir(dir).await?;
        }
        Ok(())
    }

    pub(crate) async fn sync_existing(&self, key: &str) -> Result<(), StorageError> {
        let path = self.path(key)?;
        let file = tokio::fs::OpenOptions::new()
            .read(true)
            .write(cfg!(windows))
            .open(&path)
            .await
            .map_err(io)?;
        file.sync_all().await.map_err(io)?;
        self.sync_ancestors(path.parent().expect("a key path lies beneath the root"))
            .await
    }

    async fn sync_ancestors(&self, dir: &Path) -> Result<(), StorageError> {
        for current in dir
            .ancestors()
            .take_while(|path| path.starts_with(&self.root))
        {
            sync_dir(current).await?;
        }
        Ok(())
    }

    pub(crate) async fn list_bounded(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
        hidden: &str,
    ) -> Result<BTreeMap<String, ListEntry>, StorageError> {
        let root = self.root.clone();
        let prefix = prefix.to_owned();
        let after = after.to_owned();
        let hidden = hidden.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut entries = BTreeMap::<String, ListEntry>::new();
            walk(&root, "", &prefix, &after, &hidden, &mut |entry| {
                if entries.len() == limit
                    && entries
                        .last_key_value()
                        .is_some_and(|(last, _)| &entry.key >= last)
                {
                    return;
                }
                entries.insert(entry.key.clone(), entry);
                if entries.len() > limit {
                    entries.pop_last();
                }
            })?;
            Ok(entries)
        })
        .await
        .map_err(|_| StorageError::Offline)?
    }

    async fn open(path: &Path) -> Result<Option<(tokio::fs::File, u64)>, StorageError> {
        let file = match tokio::fs::File::open(path).await {
            Ok(file) => file,
            Err(error) if absent(&error) => return Ok(None),
            Err(error) => return Err(io(error)),
        };
        let meta = file.metadata().await.map_err(io)?;
        if !meta.is_file() {
            return Ok(None);
        }
        Ok(Some((file, meta.len())))
    }

    async fn publish(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        let file = self.stage_stream(key, stream, length).await?;
        let dst = self.path(key)?;
        Self::rename(&file.0, &dst).await
    }

    pub(crate) async fn stage_stream(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<StagedFile, StorageError> {
        self.path(key)?;
        let staging = self.root.join(STAGING);
        self.no_symlink_below_root(&staging)?;
        tokio::fs::create_dir_all(&staging).await.map_err(io)?;
        let temp = staging.join(format!(
            "{:016x}{:016x}",
            rand::random::<u64>(),
            rand::random::<u64>()
        ));
        let output = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)
            .await
            .map_err(io)?;
        let file = StagedFile(temp);
        Self::stage(output, key, stream, length).await?;
        Ok(file)
    }

    pub(crate) async fn publish_serialized(
        &self,
        key: &str,
        file: StagedFile,
    ) -> Result<(), StorageError> {
        let dst = self.path(key)?;
        let parent = dst.parent().expect("a key path lies beneath the root");
        tokio::fs::create_dir_all(parent).await.map_err(io)?;
        // WHY: Cancellation must not release the authority gate with an
        // outstanding rename that could publish after a database insert.
        std::fs::rename(&file.0, &dst).map_err(io)?;
        self.sync_ancestors(parent).await
    }

    async fn stage(
        mut file: tokio::fs::File,
        key: &str,
        mut stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        let mut digest = Sha256::new();
        let mut written = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| StorageError::InputStream)?;
            written = written.saturating_add(chunk.len() as u64);
            if length.is_some_and(|n| written > n) {
                return Err(StorageError::InvalidInput("declared length"));
            }
            digest.update(&chunk);
            file.write_all(&chunk).await.map_err(io)?;
        }
        if length.is_some_and(|n| n != written) {
            return Err(StorageError::InvalidInput("declared length"));
        }
        if blob_hash(key).is_some_and(|hash| format!("{:x}", digest.finalize()) != hash) {
            return Err(StorageError::Integrity);
        }
        file.flush().await.map_err(io)?;
        file.sync_all().await.map_err(io)
    }

    async fn rename(temp: &Path, dst: &Path) -> Result<(), StorageError> {
        let parent = dst.parent().expect("a key path lies beneath the root");
        let mut attempts = 0;
        loop {
            tokio::fs::create_dir_all(parent).await.map_err(io)?;
            // WHY: a concurrent delete can prune the new parent before the rename.
            match tokio::fs::rename(temp, dst).await {
                Ok(()) => break,
                Err(error) if error.kind() == ErrorKind::NotFound && attempts < 2 => {
                    attempts += 1;
                }
                Err(error) => return Err(io(error)),
            }
        }
        sync_dir(parent).await
    }

    async fn prune(&self, path: &Path) {
        let mut dir = path.parent();
        while let Some(current) = dir.filter(|d| *d != self.root && d.starts_with(&self.root)) {
            if tokio::fs::remove_dir(current).await.is_err() {
                break;
            }
            dir = current.parent();
        }
    }
}

fn walk(
    dir: &Path,
    key: &str,
    prefix: &str,
    after: &str,
    hidden: &str,
    visit: &mut impl FnMut(ListEntry),
) -> Result<(), StorageError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if absent(&error) => return Ok(()),
        Err(error) => return Err(io(error)),
    };
    for entry in entries {
        let entry = entry.map_err(io)?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if key.is_empty() && (name == STAGING || name.eq_ignore_ascii_case(hidden)) {
            continue;
        }
        let child = format!("{key}{name}");
        let kind = entry.file_type().map_err(io)?;
        if kind.is_dir() {
            let nested = format!("{child}/");
            if (nested.starts_with(prefix) || prefix.starts_with(&nested))
                && (nested.as_str() > after || after.starts_with(&nested))
            {
                walk(&entry.path(), &nested, prefix, after, hidden, visit)?;
            }
        } else if kind.is_file() && child.as_str() > after && child.starts_with(prefix) {
            let meta = entry.metadata().map_err(io)?;
            visit(ListEntry {
                key: child,
                meta: BlobMeta {
                    length: meta.len(),
                    etag: None,
                    metadata: BTreeMap::new(),
                },
                last_modified: meta.modified().ok().map(chrono::DateTime::from),
            });
        }
    }
    Ok(())
}

#[async_trait]
impl BlobBackend for FileBackend {
    fn local_path(&self, key: &str) -> Option<PathBuf> {
        self.path(key).ok()
    }

    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError> {
        let path = self.path(key)?;
        match tokio::fs::metadata(&path).await {
            Ok(meta) if meta.is_file() => Ok(Some(BlobMeta {
                length: meta.len(),
                etag: None,
                metadata: BTreeMap::new(),
            })),
            Ok(_) => Ok(None),
            Err(error) if absent(&error) => Ok(None),
            Err(error) => Err(io(error)),
        }
    }

    async fn get_bytes(&self, key: &str) -> Result<Option<Bytes>, StorageError> {
        let Some(mut stream) = self.get_stream(key).await? else {
            return Ok(None);
        };
        let mut bytes = BytesMut::new();
        while let Some(chunk) = stream.next().await {
            bytes.extend_from_slice(&chunk?);
        }
        Ok(Some(bytes.freeze()))
    }

    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError> {
        let Some((file, _)) = Self::open(&self.path(key)?).await? else {
            return Ok(None);
        };
        let stream = file_stream(file);
        Ok(Some(match blob_hash(key) {
            Some(hash) => verified_stream(stream, hash.to_owned()),
            None => stream,
        }))
    }

    async fn get_range(&self, key: &str, range: ByteRange) -> Result<Option<Bytes>, StorageError> {
        let Some((mut file, length)) = Self::open(&self.path(key)?).await? else {
            return Ok(None);
        };
        if range.end() >= length {
            return Err(StorageError::Protocol("range length"));
        }
        let size =
            usize::try_from(range.len()).map_err(|_| StorageError::InvalidInput("byte range"))?;
        file.seek(std::io::SeekFrom::Start(range.start()))
            .await
            .map_err(io)?;
        let mut bytes = BytesMut::zeroed(size);
        file.read_exact(&mut bytes).await.map_err(io)?;
        Ok(Some(bytes.freeze()))
    }

    async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError> {
        let len = bytes.len() as u64;
        self.publish(
            key,
            Box::pin(futures_util::stream::once(async move { Ok(bytes) })),
            Some(len),
        )
        .await
    }

    async fn put_stream(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        self.publish(key, stream, length).await
    }

    async fn delete(&self, key: &str) -> Result<Deletion, StorageError> {
        let path = self.path(key)?;
        match tokio::fs::metadata(&path).await {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => return Ok(Deletion::default()),
            Err(error) if absent(&error) => return Ok(Deletion::default()),
            Err(error) => return Err(io(error)),
        }
        match tokio::fs::remove_file(&path).await {
            Ok(()) => {}
            Err(error) if absent(&error) => return Ok(Deletion::default()),
            Err(error) => return Err(io(error)),
        }
        self.prune(&path).await;
        Ok(Deletion::default())
    }

    async fn copy(&self, src_key: &str, dst_key: &str) -> Result<(), StorageError> {
        self.path(dst_key)?;
        let Some((file, length)) = Self::open(&self.path(src_key)?).await? else {
            return Err(StorageError::not_found(StorageOperation::Head));
        };
        self.publish(dst_key, file_stream(file), Some(length)).await
    }

    async fn list_prefix(
        &self,
        prefix: &str,
        token: Option<&ContinuationToken>,
        max_keys: u32,
    ) -> Result<ListPage, StorageError> {
        if !(1..=1000).contains(&max_keys) {
            return Err(StorageError::InvalidInput("list page size"));
        }
        let entries = self
            .list_bounded(
                prefix,
                token.map_or("", ContinuationToken::as_str),
                max_keys as usize + 1,
                "",
            )
            .await?;
        let more = entries.len() > max_keys as usize;
        let entries: Vec<_> = entries.into_values().take(max_keys as usize).collect();
        let next_token = match entries.last() {
            Some(last) if more => Some(ContinuationToken::new(last.key.clone())?),
            _ => None,
        };
        Ok(ListPage {
            entries,
            next_token,
        })
    }
}

#[cfg(test)]
mod tests;
