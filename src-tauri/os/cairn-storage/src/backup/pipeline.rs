//! Streaming a tar-and-zstd producer into an upload, and an object back out
//! through zstd into a consumer, in bounded memory.
//!
//! Upload: a blocking thread runs the producer against a writer chain that
//! hashes the uncompressed bytes, compresses them (zstd level 3, one thread),
//! hashes the compressed bytes and cuts them into [`CHUNK`]-sized pieces on a
//! channel of [`CHANNEL_CHUNKS`]. The channel is the upload's byte stream, so
//! memory is bounded by the channel plus the backend's own part buffers. A
//! producer that fails, or a cancellation, sends an error down the stream
//! instead of ending it, so the backend aborts a multipart upload rather than
//! completing a truncated object.
//!
//! Download: the object's stream is pumped onto a channel that a blocking
//! reader drains through the same hashes in reverse. The consumer runs as the
//! bytes arrive; whatever it read, the rest of the stream is drained so both
//! hashes cover the whole object, and only then are they compared. A consumer
//! that wrote files must remove them when this returns an integrity error.

use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, watch};

use super::BackupError;
use crate::backend::{BlobBackend, ByteStream, StorageError};

/// Bytes per piece handed to the upload.
pub const CHUNK: usize = 8 * 1024 * 1024;
/// Pieces the upload channel holds.
pub const CHANNEL_CHUNKS: usize = 4;
/// zstd level for every backup object.
pub const ZSTD_LEVEL: i32 = 3;

/// What an upload or download carried.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamReport {
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    pub sha256_uncompressed: String,
    pub sha256_compressed: String,
}

/// A writer that hashes and counts what passes through it.
pub struct HashingWriter<W> {
    inner: W,
    digest: Sha256,
    bytes: u64,
}

impl<W: Write> HashingWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            digest: Sha256::new(),
            bytes: 0,
        }
    }

    pub fn finish(self) -> (W, String, u64) {
        (
            self.inner,
            format!("{:x}", self.digest.finalize()),
            self.bytes,
        )
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.digest.update(&buf[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// A reader that hashes and counts what passes through it.
pub struct HashingReader<R> {
    inner: R,
    digest: Sha256,
    bytes: u64,
}

impl<R: Read> HashingReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            digest: Sha256::new(),
            bytes: 0,
        }
    }

    pub fn finish(self) -> (R, String, u64) {
        (
            self.inner,
            format!("{:x}", self.digest.finalize()),
            self.bytes,
        )
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.digest.update(&buf[..read]);
        self.bytes += read as u64;
        Ok(read)
    }
}

/// Cuts written bytes into [`CHUNK`]s on the upload channel.
struct ChunkSink {
    tx: mpsc::Sender<Result<Bytes, StorageError>>,
    buffer: BytesMut,
    cancel: Option<watch::Receiver<bool>>,
}

impl ChunkSink {
    fn send(&mut self) -> io::Result<()> {
        if self.cancel.as_ref().is_some_and(|cancel| *cancel.borrow()) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        if self.buffer.is_empty() {
            return Ok(());
        }
        let chunk = self.buffer.split().freeze();
        self.tx
            .blocking_send(Ok(chunk))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "the upload stopped reading"))
    }
}

impl Write for ChunkSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let room = CHUNK - self.buffer.len();
        let take = room.min(buf.len());
        self.buffer.extend_from_slice(&buf[..take]);
        if self.buffer.len() >= CHUNK {
            self.send()?;
        }
        Ok(take)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn receiver_stream(rx: mpsc::Receiver<Result<Bytes, StorageError>>) -> ByteStream {
    Box::pin(futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }))
}

/// Run `produce` against a compressing, hashing writer and stream its output
/// to `key` with `put_stream`. `cancel`, when it turns true, stops the
/// producer at its next chunk and aborts the upload.
pub async fn upload_compressed<F>(
    backend: &dyn BlobBackend,
    key: &str,
    cancel: Option<watch::Receiver<bool>>,
    produce: F,
) -> Result<StreamReport, BackupError>
where
    F: FnOnce(&mut dyn Write) -> io::Result<()> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(CHANNEL_CHUNKS);
    let failed = tx.clone();
    let producer = tokio::task::spawn_blocking(move || {
        let run = || -> io::Result<StreamReport> {
            let sink = ChunkSink {
                tx,
                buffer: BytesMut::with_capacity(CHUNK),
                cancel,
            };
            let compressed = HashingWriter::new(sink);
            let encoder = zstd::Encoder::new(compressed, ZSTD_LEVEL)?;
            let mut plain = HashingWriter::new(encoder);
            produce(&mut plain)?;
            let (encoder, sha256_uncompressed, uncompressed_bytes) = plain.finish();
            let compressed = encoder.finish()?;
            let (mut sink, sha256_compressed, compressed_bytes) = compressed.finish();
            sink.send()?;
            Ok(StreamReport {
                uncompressed_bytes,
                compressed_bytes,
                sha256_uncompressed,
                sha256_compressed,
            })
        };
        let result = run();
        if result.is_err() {
            // An error item, not an ended stream: a stream that just ends
            // would complete the upload with what was sent so far.
            let _ = failed.blocking_send(Err(StorageError::InputStream));
        }
        result
    });
    let put = backend.put_stream(key, receiver_stream(rx), None).await;
    let produced = producer
        .await
        .map_err(|panic| BackupError::Io(format!("the backup producer panicked: {panic}")))?;
    match (put, produced) {
        (Ok(()), Ok(report)) => Ok(report),
        // The producer's own error names the cause; the upload's is only
        // that its input failed.
        (_, Err(error)) if error.kind() != io::ErrorKind::BrokenPipe => Err(error.into()),
        (Err(error), _) => Err(error.into()),
        (Ok(()), Err(error)) => Err(error.into()),
    }
}

/// Expected hashes of an object read back; `None` skips that check.
#[derive(Debug, Clone, Default)]
pub struct Expected {
    pub sha256_compressed: Option<String>,
    pub sha256_uncompressed: Option<String>,
}

/// Reads a channel of byte chunks as one stream.
struct ChannelReader {
    rx: mpsc::Receiver<Result<Bytes, StorageError>>,
    current: Bytes,
}

impl Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.current.is_empty() {
            match self.rx.blocking_recv() {
                Some(Ok(bytes)) => self.current = bytes,
                Some(Err(error)) => return Err(io::Error::other(error.to_string())),
                None => return Ok(0),
            }
        }
        let take = buf.len().min(self.current.len());
        buf[..take].copy_from_slice(&self.current.split_to(take));
        Ok(take)
    }
}

/// Stream `key` through zstd into `consume`, then check both hashes over the
/// whole object. See the module docs for what a consumer must undo.
pub async fn download_decompressed<T, F>(
    backend: &dyn BlobBackend,
    key: &str,
    expected: Expected,
    consume: F,
) -> Result<(T, StreamReport), BackupError>
where
    T: Send + 'static,
    F: FnOnce(&mut dyn Read) -> io::Result<T> + Send + 'static,
{
    let mut stream = backend
        .get_stream(key)
        .await?
        .ok_or_else(|| BackupError::Missing(key.to_string()))?;
    let (tx, rx) = mpsc::channel(CHANNEL_CHUNKS);
    let consumer = tokio::task::spawn_blocking(move || -> io::Result<(T, StreamReport)> {
        let compressed = HashingReader::new(ChannelReader {
            rx,
            current: Bytes::new(),
        });
        let decoder = zstd::Decoder::new(compressed)?;
        let mut plain = HashingReader::new(decoder);
        let value = consume(&mut plain)?;
        io::copy(&mut plain, &mut io::sink())?;
        let (decoder, sha256_uncompressed, uncompressed_bytes) = plain.finish();
        // Bytes the decoder's buffer read past the frame were hashed when
        // they were read; draining the rest covers the whole object.
        let mut compressed = decoder.finish().into_inner();
        io::copy(&mut compressed, &mut io::sink())?;
        let (_, sha256_compressed, compressed_bytes) = compressed.finish();
        Ok((
            value,
            StreamReport {
                uncompressed_bytes,
                compressed_bytes,
                sha256_uncompressed,
                sha256_compressed,
            },
        ))
    });
    let mut pump_error = None;
    while let Some(item) = stream.next().await {
        let failed = item.is_err();
        if let Err(error) = &item {
            pump_error = Some(error.to_string());
        }
        if tx.send(item).await.is_err() || failed {
            break;
        }
    }
    drop(tx);
    let consumed = consumer
        .await
        .map_err(|panic| BackupError::Io(format!("the restore consumer panicked: {panic}")))?;
    let (value, report) = match (consumed, pump_error) {
        (Ok(done), None) => done,
        (_, Some(error)) => return Err(BackupError::Io(format!("reading {key}: {error}"))),
        (Err(error), None) => return Err(error.into()),
    };
    if let Some(want) = &expected.sha256_compressed {
        if *want != report.sha256_compressed {
            return Err(BackupError::Integrity(format!(
                "{key}: compressed SHA-256 {} where {want} was recorded",
                report.sha256_compressed
            )));
        }
    }
    if let Some(want) = &expected.sha256_uncompressed {
        if *want != report.sha256_uncompressed {
            return Err(BackupError::Integrity(format!(
                "{key}: uncompressed SHA-256 {} where {want} was recorded",
                report.sha256_uncompressed
            )));
        }
    }
    Ok((value, report))
}

/// Append each `(name in the tar, file on disk)` as a regular file.
pub fn write_tar(out: &mut dyn Write, files: &[(String, PathBuf)]) -> io::Result<()> {
    let mut builder = tar::Builder::new(out);
    builder.mode(tar::HeaderMode::Deterministic);
    builder.follow_symlinks(false);
    for (name, path) in files {
        let mut file = std::fs::File::open(path)?;
        builder.append_file(name, &mut file)?;
    }
    builder.finish()
}

/// The relative path a tar entry may be written at, or why it may not.
pub fn safe_relative(name: &Path) -> io::Result<PathBuf> {
    let mut out = PathBuf::new();
    for component in name.components() {
        match component {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("refusing tar entry {}", name.display()),
                ))
            }
        }
    }
    if out.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "refusing an empty tar entry name",
        ));
    }
    Ok(out)
}

/// Read every entry of a tar to its end under the same name rules as
/// [`unpack_tar`], writing nothing. Returns the entry count.
pub fn walk_tar(input: &mut dyn Read) -> io::Result<u64> {
    let mut archive = tar::Archive::new(input);
    let mut entries = 0;
    for entry in archive.entries()? {
        let mut entry = entry?;
        safe_relative(&entry.path()?)?;
        io::copy(&mut entry, &mut io::sink())?;
        entries += 1;
    }
    Ok(entries)
}

/// Unpack `input` into `into`, which must exist. Only regular files and
/// directories are accepted; an absolute name, a `..` component or any link
/// fails the whole unpack. Returns the files written, relative to `into`.
pub fn unpack_tar(input: &mut dyn Read, into: &Path) -> io::Result<Vec<PathBuf>> {
    let mut archive = tar::Archive::new(input);
    let mut written = Vec::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let relative = safe_relative(&entry.path()?)?;
        let target = into.join(&relative);
        match entry.header().entry_type() {
            tar::EntryType::Directory => std::fs::create_dir_all(&target)?,
            tar::EntryType::Regular | tar::EntryType::Continuous => {
                if let Some(parent) = target.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&target)?;
                io::copy(&mut entry, &mut file)?;
                file.sync_all()?;
                written.push(relative);
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "refusing tar entry {} of type {other:?}",
                        relative.display()
                    ),
                ))
            }
        }
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bytes that compress poorly, so a large input stays large.
    fn noise(len: usize, seed: u64) -> Vec<u8> {
        let mut state = seed | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    #[test]
    fn tar_refuses_escapes_and_links() {
        for bad in ["/abs", "../up", "a/../../b", ""] {
            assert!(safe_relative(Path::new(bad)).is_err(), "{bad:?}");
        }
        assert_eq!(
            safe_relative(Path::new("./a/b")).unwrap(),
            PathBuf::from("a/b")
        );

        let temp = tempfile::tempdir().unwrap();
        let mut bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut bytes);
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Symlink);
            header.set_size(0);
            builder
                .append_link(&mut header, "link", "/etc/passwd")
                .unwrap();
            builder.finish().unwrap();
        }
        let error = unpack_tar(&mut bytes.as_slice(), temp.path()).unwrap_err();
        assert!(error.to_string().contains("refusing"), "{error}");
        assert!(!temp.path().join("link").exists());
    }

    /// The upload's memory is the channel, not the input: a producer far
    /// larger than the channel is never more than the channel ahead of a
    /// consumer that reads slowly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_upload_channel_bounds_how_far_the_producer_runs_ahead() {
        let (tx, mut rx) = mpsc::channel::<Result<Bytes, StorageError>>(CHANNEL_CHUNKS);
        let written = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let producer = {
            let written = written.clone();
            tokio::task::spawn_blocking(move || {
                let mut sink = ChunkSink {
                    tx,
                    buffer: BytesMut::with_capacity(CHUNK),
                    cancel: None,
                };
                let block = noise(1024 * 1024, 7);
                for _ in 0..64 {
                    sink.write_all(&block).unwrap();
                    written.fetch_add(block.len() as u64, std::sync::atomic::Ordering::SeqCst);
                }
                sink.send().unwrap();
            })
        };
        let mut received = 0u64;
        while let Some(chunk) = rx.recv().await {
            received += chunk.unwrap().len() as u64;
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let ahead = written.load(std::sync::atomic::Ordering::SeqCst) - received;
            assert!(
                ahead <= ((CHANNEL_CHUNKS + 1) * CHUNK + 1024 * 1024) as u64,
                "the producer ran {ahead} bytes ahead"
            );
        }
        producer.await.unwrap();
        assert_eq!(received, 64 * 1024 * 1024);
    }

    #[test]
    fn hashing_writer_and_reader_agree() {
        let data = noise(100_000, 3);
        let mut writer = HashingWriter::new(Vec::new());
        writer.write_all(&data).unwrap();
        let (out, written_hash, written) = writer.finish();
        let mut reader = HashingReader::new(out.as_slice());
        io::copy(&mut reader, &mut io::sink()).unwrap();
        let (_, read_hash, read) = reader.finish();
        assert_eq!((written_hash.clone(), written), (read_hash, read));
        assert_eq!(written_hash, super::super::sha256_hex(&data));
    }
}
