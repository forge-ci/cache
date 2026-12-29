//! Seekable zstd for the store and verified, uncompressed files for the node.

use crate::is_sha256_digest;
use crate::layer::LayerManifest;
use crate::normalized_path::NormalizedPath;
use crate::store::{digest_of, FileStore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufWriter, Cursor, Read, Seek, Write};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};

const FRAME_SIZE: usize = 2 << 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransportBlob {
    pub digest: String,
    pub size: u64,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Encode independent frames and verify the padded source before publishing.
pub fn compress_layer(
    store: &FileStore,
    image_digest: &str,
    image_size: u64,
    mut image: impl Read,
) -> io::Result<TransportBlob> {
    fs::create_dir_all(store.root())?;
    let mut spool = tempfile::NamedTempFile::new_in(store.root())?;
    let mut hasher = Sha256::new();
    let mut entries = Vec::new();
    let mut encoder = zstd::bulk::Compressor::new(1)?;
    let mut buffer = vec![0; FRAME_SIZE];
    let mut remaining = image_size;
    while remaining != 0 {
        let length = remaining.min(FRAME_SIZE as u64) as usize;
        let frame = &mut buffer[..length];
        image.read_exact(frame)?;
        hasher.update(&*frame);
        let encoded = encoder.compress(frame)?;
        spool.write_all(&encoded)?;
        entries.push((encoded.len() as u32, length as u32));
        remaining -= length as u64;
    }
    if image.take(1).read(&mut buffer[..1])? != 0
        || format!("sha256:{:x}", hasher.finalize()) != image_digest
    {
        return Err(invalid("uncompressed layer size or digest mismatch"));
    }

    // Zstandard Seekable Format, with a terminal skippable frame and no
    // per-frame checksum. SHA-256 covers each complete representation.
    let frame_count = u32::try_from(entries.len()).map_err(io::Error::other)?;
    let table_size = frame_count
        .checked_mul(8)
        .and_then(|size| size.checked_add(9))
        .ok_or_else(|| invalid("zstd seek table is too large"))?;
    spool.write_all(&0x184D_2A5Eu32.to_le_bytes())?;
    spool.write_all(&table_size.to_le_bytes())?;
    for (compressed, raw) in entries {
        spool.write_all(&compressed.to_le_bytes())?;
        spool.write_all(&raw.to_le_bytes())?;
    }
    spool.write_all(&frame_count.to_le_bytes())?;
    spool.write_all(&[0])?;
    spool.write_all(&0x8F92_EAB1u32.to_le_bytes())?;
    let size = spool.as_file().metadata()?.len();
    let digest = digest_of(spool.path()).map_err(io::Error::other)?;
    spool.rewind()?;
    store.put_blob_stream(&digest, spool)?;
    Ok(TransportBlob { digest, size })
}

/// A node-local cache of ready-to-map layer images.
pub struct LayerPull {
    root: NormalizedPath,
}

impl LayerPull {
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self {
            root: NormalizedPath::new(root),
        }
    }

    /// Download the encoded bytes, resuming at the saved offset on retry.
    /// The opener must return the suffix of the same blob from that offset.
    pub fn ensure<R: Read>(
        &self,
        image_digest: &str,
        image_size: u64,
        blob: &TransportBlob,
        open: impl FnOnce(u64) -> io::Result<R>,
    ) -> io::Result<NormalizedPath> {
        if !is_sha256_digest(image_digest) || !is_sha256_digest(&blob.digest) {
            return Err(invalid("invalid layer or transport digest"));
        }
        fs::create_dir_all(&self.root)?;
        let hex = &image_digest[7..];
        let target = self.root.join(hex);
        let lock = open_partial(&self.root.join(format!(".{hex}.lock")))?;
        lock.lock()?;
        if target.exists() {
            return Ok(target);
        }
        let partial_path = self.root.join(format!(".{hex}.{}.part", &blob.digest[7..]));
        let mut partial = open_partial(&partial_path)?;
        if partial.metadata()?.len() > blob.size {
            partial.set_len(0)?;
        }
        // Decode as bytes arrive, then publish only after both digests match.
        let mut staging = tempfile::NamedTempFile::new_in(&self.root)?;
        let result = std::thread::scope(|scope| -> io::Result<_> {
            let (data, chunks) = mpsc::sync_channel(2);
            let (recycle, buffers) = mpsc::channel();
            let output = staging.as_file_mut();
            let decoder = scope.spawn(move || {
                let source = DownloadChunks {
                    chunks,
                    recycle,
                    current: Cursor::new(Vec::new()),
                };
                decode_verified(source, output, image_size, image_digest)
            });
            let downloaded = download_verified(&mut partial, blob, open, data, buffers);
            let decoded = decoder
                .join()
                .map_err(|_| io::Error::other("layer decoder panicked"))?;
            downloaded?;
            Ok(decoded)
        })?;
        if result
            .as_ref()
            .is_err_and(|error| error.kind() == io::ErrorKind::InvalidData)
        {
            partial.set_len(0)?;
        }
        result?;
        staging.as_file().sync_all()?;
        staging.persist(&target).map_err(|error| error.error)?;
        drop(partial);
        fs::remove_file(partial_path)?;
        #[cfg(unix)]
        File::open(&self.root)?.sync_all()?;
        Ok(target)
    }

    /// Pull a layer from cache_server over HTTP. A retry after interruption
    /// requests a range of the encoded representation.
    pub fn ensure_http(
        &self,
        base_url: &str,
        token: Option<&str>,
        manifest: &LayerManifest,
    ) -> io::Result<NormalizedPath> {
        manifest.canonical_bytes().map_err(io::Error::other)?;
        let blob = manifest
            .transport
            .as_ref()
            .ok_or_else(|| invalid("missing layer transport"))?;
        let url = format!(
            "{}/layer-blobs/{}",
            base_url.trim_end_matches('/'),
            blob.digest
        );
        self.ensure(&manifest.digest, manifest.size, blob, |offset| {
            let mut request = ureq::get(&url).set("Accept-Encoding", "identity");
            if let Some(token) = token {
                request = request.set("Authorization", &format!("Bearer {token}"));
            }
            if offset != 0 {
                request = request.set("Range", &format!("bytes={offset}-"));
            }
            let response = request.call().map_err(io::Error::other)?;
            if offset == 0 {
                if response.status() != 200 {
                    return Err(invalid("expected a complete blob response"));
                }
            } else {
                let range = format!("bytes {offset}-{}/{}", blob.size - 1, blob.size);
                if response.status() != 206
                    || response.header("Content-Range") != Some(range.as_str())
                {
                    return Err(invalid("server returned the wrong blob range"));
                }
            }
            Ok(response.into_reader())
        })
    }
}

fn open_partial(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
}

fn download_verified<R: Read>(
    partial: &mut File,
    blob: &TransportBlob,
    open: impl FnOnce(u64) -> io::Result<R>,
    chunks: SyncSender<Vec<u8>>,
    recycled: Receiver<Vec<u8>>,
) -> io::Result<()> {
    let offset = partial.metadata()?.len();
    let mut hasher = Sha256::new();
    let mut prefix = (&mut *partial).take(offset);
    while prefix.limit() != 0 {
        let mut buffer = recycled.try_recv().unwrap_or_default();
        buffer.resize(prefix.limit().min(1 << 20) as usize, 0);
        prefix.read_exact(&mut buffer)?;
        hasher.update(&buffer);
        let _ = chunks.send(buffer);
    }
    if offset < blob.size {
        let mut source = open(offset)?;
        let mut remaining = blob.size - offset;
        while remaining != 0 {
            let mut buffer = recycled.try_recv().unwrap_or_default();
            buffer.resize(remaining.min(1 << 20) as usize, 0);
            append_download_chunk(&mut source, partial, &mut buffer)?;
            hasher.update(&buffer);
            remaining -= buffer.len() as u64;
            // Keep the download resumable and verify it even if decoding stopped.
            let _ = chunks.send(buffer);
        }
        if source.read(&mut [0])? != 0 {
            partial.set_len(0)?;
            return Err(invalid("oversized layer download"));
        }
    }
    if format!("sha256:{:x}", hasher.finalize()) != blob.digest {
        partial.set_len(0)?;
        return Err(invalid("compressed layer digest mismatch"));
    }
    Ok(())
}

fn append_download_chunk(
    source: &mut impl Read,
    partial: &mut File,
    buffer: &mut [u8],
) -> io::Result<()> {
    let mut filled = 0;
    let result = loop {
        if filled == buffer.len() {
            break Ok(());
        }
        match source.read(&mut buffer[filled..]) {
            Ok(0) => {
                break Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short layer download",
                ));
            }
            Ok(length) => filled += length,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => break Err(error),
        }
    };
    // Batch short HTTP reads while keeping every received byte for range resume.
    partial.write_all(&buffer[..filled])?;
    result
}

/// Feeds the zstd decoder without copying the verified-download buffers.
struct DownloadChunks {
    chunks: Receiver<Vec<u8>>,
    recycle: Sender<Vec<u8>>,
    current: Cursor<Vec<u8>>,
}

impl Read for DownloadChunks {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        self.fill_buf()?
            .read(output)
            .inspect(|length| self.consume(*length))
    }
}

impl BufRead for DownloadChunks {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.current.position() as usize == self.current.get_ref().len() {
            let previous = std::mem::take(&mut self.current).into_inner();
            if !previous.is_empty() {
                let _ = self.recycle.send(previous);
            }
            if let Ok(next) = self.chunks.recv() {
                self.current = Cursor::new(next);
            }
        }
        self.current.fill_buf()
    }

    fn consume(&mut self, amount: usize) {
        self.current.consume(amount);
    }
}

fn decode_verified(
    source: impl BufRead,
    output: &mut File,
    expected_size: u64,
    expected_digest: &str,
) -> io::Result<()> {
    let mut decoder = zstd::stream::read::Decoder::with_buffer(source)?;
    decoder.window_log_max(23)?;
    let mut output = BufWriter::with_capacity(1 << 20, output);
    let mut hasher = Sha256::new();
    let mut remaining = expected_size;
    let mut buffer = vec![0; 1 << 20];
    loop {
        let length = decoder.read(&mut buffer)?;
        if length == 0 {
            break;
        }
        remaining = remaining
            .checked_sub(length as u64)
            .ok_or_else(|| invalid("uncompressed layer exceeds its manifest size"))?;
        hasher.update(&buffer[..length]);
        output.write_all(&buffer[..length])?;
    }
    if remaining != 0 || format!("sha256:{:x}", hasher.finalize()) != expected_digest {
        return Err(invalid("uncompressed layer size or digest mismatch"));
    }
    output.flush()
}
