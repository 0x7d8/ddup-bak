use crate::{
    archive::{Archive, CompressionFormat, DecodeLimits, FILE_VERSION, entries::Entry},
    chunks::{self, ChunkHash, ChunkIndex, HashAlgorithm, storage::ChunkStorage},
    lock::Lock,
    varint,
};
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{Read, Write},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

pub const STREAM_SIGNATURE: [u8; 7] = *b"DDUPXFR";
pub const STREAM_VERSION: u8 = 1;

const HEADER_LEN: usize = 9;
const TRAILER_LEN: usize = 32;
const RECORD_END: u8 = 0;
const RECORD_CHUNK: u8 = 1;

/// Reads an archive and the chunks the receiver lacks as one stream. Holds a reader lock, so the
/// chunks can't be deleted while it is open.
pub struct ArchiveExport {
    archive: std::io::Take<File>,
    hashes: std::vec::IntoIter<ChunkHash>,
    storage: Arc<dyn ChunkStorage>,
    algorithm: HashAlgorithm,
    _lock: Lock,
    /// Chunk being fetched, so a failed read retries it instead of skipping it.
    pending: Option<ChunkHash>,
    stage: ExportStage,
    buffer: Vec<u8>,
    position: usize,
    hasher: blake3::Hasher,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExportStage {
    Archive,
    Chunks,
    Trailer,
    Done,
}

impl ArchiveExport {
    pub(crate) fn new(
        archive: File,
        hashes: Vec<ChunkHash>,
        storage: Arc<dyn ChunkStorage>,
        algorithm: HashAlgorithm,
        lock: Lock,
    ) -> std::io::Result<Self> {
        let len = archive.metadata()?.len();
        let mut buffer = Vec::with_capacity(HEADER_LEN + 10);
        buffer.extend_from_slice(&STREAM_SIGNATURE);
        buffer.push(STREAM_VERSION);
        buffer.push(algorithm.encode());
        varint::encode(&mut buffer, len)?;

        let mut hasher = blake3::Hasher::new();
        hasher.update(&buffer);
        Ok(Self {
            archive: archive.take(len),
            hashes: hashes.into_iter(),
            storage,
            algorithm,
            _lock: lock,
            pending: None,
            stage: ExportStage::Archive,
            buffer,
            position: 0,
            hasher,
        })
    }

    /// Fills `buffer` with the next part of the stream. Every part but the trailer is hashed.
    fn refill(&mut self) -> std::io::Result<()> {
        self.buffer.clear();
        self.position = 0;
        match self.stage {
            ExportStage::Archive => {
                self.buffer.resize(65536, 0);
                let len = self.archive.read(&mut self.buffer)?;
                self.buffer.truncate(len);
                if len == 0 {
                    if self.archive.limit() != 0 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "archive ended while being exported",
                        ));
                    }
                    self.stage = ExportStage::Chunks;
                }
            }
            ExportStage::Chunks => {
                let hash = match self.pending {
                    Some(hash) => hash,
                    None => match self.hashes.next() {
                        Some(hash) => *self.pending.insert(hash),
                        None => {
                            self.buffer.push(RECORD_END);
                            self.stage = ExportStage::Trailer;
                            self.hasher.update(&self.buffer);
                            return Ok(());
                        }
                    },
                };
                let content = chunks::read_chunk_content(&*self.storage, &hash)?;
                // Fails here rather than on the receiver, which can't tell whose chunk is bad.
                chunks::verify_chunk_content(&content, self.algorithm, &hash)?;
                self.pending = None;
                self.buffer.push(RECORD_CHUNK);
                self.buffer.extend_from_slice(&hash);
                varint::encode(&mut self.buffer, content.len() as u64)?;
                self.buffer.extend_from_slice(&content);
            }
            ExportStage::Trailer => {
                self.buffer
                    .extend_from_slice(self.hasher.finalize().as_bytes());
                self.stage = ExportStage::Done;
                return Ok(());
            }
            ExportStage::Done => return Ok(()),
        }
        self.hasher.update(&self.buffer);
        Ok(())
    }
}

impl Read for ArchiveExport {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.position >= self.buffer.len() {
            if self.stage == ExportStage::Done {
                return Ok(0);
            }
            self.refill()?;
        }

        let available = &self.buffer[self.position..];
        let len = available.len().min(buf.len());
        buf[..len].copy_from_slice(&available[..len]);
        self.position += len;
        Ok(len)
    }
}

pub struct ArchiveImport {
    storage: Arc<dyn ChunkStorage>,
    algorithm: HashAlgorithm,
    /// Loaded when the import started, for `existing_chunks` and checking what arrives. It can
    /// only have gained chunks since, as nothing deletes chunks while `_chunks_lock` is held.
    index: ChunkIndex,
    index_path: PathBuf,
    index_lock_path: PathBuf,
    lock_timeout: Option<Duration>,
    archive_path: PathBuf,
    partial_path: PathBuf,
    raw_path: PathBuf,
    raw: Option<File>,
    archive: Option<Archive>,
    /// Every chunk reference in the archive, in order.
    references: Vec<ChunkHash>,
    /// Per chunk the archive uses: whether the loaded index counted it, and whether it still has
    /// to arrive.
    chunks: HashMap<ChunkHash, (bool, bool)>,
    stage: ImportStage,
    input: Vec<u8>,
    hasher: blake3::Hasher,
    failed: bool,
    published: bool,
    _chunks_lock: Lock,
    _name_lock: Lock,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ImportStage {
    Header,
    ArchiveLen,
    Archive(u64),
    Records,
    Trailer,
    Done,
}

impl ArchiveImport {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        storage: Arc<dyn ChunkStorage>,
        algorithm: HashAlgorithm,
        index: ChunkIndex,
        index_path: PathBuf,
        index_lock_path: PathBuf,
        lock_timeout: Option<Duration>,
        archive_path: PathBuf,
        partial_path: PathBuf,
        chunks_lock: Lock,
        name_lock: Lock,
    ) -> std::io::Result<Self> {
        let raw_path = partial_path.with_file_name(format!(
            "{}-import",
            partial_path.file_name().unwrap().to_string_lossy()
        ));
        let _ = std::fs::remove_file(&partial_path);
        let _ = std::fs::remove_file(&raw_path);
        let raw = File::create_new(&raw_path)?;

        Ok(Self {
            storage,
            algorithm,
            index,
            index_path,
            index_lock_path,
            lock_timeout,
            archive_path,
            partial_path,
            raw_path,
            raw: Some(raw),
            archive: None,
            references: Vec::new(),
            chunks: HashMap::new(),
            stage: ImportStage::Header,
            input: Vec::new(),
            hasher: blake3::Hasher::new(),
            failed: false,
            published: false,
            _chunks_lock: chunks_lock,
            _name_lock: name_lock,
        })
    }

    /// The subset of `hashes` this repository already holds, for the sender to leave out of the
    /// stream. Valid until the import is finished or dropped, since it holds the locks.
    pub fn existing_chunks(&self, hashes: &[ChunkHash]) -> std::io::Result<Vec<ChunkHash>> {
        existing_chunks(&self.index, &*self.storage, hashes)
    }

    /// Publishes the archive once the whole stream was written. Fails if it was cut short or a
    /// chunk the archive needs neither arrived nor is in the repository.
    pub fn finish(mut self) -> std::io::Result<Archive> {
        if self.failed {
            return Err(std::io::Error::other("import already failed"));
        }
        if self.stage != ImportStage::Done {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "import stream ended early",
            ));
        }
        if let Some((hash, _)) = self.chunks.iter().find(|(_, (_, missing))| *missing) {
            return Err(invalid(format!(
                "import stream is missing chunk {}, which the repository does not have",
                chunks::hex(hash)
            )));
        }

        // Backups and other imports may have saved the index meanwhile, so it is loaded again
        // under the lock they write it under.
        let _index_lock = Lock::exclusive_timeout(&self.index_lock_path, self.lock_timeout)?;
        crate::repository::archive_exists(
            &self
                .archive_path
                .file_stem()
                .unwrap_or_default()
                .to_string_lossy(),
            &self.archive_path,
        )?;
        let index = ChunkIndex::load(&self.index_path)?;
        for hash in &self.references {
            index.reference(hash);
        }
        // Before the index counts the new chunks, so a crash can't leave it trusting one.
        self.storage.sync()?;
        index.save(&self.index_path)?;
        let mut archive = self.archive.take().unwrap();
        archive.write_end_header()?;
        std::fs::rename(&self.partial_path, &self.archive_path)?;
        self.published = true;
        chunks::sync_dir(self.archive_path.parent().unwrap())?;
        Ok(archive)
    }

    /// Consumes as much of `input` as forms whole parts of the stream.
    fn advance(&mut self) -> std::io::Result<()> {
        let buffer = std::mem::take(&mut self.input);
        let mut start = 0;
        loop {
            let input = &buffer[start..];
            let consumed = match self.stage {
                ImportStage::Header => {
                    let Some(header) = input.get(..HEADER_LEN) else {
                        break;
                    };
                    if header[..7] != STREAM_SIGNATURE {
                        return Err(invalid("invalid import stream signature"));
                    }
                    if header[7] != STREAM_VERSION {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::Unsupported,
                            format!("unsupported import stream version {}", header[7]),
                        ));
                    }
                    let algorithm = HashAlgorithm::try_decode(header[8])?;
                    if algorithm != self.algorithm {
                        return Err(invalid(format!(
                            "import stream uses {algorithm:?} chunk hashes, this repository uses \
                             {:?}",
                            self.algorithm
                        )));
                    }
                    self.stage = ImportStage::ArchiveLen;
                    HEADER_LEN
                }
                ImportStage::ArchiveLen => {
                    let Some((len, used)) = take_varint(input)? else {
                        break;
                    };
                    self.stage = ImportStage::Archive(len);
                    used
                }
                ImportStage::Archive(0) => {
                    self.open_archive()?;
                    self.stage = ImportStage::Records;
                    0
                }
                ImportStage::Archive(remaining) => {
                    if input.is_empty() {
                        break;
                    }
                    let len = input
                        .len()
                        .min(usize::try_from(remaining).unwrap_or(usize::MAX));
                    self.raw.as_ref().unwrap().write_all(&input[..len])?;
                    self.stage = ImportStage::Archive(remaining - len as u64);
                    len
                }
                ImportStage::Records => match input.first() {
                    None => break,
                    Some(&RECORD_END) => {
                        self.stage = ImportStage::Trailer;
                        1
                    }
                    Some(&RECORD_CHUNK) => {
                        let Some(hash) = input.get(1..33) else {
                            break;
                        };
                        let hash: ChunkHash = hash.try_into().unwrap();
                        let Some((len, used)) = take_varint(&input[33..])? else {
                            break;
                        };
                        if len > chunks::MAX_CHUNK_CONTENT_LEN {
                            return Err(invalid(format!(
                                "chunk {} in import stream is {len} bytes, more than a chunk \
                                 can hold",
                                chunks::hex(&hash)
                            )));
                        }
                        let header = 33 + used;
                        let Some(content) = input.get(header..header + len as usize) else {
                            break;
                        };
                        self.store_chunk(&hash, content)?;
                        header + len as usize
                    }
                    Some(&tag) => {
                        return Err(invalid(format!("invalid import stream record {tag}")));
                    }
                },
                ImportStage::Trailer => {
                    let Some(trailer) = input.get(..TRAILER_LEN) else {
                        break;
                    };
                    if self.hasher.finalize().as_bytes() != trailer {
                        return Err(invalid("import stream does not match its checksum"));
                    }
                    self.stage = ImportStage::Done;
                    start += TRAILER_LEN;
                    continue;
                }
                ImportStage::Done => {
                    if input.is_empty() {
                        break;
                    }
                    return Err(invalid("import stream has trailing data"));
                }
            };
            self.hasher.update(&input[..consumed]);
            start += consumed;
        }
        self.input = buffer;
        self.input.drain(..start);
        Ok(())
    }

    /// Rewrites the received archive into the partial file, so only what `create_archive` would
    /// write gets published, and learns which chunks it needs.
    fn open_archive(&mut self) -> std::io::Result<()> {
        drop(self.raw.take());
        let received = Archive::open(&self.raw_path)?;
        if received.version() != FILE_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!(
                    "imported archive is in format version {}, expected {FILE_VERSION}",
                    received.version()
                ),
            ));
        }

        let mut archive = Archive::new(
            File::options()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&self.partial_path)?,
        )?;
        archive.entries = reencode(
            received.into_entries(),
            &mut archive,
            0,
            &mut self.references,
        )?;
        std::fs::remove_file(&self.raw_path)?;

        for hash in &self.references {
            if self.chunks.contains_key(hash) {
                continue;
            }
            let counted = self.index.references(hash) > 0;
            let present = counted && self.storage.has_chunk(hash)?;
            self.chunks.insert(*hash, (counted, !present));
        }
        self.archive = Some(archive);
        Ok(())
    }

    fn store_chunk(&mut self, hash: &ChunkHash, content: &[u8]) -> std::io::Result<()> {
        let Some((counted, missing)) = self.chunks.get_mut(hash) else {
            return Err(invalid(format!(
                "import stream holds chunk {}, which the archive does not use",
                chunks::hex(hash)
            )));
        };
        chunks::verify_chunk_content(content, self.algorithm, hash)?;
        if !*missing {
            return Ok(());
        }
        // The saved index already trusts a rewritten lost chunk, so it must not be left torn.
        if *counted {
            self.storage.write_chunk_content_durable(hash, content)?;
        } else {
            self.storage.write_chunk_content(hash, content)?;
        }
        *missing = false;
        Ok(())
    }
}

impl Write for ArchiveImport {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.failed {
            return Err(std::io::Error::other("import already failed"));
        }
        self.input.extend_from_slice(buf);
        if let Err(err) = self.advance() {
            self.failed = true;
            return Err(err);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for ArchiveImport {
    fn drop(&mut self) {
        drop(self.raw.take());
        drop(self.archive.take());
        let _ = std::fs::remove_file(&self.raw_path);
        if !self.published {
            let _ = std::fs::remove_file(&self.partial_path);
        }
    }
}

/// Chunks of `hashes` that `index` counts and `storage` holds. A chunk the index doesn't count
/// may be a torn leftover of a crashed backup, so it is not trusted.
pub(crate) fn existing_chunks(
    index: &ChunkIndex,
    storage: &dyn ChunkStorage,
    hashes: &[ChunkHash],
) -> std::io::Result<Vec<ChunkHash>> {
    let mut seen = HashSet::new();
    let mut existing = Vec::new();
    for hash in hashes {
        if seen.insert(*hash) && index.references(hash) > 0 && storage.has_chunk(hash)? {
            existing.push(*hash);
        }
    }
    Ok(existing)
}

/// Copies an entry tree into `archive` with canonical, uncompressed hash lists, collecting every
/// chunk reference into `hashes`.
fn reencode(
    entries: Vec<Entry>,
    archive: &mut Archive,
    depth: usize,
    hashes: &mut Vec<ChunkHash>,
) -> std::io::Result<Vec<Entry>> {
    let max_depth = DecodeLimits::default().max_depth;
    entries
        .into_iter()
        .map(|entry| {
            if depth >= max_depth {
                return Err(invalid(format!(
                    "imported archive is nested deeper than {max_depth} levels"
                )));
            }
            Ok(match entry {
                Entry::File(mut file) => {
                    // Compressed lists could declare any decompressed size.
                    if file.compression != CompressionFormat::None {
                        return Err(invalid(format!(
                            "imported entry {} has a compressed chunk list",
                            file.name
                        )));
                    }
                    let list = chunks::entry_hashes(&mut file)?;
                    let entry = archive.write_file_entry(
                        list.as_flattened(),
                        Some(file.size_real),
                        file.name,
                        file.mode,
                        file.mtime,
                        file.owner,
                        CompressionFormat::None,
                    )?;
                    hashes.extend(list);
                    Entry::File(entry)
                }
                Entry::Directory(mut dir) => {
                    dir.entries =
                        reencode(std::mem::take(&mut dir.entries), archive, depth + 1, hashes)?;
                    Entry::Directory(dir)
                }
                link @ Entry::Symlink(_) => link,
            })
        })
        .collect()
}

fn take_varint(input: &[u8]) -> std::io::Result<Option<(u64, usize)>> {
    let mut cursor = std::io::Cursor::new(input);
    match varint::decode(&mut cursor) {
        Ok(value) => Ok(Some((value, cursor.position() as usize))),
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
        Err(err) => Err(err),
    }
}

fn invalid(message: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into())
}
