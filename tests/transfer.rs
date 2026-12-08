use ddup_bak::{
    archive::{AbortCallback, CompressionFormat, CompressionFormatCallback},
    chunks::{
        ChunkHash, HashAlgorithm,
        storage::{ChunkStorage, ChunkStorageLocal},
    },
    repository::Repository,
    transfer::{STREAM_SIGNATURE, STREAM_VERSION},
};
use std::{
    collections::HashSet,
    fs,
    io::{Cursor, ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tempfile::TempDir;

const CHUNK_SIZE: usize = 4096;

struct Fixture {
    _dir: TempDir,
    root: PathBuf,
    repository: Repository,
}

impl Fixture {
    fn new() -> Self {
        Self::with_storage(|_| None)
    }

    fn with_storage(storage: impl FnOnce(PathBuf) -> Option<Arc<dyn ChunkStorage>>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let chunks = root.join("repo/.ddup-bak/chunks");
        let repository =
            Repository::new(&root.join("repo"), CHUNK_SIZE, 0, storage(chunks.clone())).unwrap();
        fs::create_dir_all(chunks).unwrap();
        Self {
            _dir: dir,
            root,
            repository,
        }
    }

    fn with_hash(hash: HashAlgorithm) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let repository =
            Repository::new_with_hash(&root.join("repo"), CHUNK_SIZE, 0, hash, None).unwrap();
        fs::create_dir_all(root.join("repo/.ddup-bak/chunks")).unwrap();
        Self {
            _dir: dir,
            root,
            repository,
        }
    }

    fn source(&self, name: &str, files: &[(&str, &[u8])]) -> PathBuf {
        let source = self.root.join(name);
        for (path, content) in files {
            let path = source.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
        source
    }

    fn backup(&self, name: &str, source: &Path) -> std::io::Result<()> {
        let walker = ignore::WalkBuilder::new(source)
            .standard_filters(false)
            .build();
        let compression: CompressionFormatCallback =
            Some(Arc::new(|_, _| CompressionFormat::Deflate));
        self.repository
            .create_archive(name, Some(walker), Some(source), None, compression, 4)?;
        Ok(())
    }

    fn restore(&self, name: &str) -> std::io::Result<PathBuf> {
        let destination = self.root.join(format!("restored-{name}"));
        self.repository
            .restore_archive_to(name, &destination, None, None, 4)?;
        Ok(destination)
    }

    fn chunks_dir(&self) -> PathBuf {
        self.root.join("repo/.ddup-bak/chunks")
    }

    fn chunk_file(&self, hash: &ChunkHash) -> PathBuf {
        let storage = ChunkStorageLocal::new(self.chunks_dir());
        self.chunks_dir().join(storage.path_from_chunk(hash))
    }

    fn stored_chunks(&self) -> usize {
        ChunkStorageLocal::new(self.chunks_dir())
            .list_chunk_hashes()
            .unwrap()
            .len()
    }

    fn export(&self, name: &str, remote: &HashSet<ChunkHash>) -> Vec<u8> {
        let mut stream = Vec::new();
        self.repository
            .export_archive(name, remote)
            .unwrap()
            .read_to_end(&mut stream)
            .unwrap();
        stream
    }

    fn import(&self, name: &str, stream: &[u8]) -> std::io::Result<()> {
        let mut import = self.repository.import_archive_writer(name)?;
        import.write_all(stream)?;
        import.finish()?;
        Ok(())
    }
}

fn transfer(from: &Fixture, to: &Fixture, name: &str) -> std::io::Result<Vec<u8>> {
    let mut import = to.repository.import_archive_writer(name)?;
    let chunks = from.repository.archive_chunks(name)?;
    let remote: HashSet<ChunkHash> = import.existing_chunks(&chunks)?.into_iter().collect();
    let mut stream = Vec::new();
    from.repository
        .export_archive(name, &remote)?
        .read_to_end(&mut stream)?;
    import.write_all(&stream)?;
    import.finish()?;
    Ok(stream)
}

fn random(len: usize) -> Vec<u8> {
    seeded(0x9E3779B97F4A7C15, len)
}

fn seeded(mut state: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn assert_same_files(source: &Path, restored: &Path, paths: &[&str]) {
    for path in paths {
        assert_eq!(
            fs::read(source.join(path)).unwrap(),
            fs::read(restored.join(path)).unwrap(),
            "{path}"
        );
    }
}

fn join_within<T>(handle: JoinHandle<T>, deadline: Duration) -> T {
    let start = Instant::now();
    while !handle.is_finished() {
        assert!(
            start.elapsed() < deadline,
            "still blocked after {deadline:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    handle.join().unwrap()
}

fn partial_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(partial_files(&path));
        } else if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with(".partial"))
        {
            found.push(path);
        }
    }
    found
}

fn varint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return out;
        }
        out.push(byte | 0x80);
    }
}

fn record(hash: &ChunkHash, content: &[u8]) -> Vec<u8> {
    let mut out = vec![1];
    out.extend_from_slice(hash);
    out.extend(varint(content.len() as u64));
    out.extend_from_slice(content);
    out
}

fn replace_records(stream_without_records: &[u8], records: &[u8]) -> Vec<u8> {
    let mut out = stream_without_records[..stream_without_records.len() - 33].to_vec();
    out.extend_from_slice(records);
    out.push(0);
    let checksum = blake3::hash(&out);
    out.extend_from_slice(checksum.as_bytes());
    out
}

fn resign(stream: &mut [u8]) {
    let body = stream.len() - 32;
    let checksum = blake3::hash(&stream[..body]);
    stream[body..].copy_from_slice(checksum.as_bytes());
}

struct CountingWrites {
    inner: ChunkStorageLocal,
    writes: Arc<AtomicUsize>,
}

impl ChunkStorage for CountingWrites {
    fn path_from_chunk(&self, chunk: &ChunkHash) -> PathBuf {
        self.inner.path_from_chunk(chunk)
    }

    fn read_chunk_content(
        &self,
        chunk: &ChunkHash,
    ) -> std::io::Result<Box<dyn Read + Send + Sync>> {
        self.inner.read_chunk_content(chunk)
    }

    fn write_chunk_content(&self, chunk: &ChunkHash, content: &[u8]) -> std::io::Result<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write_chunk_content(chunk, content)
    }

    fn delete_chunk_content(&self, chunk: &ChunkHash) -> std::io::Result<()> {
        self.inner.delete_chunk_content(chunk)
    }

    fn list_chunk_hashes(&self) -> std::io::Result<Vec<ChunkHash>> {
        self.inner.list_chunk_hashes()
    }

    fn has_chunk(&self, chunk: &ChunkHash) -> std::io::Result<bool> {
        self.inner.has_chunk(chunk)
    }

    fn remove_leftovers(&self) -> std::io::Result<()> {
        self.inner.remove_leftovers()
    }

    fn write_chunk_content_durable(
        &self,
        chunk: &ChunkHash,
        content: &[u8],
    ) -> std::io::Result<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write_chunk_content_durable(chunk, content)
    }

    fn sync(&self) -> std::io::Result<()> {
        self.inner.sync()
    }
}

fn sender_with_archive(name: &str) -> (Fixture, PathBuf) {
    let fixture = Fixture::new();
    let shared = random(60_000);
    let source = fixture.source(
        "src",
        &[
            ("shared", &shared),
            ("copy-of-shared", &shared),
            ("own", &seeded(7, 40_000)),
            ("small", b"small"),
            ("empty", b""),
        ],
    );
    fixture.backup(name, &source).unwrap();
    (fixture, source)
}

const FILES: [&str; 5] = ["shared", "copy-of-shared", "own", "small", "empty"];

// archive_chunks

#[test]
fn archive_chunks_lists_every_chunk_the_archive_uses_once() {
    let (sender, _) = sender_with_archive("a");

    let chunks = sender.repository.archive_chunks("a").unwrap();
    let unique: HashSet<ChunkHash> = chunks.iter().copied().collect();
    assert_eq!(unique.len(), chunks.len());
    let stored: HashSet<ChunkHash> = ChunkStorageLocal::new(sender.chunks_dir())
        .list_chunk_hashes()
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(unique, stored);
}

// existing_chunks

#[test]
fn existing_chunks_reports_held_chunks_once_and_nothing_else() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let partial = receiver.source("src", &[("shared", &random(60_000))]);
    receiver.backup("base", &partial).unwrap();

    let chunks = sender.repository.archive_chunks("a").unwrap();
    let mut query = chunks.clone();
    query.extend_from_slice(&chunks);
    query.push([0xAB; 32]);
    let existing = receiver.repository.existing_chunks(&query).unwrap();

    let held: HashSet<ChunkHash> = ChunkStorageLocal::new(receiver.chunks_dir())
        .list_chunk_hashes()
        .unwrap()
        .into_iter()
        .collect();
    let expected: HashSet<ChunkHash> = chunks.into_iter().filter(|c| held.contains(c)).collect();
    assert!(!expected.is_empty());
    assert_eq!(existing.len(), expected.len());
    assert_eq!(existing.into_iter().collect::<HashSet<_>>(), expected);
}

#[test]
fn an_uncounted_chunk_file_is_not_reported_as_existing() {
    let (sender, source) = sender_with_archive("a");
    let receiver = Fixture::new();
    let chunks = sender.repository.archive_chunks("a").unwrap();
    let leftover = sender.chunk_file(&chunks[0]);
    let target = receiver.chunk_file(&chunks[0]);
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::copy(leftover, target).unwrap();

    assert!(
        receiver
            .repository
            .existing_chunks(&chunks)
            .unwrap()
            .is_empty()
    );
    transfer(&sender, &receiver, "a").unwrap();
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

#[test]
fn a_counted_chunk_missing_from_storage_is_not_reported_as_existing() {
    let (sender, source) = sender_with_archive("a");
    let receiver = Fixture::new();
    let copy = receiver.source("src", &[("shared", &random(60_000))]);
    receiver.backup("base", &copy).unwrap();
    let chunks = sender.repository.archive_chunks("a").unwrap();
    let existing = receiver.repository.existing_chunks(&chunks).unwrap();
    let lost = existing[0];
    fs::remove_file(receiver.chunk_file(&lost)).unwrap();

    let existing = receiver.repository.existing_chunks(&chunks).unwrap();
    assert!(!existing.contains(&lost));
    transfer(&sender, &receiver, "a").unwrap();
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

// export_archive

#[test]
fn a_transferred_archive_restores_identically() {
    let (sender, source) = sender_with_archive("a");
    let receiver = Fixture::new();

    transfer(&sender, &receiver, "a").unwrap();
    assert_eq!(receiver.repository.list_archives().unwrap(), ["a"]);
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

#[test]
fn chunks_the_receiver_already_has_are_neither_sent_nor_written() {
    let (sender, source) = sender_with_archive("a");
    let writes = Arc::new(AtomicUsize::new(0));
    let counter = writes.clone();
    let receiver = Fixture::with_storage(move |dir| {
        Some(Arc::new(CountingWrites {
            inner: ChunkStorageLocal::new(dir),
            writes: counter,
        }))
    });
    let partial = receiver.source("src", &[("shared", &random(60_000))]);
    receiver.backup("base", &partial).unwrap();
    let chunks = sender.repository.archive_chunks("a").unwrap();
    let existing = receiver.repository.existing_chunks(&chunks).unwrap();
    let missing = chunks.len() - existing.len();
    assert!(!existing.is_empty() && missing > 0);

    writes.store(0, Ordering::SeqCst);
    let differential = transfer(&sender, &receiver, "a").unwrap();
    assert_eq!(writes.load(Ordering::SeqCst), missing);
    assert!(differential.len() < sender.export("a", &HashSet::new()).len());
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

#[test]
fn an_import_keeps_the_chunks_it_shares_with_an_archive_deleted_later() {
    let (sender, source) = sender_with_archive("a");
    let receiver = Fixture::new();
    let partial = receiver.source("src", &[("shared", &random(60_000))]);
    receiver.backup("base", &partial).unwrap();
    transfer(&sender, &receiver, "a").unwrap();

    receiver.repository.delete_archive("base", None).unwrap();
    receiver.repository.clean(None).unwrap();
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

#[test]
fn deleting_an_imported_archive_keeps_the_chunks_an_older_archive_shares() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let partial = receiver.source("src", &[("shared", &random(60_000))]);
    receiver.backup("base", &partial).unwrap();
    transfer(&sender, &receiver, "a").unwrap();

    receiver.repository.delete_archive("a", None).unwrap();
    receiver.repository.clean(None).unwrap();
    assert_same_files(&partial, &receiver.restore("base").unwrap(), &["shared"]);
}

#[test]
fn an_open_export_blocks_clean_delete_and_rebuild() {
    let (mut sender, _) = sender_with_archive("a");
    sender
        .repository
        .set_lock_timeout(Some(Duration::from_millis(200)));
    let export = sender
        .repository
        .export_archive("a", &HashSet::new())
        .unwrap();

    assert_eq!(
        sender.repository.clean(None).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(
        sender
            .repository
            .delete_archive("a", None)
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );
    let rebuilt = Repository::rebuild(&sender.root.join("repo"), CHUNK_SIZE, 0, None, None, None);
    assert_eq!(rebuilt.err().unwrap().kind(), ErrorKind::WouldBlock);

    drop(export);
    sender.repository.clean(None).unwrap();
}

// import_archive_writer

#[test]
fn an_import_into_an_existing_name_is_refused() {
    let (sender, _) = sender_with_archive("a");

    assert_eq!(
        sender
            .repository
            .import_archive_writer("a")
            .err()
            .unwrap()
            .kind(),
        ErrorKind::AlreadyExists
    );
}

#[test]
fn a_second_import_of_the_same_name_times_out_while_the_first_is_open() {
    let mut receiver = Fixture::new();
    receiver
        .repository
        .set_lock_timeout(Some(Duration::from_millis(200)));
    let receiver = Arc::new(receiver);
    let _import = receiver.repository.import_archive_writer("a").unwrap();

    let second = std::thread::spawn({
        let receiver = receiver.clone();
        move || {
            let start = Instant::now();
            let result = receiver.repository.import_archive_writer("a").map(drop);
            (result, start.elapsed())
        }
    });
    let (result, elapsed) = join_within(second, Duration::from_secs(10));
    assert_eq!(result.unwrap_err().kind(), ErrorKind::WouldBlock);
    assert!(elapsed >= Duration::from_millis(200), "{elapsed:?}");
}

#[test]
fn a_second_import_of_the_same_name_goes_ahead_once_the_first_is_dropped() {
    let (sender, source) = sender_with_archive("a");
    let mut receiver = Fixture::new();
    receiver
        .repository
        .set_lock_timeout(Some(Duration::from_secs(5)));
    let receiver = Arc::new(receiver);
    let stream = sender.export("a", &HashSet::new());
    let mut first = receiver.repository.import_archive_writer("a").unwrap();
    first.write_all(&stream[..stream.len() / 2]).unwrap();

    let second = std::thread::spawn({
        let receiver = receiver.clone();
        let stream = stream.clone();
        move || receiver.import("a", &stream)
    });
    std::thread::sleep(Duration::from_millis(100));
    assert!(!second.is_finished());

    drop(first);
    join_within(second, Duration::from_secs(10)).unwrap();
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

// import_archive

#[test]
fn import_archive_reads_a_whole_stream() {
    let (sender, source) = sender_with_archive("a");
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());

    receiver
        .repository
        .import_archive("a", Cursor::new(stream), None)
        .unwrap();
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

#[test]
fn an_aborted_import_fails_and_leaves_no_archive() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());

    let abort: AbortCallback = Some(Arc::new(|| true));
    assert!(
        receiver
            .repository
            .import_archive("a", Cursor::new(stream), abort)
            .is_err()
    );
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

struct FlagAtEnd {
    inner: Cursor<Vec<u8>>,
    ended: Arc<AtomicBool>,
}

impl Read for FlagAtEnd {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buf)?;
        if read == 0 {
            self.ended.store(true, Ordering::SeqCst);
        }
        Ok(read)
    }
}

#[test]
fn an_abort_after_the_last_read_still_prevents_publishing() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let ended = Arc::new(AtomicBool::new(false));
    let reader = FlagAtEnd {
        inner: Cursor::new(sender.export("a", &HashSet::new())),
        ended: ended.clone(),
    };

    let abort: AbortCallback = Some(Arc::new(move || ended.load(Ordering::SeqCst)));
    assert!(
        receiver
            .repository
            .import_archive("a", reader, abort)
            .is_err()
    );
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

// ArchiveImport

#[test]
fn a_stream_written_one_byte_at_a_time_imports() {
    let (sender, source) = sender_with_archive("a");
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());

    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    for byte in &stream {
        import.write_all(std::slice::from_ref(byte)).unwrap();
    }
    import.finish().unwrap();
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
}

#[test]
fn a_truncated_stream_does_not_finish_and_leaves_no_archive() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());

    for cut in [
        0,
        5,
        8,
        9,
        10,
        stream.len() / 3,
        stream.len() / 2,
        stream.len() - 33,
        stream.len() - 1,
    ] {
        assert!(
            receiver.import("a", &stream[..cut]).is_err(),
            "cut at {cut}"
        );
        assert!(receiver.repository.list_archives().unwrap().is_empty());
    }
}

#[test]
fn any_corrupted_byte_is_rejected() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());

    let step = (stream.len() / 101).max(1);
    for at in (0..stream.len()).step_by(step).chain([stream.len() - 1]) {
        let mut corrupted = stream.clone();
        corrupted[at] ^= 0x01;
        assert!(receiver.import("a", &corrupted).is_err(), "byte {at}");
        assert!(receiver.repository.list_archives().unwrap().is_empty());
    }
}

#[test]
fn trailing_data_after_the_checksum_is_invalid_data() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let mut stream = sender.export("a", &HashSet::new());
    stream.push(0);

    assert_eq!(
        receiver.import("a", &stream).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

#[test]
fn a_bad_signature_is_invalid_data() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let mut stream = sender.export("a", &HashSet::new());
    assert_eq!(stream[..7], STREAM_SIGNATURE);
    stream[0] ^= 0xFF;
    resign(&mut stream);

    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    assert_eq!(
        import.write_all(&stream).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn an_unknown_stream_version_is_unsupported() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let mut stream = sender.export("a", &HashSet::new());
    assert_eq!(stream[7], STREAM_VERSION);
    stream[7] = STREAM_VERSION + 1;
    resign(&mut stream);

    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    assert_eq!(
        import.write_all(&stream).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
}

#[test]
fn a_stream_from_a_repository_with_another_hash_algorithm_is_invalid_data() {
    let sender = Fixture::with_hash(HashAlgorithm::Blake3);
    let source = sender.source("src", &[("f", &random(30_000))]);
    sender.backup("a", &source).unwrap();
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());

    assert_eq!(
        receiver.import("a", &stream).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

#[test]
fn an_unknown_record_tag_is_invalid_data() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let all: HashSet<ChunkHash> = sender
        .repository
        .archive_chunks("a")
        .unwrap()
        .into_iter()
        .collect();
    let bare = sender.export("a", &all);
    let stream = replace_records(&bare, &[2]);

    assert_eq!(
        receiver.import("a", &stream).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn a_chunk_the_archive_does_not_use_is_invalid_data() {
    let (sender, _) = sender_with_archive("a");
    let all: HashSet<ChunkHash> = sender
        .repository
        .archive_chunks("a")
        .unwrap()
        .into_iter()
        .collect();
    let other = sender.source("other", &[("f", &seeded(99, 20_000))]);
    sender.backup("b", &other).unwrap();
    let foreign = sender
        .repository
        .archive_chunks("b")
        .unwrap()
        .into_iter()
        .find(|c| !all.contains(c))
        .unwrap();
    let content = fs::read(sender.chunk_file(&foreign)).unwrap();
    let mut records = Vec::new();
    for chunk in &all {
        records.extend(record(chunk, &fs::read(sender.chunk_file(chunk)).unwrap()));
    }
    records.extend(record(&foreign, &content));
    let stream = replace_records(&sender.export("a", &all), &records);
    let receiver = Fixture::new();

    assert_eq!(
        receiver.import("a", &stream).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

#[test]
fn a_chunk_whose_content_does_not_match_its_hash_is_invalid_data() {
    let (sender, _) = sender_with_archive("a");
    let chunks = sender.repository.archive_chunks("a").unwrap();
    let all: HashSet<ChunkHash> = chunks.iter().copied().collect();
    let mut records = Vec::new();
    for (i, chunk) in chunks.iter().enumerate() {
        let swapped = chunks[(i + 1) % chunks.len()];
        records.extend(record(
            chunk,
            &fs::read(sender.chunk_file(&swapped)).unwrap(),
        ));
    }
    let stream = replace_records(&sender.export("a", &all), &records);
    let receiver = Fixture::new();

    assert_eq!(
        receiver.import("a", &stream).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

#[test]
fn a_needed_chunk_that_neither_arrived_nor_exists_fails_finish() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let all: HashSet<ChunkHash> = sender
        .repository
        .archive_chunks("a")
        .unwrap()
        .into_iter()
        .collect();
    let stream = sender.export("a", &all);

    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    import.write_all(&stream).unwrap();
    assert!(import.finish().is_err());
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

#[test]
fn writes_and_finish_fail_after_a_failed_write() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());
    let mut bad = stream.clone();
    bad[0] ^= 0xFF;

    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    assert!(import.write_all(&bad).is_err());
    assert!(import.write_all(&stream).is_err());
    assert!(import.finish().is_err());
    assert!(receiver.repository.list_archives().unwrap().is_empty());
}

#[test]
fn a_dropped_import_leaves_no_archive_and_clean_removes_its_chunks() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let stream = sender.export("a", &HashSet::new());

    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    import.write_all(&stream[..stream.len() - 1]).unwrap();
    drop(import);

    assert!(receiver.repository.list_archives().unwrap().is_empty());
    receiver.repository.clean(None).unwrap();
    assert_eq!(receiver.stored_chunks(), 0);
    receiver.import("a", &stream).unwrap();
}

#[test]
fn an_open_import_blocks_clean_and_delete_but_not_backups_or_other_imports() {
    let mut receiver = Fixture::new();
    receiver
        .repository
        .set_lock_timeout(Some(Duration::from_millis(200)));
    let source = receiver.source("src", &[("f", &random(20_000))]);
    receiver.backup("base", &source).unwrap();

    let import = receiver.repository.import_archive_writer("a").unwrap();
    receiver.backup("b", &source).unwrap();
    drop(receiver.repository.import_archive_writer("c").unwrap());
    assert_eq!(
        receiver.repository.clean(None).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(
        receiver
            .repository
            .delete_archive("base", None)
            .unwrap_err()
            .kind(),
        ErrorKind::WouldBlock
    );

    drop(import);
    receiver.repository.delete_archive("base", None).unwrap();
}

#[test]
fn import_existing_chunks_matches_the_repository_answer() {
    let (sender, _) = sender_with_archive("a");
    let receiver = Fixture::new();
    let partial = receiver.source("src", &[("shared", &random(60_000))]);
    receiver.backup("base", &partial).unwrap();
    let chunks = sender.repository.archive_chunks("a").unwrap();
    let expected: HashSet<ChunkHash> = receiver
        .repository
        .existing_chunks(&chunks)
        .unwrap()
        .into_iter()
        .collect();

    let import = receiver.repository.import_archive_writer("a").unwrap();
    let existing: HashSet<ChunkHash> = import
        .existing_chunks(&chunks)
        .unwrap()
        .into_iter()
        .collect();
    assert!(!expected.is_empty());
    assert_eq!(existing, expected);
}

// ArchiveImport::finish

#[test]
fn backups_and_imports_during_an_open_import_keep_their_chunk_counts() {
    let (sender, source) = sender_with_archive("a");
    let mut receiver = Fixture::new();
    receiver
        .repository
        .set_lock_timeout(Some(Duration::from_secs(5)));
    let receiver = Arc::new(receiver);
    let stream = sender.export("a", &HashSet::new());
    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    import.write_all(&stream).unwrap();
    let local = receiver.source("local", &[("shared", &random(60_000))]);

    let concurrent = std::thread::spawn({
        let receiver = receiver.clone();
        let local = local.clone();
        let stream = stream.clone();
        move || {
            receiver.backup("b", &local)?;
            receiver.import("c", &stream)
        }
    });
    join_within(concurrent, Duration::from_secs(10)).unwrap();
    import.finish().unwrap();

    receiver.repository.delete_archive("c", None).unwrap();
    receiver.repository.clean(None).unwrap();
    assert_same_files(&source, &receiver.restore("a").unwrap(), &FILES);
    receiver.repository.delete_archive("a", None).unwrap();
    receiver.repository.clean(None).unwrap();
    assert_same_files(&local, &receiver.restore("b").unwrap(), &["shared"]);
    receiver.repository.delete_archive("b", None).unwrap();
    receiver.repository.clean(None).unwrap();
    assert_eq!(receiver.stored_chunks(), 0);
}

#[test]
fn a_backup_that_takes_the_name_first_wins_and_the_import_leaves_nothing_behind() {
    let (sender, _) = sender_with_archive("a");
    let mut receiver = Fixture::new();
    receiver
        .repository
        .set_lock_timeout(Some(Duration::from_secs(5)));
    let receiver = Arc::new(receiver);
    let stream = sender.export("a", &HashSet::new());
    let mut import = receiver.repository.import_archive_writer("a").unwrap();
    import.write_all(&stream).unwrap();
    let local = receiver.source("local", &[("f", &seeded(3, 20_000))]);

    let backup = std::thread::spawn({
        let receiver = receiver.clone();
        let local = local.clone();
        move || receiver.backup("a", &local)
    });
    join_within(backup, Duration::from_secs(10)).unwrap();
    assert_eq!(
        import.finish().unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );

    assert_eq!(receiver.repository.list_archives().unwrap(), ["a"]);
    assert_same_files(&local, &receiver.restore("a").unwrap(), &["f"]);
    receiver.repository.clean(None).unwrap();
    assert!(partial_files(&receiver.root.join("repo")).is_empty());
    receiver.repository.delete_archive("a", None).unwrap();
    receiver.repository.clean(None).unwrap();
    assert_eq!(receiver.stored_chunks(), 0);
}
