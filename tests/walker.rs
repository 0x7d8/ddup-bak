use ddup_bak::{
    repository::Repository,
    walk::{EntryKind, EntryMetadata, WalkEntry},
};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::SystemTime,
};
use tempfile::TempDir;

struct TestEntry {
    path: PathBuf,
    kind: EntryKind,
    source: Option<PathBuf>,
    link: Option<PathBuf>,
}

impl TestEntry {
    fn file(path: &str, source: &Path) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::File,
            source: Some(source.to_path_buf()),
            link: None,
        }
    }

    fn directory(path: &str) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::Directory,
            source: None,
            link: None,
        }
    }

    fn symlink(path: &str, target: &str) -> Self {
        Self {
            path: path.into(),
            kind: EntryKind::Symlink,
            source: None,
            link: Some(target.into()),
        }
    }
}

impl WalkEntry for TestEntry {
    fn path(&self) -> &Path {
        &self.path
    }

    fn metadata(&self) -> std::io::Result<EntryMetadata> {
        let mode = match self.kind {
            EntryKind::Directory => 0o755,
            EntryKind::Symlink => 0o777,
            _ => 0o644,
        };
        Ok(EntryMetadata {
            kind: self.kind,
            mode: mode.into(),
            owner: (0, 0),
            mtime: SystemTime::now(),
        })
    }

    fn open(&self) -> std::io::Result<File> {
        File::open(self.source.as_ref().unwrap())
    }

    fn read_link(&self) -> std::io::Result<PathBuf> {
        Ok(self.link.clone().unwrap())
    }

    fn target_is_dir(&self) -> bool {
        false
    }
}

fn repository() -> (TempDir, Repository) {
    let dir = tempfile::tempdir().unwrap();
    let repository = Repository::new(&dir.path().join("repo"), 4096, 0, None).unwrap();
    (dir, repository)
}

fn create(repository: &Repository, name: &str, entries: Vec<TestEntry>) -> std::io::Result<()> {
    repository
        .create_archive_from_walker(name, entries.into_iter().map(Ok), None, None, None, 2)
        .map(|_| ())
}

// create_archive_from_walker
#[test]
fn contents_come_from_open_not_from_the_entry_path() {
    let (dir, repository) = repository();
    let source = dir.path().join("elsewhere");
    fs::write(&source, b"opened content").unwrap();

    create(
        &repository,
        "a",
        vec![
            TestEntry::directory("not-on-disk"),
            TestEntry::file("not-on-disk/file", &source),
            TestEntry::symlink("link", "not-on-disk/file"),
        ],
    )
    .unwrap();

    let restored = dir.path().join("restored");
    repository
        .restore_archive_to("a", &restored, None, None, 2)
        .unwrap();
    assert!(restored.join("not-on-disk").is_dir());
    assert_eq!(
        fs::read(restored.join("not-on-disk/file")).unwrap(),
        b"opened content"
    );
    assert_eq!(
        fs::read_link(restored.join("link")).unwrap(),
        Path::new("not-on-disk/file")
    );
}

#[test]
fn a_child_without_its_parent_directory_fails_and_leaves_no_archive() {
    let (dir, repository) = repository();
    let source = dir.path().join("source");
    fs::write(&source, b"content").unwrap();

    assert!(create(&repository, "orphan", vec![TestEntry::file("a/b", &source)]).is_err());
    assert!(
        !repository
            .list_archives()
            .unwrap()
            .contains(&"orphan".to_string())
    );
}

#[test]
fn a_file_entry_whose_open_returns_a_directory_fails() {
    let (dir, repository) = repository();
    let source = dir.path().join("a-directory");
    fs::create_dir(&source).unwrap();

    assert!(
        create(
            &repository,
            "dir-as-file",
            vec![TestEntry::file("file", &source)]
        )
        .is_err()
    );
}
