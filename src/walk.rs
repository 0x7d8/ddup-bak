//! Filesystem sources for [`Repository::create_archive_from_walker`].
//!
//! Implement [`WalkEntry`] to back up a tree through your own handles, for example one opened
//! relative to held directory descriptors, instead of letting ddup-bak resolve host paths.
//!
//! [`Repository::create_archive_from_walker`]: crate::repository::Repository::create_archive_from_walker

use crate::archive::{entries::EntryMode, metadata_owner};
use std::{
    fs::{File, Metadata},
    path::{Path, PathBuf},
    time::SystemTime,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    File,
    Directory,
    Symlink,
    /// Sockets, devices and FIFOs, which archives skip.
    Other,
}

/// What an archive records about an entry besides its contents.
#[derive(Clone, Copy, Debug)]
pub struct EntryMetadata {
    pub kind: EntryKind,
    pub mode: EntryMode,
    pub owner: (u32, u32),
    pub mtime: SystemTime,
}

impl From<&Metadata> for EntryMetadata {
    fn from(metadata: &Metadata) -> Self {
        let file_type = metadata.file_type();
        let kind = if file_type.is_file() {
            EntryKind::File
        } else if file_type.is_dir() {
            EntryKind::Directory
        } else if file_type.is_symlink() {
            EntryKind::Symlink
        } else {
            EntryKind::Other
        };

        Self {
            kind,
            mode: metadata.permissions().into(),
            owner: metadata_owner(metadata),
            mtime: metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH),
        }
    }
}

/// One entry of a walked tree.
///
/// Every directory that has walked children must be yielded itself, or archive creation fails.
/// Order does not matter otherwise.
pub trait WalkEntry: Send {
    /// Path relative to the archive root. Its last component becomes the entry name.
    fn path(&self) -> &Path;

    /// Path reported to the progress callback.
    fn display_path(&self) -> &Path {
        self.path()
    }

    /// The entry itself, not what a symlink points at.
    fn metadata(&self) -> std::io::Result<EntryMetadata>;

    /// Opens a file for reading. It must not follow a symlink or leave the walked tree, and
    /// should not block on FIFOs. The result is checked to be a regular file before reading.
    fn open(&self) -> std::io::Result<File>;

    fn read_link(&self) -> std::io::Result<PathBuf>;

    /// Whether a symlink points at a directory, which Windows restores need.
    fn target_is_dir(&self) -> bool;
}
