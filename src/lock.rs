use parking_lot::Mutex;
use same_file::Handle;
use std::{
    fs::{File, TryLockError},
    path::Path,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

const POLL: Duration = Duration::from_millis(10);

static HELD: LazyLock<Mutex<Vec<Arc<Handle>>>> = LazyLock::new(Default::default);

pub struct Lock {
    handle: Arc<Handle>,
    registered: bool,
}

impl Lock {
    pub fn shared(path: &Path) -> std::io::Result<Self> {
        let handle = open(path)?;
        handle.as_file().lock_shared()?;
        Ok(Self {
            handle: Arc::new(handle),
            registered: false,
        })
    }

    pub fn reader(path: &Path) -> std::io::Result<Self> {
        let handle = open(path)?;
        handle.as_file().lock_shared()?;
        let handle = Arc::new(handle);
        HELD.lock().push(Arc::clone(&handle));
        Ok(Self {
            handle,
            registered: true,
        })
    }

    /// `writer_timeout` without waiting for holders registered in this process.
    pub fn writer(path: &Path) -> std::io::Result<Self> {
        Self::writer_timeout(path, Some(Duration::ZERO))
    }

    /// `exclusive_timeout`, held across calls: while it is, `exclusive_timeout` on the same path
    /// in this process waits for it up to its timeout.
    pub fn writer_timeout(path: &Path, timeout: Option<Duration>) -> std::io::Result<Self> {
        let mut lock = Self::exclusive_timeout(path, timeout)?;
        HELD.lock().push(Arc::clone(&lock.handle));
        lock.registered = true;
        Ok(lock)
    }

    /// `exclusive_timeout` without waiting for holders registered in this process.
    pub fn exclusive(path: &Path) -> std::io::Result<Self> {
        Self::exclusive_timeout(path, Some(Duration::ZERO))
    }

    /// Waits for the lock, polling. A reader or writer registered in this process may be held by
    /// the caller itself, which would wait forever, so once such holders have blocked it for
    /// `timeout` without a break this fails with `WouldBlock`. `None` waits for them forever.
    /// Holders in other processes are always waited for.
    pub fn exclusive_timeout(path: &Path, timeout: Option<Duration>) -> std::io::Result<Self> {
        let handle = open(path)?;
        let mut held_since = None;
        loop {
            if HELD.lock().iter().any(|held| **held == handle) {
                let since = *held_since.get_or_insert_with(Instant::now);
                if timeout.is_some_and(|timeout| since.elapsed() >= timeout) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        format!(
                            "{} is held by an entry reader, export or import open in this process",
                            path.display()
                        ),
                    ));
                }
                std::thread::sleep(POLL);
                continue;
            }
            held_since = None;
            match handle.as_file().try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) => std::thread::sleep(POLL),
                Err(TryLockError::Error(err)) => return Err(err),
            }
        }
        Ok(Self {
            handle: Arc::new(handle),
            registered: false,
        })
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        if self.registered {
            HELD.lock()
                .retain(|reader| !Arc::ptr_eq(reader, &self.handle));
        }
    }
}

fn open(path: &Path) -> std::io::Result<Handle> {
    Handle::from_file(
        File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?,
    )
}
