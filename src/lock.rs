use parking_lot::Mutex;
use same_file::Handle;
use std::{
    fs::{File, TryLockError},
    path::Path,
    sync::{Arc, LazyLock},
    time::Duration,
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

    /// `exclusive`, held across calls: while it is, `exclusive` on the same path in this process
    /// fails with `WouldBlock` instead of waiting forever.
    pub fn writer(path: &Path) -> std::io::Result<Self> {
        let mut lock = Self::exclusive(path)?;
        HELD.lock().push(Arc::clone(&lock.handle));
        lock.registered = true;
        Ok(lock)
    }

    /// Polls instead of blocking, so a reader or writer opened in this process meanwhile makes it
    /// fail with `WouldBlock` instead of hanging.
    pub fn exclusive(path: &Path) -> std::io::Result<Self> {
        let handle = open(path)?;
        loop {
            if HELD.lock().iter().any(|reader| **reader == handle) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "{} is held by an entry reader, export or import open in this process",
                        path.display()
                    ),
                ));
            }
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
