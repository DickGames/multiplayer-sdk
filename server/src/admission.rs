//! Crash-safe single-use admission IDs for one coordinator on a local volume.
//! Store opaque IDs only. The caller verifies credentials and expiry first.
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

pub struct Admissions {
    dir: PathBuf,
    directory: File,
    _owner: File,
    sweep_after: u64,
}
impl Admissions {
    /// Use a dedicated durable directory. Keep this handle for the lifetime
    /// of the coordinator. A second live owner of the same directory fails.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::acquire(path.as_ref(), false)
    }
    /// Wait for the local owner to release its kernel lock, including on crash.
    /// Call before binding listeners, on a blocking thread. All contenders must
    /// share the same local directory and never replace its lock file.
    pub fn wait_for_owner(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::acquire(path.as_ref(), true)
    }
    fn acquire(path: &Path, wait: bool) -> io::Result<Self> {
        let dir = path.to_owned();
        fs::create_dir_all(&dir)?;
        let directory = File::open(&dir)?;
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("owner.lock"))?;
        if wait {
            owner.lock()?;
        } else {
            owner.try_lock().map_err(io::Error::from)?;
        }
        directory.sync_all()?;
        Ok(Self {
            dir,
            directory,
            _owner: owner,
            sweep_after: 0,
        })
    }
    /// Persist before allowing any external effect. A crash during the write
    /// can consume an unused ID, but cannot authorize it twice. Malformed
    /// entries stay reserved. Run on a blocking I/O thread.
    pub fn consume(&mut self, id: u128, expires: u64, now: u64) -> io::Result<bool> {
        if expires <= now {
            return Ok(false);
        }
        if now >= self.sweep_after {
            for entry in fs::read_dir(&self.dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(hex) = name.to_str().and_then(|n| n.strip_suffix(".used")) else {
                    continue;
                };
                if hex.len() != 32
                    || !hex.bytes().all(|c| c.is_ascii_hexdigit())
                    || !entry.file_type()?.is_file()
                {
                    continue;
                }
                if let Ok(bytes) = <[u8; 8]>::try_from(fs::read(entry.path())?) {
                    if u64::from_be_bytes(bytes) <= now {
                        fs::remove_file(entry.path())?
                    }
                }
            }
            self.sweep_after = now.saturating_add(30);
        }
        let mut f = match File::create_new(self.dir.join(format!("{id:032x}.used"))) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
            Err(e) => return Err(e),
        };
        f.write_all(&expires.to_be_bytes())?;
        f.sync_all()?;
        self.directory.sync_all()?;
        Ok(true)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exclusive_restart_expiry_and_torn_entry() {
        let dir = std::env::temp_dir().join(format!(
            "sdk-admission-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&dir).unwrap();
        let mut a = Admissions::open(&dir).unwrap();
        assert!(Admissions::open(&dir).is_err());
        assert!(a.consume(1, 110, 100).unwrap());
        assert!(!a.consume(1, 120, 101).unwrap());
        let path = dir.clone();
        let successor = std::thread::spawn(move || Admissions::wait_for_owner(path));
        drop(a);
        fs::write(dir.join(format!("{:032x}.used", 2)), [0]).unwrap();
        let mut b = successor.join().unwrap().unwrap();
        assert!(Admissions::open(&dir).is_err());
        assert!(!b.consume(1, 110, 103).unwrap());
        assert!(!b.consume(2, 150, 140).unwrap());
        assert!(!b.consume(3, 130, 140).unwrap());
        assert!(!dir.join(format!("{:032x}.used", 1)).exists());
        drop(b);
        fs::remove_file(dir.join(format!("{:032x}.used", 2))).unwrap();
        fs::remove_file(dir.join("owner.lock")).unwrap();
        fs::remove_dir(dir).unwrap();
    }
}

impl Admissions {
    /// Stable, domain-separated scope digest supplied by the application.
    pub fn checkpoint(&self, scope: u128) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.dir.join(format!("state-{scope:032x}"))) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Replace before acknowledging progress. Check visit ownership under
    /// the same serialization guard before allowing a writer to save.
    pub fn save_checkpoint(&mut self, scope: u128, bytes: &[u8]) -> io::Result<()> {
        let tmp = self.dir.join("state.pending");
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(tmp, self.dir.join(format!("state-{scope:032x}")))?;
        self.directory.sync_all()
    }
}

#[test]
fn checkpoints_survive_owner_change_and_incomplete_replace() {
    let dir = std::env::temp_dir().join(format!("checkpoint-{}", std::process::id()));
    let mut store = Admissions::open(&dir).unwrap();
    store.save_checkpoint(1, b"first").unwrap();
    store.save_checkpoint(1, b"second").unwrap();
    fs::write(dir.join("state.pending"), b"partial").unwrap();
    drop(store);
    let mut store = Admissions::open(&dir).unwrap();
    assert!(store.consume(1, 100, 1).unwrap());
    assert_eq!(store.checkpoint(1).unwrap().unwrap(), b"second");
    assert_eq!(store.checkpoint(2).unwrap(), None);
    drop(store);
    fs::remove_dir_all(dir).unwrap();
}
