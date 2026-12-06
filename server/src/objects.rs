//! Single-writer world objects. Call under the world's command lock.
//! The host supplies an authenticated scope, permission and a validated replacement.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::PathBuf,
    sync::Weak,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Version<T> {
    pub revision: u64,
    pub value: T,
}
pub struct Objects<T> {
    dir: Option<PathBuf>,
    rows: BTreeMap<String, Version<T>>,
    failed: bool,
}
impl<T: Clone + Serialize + serde::de::DeserializeOwned> Objects<T> {
    pub fn open(dir: Option<PathBuf>) -> Result<Self> {
        let mut rows = BTreeMap::new();
        if let Some(path) = &dir {
            fs::create_dir_all(path)?;
            for f in fs::read_dir(path)? {
                let p = f?.path();
                if p.extension().and_then(|x| x.to_str()) == Some("json") {
                    let key = p
                        .file_stem()
                        .unwrap()
                        .to_str()
                        .ok_or_else(|| anyhow::anyhow!("invalid object key"))?
                        .to_owned();
                    rows.insert(key, serde_json::from_slice(&fs::read(p)?)?);
                }
            }
        }
        Ok(Self {
            dir,
            rows,
            failed: false,
        })
    }
    pub fn get(&self, key: &str) -> Option<&Version<T>> {
        self.rows.get(key)
    }
    pub fn replace(&mut self, key: &str, expected: u64, allowed: bool, value: T) -> Result<u64> {
        ensure!(allowed, "forbidden");
        ensure!(!self.failed, "storage");
        ensure!(
            !key.is_empty()
                && key.len() <= 128
                && key
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c)),
            "key"
        );
        ensure!(
            self.get(key).map_or(0, |v| v.revision) == expected,
            "conflict"
        );
        let revision = expected
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("revision"))?;
        let row = Version { revision, value };
        if let Some(dir) = &self.dir {
            let tmp = dir.join(format!("{key}.pending"));
            let mut f = File::create(&tmp)?;
            f.write_all(&serde_json::to_vec(&row)?)?;
            f.sync_all()?;
            fs::rename(tmp, dir.join(format!("{key}.json")))?;
            // An uncertain directory commit must never permit a second write at this revision.
            self.failed = true;
            File::open(dir)?.sync_all()?;
            self.failed = false;
        }
        self.rows.insert(key.to_owned(), row);
        Ok(revision)
    }
}
#[derive(Default)]
pub struct Slots(BTreeMap<String, (String, Weak<()>)>);
impl Slots {
    pub fn holder(&self, key: &str) -> Option<&str> {
        self.0
            .get(key)
            .filter(|(_, w)| w.strong_count() > 0)
            .map(|(id, _)| id.as_str())
    }
    pub fn release(&mut self, lease: &Weak<()>) {
        self.0
            .retain(|_, (_, w)| w.strong_count() > 0 && !w.ptr_eq(lease));
    }
    pub fn claim(&mut self, key: &str, id: &str, lease: &Weak<()>) -> Result<()> {
        ensure!(lease.strong_count() > 0, "expired");
        ensure!(
            !self
                .0
                .get(key)
                .is_some_and(|(_, w)| w.strong_count() > 0 && !w.ptr_eq(lease)),
            "occupied"
        );
        self.release(lease);
        self.0.insert(key.into(), (id.into(), lease.clone()));
        Ok(())
    }
}
#[test]
fn conflict_restart_and_replacement() {
    let dir = std::env::temp_dir().join(format!(
        "sdk-objects-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let open = || Objects::<bool>::open(Some(dir.clone())).unwrap();
    let mut s = open();
    assert!(s.replace("a", 0, false, true).is_err());
    assert_eq!(s.replace("a", 0, true, true).unwrap(), 1);
    assert!(s.replace("a", 0, true, false).is_err());
    drop(s);
    fs::write(dir.join("a.pending"), b"{").unwrap();
    assert_eq!(
        open().get("a").unwrap(),
        &Version {
            revision: 1,
            value: true
        }
    );
    fs::remove_dir_all(dir).unwrap();
    use std::sync::Arc;
    let (a, b) = (Arc::new(()), Arc::new(()));
    let (x, y) = (Arc::downgrade(&a), Arc::downgrade(&b));
    let mut seats = Slots::default();
    seats.claim("chair", "a", &x).unwrap();
    assert!(seats.claim("chair", "b", &y).is_err());
    drop(a);
    seats.claim("chair", "b", &y).unwrap();
    seats.release(&x);
    assert_eq!(seats.holder("chair"), Some("b"));
    seats.release(&y);
    assert_eq!(seats.holder("chair"), None);
}
