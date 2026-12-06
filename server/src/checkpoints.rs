//! Ordered group commit under a local coordinator lease. A successful reply
//! follows sync_all. A torn final line cannot have been acknowledged.
use crate::admission::Admissions;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

type Value = Option<Vec<u8>>;
struct Request {
    key: u128,
    write: Value,
    valid: Box<dyn FnOnce() -> bool + Send>,
    reply: Reply,
}

enum Reply {
    Plain(oneshot::Sender<Value>),
    Timed(Instant, oneshot::Sender<TimedReceipt>),
}

/// Monotonic boundaries for one successful ordered operation. A group shares
/// the same persistence interval. Measure task resumption at the consumer.
pub struct TimedReceipt {
    pub value: Option<Vec<u8>>,
    pub queued: Instant,
    pub picked: Instant,
    pub flush_started: Instant,
    pub durable: Instant,
    pub notified: Instant,
}
#[derive(Clone)]
pub struct Checkpoints(mpsc::SyncSender<Request>);
impl Checkpoints {
    pub fn open(owner: Arc<Mutex<Admissions>>) -> io::Result<Self> {
        let dir = owner.lock().unwrap().dir.clone();
        let path = dir.join("positions.log");
        let mut log = OpenOptions::new().create(true).append(true).open(&path)?;
        let directory = File::open(&dir)?;
        directory.sync_all()?;
        let data = fs::read(&path)?;
        let end = data.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        log.set_len(end as u64)?;
        let mut values = BTreeMap::new();
        let mut lines = 0usize;
        for line in data[..end].split_inclusive(|b| *b == b'\n') {
            let (key, value): (u128, Vec<u8>) = serde_json::from_slice(line)?;
            values.insert(key, value);
            lines += 1;
        }
        let (tx, rx) = mpsc::sync_channel::<Request>(8192);
        std::thread::Builder::new()
            .name("checkpoint-writer".into())
            .spawn(move || {
                let _lease = owner;
                let mut run = || -> io::Result<()> {
                    while let Ok(first) = rx.recv() {
                        let mut replies = Vec::new();
                        let mut bytes = Vec::new();
                        let deadline = std::time::Instant::now() + Duration::from_millis(4);
                        let mut next = Some(first);
                        while let Some(r) = next {
                            let picked = matches!(r.reply, Reply::Timed(..)).then(Instant::now);
                            if (r.valid)() {
                                if let Some(value) = r.write {
                                    serde_json::to_writer(&mut bytes, &(r.key, &value))?;
                                    bytes.push(b'\n');
                                    lines += 1;
                                    values.insert(r.key, value);
                                }
                                replies.push((r.reply, values.get(&r.key).cloned(), picked));
                            }
                            if replies.len() >= 1024 {
                                break;
                            }
                            next = rx.try_recv().ok().or_else(|| {
                                if bytes.is_empty() {
                                    return None;
                                }
                                rx.recv_timeout(
                                    deadline.checked_duration_since(std::time::Instant::now())?,
                                )
                                .ok()
                            });
                        }
                        let measured = replies.iter().any(|r| r.2.is_some());
                        let flush_started = measured.then(Instant::now);
                        if !bytes.is_empty() {
                            if lines > 8192 + 2 * values.len() {
                                let tmp = dir.join("positions.pending");
                                let mut file = File::create(&tmp)?;
                                let mut snapshot = Vec::new();
                                for entry in &values {
                                    serde_json::to_writer(&mut snapshot, &entry)?;
                                    snapshot.push(b'\n');
                                }
                                file.write_all(&snapshot)?;
                                file.sync_all()?;
                                fs::rename(tmp, &path)?;
                                directory.sync_all()?;
                                log = OpenOptions::new().append(true).open(&path)?;
                                lines = values.len();
                            } else {
                                log.write_all(&bytes)?;
                                log.sync_all()?;
                            }
                        }
                        let durable = measured.then(Instant::now);
                        for (reply, value, picked) in replies {
                            match reply {
                                Reply::Plain(tx) => {
                                    let _ = tx.send(value);
                                }
                                Reply::Timed(queued, tx) => {
                                    let _ = tx.send(TimedReceipt {
                                        value,
                                        queued,
                                        picked: picked.unwrap(),
                                        flush_started: flush_started.unwrap(),
                                        durable: durable.unwrap(),
                                        notified: Instant::now(),
                                    });
                                }
                            }
                        }
                    }
                    Ok(())
                };
                if let Err(error) = run() {
                    eprintln!("checkpoint writer stopped: {}", error.kind())
                }
            })?;
        Ok(Self(tx))
    }
    /// Check live ownership on the writer thread, in operation order. Outer None
    /// means unavailable or superseded. Inner None means no saved state.
    pub async fn access(
        &self,
        key: u128,
        write: Value,
        valid: impl FnOnce() -> bool + Send + 'static,
    ) -> Option<Value> {
        self.submit(key, write, valid)?.await.ok()
    }

    /// Same ordering and failure semantics as submit, with queue, batch,
    /// persistence and notification boundaries for instrumented consumers.
    pub fn submit_timed(
        &self,
        key: u128,
        write: Option<Vec<u8>>,
        valid: impl FnOnce() -> bool + Send + 'static,
    ) -> Option<oneshot::Receiver<TimedReceipt>> {
        let (tx, rx) = oneshot::channel();
        self.0
            .try_send(Request {
                key,
                write,
                valid: Box::new(valid),
                reply: Reply::Timed(Instant::now(), tx),
            })
            .ok()?;
        Some(rx)
    }

    /// Enqueue immediately so simulation and encoding can overlap disk I/O.
    /// Await the receipt before acknowledging progress. Dropping a receipt
    /// does not cancel its write. A later receipt covers earlier ordered writes
    /// that passed their ownership checks.
    pub fn submit(
        &self,
        key: u128,
        write: Option<Vec<u8>>,
        valid: impl FnOnce() -> bool + Send + 'static,
    ) -> Option<oneshot::Receiver<Option<Vec<u8>>>> {
        let (reply, receive) = oneshot::channel();
        self.0
            .try_send(Request {
                key,
                write,
                valid: Box::new(valid),
                reply: Reply::Plain(reply),
            })
            .ok()?;
        Some(receive)
    }
}

#[tokio::test]
async fn restart_fences_stale_writer_and_discards_torn_tail() {
    let dir = std::env::temp_dir().join(format!("checkpoints-{}", std::process::id()));
    let open = |owner| Checkpoints::open(Arc::new(Mutex::new(owner))).unwrap();
    let owner = Admissions::open(&dir).unwrap();
    fs::write(dir.join("positions.log"), "[1,[7]]\n".repeat(8200)).unwrap();
    let store = open(owner);
    assert_eq!(
        store.access(u128::MAX, Some(vec![1]), || true).await,
        Some(Some(vec![1]))
    );
    assert_eq!(store.access(u128::MAX, Some(vec![2]), || false).await, None);
    let r = store
        .submit_timed(u128::MAX, Some(vec![1]), || true)
        .unwrap()
        .await
        .unwrap();
    assert_eq!(r.value, Some(vec![1]));
    assert!(
        r.queued <= r.picked
            && r.picked <= r.flush_started
            && r.flush_started <= r.durable
            && r.durable <= r.notified
    );
    assert!(
        store
            .submit_timed(1, None, || false)
            .unwrap()
            .await
            .is_err()
    );
    drop(store);
    let owner = Admissions::wait_for_owner(&dir).unwrap();
    OpenOptions::new()
        .append(true)
        .open(dir.join("positions.log"))
        .unwrap()
        .write_all(b"partial")
        .unwrap();
    let store = open(owner);
    assert_eq!(
        store.access(u128::MAX, None, || true).await,
        Some(Some(vec![1]))
    );
    assert_eq!(store.access(2, None, || true).await, Some(None));
    assert_eq!(store.access(1, None, || true).await, Some(Some(vec![7])));
    assert!(fs::metadata(dir.join("positions.log")).unwrap().len() < 128);
    drop(store);
    drop(Admissions::wait_for_owner(&dir).unwrap());
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn dropping_receipt_keeps_write_order() {
    let dir = std::env::temp_dir().join(format!("ordered-checkpoints-{}", std::process::id()));
    let store = Checkpoints::open(Arc::new(Mutex::new(Admissions::open(&dir).unwrap()))).unwrap();
    drop(store.submit(1, Some(vec![1]), || true).unwrap());
    let second = store.submit(2, Some(vec![2]), || true).unwrap();
    assert_eq!(second.await.unwrap(), Some(vec![2]));
    assert_eq!(store.access(1, None, || true).await, Some(Some(vec![1])));
    drop(store);
    drop(Admissions::wait_for_owner(&dir).unwrap());
    fs::remove_dir_all(dir).unwrap();
}
