//! Each checkpoint is a full snapshot with a cumulative, contiguous input acknowledgement.
//! Keep at most one write in flight and the latest unsaved snapshot for this match.
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::task::JoinHandle;

pub struct Snapshot {
    pub tick: i64,
    pub clock: i64,
    pub acknowledged: Vec<i64>,
    pub views: Vec<(usize, Value)>,
}

pub struct Checkpoint {
    pub snapshot: Snapshot,
    pub bytes: Vec<u8>,
}

#[derive(Default)]
pub struct Checkpoints {
    writing: Option<(JoinHandle<Result<()>>, Snapshot)>,
    next: Option<Checkpoint>,
}

impl Checkpoints {
    pub fn pending(&self) -> bool {
        self.writing.is_some()
    }

    pub fn submit(&mut self, writes: &impl CheckpointWriter, checkpoint: Checkpoint) {
        if self.pending() {
            // No client has seen this queued snapshot yet. Its replacement includes
            // the entire state and every accepted sequence number up to that point.
            self.next = Some(checkpoint);
            return;
        }
        let snapshot = checkpoint.snapshot;
        let receipt = writes.checkpoint(
            snapshot.tick,
            snapshot.clock,
            snapshot.acknowledged.clone(),
            checkpoint.bytes,
        );
        self.writing = Some((receipt, snapshot));
    }

    // Cancellation-safe in select!: the in-flight handle stays here until it is ready.
    pub async fn committed(&mut self, writes: &impl CheckpointWriter) -> Result<Snapshot> {
        let Some((receipt, _)) = self.writing.as_mut() else {
            return std::future::pending().await;
        };
        receipt.await??;
        let (_, saved) = self.writing.take().expect("completed checkpoint");
        if let Some(next) = self.next.take() {
            self.submit(writes, next);
        }
        Ok(saved)
    }

    pub async fn drain(&mut self, writes: &impl CheckpointWriter) -> Result<()> {
        while self.pending() {
            self.committed(writes).await?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "strategy", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Saving {
    None,
    Periodic {
        #[serde(rename = "intervalMs")]
        interval_ms: u64,
    },
    OnTurn,
    OnEvent,
    Strict,
}

pub trait CheckpointWriter {
    fn checkpoint(
        &self,
        tick: i64,
        clock: i64,
        acknowledged: Vec<i64>,
        bytes: Vec<u8>,
    ) -> JoinHandle<Result<()>>;
}
impl Saving {
    pub fn streams(self) -> bool {
        matches!(self, Self::Periodic { .. } | Self::OnEvent)
    }
    pub fn due(
        self,
        elapsed: std::time::Duration,
        active: bool,
        advance: bool,
        changed: bool,
        refresh_pending: bool,
    ) -> bool {
        match self {
            Self::None | Self::OnEvent => false,
            Self::Periodic { interval_ms } => {
                (!active && changed)
                    || (advance && elapsed >= std::time::Duration::from_millis(interval_ms))
            }
            Self::OnTurn => changed || refresh_pending,
            Self::Strict => advance || refresh_pending,
        }
    }
}

/// One in-memory recovery slot per session. Suitable for local hosts and tests.
/// The process owns this state and cannot recover it after a restart.
#[derive(Default, Clone)]
pub struct MemoryStore(std::sync::Arc<tokio::sync::Mutex<Option<Checkpoint>>>);
impl MemoryStore {
    pub async fn take(&self) -> Option<Checkpoint> {
        self.0.lock().await.take()
    }
}
impl CheckpointWriter for MemoryStore {
    fn checkpoint(
        &self,
        tick: i64,
        clock: i64,
        acknowledged: Vec<i64>,
        bytes: Vec<u8>,
    ) -> JoinHandle<Result<()>> {
        let state = self.0.clone();
        tokio::spawn(async move {
            *state.lock().await = Some(Checkpoint {
                snapshot: Snapshot {
                    tick,
                    clock,
                    acknowledged,
                    views: vec![],
                },
                bytes,
            });
            Ok(())
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn drain_persists_newest() {
        let store = MemoryStore::default();
        let mut q = Checkpoints::default();
        for tick in 1..=3 {
            q.submit(
                &store,
                Checkpoint {
                    snapshot: Snapshot {
                        tick,
                        clock: tick,
                        acknowledged: vec![tick],
                        views: vec![],
                    },
                    bytes: vec![tick as u8],
                },
            )
        }
        assert_eq!(q.committed(&store).await.unwrap().tick, 1);
        q.drain(&store).await.unwrap();
        assert_eq!(store.take().await.unwrap().bytes, vec![3]);
    }
}
