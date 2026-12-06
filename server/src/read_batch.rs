//! Group pending readers of one authoritative state under a short shared
//! guard. No snapshot survives a writer. Bound each group so queued writers
//! do not wait for an unbounded stream of arriving readers.
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{OnceCell, OwnedRwLockReadGuard, RwLock};

type Guard<T> = Arc<OwnedRwLockReadGuard<T>>;
type Group<T> = OnceCell<Guard<T>>;

pub struct ReadBatch<T> {
    state: Arc<RwLock<T>>,
    limit: usize,
    pending: Mutex<(Weak<Group<T>>, usize)>,
}
impl<T> ReadBatch<T> {
    pub fn new(state: Arc<RwLock<T>>, limit: usize) -> Self {
        assert!(limit > 0);
        Self {
            state,
            limit,
            pending: Mutex::new((Weak::new(), 0)),
        }
    }
    fn group(&self) -> Arc<Group<T>> {
        let mut pending = self.pending.lock().unwrap();
        if pending.1 < self.limit {
            if let Some(group) = pending.0.upgrade().filter(|g| !g.initialized()) {
                pending.1 += 1;
                return group;
            }
        }
        let group = Arc::new(OnceCell::new());
        *pending = (Arc::downgrade(&group), 1);
        group
    }
    /// Finish synchronous projection before any network or storage await.
    pub async fn read<R>(&self, project: impl FnOnce(&T) -> R) -> R {
        let group = self.group();
        let guard = group
            .get_or_init(|| async { Arc::new(self.state.clone().read_owned().await) })
            .await;
        project(guard)
    }
}

#[tokio::test]
async fn bounded_groups_release_on_cancellation_and_observe_new_writes() {
    let state = Arc::new(RwLock::new(1));
    let batch = Arc::new(ReadBatch::new(state.clone(), 2));
    let a = batch.group();
    assert!(Arc::ptr_eq(&a, &batch.group()));
    assert!(!Arc::ptr_eq(&a, &batch.group()));
    drop(a);
    let mut writer = state.write().await;
    let spawn = || {
        let b = batch.clone();
        tokio::spawn(async move { b.read(|v| *v).await })
    };
    let first = spawn();
    let second = spawn();
    tokio::task::yield_now().await;
    first.abort();
    *writer = 2;
    drop(writer);
    assert_eq!(second.await.unwrap(), 2);
    *state.write().await = 3;
    assert_eq!(batch.read(|v| *v).await, 3);
}
