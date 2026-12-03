//! Bounded submission of database writes. The returned handle observes a job;
//! dropping the handle leaves an accepted write running to completion.
use std::{error::Error, fmt, future::Future, sync::Arc};
use tokio::{sync::Semaphore, task::JoinHandle};

#[derive(Clone)]
pub struct DbWrites(Arc<Semaphore>);

#[derive(Debug)]
pub struct WriteBusy;

impl fmt::Display for WriteBusy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("database write capacity reached")
    }
}
impl Error for WriteBusy {}

impl DbWrites {
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Semaphore::new(limit)))
    }

    pub fn try_submit<F>(&self, work: F) -> Result<JoinHandle<F::Output>, WriteBusy>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let permit = self.0.clone().try_acquire_owned().map_err(|_| WriteBusy)?;
        Ok(tokio::spawn(async move {
            let _permit = permit;
            work.await
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn cancelled_observer_does_not_cancel_accepted_work_or_free_its_slot() {
        let writes = DbWrites::new(1);
        let (release, wait) = oneshot::channel();
        let (saved, observed) = oneshot::channel();
        let job = writes
            .try_submit(async move {
                wait.await.unwrap();
                saved.send(17).unwrap();
            })
            .unwrap();
        drop(job);
        assert!(writes.try_submit(async {}).is_err());
        release.send(()).unwrap();
        assert_eq!(observed.await.unwrap(), 17);
    }
}
