//! Local process lanes for deterministic simulation. The gateway retains the
//! committed checkpoint. Each request includes all state, so losing a pipe
//! cannot lose accepted input or leave a writable replica behind.
use crate::authority::{Authority, Owner};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    io::{self, Read, Write},
    path::PathBuf,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::Mutex,
    time::timeout,
};

const MAX: usize = 1024 * 1024;
#[derive(Serialize, Deserialize)]
struct Step<S, C> {
    owner: Owner,
    tick: u64,
    sequence: u64,
    state: S,
    input: C,
}
#[derive(Serialize, Deserialize)]
struct ResultFrame<S, R> {
    owner: Owner,
    tick: u64,
    sequence: u64,
    state: S,
    result: R,
}
fn length(n: usize) -> io::Result<u32> {
    if n > MAX {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "oversize worker frame",
        ));
    }
    Ok(n as u32)
}
/// Run in a dedicated child before starting network services. The callback
/// must be deterministic and side-effect free because a failed step can retry.
pub fn serve<S, C, R>(apply: fn(&mut S, C) -> R) -> io::Result<()>
where
    S: Serialize + DeserializeOwned,
    C: DeserializeOwned,
    R: Serialize,
{
    serve_frames(|bytes| {
        let Step {
            owner,
            tick,
            sequence,
            mut state,
            input,
        }: Step<S, C> = serde_json::from_slice(bytes)?;
        let result = apply(&mut state, input);
        let bytes = serde_json::to_vec(&ResultFrame {
            owner,
            tick,
            sequence,
            state,
            result,
        })?;
        Ok(bytes)
    })
}

pub(crate) fn serve_frames(mut reply: impl FnMut(&[u8]) -> io::Result<Vec<u8>>) -> io::Result<()> {
    let mut reader = io::stdin().lock();
    let mut writer = io::stdout().lock();
    loop {
        let mut size = [0u8; 4];
        if reader.read(&mut size[..1])? == 0 {
            return Ok(());
        }
        reader.read_exact(&mut size[1..])?;
        let n = u32::from_be_bytes(size) as usize;
        length(n)?;
        let mut bytes = vec![0; n];
        reader.read_exact(&mut bytes)?;
        let bytes = reply(&bytes)?;
        writer.write_all(&length(bytes.len())?.to_be_bytes())?;
        writer.write_all(&bytes)?;
        writer.flush()?;
    }
}
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
pub struct Pool {
    counters: [AtomicU64; 6],
    program: PathBuf,
    argument: String,
    lanes: Vec<Mutex<Option<(Child, crate::dictionary::Dictionary)>>>,
    deadline: Duration,
}
impl Pool {
    pub fn new(program: PathBuf, argument: &str, count: usize, deadline: Duration) -> Self {
        Self {
            counters: Default::default(),
            program,
            argument: argument.into(),
            lanes: (0..count).map(|_| Mutex::new(None)).collect(),
            deadline,
        }
    }
    /// Aggregate successful request payload sizes and failures. No row content.
    pub fn take_delivery_stats(&self) -> serde_json::Value {
        let [raw, packed, timeouts, errors, queued, replies] =
            self.counters.each_ref().map(|v| v.swap(0, Relaxed));
        serde_json::json!({"rawBytes":raw,"packedBytes":packed,"replyBytes":replies,"timeouts":timeouts,"queueTimeouts":queued,"errors":errors})
    }
    pub fn count(&self) -> usize {
        self.lanes.len()
    }
    pub(crate) async fn exchange_timed(
        &self,
        worker: u64,
        bytes: &[u8],
        ends: &[usize],
    ) -> io::Result<Vec<u8>> {
        let result = match length(bytes.len()) {
            Err(e) => Err(e),
            Ok(_) => timeout(self.deadline, self.exchange(worker, bytes, Some(ends)))
                .await
                .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into())),
        };
        if let Err(e) = &result {
            self.counters[if e.kind() == io::ErrorKind::TimedOut {
                2
            } else {
                3
            }]
            .fetch_add(1, Relaxed);
        }
        result
    }
    async fn exchange(
        &self,
        worker: u64,
        bytes: &[u8],
        ends: Option<&[usize]>,
    ) -> io::Result<Vec<u8>> {
        let index = usize::try_from(worker)
            .ok()
            .and_then(|i| i.checked_sub(1))
            .and_then(|i| self.lanes.get(i))
            .ok_or(io::ErrorKind::InvalidInput)?;
        // Reserve at least half the deadline for the exchange. Expiring
        // before touching a pipe preserves the child and its dictionary.
        // Simulation has its own checkpoint and deadline policy.
        let mut lane = if ends.is_some() {
            timeout(self.deadline / 2, index.lock())
                .await
                .map_err(|_| {
                    self.counters[4].fetch_add(1, Relaxed);
                    io::Error::from(io::ErrorKind::TimedOut)
                })?
        } else {
            index.lock().await
        };
        // Take the pipe out of circulation until the full reply arrives.
        // Timeout or cancellation kills the child instead of reusing a partial frame.
        let (mut child, mut dictionary) = match lane.take() {
            Some(child) => child,
            None => (
                Command::new(&self.program)
                    .arg(&self.argument)
                    .env_clear()
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()?,
                Default::default(),
            ),
        };
        let raw = bytes.len();
        let packed = ends.map(|e| dictionary.pack(bytes, e));
        let bytes = packed.as_deref().unwrap_or(bytes);
        let tx = child.stdin.as_mut().unwrap();
        tx.write_u32(length(bytes.len())?).await?;
        tx.write_all(bytes).await?;
        tx.flush().await?;
        let rx = child.stdout.as_mut().unwrap();
        let n = rx.read_u32().await? as usize;
        length(n)?;
        let mut result = vec![0; n];
        rx.read_exact(&mut result).await?;
        if ends.is_some() {
            self.counters[0].fetch_add(raw as u64, Relaxed);
            self.counters[1].fetch_add(bytes.len() as u64, Relaxed);
            self.counters[5].fetch_add(result.len() as u64, Relaxed);
        }
        *lane = Some((child, dictionary));
        Ok(result)
    }
}
/// One stream per stable group. Lane zero runs locally. A candidate computes
/// the first next tick against a read-only checkpoint. Commit only after
/// validating its reply. On timeout retry locally from that same checkpoint.
pub struct Stream<S, C> {
    authority: Authority<S, C>,
    cooldown: u64,
}
pub struct Applied<R> {
    pub result: R,
    pub owner: Owner,
    pub failed_worker: Option<u64>,
}
impl<S: Clone + Serialize + DeserializeOwned, C: Clone + Serialize> Stream<S, C> {
    pub fn new(group: u64, state: S, cooldown: u64) -> Self {
        Self {
            authority: Authority::new(group, 0, state, 1),
            cooldown,
        }
    }
    pub fn owner(&self) -> Owner {
        self.authority.snapshot().owner
    }
    pub fn state(&self) -> &S {
        &self.authority.snapshot().state
    }
    /// Caller supplies monotonic milliseconds and serializes steps. Dropping
    /// an in-flight future also requires dropping the stream (session exit).
    pub async fn step<R: DeserializeOwned>(
        &mut self,
        pool: &Pool,
        desired: u64,
        now: u64,
        input: C,
        apply: fn(&mut S, C) -> R,
    ) -> Option<Applied<R>> {
        let old = self.owner();
        let tick = self.authority.snapshot().tick.checked_add(1)?;
        let sequence = self.authority.enqueue(input.clone()).ok()?;
        let deadline = now.saturating_add(pool.deadline.as_millis() as u64 + 1);
        let offer = if desired != old.worker {
            self.authority.prepare(old, desired, now, deadline).ok()
        } else {
            None
        };
        let candidate = offer.map_or(old, |o| o.target);
        let start = std::time::Instant::now();
        let remote = async {
            if candidate.worker == 0 {
                return None;
            }
            let data = serde_json::to_vec(&Step {
                owner: candidate,
                tick,
                sequence,
                state: self.state(),
                input: &input,
            })
            .ok()?;
            let reply = pool.exchange(candidate.worker, &data, None).await.ok()?;
            let r: ResultFrame<S, R> = serde_json::from_slice(&reply).ok()?;
            (r.owner == candidate && r.tick == tick && r.sequence == sequence).then_some(r)
        };
        let reply = timeout(pool.deadline, remote).await.ok().flatten();
        let end = now.saturating_add(start.elapsed().as_millis() as u64);
        let failed = candidate.worker != 0 && (reply.is_none() || end >= deadline);
        if failed {
            self.authority.recover(old, 0, end, self.cooldown).ok()?;
        } else if let Some(o) = offer {
            self.authority
                .commit(o, candidate.worker, tick - 1, end, self.cooldown)
                .ok()?;
        }
        let owner = self.owner();
        let (state, result) = match reply {
            Some(r) if !failed => (r.state, r.result),
            _ => {
                let mut state = self.state().clone();
                let result = apply(&mut state, input);
                (state, result)
            }
        };
        self.authority.publish(owner, tick, sequence, state).ok()?;
        Some(Applied {
            result,
            owner,
            failed_worker: failed.then_some(candidate.worker),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn add(s: &mut u32, n: u32) -> u32 {
        *s += n;
        *s
    }
    #[tokio::test]
    async fn queue_expiry_does_not_start_or_replace_a_child() {
        let pool = super::Pool::new(
            "missing".into(),
            "unused",
            1,
            std::time::Duration::from_millis(80),
        );
        let lane = pool.lanes[0].lock().await;
        let err = pool.exchange_timed(1, b"test", &[]).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert!(lane.is_none());
        let stats = pool.take_delivery_stats();
        assert_eq!(stats["queueTimeouts"], 1);
        assert_eq!(stats["timeouts"], 1);
        assert_eq!(pool.take_delivery_stats()["queueTimeouts"], 0);
    }
    #[tokio::test]
    async fn failed_lane_retries_once_and_cools_down() {
        let pool = Pool::new(
            PathBuf::from("/missing-worker-executable"),
            "",
            1,
            Duration::from_secs(1),
        );
        let mut stream = Stream::new(8, 0, 500);
        let first = stream.step(&pool, 1, 100, 2, add).await.unwrap();
        assert_eq!(first.failed_worker, Some(1));
        assert_eq!(first.owner.worker, 0);
        assert_eq!(first.result, 2);
        let second = stream.step(&pool, 1, 101, 3, add).await.unwrap();
        assert_eq!(second.owner, first.owner);
        assert_eq!(second.failed_worker, None);
        assert_eq!(second.result, 5);
    }
}
