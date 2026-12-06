use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

#[derive(Default)]
pub struct Metrics {
    step: DurationSamples,
    delay: DurationSamples,
    missed: AtomicU64,
    sockets: AtomicU64,
}
/// Rolling percentiles in microseconds over the most recent 4096 observations.
#[derive(Default)]
pub struct DurationSamples(Mutex<VecDeque<u64>>);
impl DurationSamples {
    pub fn record(&self, d: Duration) {
        let mut ring = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if ring.len() == 4096 {
            ring.pop_front();
        }
        ring.push_back(d.as_micros().min(u64::MAX as u128) as u64);
    }
    pub fn percentiles(&self) -> Value {
        let mut values: Vec<_> = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect();
        values.sort_unstable();
        let percentile = |p: usize| {
            values
                .get((values.len() * p).div_ceil(100).saturating_sub(1))
                .copied()
        };
        json!({"samples":values.len(),"p50":percentile(50),"p95":percentile(95),"p99":percentile(99)})
    }
}
pub struct SocketGuard(Arc<Metrics>);
impl Drop for SocketGuard {
    fn drop(&mut self) {
        self.0.sockets.fetch_sub(1, Ordering::Relaxed);
    }
}
impl Metrics {
    pub fn socket(self: &Arc<Self>) -> SocketGuard {
        self.sockets.fetch_add(1, Ordering::Relaxed);
        SocketGuard(self.clone())
    }
    pub fn step(&self, elapsed: Duration) {
        self.step.record(elapsed);
    }
    pub fn delay(&self, late: Duration, period: Duration) {
        self.delay.record(late);
        self.missed.fetch_add(
            (late.as_nanos() / period.as_nanos()) as u64,
            Ordering::Relaxed,
        );
    }
    pub async fn append(&self, state: &mut Value) {
        state["wasmStepUs"] = self.step.percentiles();
        state["tickDelayUs"] = self.delay.percentiles();
        state["missedTicks"] = json!(self.missed.load(Ordering::Relaxed));
        state["activeSockets"] = json!(self.sockets.load(Ordering::Relaxed));
        state["residentBytes"] = json!(
            tokio::task::spawn_blocking(resident_bytes)
                .await
                .ok()
                .flatten()
        );
    }
}
#[cfg(target_os = "linux")]
fn resident_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)
}
#[cfg(target_os = "macos")]
fn resident_bytes() -> Option<u64> {
    let out = std::process::Command::new("/bin/ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    std::str::from_utf8(&out.stdout)
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn resident_bytes() -> Option<u64> {
    None
}
