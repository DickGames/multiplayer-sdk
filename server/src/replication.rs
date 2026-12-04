use bytes::Bytes;
use std::sync::OnceLock;
pub struct Frame<P> {
    pub revision: u64,
    previous: u64,
    roster_revision: u64,
    players: Vec<P>,
    poses: Vec<[u8; 8]>,
    changed_at: Vec<u64>,
    delta: Bytes,
    roster: OnceLock<Bytes>,
}

impl<P> Default for Frame<P> {
    fn default() -> Self {
        Self {
            revision: 0,
            previous: 0,
            roster_revision: 0,
            players: vec![],
            poses: vec![],
            changed_at: vec![],
            delta: Bytes::new(),
            roster: OnceLock::new(),
        }
    }
}
pub trait Replica: Sized {
    fn same_slot(&self, other: &Self) -> bool;
    fn position(&self) -> [f32; 3];
    fn roster(players: &[Self]) -> Bytes;
    fn motion(data: Bytes) -> Bytes;
}
pub fn pose(slot: usize, [x, z, yaw]: [f32; 3]) -> [u8; 8] {
    let x = ((x * 100.).round() as i32).to_le_bytes();
    let z = ((z * 100.).round() as i32).to_le_bytes();
    let yaw = (yaw / std::f32::consts::TAU * 256.).round() as i32 as u8;
    [slot as u8, x[0], x[1], x[2], z[0], z[1], z[2], yaw]
}
impl<P: Replica> Frame<P> {
    pub fn next(&self, revision: u64, players: Vec<P>) -> Self {
        assert!(players.len() <= 255);
        let same_roster = self.players.len() == players.len()
            && self
                .players
                .iter()
                .zip(&players)
                .all(|(a, b)| a.same_slot(b));
        let poses: Vec<_> = players
            .iter()
            .enumerate()
            .map(|(i, p)| pose(i, p.position()))
            .collect();
        let changed_at = poses
            .iter()
            .enumerate()
            .map(|(i, p)| {
                if same_roster && *p == self.poses[i] {
                    self.changed_at[i]
                } else {
                    revision
                }
            })
            .collect();
        let mut next = Frame {
            revision,
            previous: self.revision,
            roster_revision: if same_roster {
                self.roster_revision
            } else {
                revision
            },
            players,
            poses,
            changed_at,
            ..Default::default()
        };
        if same_roster {
            next.delta = next.encode_since(self.revision);
        }
        next
    }

    fn encode_since(&self, revision: u64) -> Bytes {
        let mut out = Vec::new();
        for (pose, changed) in self.poses.iter().zip(&self.changed_at) {
            if *changed <= revision {
                continue;
            }
            if out.is_empty() {
                out.extend_from_slice(b"DG\x01\x00");
                out.extend_from_slice(&(self.revision as u32).to_le_bytes());
            }
            out.extend_from_slice(pose);
            out[3] += 1;
        }
        if out.is_empty() {
            Bytes::new()
        } else {
            P::motion(out.into())
        }
    }

    pub fn message(&self, since: Option<u64>) -> Option<Bytes> {
        if since.is_none_or(|rev| rev < self.roster_revision) {
            let roster = self.roster.get_or_init(|| P::roster(&self.players));
            return Some(roster.clone());
        }
        let since = since.unwrap();
        let data = if since == self.previous {
            self.delta.clone()
        } else {
            // A slow socket skipped ticks. Include the latest pose of EVERY slot
            // changed since its last write, even if that avatar has since stopped.
            self.encode_since(since)
        };
        (!data.is_empty()).then_some(data)
    }
}

/// Select a recipient-specific roster before computing its frame. Keep a
/// separate baseline per visibility group so hidden entries never leak.
pub fn visible<T: Replica + Clone>(items: &[T], center: [f32; 2], radius: f32) -> Vec<T> {
    items
        .iter()
        .filter(|p| {
            let [x, z, _] = p.position();
            (x - center[0]).hypot(z - center[1]) <= radius
        })
        .cloned()
        .collect()
}

/// Publish only changed snapshots. Take the revision and ordered roster under
/// the same application lock. One publisher owns each visibility group.
pub async fn publish<P: Replica, F: Future<Output = (u64, Vec<P>)>>(
    frames: &tokio::sync::watch::Sender<std::sync::Arc<Frame<P>>>,
    period: std::time::Duration,
    revision: impl Fn() -> u64,
    snapshot: impl Fn() -> F,
) {
    let mut tick = tokio::time::interval(period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let previous = frames.borrow().clone();
        if previous.revision == revision() {
            continue;
        }
        let (revision, players) = snapshot().await;
        frames.send_replace(previous.next(revision, players).into());
    }
}

/// One per recipient. Reset on travel or reconnect to require a fresh roster.
pub struct Delivery {
    minimum: u64,
    delivered: Option<u64>,
}

impl Delivery {
    pub fn from_revision(minimum: u64) -> Self {
        Self {
            minimum,
            delivered: None,
        }
    }

    /// Advance only after a successful write, including when cancelled mid-send.
    pub async fn send<P: Replica, F: Future<Output = bool>>(
        &mut self,
        frame: &Frame<P>,
        write: impl FnOnce(Bytes) -> F,
    ) -> bool {
        if frame.revision < self.minimum || self.delivered.is_some_and(|r| frame.revision <= r) {
            return true;
        }
        if let Some(bytes) = frame.message(self.delivered) {
            if !write(bytes).await {
                return false;
            }
        }
        self.delivered = Some(frame.revision);
        true
    }
}

#[cfg(test)]
mod delivery_tests {
    use super::*;

    struct Actor(u8, f32);
    impl Replica for Actor {
        fn same_slot(&self, other: &Self) -> bool {
            self.0 == other.0
        }
        fn position(&self) -> [f32; 3] {
            [self.1, 0., 0.]
        }
        fn roster(_: &[Self]) -> Bytes {
            Bytes::from_static(b"roster")
        }
        fn motion(data: Bytes) -> Bytes {
            data
        }
    }

    #[tokio::test]
    async fn skips_stale_frames_and_retries_from_last_success() {
        let initial = Frame::default().next(1, vec![Actor(1, 0.), Actor(2, 0.)]);
        let first = initial.next(2, vec![Actor(1, 1.), Actor(2, 0.)]);
        let second = first.next(3, vec![Actor(1, 2.), Actor(2, 0.)]);
        let third = second.next(4, vec![Actor(1, 2.), Actor(2, 1.)]);
        let replaced = third.next(5, vec![Actor(3, 2.), Actor(2, 1.)]);
        let mut cursor = Delivery::from_revision(2);
        assert!(cursor.send(&initial, |_| async { panic!() }).await);
        assert!(
            cursor
                .send(&first, |b| async move { b == &b"roster"[..] })
                .await
        );
        assert!(!cursor.send(&second, |_| async { false }).await);
        assert!(cursor.send(&third, |b| async move { b[3] == 2 }).await);
        assert!(
            cursor
                .send(&replaced, |b| async move { b == &b"roster"[..] })
                .await
        );
    }
}
