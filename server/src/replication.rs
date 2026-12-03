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
