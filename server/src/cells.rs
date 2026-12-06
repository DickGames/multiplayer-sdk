//! A cell is an index bucket, never an ownership or admission boundary.
use crate::presence::Pose;
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
pub struct Interest {
    pub cell_size: f32,
    pub near: f32,
    pub enter: f32,
    pub leave: f32,
    pub far_interval: Duration,
}
impl Interest {
    pub(crate) fn valid(self) -> bool {
        [self.cell_size, self.near, self.enter, self.leave]
            .into_iter()
            .all(|n| n.is_finite() && n > 0.)
            && self.near <= self.enter
            && self.enter <= self.leave
            && self.leave / self.cell_size <= 64.
    }
}
type Cell = (i32, i32);
pub(crate) struct Grid {
    pub policy: Interest,
    cells: HashMap<Cell, HashSet<u32>>,
    positions: HashMap<u32, Cell>,
    labels: HashMap<u32, String>,
    regions: HashMap<String, HashSet<u32>>,
}
impl Grid {
    pub fn new(policy: Interest) -> Self {
        assert!(policy.valid(), "Invalid spatial interest policy");
        Self {
            policy,
            cells: HashMap::new(),
            positions: HashMap::new(),
            labels: HashMap::new(),
            regions: HashMap::new(),
        }
    }
    fn cell(&self, x: f32, z: f32) -> Cell {
        let index = |v: f32| (f64::from(v) / f64::from(self.policy.cell_size)).floor() as i32;
        (index(x), index(z))
    }
    fn unlabel(&mut self, id: u32) {
        if let Some(label) = self.labels.remove(&id) {
            let members = self.regions.get_mut(&label).unwrap();
            members.remove(&id);
            if members.is_empty() {
                self.regions.remove(&label);
            }
        }
    }
    pub fn label(&mut self, id: u32, label: &str) {
        if !self.positions.contains_key(&id) || self.labels.get(&id).is_some_and(|s| s == label) {
            return;
        }
        self.unlabel(id);
        self.labels.insert(id, label.into());
        self.regions.entry(label.into()).or_default().insert(id);
    }
    pub fn region(&self, id: u32) -> Option<(&str, &HashSet<u32>)> {
        let label = self.labels.get(&id)?;
        Some((label, self.regions.get(label)?))
    }
    pub fn remove(&mut self, id: u32) {
        self.unlabel(id);
        self.remove_cell(id);
    }
    fn remove_cell(&mut self, id: u32) {
        if let Some(old) = self.positions.remove(&id) {
            let bucket = self.cells.get_mut(&old).unwrap();
            bucket.remove(&id);
            if bucket.is_empty() {
                self.cells.remove(&old);
            }
        }
    }
    pub fn update(&mut self, id: u32, p: Pose) {
        let next = self.cell(p[0], p[2]);
        if self.positions.get(&id) == Some(&next) {
            return;
        }
        self.remove_cell(id);
        self.cells.entry(next).or_default().insert(id);
        self.positions.insert(id, next);
    }
    pub fn candidates(&self, p: Pose) -> Vec<u32> {
        let (x, z) = self.cell(p[0], p[2]);
        let n = (f64::from(self.policy.leave) / f64::from(self.policy.cell_size)).ceil() as i32;
        let mut ids = Vec::new();
        for i in x.saturating_sub(n)..=x.saturating_add(n) {
            for j in z.saturating_sub(n)..=z.saturating_add(n) {
                if let Some(bucket) = self.cells.get(&(i, j)) {
                    ids.extend(bucket);
                }
            }
        }
        ids
    }
}
pub(crate) fn distance(a: Pose, b: Pose) -> f32 {
    (a[0] - b[0]).hypot(a[2] - b[2])
}

/// Keep one per recipient. Only coordinates are sampled less often. The host
/// must always re-evaluate authorization, actions and encounter proofs live.
#[derive(Default)]
pub struct Subscription {
    owner: Option<u32>,
    poses: HashMap<u32, (Pose, Instant)>,
}
impl Subscription {
    pub(crate) fn bind(&mut self, id: u32) {
        if self.owner != Some(id) {
            self.poses.clear();
            self.owner = Some(id);
        }
    }
    pub(crate) fn contains(&self, id: u32) -> bool {
        self.poses.contains_key(&id)
    }
    pub(crate) fn retain(&mut self, ids: &HashSet<u32>) {
        self.poses.retain(|id, _| ids.contains(id))
    }
    pub(crate) fn sample(&mut self, id: u32, p: Pose, now: Instant, interval: Duration) -> Pose {
        let entry = self.poses.entry(id).or_insert((p, now));
        if now.saturating_duration_since(entry.1) >= interval || now < entry.1 {
            *entry = (p, now);
        }
        entry.0
    }
}
