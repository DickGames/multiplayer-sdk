//! Read-only geometry queries for private child processes. Only numeric IDs and
//! horizontal coordinates cross the pipe. Authorization stays with Rooms.
use crate::{
    cells::{Cell, Grid, Interest},
    presence::Pose,
    workers::{Pool, serve_frames},
};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, OnceLock},
};

#[derive(Default)]
pub(crate) struct Bucket {
    points: HashMap<u32, [f32; 2]>,
    frozen: OnceLock<Arc<Vec<u8>>>,
}
impl Bucket {
    pub fn put(&mut self, id: u32, p: Pose) {
        let point = [p[0], p[2]];
        if self.points.insert(id, point) != Some(point) {
            self.frozen.take();
        }
    }
    pub fn remove(&mut self, id: u32) -> bool {
        self.points.remove(&id);
        self.frozen.take();
        self.points.is_empty()
    }
    pub fn ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.points.keys().copied()
    }
    fn freeze(&self) -> Arc<Vec<u8>> {
        self.frozen
            .get_or_init(|| {
                let mut bytes = Vec::with_capacity(self.points.len() * 12);
                let mut ids = self.ids().collect::<Vec<_>>();
                ids.sort_unstable();
                for id in ids {
                    bytes.extend(id.to_le_bytes());
                    for x in self.points[&id] {
                        bytes.extend(x.to_le_bytes())
                    }
                }
                Arc::new(bytes)
            })
            .clone()
    }
}
pub struct Query {
    viewer: u32,
    origin: Pose,
    policy: Interest,
    cells: Vec<(Cell, Arc<Vec<u8>>)>,
}
pub struct Selection {
    query: Query,
    ranked: Vec<(u32, f32)>,
}
impl Grid {
    pub(crate) fn query(&self, viewer: u32, origin: Pose) -> Query {
        Query {
            viewer,
            origin,
            policy: self.policy,
            cells: self
                .neighborhood(origin)
                .map(|(k, b)| (k, b.freeze()))
                .collect(),
        }
    }
}
impl Selection {
    pub(crate) fn current(
        self,
        grid: &Grid,
        viewer: u32,
        origin: Pose,
    ) -> Option<(Vec<(u32, f32)>, bool)> {
        let q = self.query;
        if q.viewer != viewer
            || q.origin[0] != origin[0]
            || q.origin[2] != origin[2]
            || q.policy.leave != grid.policy.leave
        {
            return None;
        }
        let live = grid.query(viewer, origin);
        if q.cells.len() == live.cells.len()
            && q.cells
                .iter()
                .zip(&live.cells)
                .all(|((a, x), (b, y))| a == b && Arc::ptr_eq(x, y))
        {
            return Some((self.ranked, false));
        }
        // Diff only changed buckets. An ID may cross between two dirty cells,
        // so collect all old positions before consuming the current ones.
        let mut old = HashMap::new();
        let mut fresh = Vec::new();
        let mut unchanged = false;
        for (key, bytes) in &q.cells {
            if live
                .cells
                .binary_search_by_key(key, |p| p.0)
                .is_ok_and(|i| Arc::ptr_eq(bytes, &live.cells[i].1))
            {
                unchanged = true;
                continue;
            }
            for b in bytes.chunks_exact(12) {
                old.insert(word(b), &b[4..]);
            }
        }
        for (key, bytes) in &live.cells {
            if q.cells
                .binary_search_by_key(key, |p| p.0)
                .is_ok_and(|i| Arc::ptr_eq(bytes, &q.cells[i].1))
            {
                continue;
            }
            for b in bytes.chunks_exact(12) {
                let id = word(b);
                if old.get(&id) == Some(&&b[4..]) {
                    old.remove(&id);
                    unchanged = true;
                    continue;
                }
                let d = (origin[0] - number(&b[4..])).hypot(origin[2] - number(&b[8..]));
                if d <= grid.policy.leave {
                    fresh.push((id, d))
                }
            }
        }
        if !unchanged {
            return None;
        }
        let mut ranked = self.ranked;
        ranked.retain(|(id, _)| !old.contains_key(id));
        ranked.extend(fresh);
        ranked.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
        Some((ranked, true))
    }
}
impl Query {
    fn wire(&self) -> (Vec<u8>, Vec<usize>) {
        let mut bytes = Vec::new();
        for x in [self.origin[0], self.origin[2], self.policy.leave] {
            bytes.extend(x.to_le_bytes())
        }
        let mut ends = vec![12];
        for (_, cell) in &self.cells {
            // Stable cell-local blocks fit one dictionary slot each.
            for chunk in cell.chunks(12 * 80) {
                bytes.extend(chunk);
                ends.push(bytes.len())
            }
        }
        (bytes, ends)
    }
    pub async fn run(self, pool: &Pool) -> Option<Selection> {
        if pool.count() == 0 {
            return None;
        }
        let lane = 1 + u64::from(self.viewer) % pool.count() as u64;
        let (bytes, ends) = self.wire();
        let reply = pool.exchange_timed(lane, &bytes, &ends).await.ok()?;
        if reply.len() % 8 != 0 {
            return None;
        }
        let ranked = reply
            .chunks_exact(8)
            .map(|b| (word(b), number(&b[4..])))
            .collect();
        Some(Selection {
            query: self,
            ranked,
        })
    }
}
fn word(b: &[u8]) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}
fn number(b: &[u8]) -> f32 {
    f32::from_bits(word(b))
}
fn rank(bytes: &[u8]) -> io::Result<Vec<u8>> {
    if bytes.len() < 12 || bytes.len() % 12 != 0 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let (x, z, r) = (number(bytes), number(&bytes[4..]), number(&bytes[8..]));
    let mut ranked = bytes[12..]
        .chunks_exact(12)
        .filter_map(|b| {
            let d = (x - number(&b[4..])).hypot(z - number(&b[8..]));
            (d <= r).then_some((word(b), d))
        })
        .collect::<Vec<_>>();
    ranked.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    let mut out = Vec::with_capacity(ranked.len() * 8);
    for (id, d) in ranked {
        out.extend(id.to_le_bytes());
        out.extend(d.to_le_bytes())
    }
    Ok(out)
}
pub fn serve() -> io::Result<()> {
    let mut dict = crate::dictionary::Dictionary::default();
    serve_frames(|bytes| rank(&dict.unpack(bytes)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn frozen_cells_share_bytes_and_fence_horizontal_changes() {
        let mut g = Grid::new(Interest {
            cell_size: 24.,
            near: 18.,
            enter: 48.,
            leave: 56.,
            far_interval: std::time::Duration::ZERO,
        });
        let p = [0.; 4];
        g.update(1, p);
        g.update(3, [-1., 0., 0., 0.]);
        g.update(2, [1., 0., 0., 0.]);
        g.update(4, [58., 0., 0., 0.]);
        let q = g.query(1, p);
        let (bytes, ends) = q.wire();
        let mut tx = crate::dictionary::Dictionary::default();
        let mut rx = crate::dictionary::Dictionary::default();
        assert_eq!(rx.unpack(&tx.pack(&bytes, &ends)).unwrap(), bytes);
        let repeated = tx.pack(&bytes, &ends);
        assert!(repeated.len() < bytes.len());
        assert_eq!(rx.unpack(&repeated).unwrap(), bytes);
        let reply = rank(&bytes).unwrap();
        assert_eq!(
            reply.chunks_exact(8).map(word).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        g.update(2, [1., 2., 0., 3.]);
        let result = |query: Query| {
            let reply = rank(&query.wire().0).unwrap();
            Selection {
                query,
                ranked: reply
                    .chunks_exact(8)
                    .map(|b| (word(b), number(&b[4..])))
                    .collect(),
            }
        };
        assert!(!result(q).current(&g, 1, p).unwrap().1);
        let q = g.query(1, p);
        g.update(2, [-25., 2., 0., 3.]);
        g.update(4, [1., 0., 0., 0.]);
        g.update(5, [0., 0., 25., 0.]);
        g.remove(3);
        let (fixed, repaired) = result(q).current(&g, 1, p).unwrap();
        assert!(repaired);
        assert_eq!(fixed, vec![(1, 0.), (4, 1.), (2, 25.), (5, 25.)]);
        assert_eq!(fixed, result(g.query(1, p)).ranked);
        let q = g.query(1, p);
        g.update(1, [1., 0., 0., 0.]);
        assert!(result(q).current(&g, 1, [1., 0., 0., 0.]).is_none());
    }
}
