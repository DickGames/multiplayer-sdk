//! Single-flight room loading. Different keys may load concurrently.
use std::{collections::HashMap, future::Future, hash::Hash, sync::Arc, time::Duration};
use tokio::sync::{Mutex, OnceCell};
type Slot<V> = Arc<OnceCell<Arc<V>>>;
pub struct Rooms<K, V>(Mutex<HashMap<K, Slot<V>>>);
impl<K, V> Default for Rooms<K, V> {
    fn default() -> Self {
        Self(Mutex::new(HashMap::new()))
    }
}
impl<K: Eq + Hash, V> Rooms<K, V> {
    pub async fn load<E, F: Future<Output = Result<Arc<V>, E>>>(
        &self,
        key: K,
        create: impl FnOnce() -> F,
    ) -> Result<Arc<V>, E> {
        let slot = self.0.lock().await.entry(key).or_default().clone();
        slot.get_or_try_init(create).await.cloned()
    }
    /// Never evict an active handle or a loader, including concurrent waiters.
    pub async fn unload(&self, can_drop: impl Fn(&V) -> bool) {
        self.0.lock().await.retain(|_, slot| {
            Arc::strong_count(slot) > 1
                || slot
                    .get()
                    .is_some_and(|v| Arc::strong_count(v) > 1 || !can_drop(v))
        });
    }
}
/// Return remaining movement credit only when the step fits the budget.
/// Geometry and authorization must also pass before the caller commits it.
pub fn movement_credit(
    previous: f32,
    elapsed: Duration,
    speed: f32,
    cap: f32,
    distance: f32,
    tolerance: f32,
) -> Option<f32> {
    if ![previous, speed, cap, distance, tolerance]
        .iter()
        .all(|x| x.is_finite() && *x >= 0.)
    {
        return None;
    }
    let budget = (previous + elapsed.as_secs_f32() * speed).min(cap);
    (distance <= budget + tolerance).then_some((budget - distance).max(0.))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn one_owner() {
        let rooms = Rooms::default();
        let a = rooms
            .load(1, || async { Ok::<_, ()>(Arc::new(5)) })
            .await
            .unwrap();
        rooms.unload(|_| true).await;
        let b = rooms.load(1, || async { Err(()) }).await.unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        drop((a, b));
        rooms.unload(|_| true).await;
        assert!(rooms.load(1, || async { Err(()) }).await.is_err());
    }
}

/// One authoritative membership index per world. Validate the destination
/// before dropping the source. Hold the world's lock across each transfer.
pub struct Zones<Player, Zone> {
    limits: HashMap<Zone, usize>,
    location: HashMap<Player, Zone>,
    counts: HashMap<Zone, usize>,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Admission {
    UnknownZone,
    Full,
}
impl<P: Eq + Hash, Z: Eq + Hash + Clone> Zones<P, Z> {
    pub fn new(limits: impl IntoIterator<Item = (Z, usize)>) -> Self {
        Self {
            limits: limits.into_iter().collect(),
            location: HashMap::new(),
            counts: HashMap::new(),
        }
    }
    pub fn zone(&self, p: &P) -> Option<&Z> {
        self.location.get(p)
    }
    pub fn count(&self, z: &Z) -> usize {
        self.counts.get(z).copied().unwrap_or(0)
    }
    pub fn leave(&mut self, p: &P) -> Option<Z> {
        let old = self.location.remove(p)?;
        *self.counts.get_mut(&old).unwrap() -= 1;
        Some(old)
    }
    pub fn enter(&mut self, p: P, z: Z) -> Result<(), Admission> {
        if self.zone(&p) == Some(&z) {
            return Ok(());
        }
        if self.count(&z) >= *self.limits.get(&z).ok_or(Admission::UnknownZone)? {
            return Err(Admission::Full);
        }
        self.leave(&p);
        *self.counts.entry(z.clone()).or_default() += 1;
        self.location.insert(p, z);
        Ok(())
    }
}
#[test]
fn full_destination_preserves_source() {
    let mut z = Zones::new([("a", 1), ("b", 1)]);
    z.enter(1, "a").unwrap();
    z.enter(2, "b").unwrap();
    assert_eq!(z.enter(1, "b"), Err(Admission::Full));
    assert_eq!(z.zone(&1), Some(&"a"));
    z.leave(&2);
    z.enter(1, "b").unwrap();
    assert_eq!(z.count(&"a"), 0);
}
