//! Optional, serializable helpers. Include them in the game's checkpoint.
use alloc::{vec, vec::Vec};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Turns {
    players: u32,
    seat: u32,
    reversed: bool,
}
impl Turns {
    pub fn new(players: u32) -> Self {
        assert!(players > 0);
        Self {
            players,
            seat: 0,
            reversed: false,
        }
    }
    pub fn current(&self) -> u32 {
        self.seat
    }
    pub fn reverse(&mut self) {
        self.reversed = !self.reversed
    }
    pub fn next(&mut self) -> u32 {
        self.skip(1)
    }
    pub fn skip(&mut self, count: u32) -> u32 {
        let n = self.players as u64;
        let delta = if self.reversed {
            n - count as u64 % n
        } else {
            count as u64
        };
        self.seat = ((self.seat as u64 + delta) % n) as u32;
        self.seat
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Score(Vec<i32>);
impl Score {
    pub fn new(players: u32) -> Self {
        Self(vec![0; players as usize])
    }
    pub fn get(&self, seat: u32) -> Option<i32> {
        self.0.get(seat as usize).copied()
    }
    pub fn add(&mut self, seat: u32, points: i32) -> Option<i32> {
        let v = self.0.get_mut(seat as usize)?;
        *v = v.checked_add(points)?;
        Some(*v)
    }
    pub fn leaders(&self) -> Vec<u32> {
        let max = self.0.iter().max();
        self.0
            .iter()
            .enumerate()
            .filter_map(|(i, v)| (Some(v) == max).then_some(i as u32))
            .collect()
    }
}
/// SplitMix64 for reproducible gameplay randomness.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn draw(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^ (x >> 31)
    }
    pub fn below(&mut self, limit: u32) -> u32 {
        assert!(limit > 0);
        let n = limit as u64;
        loop {
            let x = self.draw();
            if x >= n.wrapping_neg() % n {
                return (x % n) as u32;
            }
        }
    }
    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below((i + 1) as u32) as usize)
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Phase<P> {
    pub round: u32,
    pub phase: P,
    pub deadline_ms: Option<u64>,
}
impl<P> Phase<P> {
    pub fn new(phase: P) -> Self {
        Self {
            round: 1,
            phase,
            deadline_ms: None,
        }
    }
    pub fn enter(&mut self, phase: P, now: u64, duration: Option<u64>) {
        self.phase = phase;
        self.deadline_ms = duration.map(|d| now.saturating_add(d))
    }
    pub fn expired(&self, now: u64) -> bool {
        self.deadline_ms.is_some_and(|d| now >= d)
    }
    pub fn next_round(&mut self, phase: P) {
        self.round = self.round.saturating_add(1);
        self.enter(phase, 0, None)
    }
}
/// One private choice per seat. Reveal only when all required seats have acted.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Choices<T>(Vec<Option<T>>);
impl<T> Choices<T> {
    pub fn new(players: u32) -> Self {
        Self((0..players).map(|_| None).collect())
    }
    pub fn submit(&mut self, seat: u32, value: T) -> bool {
        match self.0.get_mut(seat as usize) {
            Some(slot @ None) => {
                *slot = Some(value);
                true
            }
            _ => false,
        }
    }
    pub fn own(&self, seat: u32) -> Option<&T> {
        self.0.get(seat as usize)?.as_ref()
    }
    pub fn reveal(&self) -> Option<Vec<&T>> {
        self.0.iter().map(Option::as_ref).collect()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Teams(Vec<u32>);
impl Teams {
    pub fn balanced(players: u32, count: u32) -> Self {
        assert!(count > 0);
        Self((0..players).map(|i| i % count).collect())
    }
    pub fn team(&self, seat: u32) -> Option<u32> {
        self.0.get(seat as usize).copied()
    }
    pub fn members(&self, team: u32) -> impl Iterator<Item = u32> + '_ {
        self.0
            .iter()
            .enumerate()
            .filter_map(move |(i, t)| (*t == team).then_some(i as u32))
    }
}
/// Return this as the nonterminal advance result to select fixed ticks or idle
/// processing and optionally request a one-shot timer at absolute match time.
pub fn schedule(realtime: bool, wake_at_ms: Option<u64>) -> serde_json::Value {
    serde_json::json!({"$arena":{"realtime":realtime,"wakeAtMs":wake_at_ms}})
}

/// Request a recovery image after this advance, preserving the next schedule.
pub fn checkpoint(realtime: bool, wake_at_ms: Option<u64>) -> serde_json::Value {
    serde_json::json!({"$arena":{"realtime":realtime,"wakeAtMs":wake_at_ms,"checkpoint":true}})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mechanics() {
        let mut t = Turns::new(3);
        t.reverse();
        assert_eq!(t.next(), 2);
        assert_eq!(t.skip(2), 0);
        let mut s = Score::new(2);
        assert_eq!(s.leaders(), vec![0, 1]);
        s.add(1, i32::MAX);
        assert_eq!(s.add(1, 1), None);
        assert_eq!(s.leaders(), vec![1]);
        let mut p = Phase::new("wait");
        p.enter("act", 1, Some(20));
        assert!(!p.expired(20) && p.expired(21));
        p.next_round("wait");
        assert_eq!(p.round, 2);
        let mut c = Choices::new(2);
        assert!(c.submit(0, 42));
        assert!(!c.submit(0, 43));
        assert!(c.reveal().is_none());
        c.submit(1, 3);
        assert_eq!(c.reveal().unwrap(), vec![&42, &3]);
        assert_eq!(
            Teams::balanced(5, 2).members(0).collect::<Vec<_>>(),
            vec![0, 2, 4]
        );
        let mut r = Rng::new(0);
        r.below(2);
        let mut restored: Rng = serde_json::from_slice(&serde_json::to_vec(&r).unwrap()).unwrap();
        let mut a = [1, 2, 3, 4];
        let mut b = a;
        r.shuffle(&mut a);
        restored.shuffle(&mut b);
        assert_eq!(a, b);
    }
}
