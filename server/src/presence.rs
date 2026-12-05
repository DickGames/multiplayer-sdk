//! Bounded instances with transient, allowlisted actions. The host authenticates
//! connections, supplies display metadata and chooses the room and action set.
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};
pub type Pose = [f32; 4];
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pose: Pose,
    code: String,
    target: u32,
}
#[derive(Deserialize)]
#[serde(untagged)]
pub enum Input {
    Move(Pose),
    Act(Action),
}
#[derive(Clone, Serialize, Debug, PartialEq)]
pub struct Signal(pub u64, pub String, pub u32);
struct Event {
    signal: Signal,
    at: Instant,
    to: HashSet<u32>,
}
struct Peer<T> {
    meta: T,
    pose: Option<Pose>,
    seq: u64,
    event: Option<Event>,
}
#[derive(Clone, Debug)]
pub struct Visit {
    pub id: u32,
    room: String,
    instance: usize,
}
pub struct Rooms<T> {
    capacity: usize,
    cooldown: Duration,
    ttl: Duration,
    codes: HashSet<String>,
    rooms: HashMap<String, HashMap<usize, HashMap<u32, Peer<T>>>>,
    next: u32,
}
impl<T> Rooms<T> {
    pub fn new(capacity: usize, cooldown: Duration, ttl: Duration, codes: &[&str]) -> Self {
        assert!(capacity > 0);
        Self {
            capacity,
            cooldown,
            ttl,
            codes: codes.iter().map(|s| s.to_string()).collect(),
            rooms: HashMap::new(),
            next: 0,
        }
    }
    pub fn join(&mut self, room: &str, meta: T) -> Visit {
        let instances = self.rooms.entry(room.into()).or_default();
        let instance = instances
            .iter()
            .filter(|(_, p)| p.len() < self.capacity)
            .map(|(k, _)| *k)
            .min()
            .unwrap_or_else(|| {
                (0..=instances.len())
                    .find(|k| !instances.contains_key(k))
                    .unwrap()
            });
        let peers = instances.entry(instance).or_default();
        loop {
            self.next = self.next % 16777215 + 1;
            if !peers.contains_key(&self.next) {
                break;
            }
        }
        let id = self.next;
        peers.insert(
            id,
            Peer {
                meta,
                pose: None,
                seq: 0,
                event: None,
            },
        );
        Visit {
            id,
            room: room.into(),
            instance,
        }
    }
    pub fn leave(&mut self, v: &Visit) {
        if let Some(instances) = self.rooms.get_mut(&v.room) {
            if let Some(peers) = instances.get_mut(&v.instance) {
                peers.remove(&v.id);
                for peer in peers.values_mut() {
                    if let Some(e) = &mut peer.event {
                        e.to.remove(&v.id);
                    }
                }
                if peers.is_empty() {
                    instances.remove(&v.instance);
                }
            }
            if instances.is_empty() {
                self.rooms.remove(&v.room);
            }
        }
    }
    /// Invalid actions are ignored without interrupting movement. Invalid poses fail closed.
    pub fn update(&mut self, v: &Visit, input: Input, now: Instant) -> bool {
        let Some(peers) = self
            .rooms
            .get_mut(&v.room)
            .and_then(|r| r.get_mut(&v.instance))
        else {
            return false;
        };
        let (pose, action) = match input {
            Input::Move(p) => (p, None),
            Input::Act(a) => (a.pose, Some(a)),
        };
        if !pose.iter().all(|x| x.is_finite()) {
            return false;
        }
        let Some(peer) = peers.get_mut(&v.id) else {
            return false;
        };
        peer.pose = Some(pose);
        let Some(a) = action else { return true };
        if !self.codes.contains(&a.code)
            || peer
                .event
                .as_ref()
                .is_some_and(|e| now.saturating_duration_since(e.at) < self.cooldown)
        {
            return true;
        }
        let to = if a.target == 0 {
            peers.keys().copied().collect()
        } else if a.target != v.id && peers.contains_key(&a.target) {
            HashSet::from([v.id, a.target])
        } else {
            return true;
        };
        let peer = peers.get_mut(&v.id).unwrap();
        peer.seq += 1;
        peer.event = Some(Event {
            signal: Signal(peer.seq, a.code, a.target),
            at: now,
            to,
        });
        true
    }
    pub fn snapshot<'a>(
        &'a self,
        v: &Visit,
        now: Instant,
    ) -> Vec<(u32, &'a T, Pose, Option<&'a Signal>)> {
        let Some(peers) = self.rooms.get(&v.room).and_then(|r| r.get(&v.instance)) else {
            return vec![];
        };
        if !peers.contains_key(&v.id) {
            return vec![];
        }
        peers
            .iter()
            .filter_map(|(&id, p)| {
                let event = p
                    .event
                    .as_ref()
                    .filter(|e| {
                        now.saturating_duration_since(e.at) < self.ttl && e.to.contains(&v.id)
                    })
                    .map(|e| &e.signal);
                Some((id, &p.meta, p.pose?, event))
            })
            .collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn act(code: &str, target: u32) -> Input {
        Input::Act(Action {
            pose: [0.; 4],
            code: code.into(),
            target,
        })
    }
    #[test]
    fn audience_expiry_and_limits() {
        let mut r = Rooms::new(
            3,
            Duration::from_secs(2),
            Duration::from_secs(4),
            &["a", "b"],
        );
        let t = Instant::now();
        let a = r.join("x", ());
        let b = r.join("x", ());
        let c = r.join("x", ());
        let d = r.join("x", ());
        let e = r.join("y", ());
        for bad in [act("free text", 0), act("a", d.id), act("a", e.id)] {
            r.update(&a, bad, t);
            assert!(r.snapshot(&a, t)[0].3.is_none())
        }
        r.update(&a, act("a", b.id), t);
        r.update(&a, act("b", 0), t);
        assert_eq!(r.snapshot(&b, t)[0].3.unwrap().1, "a");
        assert!(r.snapshot(&c, t)[0].3.is_none());
        assert!(r.snapshot(&d, t).is_empty());
        let t = t + Duration::from_secs(4);
        assert!(r.snapshot(&b, t)[0].3.is_none());
        r.update(&a, act("b", 0), t);
        assert!(r.snapshot(&c, t)[0].3.is_some());
        r.leave(&b);
        let f = r.join("x", ());
        assert!(r.snapshot(&f, t)[0].3.is_none());
        r.leave(&a);
        assert!(r.snapshot(&c, t).is_empty());
        assert!(
            serde_json::from_str::<Input>(r#"{"pose":[0,0,0,0],"code":"a","target":0,"text":"x"}"#)
                .is_err()
        );
    }
}

impl Input {
    pub fn pose(&self) -> &Pose {
        match self {
            Self::Move(p) => p,
            Self::Act(a) => &a.pose,
        }
    }
}
