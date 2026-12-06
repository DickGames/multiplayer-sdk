//! Spatial worlds or bounded instances with transient, allowlisted actions. The host authenticates
//! connections, supplies display metadata and chooses the room and action set.
use crate::cells::{Grid, Interest, Subscription, distance};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};
pub type Pose = [f32; 4];

/// Optional negotiated envelope. Payloads and decisions are game-defined.
/// The inner snapshot remains compatible with the existing row delta codec.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ActionFrame<F, A> {
    pub frame: F,
    pub actions: A,
    /// One optional sampling preference. Never expands the authorized audience.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus: Option<u32>,
    /// Private host-issued receipt, submitted once on reconnect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    pose: Pose,
    code: String,
    target: u32,
    invite: Option<u64>,
}
#[derive(Deserialize)]
#[serde(untagged)]
pub enum Input {
    Move(Pose),
    Act(Action),
}
#[derive(Clone, Serialize, Debug, PartialEq)]
pub struct Signal(pub u64, pub String, pub u32);
struct PairRules {
    lead: Duration,
    invite_ttl: Duration,
    lifetimes: HashMap<String, Option<Duration>>,
    near: fn(Pose, Pose) -> bool,
}
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Signal,
    Invite,
    Pair,
    Hold,
}
struct Event {
    endpoints: Option<[Pose; 2]>,
    starts: Instant,
    signal: Signal,
    expires: Option<Instant>,
    kind: Kind,
    to: HashSet<u32>,
}
impl Event {
    fn live(&self, now: Instant) -> bool {
        self.expires.is_none_or(|end| now < end)
    }
}
struct Peer<T> {
    subject: Option<String>,
    rendezvous: Option<String>,
    blocked: HashSet<String>,
    meta: T,
    pose: Option<Pose>,
    seq: u64,
    event: Option<Event>,
    last: Option<Instant>,
    incoming: Option<u32>,
    resume: Option<([u8; 32], bool, String, Instant)>,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Visit {
    pub id: u32,
    room: String,
    instance: usize,
}
pub struct Rooms<T> {
    subjects: HashMap<String, Visit>,
    capacity: usize,
    cooldown: Duration,
    ttl: Duration,
    codes: HashSet<String>,
    rooms: HashMap<String, HashMap<usize, HashMap<u32, Peer<T>>>>,
    spatial: Option<Interest>,
    grids: HashMap<String, Grid>,
    next: u32,
    pairs: Option<PairRules>,
}
impl<T> Rooms<T> {
    pub fn new(capacity: usize, cooldown: Duration, ttl: Duration, codes: &[&str]) -> Self {
        assert!(capacity > 0);
        Self {
            subjects: HashMap::new(),
            capacity,
            cooldown,
            ttl,
            codes: codes.iter().map(|s| s.to_string()).collect(),
            rooms: HashMap::new(),
            spatial: None,
            grids: HashMap::new(),
            next: 0,
            pairs: None,
        }
    }
    /// One continuous region per authorized namespace. Empty indexes are
    /// reclaimed on final departure, including replacement of the last visit.
    pub fn spatial(policy: Interest, cooldown: Duration, ttl: Duration, codes: &[&str]) -> Self {
        assert!(policy.valid());
        let mut rooms = Self::new(usize::MAX, cooldown, ttl, codes);
        rooms.spatial = Some(policy);
        rooms
    }
    /// Opt one authenticated namespace into one continuous space. All other
    /// rooms retain bounded instances. Configure before admitting visitors.
    pub fn with_spatial_world(mut self, room: &str, policy: Interest) -> Self {
        assert!(self.spatial.is_none() && !room.is_empty() && !self.rooms.contains_key(room));
        self.grids.insert(room.into(), Grid::new(policy));
        self
    }
    /// Enable consent-based actions. The host supplies a symmetric proximity predicate.
    /// Pair codes and the reply namespace must be disjoint from ordinary signals.
    pub fn with_pairs(
        mut self,
        codes: &[&str],
        invite_ttl: Duration,
        pair_ttl: Duration,
        near: fn(Pose, Pose) -> bool,
    ) -> Self {
        let reserved =
            |s: &str| matches!(s, "accept" | "decline" | "release") || s.starts_with("pair:");
        assert!(self.codes.iter().all(|c| !reserved(c)));
        assert!(
            codes
                .iter()
                .all(|c| !c.is_empty() && !reserved(c) && !self.codes.contains(*c))
        );
        self.pairs = Some(PairRules {
            lead: Duration::ZERO,
            lifetimes: codes
                .iter()
                .map(|c| (c.to_string(), Some(pair_ttl)))
                .collect(),
            invite_ttl,
            near,
        });
        self
    }
    /// Reserve delivery time before finite animations begin. Consent and
    /// cancellation are effective immediately, including during this lead.
    pub fn with_pair_lead(mut self, lead: Duration) -> Self {
        self.pairs.as_mut().expect("configure pairs first").lead = lead;
        self
    }
    /// Override the accepted lifetime for a configured pair code. None keeps
    /// the pair visible until release, separation or disconnect.
    pub fn with_pair_lifetime(mut self, code: &str, duration: Option<Duration>) -> Self {
        *self
            .pairs
            .as_mut()
            .and_then(|p| p.lifetimes.get_mut(code))
            .expect("configure the pair code first") = duration;
        self
    }
    pub fn join(&mut self, room: &str, meta: T) -> Visit {
        self.admit(room, None, None, HashSet::new(), meta)
            .unwrap()
            .0
    }
    /// Replace an authenticated subject atomically. A rendezvous reserves a
    /// second seat until its partner arrives or the first participant leaves.
    /// The host must notify the displaced transport and authenticate all keys.
    pub fn join_unique(
        &mut self,
        room: &str,
        subject: &str,
        rendezvous: Option<&str>,
        blocked: HashSet<String>,
        meta: T,
    ) -> Option<(Visit, Option<Visit>)> {
        if subject.is_empty() {
            return None;
        }
        self.admit(room, Some(subject), rendezvous, blocked, meta)
    }
    fn admit(
        &mut self,
        room: &str,
        subject: Option<&str>,
        rendezvous: Option<&str>,
        blocked: HashSet<String>,
        meta: T,
    ) -> Option<(Visit, Option<Visit>)> {
        let old = subject.and_then(|s| self.subjects.get(s)).cloned();
        let mut preferred = None;
        let mut available = None;
        let instances = self.rooms.entry(room.into()).or_default();
        // Float-backed clients represent every ID in this range exactly.
        // Do not recycle a stale action target in a live world epoch.
        if (self.spatial.is_some() || !self.grids.is_empty()) && self.next >= 16_777_215 {
            return None;
        }
        let instance = if self.spatial.is_some() || self.grids.contains_key(room) {
            if let Some(key) = rendezvous {
                for p in instances.values().flat_map(|peers| peers.values()) {
                    if p.subject.as_deref() == subject && subject.is_some() {
                        continue;
                    }
                    if p.rendezvous.as_deref() == Some(key) {
                        if preferred.is_some()
                            || p.subject.as_ref().is_some_and(|s| blocked.contains(s))
                            || subject.is_some_and(|s| p.blocked.contains(s))
                        {
                            return None;
                        }
                        preferred = Some(0);
                    }
                }
            }
            0
        } else {
            for (&index, peers) in instances.iter() {
                let mut groups = HashMap::new();
                let mut count = 0;
                let mut matching = false;
                for peer in peers.values() {
                    if subject.is_some() && peer.subject.as_deref() == subject {
                        continue;
                    }
                    count += 1;
                    if let Some(key) = peer.rendezvous.as_deref() {
                        *groups.entry(key).or_insert(0usize) += 1;
                        if Some(key) == rendezvous {
                            if peer.subject.as_ref().is_some_and(|s| blocked.contains(s))
                                || subject.is_some_and(|s| peer.blocked.contains(s))
                            {
                                return None;
                            }
                            matching = true;
                        }
                    }
                }
                let reserved = groups.values().filter(|n| **n == 1).count();
                if matching {
                    if count >= self.capacity || groups[rendezvous?] >= 2 {
                        return None;
                    }
                    preferred = Some(index);
                }
                if count + reserved + 1 + usize::from(rendezvous.is_some()) <= self.capacity {
                    available = Some(available.map_or(index, |i: usize| i.min(index)));
                }
            }
            if rendezvous.is_some() && self.capacity < 2 {
                return None;
            }
            preferred.or(available).unwrap_or_else(|| {
                (0..=instances.len())
                    .find(|k| !instances.contains_key(k))
                    .unwrap()
            })
        };
        if let Some(v) = &old {
            self.leave(v)
        }
        let instances = self.rooms.entry(room.into()).or_default();
        if let Some(policy) = self.spatial {
            self.grids
                .entry(room.into())
                .or_insert_with(|| Grid::new(policy));
        }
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
                subject: subject.map(str::to_owned),
                rendezvous: rendezvous.map(str::to_owned),
                blocked,
                meta,
                pose: None,
                seq: 0,
                event: None,
                last: None,
                incoming: None,
                resume: None,
            },
        );
        let visit = Visit {
            id,
            room: room.into(),
            instance,
        };
        if let Some(s) = subject {
            self.subjects.insert(s.into(), visit.clone());
        }
        Some((visit, old))
    }
    pub fn leave(&mut self, v: &Visit) {
        if let Some(grid) = self.grids.get_mut(&v.room) {
            grid.remove(v.id);
        }
        if let Some(instances) = self.rooms.get_mut(&v.room) {
            if let Some(peers) = instances.get_mut(&v.instance) {
                if let Some(s) = peers.remove(&v.id).and_then(|p| p.subject) {
                    self.subjects.remove(&s);
                }
                for peer in peers.values_mut() {
                    if let Some(e) = &mut peer.event {
                        e.to.remove(&v.id);
                        if e.kind != Kind::Signal && e.signal.2 == v.id {
                            peer.event = None;
                        }
                    }
                }
                if peers.is_empty() {
                    instances.remove(&v.instance);
                }
            }
            if instances.is_empty() {
                self.rooms.remove(&v.room);
                if self.spatial.is_some() {
                    self.grids.remove(&v.room);
                }
            }
        }
    }
    /// Update host-validated public metadata in place. The next snapshot
    /// includes the change without resetting movement, actions or visibility.
    /// A disconnected or replaced visit cannot change its replacement.
    pub fn metadata_mut(&mut self, visit: &Visit) -> Option<&mut T> {
        Some(
            &mut self
                .rooms
                .get_mut(&visit.room)?
                .get_mut(&visit.instance)?
                .get_mut(&visit.id)?
                .meta,
        )
    }
    /// Host-defined region labels are independent from subscription cells.
    pub fn set_region(&mut self, v: &Visit, label: &str) {
        if let Some(grid) = self.grids.get_mut(&v.room) {
            grid.label(v.id, label)
        }
    }
    pub fn region_count(&self, v: &Visit) -> Option<(&str, usize)> {
        let peers = self.rooms.get(&v.room)?.get(&v.instance)?;
        let viewer = peers.get(&v.id)?;
        let (label, members) = self.grids.get(&v.room)?.region(v.id)?;
        Some((
            label,
            members
                .iter()
                .filter(|id| peers.get(id).is_some_and(|p| Self::visible(viewer, p)))
                .count(),
        ))
    }
    /// Reuse this viewer's filtered count only while both region membership
    /// and access policy are unchanged. Movement within a label is irrelevant.
    pub fn subscribed_region_count(
        &self,
        v: &Visit,
        sub: &mut Subscription,
    ) -> Option<(&str, usize)> {
        let grid = self.grids.get(&v.room)?;
        let (label, _) = grid.region(v.id)?;
        let version = std::sync::Arc::downgrade(&grid.census);
        if let Some((id, previous, count)) = &sub.census {
            if *id == v.id && previous.ptr_eq(&version) {
                return Some((label, *count));
            }
        }
        let (_, count) = self.region_count(v)?;
        sub.census = Some((v.id, version, count));
        Some((label, count))
    }
    pub fn by_subject(&self, subject: &str) -> Option<&Visit> {
        self.subjects.get(subject)
    }
    fn visible(a: &Peer<T>, b: &Peer<T>) -> bool {
        !a.subject.as_ref().is_some_and(|s| b.blocked.contains(s))
            && !b.subject.as_ref().is_some_and(|s| a.blocked.contains(s))
    }
    pub fn encounter(&self, a: &Visit, b: &Visit) -> Option<(Pose, Pose)> {
        if a.room != b.room || a.instance != b.instance || a.id == b.id {
            return None;
        }
        let peers = self.rooms.get(&a.room)?.get(&a.instance)?;
        let (a, b) = (peers.get(&a.id)?, peers.get(&b.id)?);
        Self::visible(a, b).then_some((a.pose?, b.pose?))
    }
    /// Apply a directed block. Visibility is symmetric, and removing one
    /// direction does not override a block in the opposite direction.
    pub fn set_block(&mut self, from: &str, to: &str, enabled: bool) {
        let Some(v) = self.subjects.get(from) else {
            return;
        };
        let peers = self
            .rooms
            .get_mut(&v.room)
            .unwrap()
            .get_mut(&v.instance)
            .unwrap();
        if let Some(grid) = self.grids.get_mut(&v.room) {
            grid.invalidate_census();
        }
        let peer = peers.get_mut(&v.id).unwrap();
        if !enabled {
            peer.blocked.remove(to);
            return;
        }
        peer.blocked.insert(to.into());
        let Some(other) = self
            .subjects
            .get(to)
            .filter(|o| o.room == v.room && o.instance == v.instance)
        else {
            return;
        };
        for (id, target) in [(v.id, other.id), (other.id, v.id)] {
            let p = peers.get_mut(&id).unwrap();
            if p.event.as_ref().is_some_and(|e| e.signal.2 == target) {
                p.event = None
            }
            if let Some(e) = &mut p.event {
                e.to.remove(&target);
            }
        }
    }
    /// Invalid actions are ignored without interrupting movement. Invalid poses fail closed.
    pub fn update(&mut self, v: &Visit, input: Input, now: Instant) -> bool {
        self.update_checked(v, input, now, |_, _, _| true)
    }
    /// Submit one authenticated half of a persistent interaction after reconnect.
    /// The host verifies the subject, role, scope, expiry and opaque match key
    /// before calling. Only opposite halves can match. A failed match consumes
    /// both requests. New actions cancel pending consent.
    pub fn resume_hold(
        &mut self,
        v: &Visit,
        key: [u8; 32],
        sender: bool,
        code: &str,
        now: Instant,
        until: Instant,
        allow: impl Fn(&str, Pose, Option<Pose>) -> bool,
    ) -> bool {
        let Some(rules) = &self.pairs else {
            return false;
        };
        let Some(peers) = self
            .rooms
            .get_mut(&v.room)
            .and_then(|r| r.get_mut(&v.instance))
        else {
            return false;
        };
        let Some(peer) = peers.get_mut(&v.id) else {
            return false;
        };
        peer.resume = None;
        if until <= now || rules.lifetimes.get(code) != Some(&None) || peer.pose.is_none() {
            return false;
        }
        let partner = peers.iter().find_map(|(&id, p)| {
            let (k, role, c, end) = p.resume.as_ref()?;
            (*k == key && *role != sender && c == code && now < *end).then_some(id)
        });
        let Some(other) = partner else {
            peers.get_mut(&v.id).unwrap().resume = Some((key, sender, code.into(), until));
            return false;
        };
        peers.get_mut(&other).unwrap().resume = None;
        let (a, b) = if sender { (v.id, other) } else { (other, v.id) };
        let (Some(x), Some(y)) = (peers[&a].pose, peers[&b].pose) else {
            return false;
        };
        if !Self::visible(&peers[&a], &peers[&b])
            || !(rules.near)(x, y)
            || self
                .spatial
                .as_ref()
                .is_some_and(|p| distance(x, y) > p.leave)
            || !allow(code, x, Some(y))
            || !allow(code, y, Some(x))
            || peers.iter().any(|(&id, p)| {
                p.event.as_ref().is_some_and(|e| {
                    e.live(now)
                        && e.kind != Kind::Signal
                        && [a, b].iter().any(|n| *n == id || *n == e.signal.2)
                })
            })
        {
            return false;
        }
        let target = peers.get_mut(&b).unwrap();
        target.incoming = Some(a);
        target.event = None;
        let source = peers.get_mut(&a).unwrap();
        source.seq += 1;
        source.event = Some(Event {
            endpoints: None,
            starts: now,
            signal: Signal(source.seq, format!("pair:{code}"), b),
            expires: None,
            kind: Kind::Hold,
            to: HashSet::new(),
        });
        true
    }
    /// Apply host policy inside the room update, after visibility checks.
    /// Recheck both parties at acceptance. Decline and release remain possible.
    pub fn update_checked(
        &mut self,
        v: &Visit,
        input: Input,
        now: Instant,
        allow: impl Fn(&str, Pose, Option<Pose>) -> bool,
    ) -> bool {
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
        if let Some(grid) = self.grids.get_mut(&v.room) {
            grid.update(v.id, pose);
        }
        // Moving out of range cancels an invitation or hold permanently, even if both
        // visitors return before the original deadline.
        if let Some(rules) = &self.pairs {
            let invalid = [Some(v.id), peers[&v.id].incoming]
                .into_iter()
                .flatten()
                .find_map(|id| {
                    let p = peers.get(&id)?;
                    let e = p.event.as_ref()?;
                    if !e.live(now)
                        || !matches!(e.kind, Kind::Invite | Kind::Hold | Kind::Pair)
                        || (id != v.id && e.signal.2 != v.id)
                    {
                        return None;
                    }
                    if let Some(anchors) = e.endpoints {
                        let accepted = anchors[usize::from(id != v.id)];
                        if !(rules.near)(pose, accepted) {
                            return Some(id);
                        }
                    }
                    let other = if id == v.id { e.signal.2 } else { id };
                    (!peers
                        .get(&other)
                        .and_then(|p| p.pose)
                        .is_some_and(|q| (rules.near)(pose, q)))
                    .then_some(id)
                });
            if let Some(id) = invalid {
                peers.get_mut(&id).unwrap().event = None;
            }
        }
        let Some(a) = action else { return true };
        peers.get_mut(&v.id).unwrap().resume = None;
        if a.target != 0
            && !peers
                .get(&a.target)
                .is_some_and(|p| Self::visible(&peers[&v.id], p))
        {
            return true;
        }
        if let Some(grid) = self.grids.get(&v.room) {
            if a.target != 0
                && a.code != "release"
                && !peers[&a.target]
                    .pose
                    .is_some_and(|p| distance(pose, p) <= grid.policy.leave)
            {
                return true;
            }
        }
        if !matches!(a.code.as_str(), "release" | "accept" | "decline")
            && !allow(&a.code, pose, peers.get(&a.target).and_then(|p| p.pose))
        {
            return true;
        }
        let mut kind = Kind::Signal;
        let mut ttl = self.ttl;
        if let Some(rules) = &self.pairs {
            if a.code == "release" {
                for (&id, p) in peers.iter_mut() {
                    if p.event.as_ref().is_some_and(|e| {
                        e.kind == Kind::Hold
                            && Some(e.signal.0) == a.invite
                            && ((id == v.id && e.signal.2 == a.target)
                                || (id == a.target && e.signal.2 == v.id))
                    }) {
                        p.event = None;
                        break;
                    }
                }
                return true;
            }
            if matches!(a.code.as_str(), "accept" | "decline") {
                let Some(e) = peers.get(&a.target).and_then(|p| p.event.as_ref()) else {
                    return true;
                };
                if e.kind != Kind::Invite
                    || !e.live(now)
                    || e.signal.2 != v.id
                    || Some(e.signal.0) != a.invite
                {
                    return true;
                }
                if a.code == "decline" {
                    peers.get_mut(&a.target).unwrap().event = None;
                    return true;
                }
                let Some(other) = peers[&a.target].pose else {
                    return true;
                };
                if !allow(&e.signal.1, pose, Some(other)) || !allow(&e.signal.1, other, Some(pose))
                {
                    return true;
                }
                let lifetime = rules.lifetimes[&e.signal.1];
                let code = format!("pair:{}", e.signal.1);
                let to = HashSet::new();
                peers.get_mut(&v.id).unwrap().event = None;
                let sender = peers.get_mut(&a.target).unwrap();
                sender.seq += 1;
                let starts = if lifetime.is_some() {
                    now + rules.lead
                } else {
                    now
                };
                sender.event = Some(Event {
                    endpoints: lifetime.map(|_| [other, pose]),
                    starts,
                    signal: Signal(sender.seq, code, v.id),
                    kind: if lifetime.is_none() {
                        Kind::Hold
                    } else {
                        Kind::Pair
                    },
                    expires: lifetime.map(|d| starts + d),
                    to,
                });
                return true;
            }
            let busy = |who| {
                peers.iter().any(|(&id, p)| {
                    p.event.as_ref().is_some_and(|e| {
                        e.live(now) && e.kind != Kind::Signal && (id == who || e.signal.2 == who)
                    })
                })
            };
            if busy(v.id) {
                return true;
            }
            if rules.lifetimes.contains_key(&a.code) {
                if a.target == 0
                    || a.target == v.id
                    || busy(a.target)
                    || !peers
                        .get(&a.target)
                        .and_then(|p| p.pose)
                        .is_some_and(|q| (rules.near)(pose, q))
                {
                    return true;
                }
                kind = Kind::Invite;
                ttl = rules.invite_ttl;
            }
        }
        if a.invite.is_some()
            || (kind == Kind::Signal && !self.codes.contains(&a.code))
            || peers[&v.id]
                .last
                .is_some_and(|at| now.saturating_duration_since(at) < self.cooldown)
        {
            return true;
        }
        let to = if a.target == 0 {
            audience(self.grids.get(&v.room), peers, pose)
        } else if a.target != v.id && peers.contains_key(&a.target) {
            HashSet::from([v.id, a.target])
        } else {
            return true;
        };
        if kind == Kind::Invite {
            peers.get_mut(&a.target).unwrap().incoming = Some(v.id);
        }
        let peer = peers.get_mut(&v.id).unwrap();
        peer.seq += 1;
        peer.last = Some(now);
        peer.event = Some(Event {
            endpoints: None,
            starts: now,
            signal: Signal(peer.seq, a.code, a.target),
            expires: Some(now + ttl),
            kind,
            to,
        });
        true
    }
    pub fn snapshot<'a>(
        &'a self,
        v: &Visit,
        now: Instant,
    ) -> Vec<(u32, &'a T, Pose, Option<&'a Signal>)> {
        self.subscribed(v, now, &mut Subscription::default())
    }
    /// Filter before returning metadata, never replay cached authorization.
    pub fn subscribed<'a>(
        &'a self,
        v: &Visit,
        now: Instant,
        sub: &mut Subscription,
    ) -> Vec<(u32, &'a T, Pose, Option<&'a Signal>)> {
        self.subscribed_selected(v, now, sub, None)
    }
    /// Capture immutable geometry while holding the room read lock, then
    /// release the lock before awaiting Query::run.
    pub fn spatial_query(&self, v: &Visit) -> Option<crate::spatial::Query> {
        let origin = self
            .rooms
            .get(&v.room)?
            .get(&v.instance)?
            .get(&v.id)?
            .pose?;
        Some(self.grids.get(&v.room)?.query(v.id, origin))
    }
    /// Stale geometry falls back locally. Always apply live access rules,
    /// hysteresis, interaction priority and per-viewer sampling here.
    pub fn subscribed_selected<'a>(
        &'a self,
        v: &Visit,
        now: Instant,
        sub: &mut Subscription,
        selection: Option<crate::spatial::Selection>,
    ) -> Vec<(u32, &'a T, Pose, Option<&'a Signal>)> {
        self.project_selected(v, now, sub, selection, |id, meta, pose, signal, _| {
            (id, meta, pose, signal)
        })
    }
    /// Project authorized rows during the same traversal. The display pose
    /// can lag. The final argument contains current viewer and peer poses
    /// only for distinct visible peers with both positions available.
    pub fn project_selected<'a, R>(
        &'a self,
        v: &Visit,
        now: Instant,
        sub: &mut Subscription,
        selection: Option<crate::spatial::Selection>,
        project: impl FnMut(u32, &'a T, Pose, Option<&'a Signal>, Option<(Pose, Pose)>) -> R,
    ) -> Vec<R> {
        match self.capture_with(v, now, selection, |m| m, |e| e) {
            Some(frame) => frame.project(sub, project),
            None => {
                sub.applied_selection = false;
                sub.repaired_selection = false;
                sub.windows.clear();
                Vec::new()
            }
        }
    }

    /// Freeze one viewer's authorized candidates. Clone cheap immutable metadata
    /// under the room lock, then release it before ranking and sampling. Discard
    /// the encoded frame if access or visit ownership changed before publication.
    pub fn capture_selected(
        &self,
        v: &Visit,
        now: Instant,
        selection: Option<crate::spatial::Selection>,
    ) -> Option<Captured<T, Signal>>
    where
        T: Clone,
    {
        self.capture_with(v, now, selection, Clone::clone, Clone::clone)
    }

    fn capture_with<'a, M, S>(
        &'a self,
        v: &Visit,
        now: Instant,
        selection: Option<crate::spatial::Selection>,
        meta: impl Fn(&'a T) -> M,
        signal: impl Fn(&'a Signal) -> S,
    ) -> Option<Captured<M, S>> {
        let peers = self.rooms.get(&v.room)?.get(&v.instance)?;
        let viewer = peers.get(&v.id)?;
        let grid = self.grids.get(&v.room);
        let mut frame = Captured {
            viewer: v.id,
            origin: viewer.pose,
            now,
            policy: grid.map(|g| g.policy),
            target: viewer
                .event
                .as_ref()
                .filter(|e| e.live(now))
                .map(|e| e.signal.2),
            ordered: false,
            repaired: false,
            rows: Vec::new(),
        };
        let capture = |id, p: &'a Peer<T>, distance: Option<f32>| {
            if !Self::visible(viewer, p) {
                return None;
            }
            let event = p
                .event
                .as_ref()
                .filter(|e| {
                    e.live(now)
                        && (matches!(e.kind, Kind::Hold | Kind::Pair) || e.to.contains(&v.id))
                })
                .map(|e| {
                    let window = (e.kind == Kind::Pair).then(|| {
                        (
                            e.starts,
                            e.expires.expect("finite pair"),
                            e.endpoints.expect("accepted endpoints"),
                        )
                    });
                    Box::new((signal(&e.signal), e.signal.2, window))
                });
            Some(Candidate {
                id,
                meta: meta(&p.meta),
                pose: p.pose,
                distance,
                event,
            })
        };
        if let Some(g) = grid {
            let origin = viewer.pose?;
            if let Some((order, repaired)) = selection.and_then(|q| q.current(g, v.id, origin)) {
                frame.ordered = true;
                frame.repaired = repaired;
                frame.rows.reserve(order.len());
                for (id, d) in order {
                    if let Some(row) = peers.get(&id).and_then(|p| capture(id, p, Some(d))) {
                        frame.rows.push(row)
                    }
                }
            } else {
                let ids = g.candidates(origin);
                frame.rows.reserve(ids.len());
                for &id in ids.iter() {
                    if let Some(row) = capture(id, &peers[&id], None) {
                        frame.rows.push(row)
                    }
                }
            }
        } else {
            frame
                .rows
                .extend(peers.iter().filter_map(|(&id, p)| capture(id, p, None)));
        }
        Some(frame)
    }
}

type Window = (Instant, Instant, [Pose; 2]);
struct Candidate<M, S> {
    id: u32,
    meta: M,
    pose: Option<Pose>,
    distance: Option<f32>,
    event: Option<Box<(S, u32, Option<Window>)>>,
}

/// One immutable observation, consumed in order by its viewer's subscription.
pub struct Captured<M, S> {
    viewer: u32,
    origin: Option<Pose>,
    now: Instant,
    policy: Option<Interest>,
    target: Option<u32>,
    ordered: bool,
    repaired: bool,
    rows: Vec<Candidate<M, S>>,
}
impl<M, S> Captured<M, S> {
    /// The third argument is the sampled display pose. The final pair contains
    /// current positions from the same observation, never delayed samples.
    pub fn project<R>(
        mut self,
        sub: &mut Subscription,
        mut project: impl FnMut(u32, M, Pose, Option<S>, Option<(Pose, Pose)>) -> R,
    ) -> Vec<R> {
        sub.bind(self.viewer);
        sub.applied_selection = self.ordered;
        sub.repaired_selection = self.repaired;
        sub.windows.clear();
        let mut ranked = Vec::new();
        if let Some(policy) = self.policy {
            let origin = self.origin.expect("spatial viewer");
            self.rows.retain_mut(|row| {
                let Some(pose) = row.pose else { return false };
                let d = *row.distance.get_or_insert_with(|| distance(origin, pose));
                let radius = if sub.contains(row.id) {
                    policy.leave
                } else {
                    policy.enter
                };
                if !(d <= radius) {
                    return false;
                }
                if row.id != self.viewer && d <= policy.near && sub.fast_limit().is_some() {
                    let bonus =
                        if sub.margin > 0. && sub.sample_interval(row.id) == Some(Duration::ZERO) {
                            sub.margin
                        } else {
                            0.
                        };
                    ranked.push((d - bonus, row.id));
                }
                true
            });
        }
        let nearest = sub
            .fast_limit()
            .filter(|&limit| ranked.len() > limit)
            .map(|limit| {
                if !self.ordered || (sub.margin > 0. && !ranked.is_sorted()) {
                    ranked.select_nth_unstable_by(limit, |a, b| {
                        a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))
                    });
                }
                ranked[..limit].iter().map(|p| p.1).collect::<HashSet<_>>()
            });
        // Local grid candidates already arrive in stable ID order. Child
        // selections arrive in distance order and unindexed rooms use a map.
        if self.ordered || self.policy.is_none() {
            self.rows.sort_unstable_by_key(|r| r.id);
        }
        let ids = self.rows.iter().map(|r| r.id).collect::<Vec<_>>();
        sub.retain(&ids);
        self.rows
            .into_iter()
            .filter_map(|row| {
                let id = row.id;
                let current = row.pose?;
                let mut partner = false;
                let event = row.event.and_then(|e| {
                    let (signal, target, window) = *e;
                    if target != 0 && ids.binary_search(&target).is_err() {
                        return None;
                    }
                    if let Some(w) = window {
                        sub.windows.insert(id, w);
                    }
                    partner = target == self.viewer;
                    Some(signal)
                });
                let pose = if let Some(policy) = self.policy {
                    let fast = id == self.viewer
                        || sub.focused(id)
                        || partner
                        || self.target == Some(id)
                        || (row.distance.is_some_and(|d| d <= policy.near)
                            && nearest.as_ref().is_none_or(|set| set.contains(&id)));
                    sub.sample(
                        id,
                        current,
                        self.now,
                        if fast {
                            Duration::ZERO
                        } else {
                            policy.far_interval
                        },
                    )
                } else {
                    current
                };
                let live = if id == self.viewer {
                    None
                } else {
                    self.origin.zip(Some(current))
                };
                Some(project(id, row.meta, pose, event, live))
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
            invite: None,
        })
    }
    fn reply(code: &str, target: u32, invite: u64) -> Input {
        serde_json::from_value(
            serde_json::json!({"pose":[0,0,0,0],"code":code,"target":target,"invite":invite}),
        )
        .unwrap()
    }
    #[test]
    fn host_policy_blocks_publication_and_rechecks_consent() {
        let mut r = Rooms::new(4, Duration::ZERO, Duration::from_secs(4), &["wave"]).with_pairs(
            &["pairing"],
            Duration::from_secs(5),
            Duration::from_secs(3),
            |_, _| true,
        );
        let a = r.join("x", 1);
        let b = r.join("x", 2);
        let now = Instant::now();
        r.update(&b, Input::Move([0.; 4]), now);
        assert!(r.update_checked(&a, act("wave", 0), now, |_, _, _| false));
        assert!(r.snapshot(&b, now).iter().all(|row| row.3.is_none()));
        r.update(&a, act("pairing", b.id), now);
        let seq = r
            .snapshot(&b, now)
            .iter()
            .find_map(|row| row.3.map(|s| s.0))
            .unwrap();
        r.update_checked(&b, reply("accept", a.id, seq), now, |_, _, _| false);
        assert!(
            r.snapshot(&b, now)
                .iter()
                .any(|row| row.3.is_some_and(|s| s.1 == "pairing"))
        );
    }
    #[test]
    fn metadata_follows_the_live_visit_only() {
        let mut r = Rooms::new(4, Duration::ZERO, Duration::from_secs(4), &["wave"]);
        let (a, _) = r.join_unique("x", "a", None, HashSet::new(), 1).unwrap();
        let b = r.join("x", 2);
        let now = Instant::now();
        r.update(&a, act("wave", 0), now);
        *r.metadata_mut(&a).unwrap() = 3;
        let rows = r.snapshot(&b, now);
        assert_eq!(*rows[0].1, 3);
        assert_eq!(rows[0].3.unwrap().1, "wave");
        let (new, _) = r.join_unique("x", "a", None, HashSet::new(), 4).unwrap();
        assert!(r.metadata_mut(&a).is_none());
        assert_eq!(*r.metadata_mut(&new).unwrap(), 4);
        r.leave(&new);
        assert!(r.metadata_mut(&new).is_none());
    }
    #[test]
    fn exclusive_visits_reserved_seats_and_blocks() {
        let mut r = Rooms::new(2, Duration::ZERO, Duration::from_secs(2), &["wave"]);
        let join = |r: &mut Rooms<()>, s: &str, g: Option<&str>| {
            r.join_unique("room", s, g, HashSet::new(), ()).unwrap()
        };
        let (a, _) = join(&mut r, "a", Some("pair"));
        let (c, _) = join(&mut r, "c", None);
        let (b, _) = join(&mut r, "b", Some("pair"));
        assert_eq!(a.instance, b.instance);
        assert_ne!(a.instance, c.instance);
        let (new, old) = join(&mut r, "a", Some("pair"));
        assert_eq!(old, Some(a.clone()));
        r.leave(&a);
        let now = Instant::now();
        assert!(!r.update(&a, Input::Move([0.; 4]), now));
        for v in [&new, &b, &c] {
            assert!(r.update(v, Input::Move([0.; 4]), now))
        }
        assert!(r.encounter(&new, &b).is_some());
        assert!(r.encounter(&new, &c).is_none());
        r.set_block("a", "b", true);
        assert!(r.encounter(&new, &b).is_none());
        assert_eq!(r.snapshot(&b, now).len(), 1);
        r.set_block("b", "a", true);
        r.set_block("a", "b", false);
        assert!(r.encounter(&new, &b).is_none());
        r.set_block("b", "a", false);
        assert!(r.encounter(&new, &b).is_some());
    }
    #[test]
    fn recovery_requires_both_live_halves_and_current_permission() {
        let mut r = Rooms::new(8, Duration::ZERO, Duration::from_secs(3), &[])
            .with_pairs(
                &["hold", "dance"],
                Duration::from_secs(3),
                Duration::from_secs(6),
                |a, b| distance(a, b) < 2.,
            )
            .with_pair_lifetime("hold", None);
        let t = Instant::now();
        let end = t + Duration::from_secs(2);
        let a = r.join_unique("x", "a", None, HashSet::new(), ()).unwrap().0;
        let b = r.join_unique("x", "b", None, HashSet::new(), ()).unwrap().0;
        for v in [&a, &b] {
            r.update(v, Input::Move([0.; 4]), t);
        }
        let yes = |_: &str, _: Pose, _: Option<Pose>| true;
        let offer = |r: &mut Rooms<()>, v: &Visit, side| {
            r.resume_hold(v, [1; 32], side, "hold", t, end, yes)
        };
        assert!(!offer(&mut r, &a, true));
        assert!(!offer(&mut r, &b, true));
        assert!(!r.resume_hold(&b, [1; 32], false, "dance", t, end, yes));
        assert!(!r.resume_hold(&b, [1; 32], false, "hold", t, end, |_, _, _| false));
        r.set_block("a", "b", true);
        assert!(!offer(&mut r, &a, true));
        assert!(!offer(&mut r, &b, false));
        r.set_block("a", "b", false);
        assert!(!offer(&mut r, &a, true));
        assert!(!r.resume_hold(
            &b,
            [1; 32],
            false,
            "hold",
            end,
            end + Duration::from_secs(1),
            yes
        ));
        assert!(r.resume_hold(
            &a,
            [1; 32],
            true,
            "hold",
            end,
            end + Duration::from_secs(1),
            yes
        ));
        assert_eq!(r.snapshot(&b, end)[0].3.unwrap().1, "pair:hold");
        r.update(&b, reply("release", a.id, 1), end);
        assert!(r.snapshot(&b, end).iter().all(|row| row.3.is_none()));
    }
    #[test]
    fn late_pair_observer_gets_original_window_and_loses_it_on_block_or_separation() {
        let mut r = Rooms::new(8, Duration::ZERO, Duration::from_secs(3), &[])
            .with_pairs(
                &["dance"],
                Duration::from_secs(3),
                Duration::from_secs(6),
                |a, b| distance(a, b) < 2.,
            )
            .with_pair_lead(Duration::from_millis(180));
        let t = Instant::now();
        let join = |r: &mut Rooms<()>, name: &str| {
            r.join_unique("x", name, None, HashSet::new(), ())
                .unwrap()
                .0
        };
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        for v in [&a, &b] {
            r.update(v, Input::Move([0.; 4]), t);
        }
        r.update(&a, act("dance", b.id), t);
        r.update(&b, reply("accept", a.id, 1), t);
        let c = join(&mut r, "c");
        r.update(&c, Input::Move([0.; 4]), t);
        let mut sub = Subscription::default();
        let start = t + Duration::from_millis(180);
        for v in [&a, &b, &c] {
            r.subscribed(v, start + Duration::from_secs(5), &mut sub);
            assert_eq!(
                sub.pair_window(a.id),
                Some((start, start + Duration::from_secs(6), [[0.; 4]; 2]))
            );
        }
        r.set_block("c", "b", true);
        r.subscribed(&c, start, &mut sub);
        assert_eq!(sub.pair_window(a.id), None);
        r.update(&b, Input::Move([8.; 4]), start);
        r.subscribed(&a, start, &mut sub);
        assert_eq!(sub.pair_window(a.id), None);
    }
    #[test]
    fn consent_is_private_single_use_and_bound_to_both_visits() {
        let mut r = Rooms::new(4, Duration::ZERO, Duration::from_secs(4), &["wave"]).with_pairs(
            &["link"],
            Duration::from_secs(12),
            Duration::from_secs(3),
            |a, b| (a[0] - b[0]).abs() <= 1.,
        );
        let t = Instant::now();
        let a = r.join("x", ());
        let b = r.join("x", ());
        let c = r.join("x", ());
        let d = r.join("y", ());
        for v in [&a, &b, &c, &d] {
            r.update(v, Input::Move([0.; 4]), t);
        }
        let event = |r: &Rooms<()>, v: &Visit, t| {
            r.snapshot(v, t)
                .into_iter()
                .find(|row| row.0 == a.id)
                .unwrap()
                .3
                .cloned()
        };
        for target in [0, a.id, d.id] {
            r.update(&a, act("link", target), t);
        }
        r.update(&a, act("pair:link", b.id), t);
        assert_eq!(event(&r, &a, t), None);
        r.update(&a, act("link", b.id), t);
        r.update(&a, act("link", b.id), t);
        r.update(&c, reply("accept", a.id, 1), t);
        r.update(&b, reply("accept", a.id, 2), t);
        assert_eq!(event(&r, &c, t), None);
        assert_eq!(event(&r, &b, t), Some(Signal(1, "link".into(), b.id)));
        r.update(&b, reply("decline", a.id, 1), t);
        r.update(&b, reply("accept", a.id, 1), t);
        assert_eq!(event(&r, &a, t), None);
        r.update(&a, act("link", b.id), t);
        r.update(&b, Input::Move([5.; 4]), t);
        r.update(&b, reply("accept", a.id, 2), t);
        assert_eq!(event(&r, &a, t), None);
        r.update(&a, act("link", b.id), t);
        let t = t + Duration::from_secs(12);
        r.update(&b, reply("accept", a.id, 3), t);
        assert_eq!(event(&r, &a, t), None);
        r.update(&a, act("link", b.id), t);
        r.update(&b, reply("accept", a.id, 3), t);
        assert_eq!(event(&r, &c, t), None);
        r.update(&b, reply("accept", a.id, 4), t);
        r.update(&b, reply("accept", a.id, 4), t);
        r.update(&a, act("wave", 0), t);
        for v in [&a, &b, &c] {
            assert_eq!(event(&r, v, t), Some(Signal(5, "pair:link".into(), b.id)));
        }
        let t = t + Duration::from_secs(3);
        assert_eq!(event(&r, &c, t), None);
        r.update(&a, act("link", b.id), t);
        r.leave(&b);
        assert_eq!(event(&r, &a, t), None);
    }
    #[test]
    fn persistent_pairs_follow_consent_not_the_invite_timer() {
        let mut r = Rooms::new(5, Duration::ZERO, Duration::from_secs(4), &["wave"])
            .with_pairs(
                &["link", "spin"],
                Duration::from_secs(12),
                Duration::from_secs(3),
                |a, b| (a[0] - b[0]).abs() <= 1.,
            )
            .with_pair_lifetime("link", None)
            .with_pair_lifetime("spin", Some(Duration::from_secs(6)));
        let mut t = Instant::now();
        let a = r.join("x", ());
        let b = r.join("x", ());
        let c = r.join("x", ());
        for v in [&a, &b, &c] {
            r.update(v, Input::Move([0.; 4]), t);
        }
        let event = |r: &Rooms<()>, v: &Visit, t| {
            r.snapshot(v, t)
                .into_iter()
                .find(|row| row.0 == a.id)
                .unwrap()
                .3
                .cloned()
        };
        r.update(&a, act("spin", b.id), t);
        r.update(&b, reply("accept", a.id, 1), t);
        assert!(event(&r, &c, t + Duration::from_secs(5)).is_some());
        t += Duration::from_secs(6);
        assert_eq!(event(&r, &c, t), None);
        for (n, reason) in ["recipient", "sender", "distance", "disconnect"]
            .into_iter()
            .enumerate()
        {
            let seq = 4 + 2 * n as u64;
            r.update(&a, act("link", b.id), t);
            r.update(&b, reply("accept", a.id, seq - 1), t);
            t += Duration::from_secs(120);
            let observer = r.join("x", ());
            r.update(&c, reply("release", a.id, seq), t);
            r.update(&b, reply("release", a.id, seq - 2), t);
            assert_eq!(
                event(&r, &observer, t),
                Some(Signal(seq, "pair:link".into(), b.id))
            );
            r.leave(&observer);
            match reason {
                "recipient" => {
                    r.update(&b, reply("release", a.id, seq), t);
                }
                "sender" => {
                    r.update(&a, reply("release", b.id, seq), t);
                }
                "distance" => {
                    r.update(&b, Input::Move([2.; 4]), t);
                    r.update(&b, Input::Move([0.; 4]), t);
                }
                _ => r.leave(&b),
            }
            assert_eq!(event(&r, &c, t), None);
        }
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
    /// Replace predicted movement with the host-approved pose before replication.
    pub fn set_pose(&mut self, pose: Pose) {
        match self {
            Self::Move(p) => *p = pose,
            Self::Act(a) => a.pose = pose,
        }
    }
    pub fn pose(&self) -> &Pose {
        match self {
            Self::Move(p) => p,
            Self::Act(a) => &a.pose,
        }
    }
}

fn audience<T>(grid: Option<&Grid>, peers: &HashMap<u32, Peer<T>>, pose: Pose) -> HashSet<u32> {
    if let Some(g) = grid {
        g.candidates(pose)
            .iter()
            .copied()
            .filter(|id| {
                peers[id]
                    .pose
                    .is_some_and(|p| distance(pose, p) <= g.policy.leave)
            })
            .collect()
    } else {
        peers.keys().copied().collect()
    }
}

#[cfg(test)]
mod spatial_tests {
    use super::*;
    fn world() -> Rooms<()> {
        Rooms::new(2, Duration::ZERO, Duration::from_secs(3), &["wave"])
            .with_spatial_world(
                "public",
                Interest {
                    cell_size: 8.,
                    near: 4.,
                    enter: 16.,
                    leave: 20.,
                    far_interval: Duration::from_millis(500),
                },
            )
            .with_pairs(
                &["hold"],
                Duration::from_secs(3),
                Duration::from_secs(3),
                |a, b| distance(a, b) < 3.,
            )
            .with_pair_lifetime("hold", None)
    }
    fn join(r: &mut Rooms<()>, subject: &str) -> Visit {
        r.join_unique("public", subject, None, HashSet::new(), ())
            .unwrap()
            .0
    }
    #[test]
    fn cached_region_counts_follow_both_block_directions_and_membership() {
        let mut r = world();
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        let c = join(&mut r, "c");
        for v in [&a, &b, &c] {
            r.update(v, Input::Move([0.; 4]), Instant::now());
            r.set_region(v, "one");
        }
        let mut sub = Subscription::default();
        assert_eq!(r.subscribed_region_count(&a, &mut sub), Some(("one", 3)));
        r.set_block("b", "a", true);
        assert_eq!(r.subscribed_region_count(&a, &mut sub), Some(("one", 2)));
        assert_eq!(r.subscribed_region_count(&c, &mut sub), Some(("one", 3)));
        r.set_block("a", "b", true);
        r.set_block("b", "a", false);
        assert_eq!(r.subscribed_region_count(&a, &mut sub), Some(("one", 2)));
        r.set_block("a", "b", false);
        assert_eq!(r.subscribed_region_count(&a, &mut sub), Some(("one", 3)));
        r.set_region(&b, "two");
        assert_eq!(r.subscribed_region_count(&a, &mut sub), Some(("one", 2)));
        r.leave(&c);
        assert_eq!(r.subscribed_region_count(&a, &mut sub), Some(("one", 1)));
    }
    #[test]
    fn one_space_dense_and_distributed_with_private_region_counts() {
        let mut r = world();
        let t = Instant::now();
        let all: Vec<_> = (0..300)
            .map(|i| {
                let v = join(&mut r, &i.to_string());
                assert!(r.update(&v, Input::Move([0.; 4]), t));
                r.set_region(&v, "square");
                v
            })
            .collect();
        assert_eq!(r.snapshot(&all[299], t).len(), 300);
        for (i, v) in all.iter().enumerate() {
            r.update(v, Input::Move([30. * i as f32, 0., 0., 0.]), t);
        }
        assert_eq!(r.snapshot(&all[0], t).len(), 1);
        assert_eq!(r.region_count(&all[0]), Some(("square", 300)));
        r.set_block("299", "0", true);
        assert_eq!(r.region_count(&all[0]), Some(("square", 299)));
        r.set_region(&all[1], "east");
        r.leave(&all[2]);
        assert_eq!(r.region_count(&all[0]), Some(("square", 297)));
        let new = join(&mut r, "0");
        assert_ne!(new.id, all[0].id);
        assert!(!r.update(&all[0], Input::Move([0.; 4]), t));
        assert_eq!(r.region_count(&new), None);
        for v in &all {
            r.leave(v)
        }
        r.leave(&new);
        assert!(r.rooms.is_empty());
    }
    #[test]
    fn spatial_namespaces_isolate_replacements_and_reclaim_indexes() {
        let policy = world().grids["public"].policy;
        let mut r = Rooms::spatial(policy, Duration::ZERO, Duration::ZERO, &[]);
        let t = Instant::now();
        let first = join(&mut r, "a");
        let a = join(&mut r, "a");
        let b = r
            .join_unique("district", "b", None, HashSet::new(), ())
            .unwrap()
            .0;
        assert_ne!(first.id, a.id);
        for v in [&a, &b] {
            assert!(r.update(v, Input::Move([0.; 4]), t));
        }
        assert_eq!(r.grids.len(), 2);
        assert_eq!(r.snapshot(&a, t).len(), 1);
        assert_eq!(r.snapshot(&b, t).len(), 1);
        r.leave(&a);
        r.leave(&b);
        assert!(r.grids.is_empty());
    }
    #[test]
    fn detached_projection_owns_its_observation_and_next_capture_rechecks_blocks() {
        let mut r = world();
        let t = Instant::now();
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        r.update(&a, Input::Move([0.; 4]), t);
        r.update(&b, Input::Move([1., 0., 0., 0.]), t);
        let frame = r.capture_selected(&a, t, None).unwrap();
        r.set_block("a", "b", true);
        let mut sub = Subscription::default();
        assert_eq!(
            frame.project(&mut sub, |id, _, _, _, _| id),
            vec![a.id, b.id]
        );
        assert_eq!(
            r.capture_selected(&a, t, None)
                .unwrap()
                .project(&mut sub, |id, _, _, _, _| id),
            vec![a.id]
        );
        assert_eq!(sub.sample_interval(b.id), None);
    }
    #[test]
    fn projection_keeps_live_authorization_separate_from_sampled_pose() {
        let mut r = world();
        let t = Instant::now();
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        r.update(&a, Input::Move([0.; 4]), t);
        r.update(&b, Input::Move([1., 0., 0., 0.]), t);
        let mut sub = Subscription::with_fast_limit(0);
        r.subscribed(&a, t, &mut sub);
        r.update(&b, Input::Move([3., 0., 0., 0.]), t);
        let rows = r.project_selected(&a, t, &mut sub, None, |id, _, pose, _, live| {
            (id, pose[0], live.map(|(_, p)| p[0]))
        });
        assert_eq!(rows, vec![(a.id, 0., None), (b.id, 1., Some(3.))]);
        r.set_block("b", "a", true);
        assert_eq!(
            r.project_selected(&a, t, &mut sub, None, |id, _, _, _, _| id),
            vec![a.id]
        );
    }
    #[test]
    fn focus_promotes_one_visible_peer_without_granting_membership() {
        let mut r = world();
        let t = Instant::now();
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        let c = join(&mut r, "c");
        for (v, x) in [(&a, 0.), (&b, 10.), (&c, 12.)] {
            r.update(v, Input::Move([x, 0., 0., 0.]), t);
        }
        let mut sub = Subscription::with_fast_limit(0);
        sub.focus(Some(b.id));
        r.subscribed(&a, t, &mut sub);
        assert_eq!(sub.sample_interval(b.id), Some(Duration::ZERO));
        sub.focus(Some(c.id));
        r.subscribed(&a, t, &mut sub);
        assert_eq!(sub.sample_interval(b.id), Some(Duration::from_millis(500)));
        assert_eq!(sub.sample_interval(c.id), Some(Duration::ZERO));
        r.set_block("a", "c", true);
        assert_eq!(r.subscribed(&a, t, &mut sub).len(), 2);
        assert_eq!(sub.sample_interval(c.id), None);
        r.set_block("a", "c", false);
        r.subscribed(&a, t, &mut sub);
        assert_eq!(sub.sample_interval(c.id), Some(Duration::from_millis(500)));
        r.update(&b, Input::Move([30., 0., 0., 0.]), t);
        sub.focus(Some(b.id));
        assert_eq!(r.subscribed(&a, t, &mut sub).len(), 2);
    }
    #[test]
    fn priority_margin_prevents_churn_but_yields_to_a_closer_neighbor() {
        let mut r = world();
        let t = Instant::now();
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        let c = join(&mut r, "c");
        r.update(&a, Input::Move([0.; 4]), t);
        r.update(&b, Input::Move([2., 0., 0., 0.]), t);
        let mut sub = Subscription::with_fast_limit(1).with_priority_margin(1.);
        for (x, fast) in [(2.1, b.id), (1.8, b.id), (0.9, c.id)] {
            r.update(&c, Input::Move([x, 0., 0., 0.]), t);
            assert_eq!(r.subscribed(&a, t, &mut sub).len(), 3);
            assert_eq!(sub.sample_interval(fast), Some(Duration::ZERO));
            let other = if fast == b.id { c.id } else { b.id };
            assert_eq!(sub.sample_interval(other), Some(Duration::from_millis(500)));
        }
    }
    #[test]
    fn nearest_budget_keeps_self_and_all_members() {
        let mut r = world();
        let t = Instant::now();
        let visits = [join(&mut r, "a"), join(&mut r, "b"), join(&mut r, "c")];
        let mut sub = Subscription::with_fast_limit(1);
        for (i, v) in visits.iter().enumerate() {
            r.update(v, Input::Move([[0., 2., 1.][i], 0., 0., 0.]), t);
        }
        assert_eq!(r.subscribed(&visits[0], t, &mut sub).len(), 3);
        for (i, v) in visits.iter().enumerate() {
            r.update(v, Input::Move([[0., 2., 1.][i], 0., 0., 1.]), t);
        }
        let poses = r
            .subscribed(&visits[0], t, &mut sub)
            .into_iter()
            .map(|r| r.2[3])
            .collect::<Vec<_>>();
        assert_eq!(poses, vec![1., 0., 1.]);
        assert_eq!(
            sub.sample_interval(visits[1].id),
            Some(Duration::from_millis(500))
        );
        assert_eq!(sub.sample_interval(visits[2].id), Some(Duration::ZERO));
        assert!(
            r.subscribed(&visits[0], t + Duration::from_millis(500), &mut sub)
                .iter()
                .all(|r| r.2[3] == 1.)
        );
    }
    #[test]
    fn seam_hysteresis_far_cadence_immediate_privacy_and_teleport() {
        let mut r = world();
        let t = Instant::now();
        let mut sub = Subscription::default();
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        r.update(&a, Input::Move([-0.1, 0., 0., 0.]), t);
        let mut see = |r: &mut Rooms<()>, x, ms| {
            let now = t + Duration::from_millis(ms);
            r.update(&b, Input::Move([x, 0., 0., 0.]), now);
            r.subscribed(&a, now, &mut sub)
                .iter()
                .find(|p| p.0 == b.id)
                .map(|p| p.2[0])
        };
        assert_eq!(see(&mut r, 17., 0), None);
        assert_eq!(see(&mut r, 15., 10), Some(15.));
        assert_eq!(see(&mut r, 17., 20), Some(15.));
        assert_eq!(see(&mut r, 17., 510), Some(17.));
        r.set_block("a", "b", true);
        assert_eq!(see(&mut r, 17., 520), None);
        r.set_block("a", "b", false);
        assert_eq!(see(&mut r, 17., 530), None);
        assert_eq!(see(&mut r, 0.1, 540), Some(0.1));
        assert_eq!(see(&mut r, 0.2, 550), Some(0.2));
        assert_eq!(see(&mut r, -200., 560), None);
    }
    #[test]
    fn pair_crosses_zero_and_breaks_permanently_on_departure() {
        let mut r = world();
        let t = Instant::now();
        let a = join(&mut r, "a");
        let b = join(&mut r, "b");
        let act = |code: &str, target, invite| {
            Input::Act(Action {
                pose: [0.; 4],
                code: code.into(),
                target,
                invite,
            })
        };
        r.update(&b, Input::Move([0.; 4]), t);
        r.update(&a, act("hold", b.id, None), t);
        r.update(&b, act("accept", a.id, Some(1)), t);
        for x in [-0.2, 0.1, 1.] {
            r.update(&b, Input::Move([x, 0., 0., 0.]), t);
            assert_eq!(r.snapshot(&b, t)[0].3.unwrap().1, "pair:hold");
        }
        r.update(&b, Input::Move([200., 0., 0., 0.]), t);
        r.update(&b, Input::Move([0.; 4]), t);
        assert!(r.snapshot(&b, t)[0].3.is_none());
    }
}
