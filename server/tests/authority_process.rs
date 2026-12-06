// Exercise separate worker address spaces over private child pipes.
use multiplayer_server::authority::{Authority, Reject, Snapshot};
use serde::{Deserialize, Serialize};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdout, Command, Stdio},
};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Pair {
    visits: [u32; 2],
    started: u64,
    x: i32,
}
type Frame = Snapshot<Pair, i32>;
#[test]
fn worker() {
    if std::env::var_os("AUTHORITY_TEST_WORKER").is_none() {
        return;
    }
    let mut installed: Option<Frame> = None;
    for line in std::io::stdin().lock().lines() {
        let (op, frame): (String, Frame) = serde_json::from_str(&line.unwrap()).unwrap();
        let mut s = frame;
        if op == "step" {
            let previous = installed.as_ref().unwrap();
            assert_eq!(previous.owner.group, s.owner.group);
            assert_eq!(previous.tick, s.tick);
            assert_eq!(previous.state, s.state);
            while let Some(input) = s.pending.pop_front() {
                assert_eq!(input.sequence, s.applied + 1);
                s.state.x += input.command;
                s.applied = input.sequence;
            }
            s.tick += 1;
        }
        println!("FRAME {}", serde_json::to_string(&s).unwrap());
        installed = Some(s);
    }
}
struct Worker(Child, BufReader<ChildStdout>);
impl Worker {
    fn spawn() -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "worker", "--nocapture"])
            .env("AUTHORITY_TEST_WORKER", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let reader = BufReader::new(child.stdout.take().unwrap());
        Self(child, reader)
    }
    fn send(&mut self, op: &str, s: &Frame) -> Frame {
        writeln!(
            self.0.stdin.as_mut().unwrap(),
            "{}",
            serde_json::to_string(&(op, s)).unwrap()
        )
        .unwrap();
        loop {
            let mut line = String::new();
            assert!(self.1.read_line(&mut line).unwrap() > 0);
            if let Some((_, json)) = line.split_once("FRAME ") {
                return serde_json::from_str(json).unwrap();
            }
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[test]
fn transfer_and_recover_after_worker_dies_before_publication() {
    let mut a = Worker::spawn();
    let mut b = Worker::spawn();
    let mut dir = Authority::new(
        17,
        a.0.id() as u64,
        Pair {
            visits: [7, 300],
            started: 400,
            x: 23,
        },
        8,
    );
    let old = dir.snapshot().owner;
    a.send("install", dir.snapshot());
    let offer = dir.prepare(old, b.0.id() as u64, 10, 20).unwrap();
    let stale = b.send("install", dir.snapshot());
    dir.enqueue(1).unwrap();
    let crossed = a.send("step", dir.snapshot());
    dir.publish(old, crossed.tick, crossed.applied, crossed.state)
        .unwrap();
    assert_eq!(
        dir.commit(offer, b.0.id() as u64, stale.tick, 11, 4),
        Err(Reject::Behind)
    );
    let ready = b.send("install", dir.snapshot());
    dir.enqueue(2).unwrap();
    let delayed = dir.snapshot().clone();
    dir.commit(offer, b.0.id() as u64, ready.tick, 12, 4)
        .unwrap();
    let late = a.send("step", &delayed);
    assert_eq!(late.owner.worker, a.0.id() as u64);
    assert_eq!(
        dir.publish(late.owner, late.tick, late.applied, late.state),
        Err(Reject::Stale)
    );
    let checkpoint = serde_json::to_vec(&dir).unwrap();
    let lost = b.send("step", dir.snapshot());
    drop(b);
    let mut restored: Authority<Pair, i32> = serde_json::from_slice(&checkpoint).unwrap();
    let recovered = restored
        .recover(offer.target, a.0.id() as u64, 13, 4)
        .unwrap();
    a.send("install", recovered);
    let replay = a.send("step", recovered);
    assert_eq!(lost.state, replay.state);
    assert_eq!(
        restored.publish(lost.owner, lost.tick, lost.applied, lost.state),
        Err(Reject::Stale)
    );
    restored
        .publish(replay.owner, replay.tick, replay.applied, replay.state)
        .unwrap();
    assert_eq!(
        restored.snapshot().state,
        Pair {
            visits: [7, 300],
            started: 400,
            x: 26
        }
    );
    assert!(restored.snapshot().pending.is_empty());
}
