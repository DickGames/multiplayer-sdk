#![no_std]
extern crate alloc;
use alloc::{vec, vec::Vec};
use dg_match_sdk::{decode, encode, mechanics::schedule, Game, RulesResult, Value};
use serde::{Deserialize, Serialize};
use serde_json::json;
include!(env!("ARENA_TABLE"));

#[derive(Serialize, Deserialize)]
struct Table {
    row: usize,
    online: Vec<bool>,
    started: bool,
    due: Option<u64>,
}
impl Table {
    fn data(&self) -> RulesResult<Value> {
        decode(ROWS.get(self.row).ok_or("invalid state")?)
    }
    fn arm(&mut self, now: u64) -> RulesResult<()> {
        self.due = self.data()?["timeout"][0]
            .as_u64()
            .map(|d| now.saturating_add(d));
        Ok(())
    }
}
impl Game for Table {
    fn start(config: Value) -> RulesResult<Self> {
        if config["players"].as_u64() != Some(PLAYERS as u64) {
            return Err("wrong seat count".into());
        }
        Ok(Self {
            row: 0,
            online: vec![false; PLAYERS],
            started: false,
            due: None,
        })
    }
    fn advance(&mut self, now: u64, _dt: u32, events: &[Value]) -> RulesResult<Option<Value>> {
        for event in events {
            let seat = event["seat"]
                .as_u64()
                .map(|s| s as usize)
                .filter(|i| *i < PLAYERS);
            match (event["type"].as_str(), seat) {
                (Some("leave" | "abandon"), _) => return Ok(Some(json!({"reason":event["type"]}))),
                (Some("presence"), Some(i)) => {
                    self.online[i] = event["online"] == true;
                    if !self.started && self.online.iter().all(|v| *v) {
                        self.started = true;
                        self.arm(now)?;
                    }
                }
                (Some("timer"), _) if self.due.is_some_and(|at| now >= at) => {
                    self.row = self.data()?["timeout"][1].as_u64().ok_or("timer state")? as usize;
                    self.arm(now)?;
                }
                (Some("input"), Some(i))
                    if self.started && self.online[i] && !self.due.is_some_and(|at| now >= at) =>
                {
                    if let Some(action) = event["payload"]["action"].as_str() {
                        if let Some(next) = self.data()?["moves"][i][action].as_u64() {
                            self.row = next as usize;
                            self.arm(now)?;
                        }
                    }
                }
                _ => {}
            }
            let result = self.data()?["result"].take();
            if !result.is_null() {
                return Ok(Some(result));
            }
        }
        Ok(Some(schedule(false, self.due)))
    }
    fn view(&self, seat: u32) -> RulesResult<Value> {
        if seat as usize >= PLAYERS {
            return Err("invalid seat".into());
        }
        let mut view = self.data()?["views"][seat as usize].take();
        view["ready"] = json!(self.started);
        view["deadlineMs"] = json!(self.due);
        Ok(view)
    }
    fn save(&self) -> RulesResult<Vec<u8>> {
        encode(self)
    }
    fn restore(bytes: &[u8]) -> RulesResult<Self> {
        let state: Self = decode(bytes)?;
        if state.row >= ROWS.len() || state.online.len() != PLAYERS {
            return Err("invalid checkpoint".into());
        }
        Ok(state)
    }
}
dg_match_sdk::export_rules!(Table);
