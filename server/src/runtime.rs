use crate::metrics::Metrics;
use anyhow::{Result, ensure};
use serde::Deserialize;
use serde_json::Value;
use std::{sync::Arc, time::Instant};
pub trait Rules: Send + 'static {
    fn advance(&mut self, now_ms: u64, dt_us: u32, events: &Value) -> Result<Option<Value>>;
    fn view(&mut self, seat: u32) -> Result<Value>;
    fn save(&mut self) -> Result<Vec<u8>>;
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Schedule {
    #[serde(default)]
    pub checkpoint: bool,
    pub realtime: bool,
    pub wake_at_ms: Option<u64>,
}

pub struct Step<I> {
    pub schedule: Option<Schedule>,
    pub instance: I,
    pub outcome: Option<Value>,
    pub views: Vec<(usize, Value)>,
    pub checkpoint: Option<Vec<u8>>,
}
pub async fn apply_step<I: Rules>(
    metrics: Arc<Metrics>,
    owns: impl FnOnce() -> bool + Send + 'static,
    mut instance: I,
    clock: i64,
    dt: u32,
    events: Vec<Value>,
    advance: bool,
    view_seats: Vec<usize>,
    seats: usize,
    save: bool,
    allow_marker: bool,
) -> Result<Step<I>> {
    tokio::task::spawn_blocking(move || {
        ensure!(owns(), "match ownership lost before guest step");
        let outcome = if advance {
            {
                let start = Instant::now();
                let outcome = instance.advance((clock / 1000) as u64, dt, &Value::Array(events));
                metrics.step(start.elapsed());
                outcome?
            }
        } else {
            None
        };
        let (schedule, outcome): (Option<Schedule>, _) = match outcome {
            Some(v) if v.get("$arena").is_some() => {
                (Some(serde_json::from_value(v["$arena"].clone())?), None)
            }
            other => (None, other),
        };
        let selected = if outcome.is_some() {
            (0..seats).collect()
        } else {
            view_seats
        };
        let views = selected
            .into_iter()
            .map(|seat| Ok((seat, instance.view(seat as u32)?)))
            .collect::<Result<_>>()?;
        let marked = allow_marker && schedule.as_ref().is_some_and(|s| s.checkpoint);
        let checkpoint = if (save || marked) && outcome.is_none() {
            Some(instance.save()?)
        } else {
            None
        };
        Ok(Step {
            schedule,
            instance,
            outcome,
            views,
            checkpoint,
        })
    })
    .await?
}
