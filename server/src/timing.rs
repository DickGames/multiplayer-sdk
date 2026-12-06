pub fn snapshot_tick(tick: i64, hz: u32, snapshots: u32) -> bool {
    if tick <= 0 || hz == 0 || snapshots == 0 {
        return false;
    }
    let slot = |t: i64| i128::from(t) * i128::from(snapshots) / i128::from(hz);
    slot(tick) != slot(tick - 1)
}

/// Per authenticated visit. Persist alongside the authoritative state when
/// transferring ownership. Timestamps must share the coordinator's clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TickWindow {
    hz: u32,
    capacity: u32,
    last_ms: u64,
    last_input_ms: u64,
    credit: u64,
    ack: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TickError {
    Gap,
    InvalidRange,
    ClockReversed,
    InvalidInput,
}

impl TickWindow {
    /// Start at sequence one. Initial credit is explicit so reconnect policy
    /// cannot accidentally grant another full burst on every transport change.
    pub fn new(hz: u32, capacity: u32, initial: u32, now_ms: u64) -> Self {
        assert!(hz > 0 && capacity > 0 && initial <= capacity);
        Self {
            hz,
            capacity,
            last_ms: now_ms,
            last_input_ms: now_ms,
            credit: u64::from(initial) * 1000,
            ack: 0,
        }
    }
    pub fn ack(&self) -> u64 {
        self.ack
    }
    /// Empty messages and retransmissions cannot postpone the idle deadline.
    pub fn idle_due(&self, now_ms: u64, grace_ms: u64) -> bool {
        now_ms.saturating_sub(self.last_input_ms) >= grace_ms
    }

    fn refill(&self, elapsed: u64) -> u64 {
        self.credit
            .saturating_add(elapsed.saturating_mul(u64::from(self.hz)))
            .min(u64::from(self.capacity) * 1000)
    }

    /// Spend accumulated simulation time on neutral steps. The caller advances
    /// its motor by the returned count and checkpoints both together. No client
    /// input was consumed, so its next sequence number remains valid.
    pub fn take_idle_ticks(&mut self, now_ms: u64) -> Result<u32, TickError> {
        let elapsed = now_ms
            .checked_sub(self.last_ms)
            .ok_or(TickError::ClockReversed)?;
        // Banked time from before the last command cannot age a newly
        // launched motor. Expire that surplus when switching to neutral.
        let since_input = (now_ms - self.last_input_ms).saturating_mul(u64::from(self.hz));
        let credit = self.refill(elapsed).min(since_input);
        self.last_ms = now_ms;
        self.credit = credit % 1000;
        Ok((credit / 1000) as u32)
    }

    /// Ignore acknowledged overlap and consume only the affordable prefix.
    /// On rejection neither the clock nor the state advances. The callback
    /// must mutate only the supplied candidate, without external side effects.
    pub fn apply<S: Clone, I>(
        &mut self,
        state: &mut S,
        now_ms: u64,
        first: u64,
        inputs: &[I],
        mut step: impl FnMut(&mut S, &I) -> bool,
    ) -> Result<usize, TickError> {
        let elapsed = now_ms
            .checked_sub(self.last_ms)
            .ok_or(TickError::ClockReversed)?;
        if first == 0
            || inputs.len() > self.capacity as usize
            || first.checked_add(inputs.len() as u64).is_none()
        {
            return Err(TickError::InvalidRange);
        }
        if first > self.ack + 1 {
            return Err(TickError::Gap);
        }
        let skip = (self.ack + 1 - first).min(inputs.len() as u64) as usize;
        let credit = self.refill(elapsed);
        let count = (inputs.len() - skip).min((credit / 1000) as usize);
        if count > 0 {
            let mut candidate = state.clone();
            for input in &inputs[skip..skip + count] {
                if !step(&mut candidate, input) {
                    return Err(TickError::InvalidInput);
                }
            }
            *state = candidate;
            self.last_input_ms = now_ms;
        }
        self.last_ms = now_ms;
        self.credit = credit - count as u64 * 1000;
        self.ack += count as u64;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn add(n: &mut i32, x: &i32) -> bool {
        *n += x;
        *x >= 0
    }
    #[test]
    fn overlap_fractional_refill_and_serialized_handoff() {
        let mut w = TickWindow::new(60, 6, 1, 0);
        let mut n = 0;
        assert_eq!(w.apply(&mut n, 0, 1, &[1, 2], add), Ok(1));
        assert_eq!(w.apply(&mut n, 16, 1, &[1, 2], add), Ok(0));
        let mut w: TickWindow = serde_json::from_slice(&serde_json::to_vec(&w).unwrap()).unwrap();
        assert_eq!(w.apply(&mut n, 17, 1, &[1, 2], add), Ok(1));
        assert_eq!(w.apply(&mut n, 100, 1, &[1, 2, 3, 4, 5, 6], add), Ok(4));
        assert_eq!(w.apply(&mut n, 100, 7, &[7], add), Ok(1));
        assert_eq!((w.ack(), n), (7, 28));
        assert_eq!(w.apply(&mut n, 100, 8, &[1], add), Ok(0));
    }
    #[test]
    fn neutral_time_survives_handoff_without_false_ack_or_double_spending() {
        let mut w = TickWindow::new(60, 30, 30, 0);
        let mut n = 0;
        w.apply(&mut n, 0, 1, &[1], add).unwrap();
        w.apply(&mut n, 290, 1, &[1], add).unwrap();
        assert!(w.idle_due(300, 300));
        assert_eq!(w.take_idle_ticks(309), Ok(18));
        let mut w: TickWindow = serde_json::from_slice(&serde_json::to_vec(&w).unwrap()).unwrap();
        assert_eq!(w.take_idle_ticks(308), Err(TickError::ClockReversed));
        assert_eq!(w.apply(&mut n, 309, 2, &[2], add), Ok(0));
        assert_eq!(w.ack(), 1);
        assert_eq!(w.apply(&mut n, 317, 2, &[2], add), Ok(1));
        assert!(!w.idle_due(318, 300));
        assert_eq!(w.take_idle_ticks(u64::MAX), Ok(30));
    }
    #[test]
    fn rejection_rolls_back_and_idle_credit_is_capped() {
        let mut w = TickWindow::new(60, 2, 0, 10);
        let original = w;
        let mut n = 0;
        for (now, first, inputs, error) in [
            (9, 1, vec![1], TickError::ClockReversed),
            (99, 2, vec![1], TickError::Gap),
            (99, 0, vec![1], TickError::InvalidRange),
            (99, 1, vec![1, 2, 3], TickError::InvalidRange),
            (99, 1, vec![1, -1], TickError::InvalidInput),
        ] {
            assert_eq!(w.apply(&mut n, now, first, &inputs, add), Err(error));
            assert_eq!((w, n), (original, 0));
        }
        assert_eq!(w.apply(&mut n, u64::MAX, 1, &[1, 1], add), Ok(2));
        assert_eq!(w.apply(&mut n, u64::MAX, 3, &[1], add), Ok(0));
    }
}
