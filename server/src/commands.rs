//! Ordered mutations for one authenticated participant. Keep this state on
//! the authority across transport reconnects. A new session must use a fresh
//! epoch. Call under the same lock as the affected world or room.
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    WrongEpoch,
    Gap { expected: u64 },
    Expired,
    ConflictingRetry,
    Exhausted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply<R> {
    pub sequence: u64,
    pub replayed: bool,
    pub result: R,
}

pub struct CommandStream<C, R> {
    epoch: u64,
    next: u64,
    capacity: usize,
    recent: VecDeque<(u64, C, R)>,
}
impl<C: PartialEq, R: Clone> CommandStream<C, R> {
    pub fn new(epoch: u64, capacity: usize) -> Self {
        assert!(capacity > 0);
        Self {
            epoch,
            next: 1,
            capacity,
            recent: VecDeque::new(),
        }
    }
    pub fn cursor(&self) -> (u64, u64) {
        (self.epoch, self.next)
    }
    /// Store domain rejections too. A repeated denied request cannot become
    /// successful merely because the seat has since become available.
    pub fn apply(
        &mut self,
        epoch: u64,
        sequence: u64,
        command: C,
        execute: impl FnOnce(&C) -> R,
    ) -> Result<Reply<R>, Reject> {
        if epoch != self.epoch {
            return Err(Reject::WrongEpoch);
        }
        if sequence < self.next {
            let (_, previous, result) = self
                .recent
                .iter()
                .find(|(n, _, _)| *n == sequence)
                .ok_or(Reject::Expired)?;
            if previous != &command {
                return Err(Reject::ConflictingRetry);
            }
            return Ok(Reply {
                sequence,
                replayed: true,
                result: result.clone(),
            });
        }
        if sequence != self.next {
            return Err(Reject::Gap {
                expected: self.next,
            });
        }
        let next = sequence.checked_add(1).ok_or(Reject::Exhausted)?;
        let result = execute(&command);
        self.next = next;
        if self.recent.len() == self.capacity {
            self.recent.pop_front();
        }
        self.recent.push_back((sequence, command, result.clone()));
        Ok(Reply {
            sequence,
            replayed: false,
            result,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retries_do_not_repeat_effects_even_after_eviction() {
        let mut s = CommandStream::new(7, 1);
        let first = s.apply(7, 1, "sit", |_| Err::<(), _>("occupied")).unwrap();
        let retry = s.apply(7, 1, "sit", |_| panic!()).unwrap();
        assert_eq!(first.result, retry.result);
        assert!(retry.replayed);
        assert_eq!(
            s.apply(7, 1, "stand", |_| panic!()),
            Err(Reject::ConflictingRetry)
        );
        assert_eq!(
            s.apply(7, 3, "sit", |_| panic!()),
            Err(Reject::Gap { expected: 2 })
        );
        assert_eq!(
            s.apply(6, 2, "stand", |_| panic!()),
            Err(Reject::WrongEpoch)
        );
        s.apply(7, 2, "sit", |_| Ok(())).unwrap();
        assert_eq!(s.apply(7, 1, "sit", |_| panic!()), Err(Reject::Expired));
        assert_eq!(s.cursor(), (7, 3));
    }
}
