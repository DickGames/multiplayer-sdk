//! Exact JSON field reuse on one ordered private pipe. Both ends start empty
//! with each new child. A partial exchange destroys the pipe and its dictionary.
use std::{collections::HashMap, io, sync::Arc};
const SLOTS: usize = 16384;
const REF: u16 = 0x8000;
const LIMIT: usize = 1 << 20;
#[derive(Default)]
pub(crate) struct Dictionary {
    slots: Vec<Arc<[u8]>>,
    index: HashMap<Arc<[u8]>, u16>,
    next: usize,
}
impl Dictionary {
    fn insert(&mut self, b: &[u8]) {
        if !(12..=1024).contains(&b.len()) {
            return;
        }
        let key: Arc<[u8]> = b.into();
        if self.next == self.slots.len() {
            self.slots.push(key.clone())
        } else {
            self.index.remove(&self.slots[self.next]);
            self.slots[self.next] = key.clone();
        }
        self.index.insert(key, self.next as u16);
        self.next = (self.next + 1) % SLOTS;
    }
    pub(crate) fn pack(&mut self, bytes: &[u8], ends: &[usize]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut start = 0;
        for end in ends.iter().copied().chain(std::iter::once(bytes.len())) {
            for b in bytes[start..end].chunks(32767) {
                if let Some(slot) = self.index.get(b) {
                    out.extend((REF | slot).to_be_bytes());
                } else {
                    out.extend((b.len() as u16).to_be_bytes());
                    out.extend(b);
                    self.insert(b);
                }
            }
            start = end;
        }
        out
    }
    pub(crate) fn unpack(&mut self, mut input: &[u8]) -> io::Result<Vec<u8>> {
        let bad = || io::Error::from(io::ErrorKind::InvalidData);
        let mut out = Vec::new();
        while !input.is_empty() {
            let (header, rest) = input.split_at_checked(2).ok_or_else(bad)?;
            let n = u16::from_be_bytes([header[0], header[1]]);
            if n & REF != 0 {
                out.extend_from_slice(self.slots.get((n ^ REF) as usize).ok_or_else(bad)?);
                input = rest;
            } else {
                let (b, tail) = rest.split_at_checked(n as usize).ok_or_else(bad)?;
                self.insert(b);
                out.extend_from_slice(b);
                input = tail;
            }
            if out.len() > LIMIT {
                return Err(bad());
            }
        }
        Ok(out)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_fields_wrap_and_restart() {
        let (mut tx, mut rx) = (Dictionary::default(), Dictionary::default());
        for i in 0..SLOTS + 2 {
            let row = format!("private-{i:016}");
            for _ in 0..2 {
                let wire = tx.pack(row.as_bytes(), &[]);
                assert_eq!(rx.unpack(&wire).unwrap(), row.as_bytes());
            }
        }
        let wire = tx.pack(format!("private-{:016}", SLOTS + 1).as_bytes(), &[]);
        assert_eq!(wire.len(), 2);
        assert!(Dictionary::default().unpack(&wire).is_err());
        assert!(rx.unpack(&[0, 4, 1]).is_err());
    }
}
