//! Per-recipient deltas for ordered JSON rows on a reliable socket.
//! Filter private fields and audience BEFORE encoding. Drop on failed writes.
use serde_json::{Value, json};

#[derive(Default)]
pub struct RowStream {
    pub(crate) revision: u32,
    pub(crate) rows: Vec<Vec<Value>>,
}
impl RowStream {
    /// Column zero is a unique unsigned 32-bit ID. Membership edits precede field patches.
    /// Reordering retained rows or changing their width resets the baseline. Null is an ordinary value.
    pub fn encode(&mut self, rows: Vec<Vec<Value>>) -> Result<Value, &'static str> {
        self.encode_inner(rows, None).map(|v| v.0)
    }
    /// Negotiate with the decoder first. A negative column replaces one
    /// component of an existing array using [index, absolute value].
    pub fn encode_components(
        &mut self,
        rows: Vec<Vec<Value>>,
        column: usize,
    ) -> Result<Value, &'static str> {
        self.encode_inner(rows, Some(column)).map(|v| v.0)
    }
    pub(crate) fn encode_inner(
        &mut self,
        rows: Vec<Vec<Value>>,
        components: Option<usize>,
    ) -> Result<(Value, Self), &'static str> {
        let mut ids = std::collections::HashSet::with_capacity(rows.len());
        for row in &rows {
            let id = row
                .first()
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
                .ok_or("Expected unsigned row ID")?;
            if !ids.insert(id) {
                return Err("Duplicate row ID");
            }
        }
        let revision = self.revision.wrapping_add(1);
        let changed =
            rows.len() != self.rows.len() || rows.iter().zip(&self.rows).any(|(a, b)| a[0] != b[0]);
        let mut reset = self.revision == 0 || revision == 0;
        let mut removed = Vec::new();
        let mut added = Vec::new();
        // Retained IDs must form the same subsequence in both snapshots.
        // Deletions address old slots. Insertions and patches address final slots.
        let old_ids = (changed && !reset).then(|| {
            self.rows
                .iter()
                .map(|r| r[0].as_u64().unwrap() as u32)
                .collect::<std::collections::HashSet<_>>()
        });
        let mut retained = self.rows.iter().enumerate().filter_map(|(index, row)| {
            if changed && !ids.contains(&(row[0].as_u64().unwrap() as u32)) {
                removed.push(index);
                None
            } else {
                Some(row)
            }
        });
        let mut patches = Vec::new();
        if !reset {
            for (index, new) in rows.iter().enumerate() {
                if old_ids
                    .as_ref()
                    .is_some_and(|set| !set.contains(&(new[0].as_u64().unwrap() as u32)))
                {
                    added.push((index, new));
                    continue;
                }
                let Some(old) = retained.next() else {
                    reset = true;
                    break;
                };
                if old[0] != new[0] || old.len() != new.len() {
                    reset = true;
                    break;
                }
                let mut patch = Vec::new();
                for (column, (a, b)) in old.iter().zip(new).enumerate().skip(1) {
                    if a == b {
                        continue;
                    }
                    if patch.is_empty() {
                        patch.push(Value::from(index))
                    }
                    if components == Some(column) {
                        if let (Some(x), Some(y)) = (a.as_array(), b.as_array()) {
                            if x.len() == y.len() && x.len() > 2 {
                                let mut changes =
                                    x.iter().zip(y).enumerate().filter(|(_, (a, b))| a != b);
                                if let Some((i, (_, value))) = changes.next() {
                                    if changes.next().is_none() {
                                        patch.push(Value::from(-(column as i64)));
                                        patch.push(json!([i, value]));
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                    patch.push(Value::from(column));
                    patch.push(b.clone());
                }
                if !patch.is_empty() {
                    patches.push(Value::Array(patch))
                }
            }
            // Consume trailing removals even when the last visible row left.
            retained.for_each(drop);
        }
        let message = if reset || (changed && added.len() == rows.len()) {
            json!({"rev":revision,"rows":rows})
        } else {
            let mut packet = json!({"rev":revision});
            packet["patch"] = Value::Array(patches);
            if changed {
                packet["remove"] = json!(removed);
                packet["insert"] = json!(added);
                // Compare both encodings only after a large departure.
                if removed.len() > rows.len() {
                    let full = json!({"rev":revision,"rows":rows});
                    if full.to_string().len() < packet.to_string().len() {
                        packet = full
                    }
                }
            }
            packet
        };
        let previous = std::mem::replace(self, Self { rows, revision });
        Ok((message, previous))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn single_component_and_full_fallback() {
        let mut s = RowStream::default();
        let rows = |x, y| vec![vec![json!(1), json!([x, y, 0, 0])]];
        s.encode_components(rows(0, 0), 1).unwrap();
        assert_eq!(
            s.encode_components(rows(0, 4), 1).unwrap()["patch"],
            json!([[0, -1, [1, 4]]])
        );
        assert_eq!(
            s.encode_components(rows(1, 5), 1).unwrap()["patch"],
            json!([[0, 1, [1, 5, 0, 0]]])
        );
        assert_eq!(
            s.encode(rows(1, 6)).unwrap()["patch"],
            json!([[0, 1, [1, 6, 0, 0]]])
        );
    }
    #[test]
    fn membership_and_pose_share_one_atomic_revision() {
        let mut s = RowStream::default();
        let row = |id, x| vec![json!(id), json!([x, 0, 0, 0])];
        s.encode_components(vec![row(1, 0), row(2, 0), row(4, 0), row(5, 0)], 1)
            .unwrap();
        let delta = s
            .encode_components(vec![row(2, 0), row(3, 0), row(4, 9)], 1)
            .unwrap();
        assert_eq!(
            delta,
            json!({"rev":2,"remove":[0,3],"insert":[[1,row(3,0)]],"patch":[[2,-1,[0,9]]]})
        );
        assert_eq!(
            s.encode_components(vec![row(2, 0), row(3, 0), row(4, 9)], 1)
                .unwrap(),
            json!({"rev":3,"patch":[]})
        );
    }
    #[test]
    fn replacements_and_revocation() {
        let mut stream = RowStream::default();
        let mut rows = vec![
            vec![json!(7), json!([1, 2]), json!("private-to-recipient")],
            vec![json!(8)],
        ];
        assert_eq!(
            stream.encode(rows.clone()).unwrap(),
            json!({"rev":1,"rows":rows})
        );
        assert_eq!(
            stream.encode(rows.clone()).unwrap(),
            json!({"rev":2,"patch":[]})
        );
        rows[0][1] = json!([2, 3]);
        rows[0][2] = Value::Null;
        assert_eq!(
            stream.encode(rows.clone()).unwrap(),
            json!({"rev":3,"patch":[[0,1,[2,3],2,null]]})
        );
        assert!(stream.encode(vec![rows[0].clone(); 2]).is_err());
        rows.reverse();
        assert_eq!(
            stream.encode(rows.clone()).unwrap(),
            json!({"rev":4,"rows":rows})
        );
        rows.pop();
        assert_eq!(
            stream.encode(rows.clone()).unwrap(),
            json!({"rev":5,"remove":[1],"insert":[],"patch":[]})
        );
        assert_eq!(
            RowStream::default().encode(rows.clone()).unwrap(),
            json!({"rev":1,"rows":rows})
        );
        stream.revision = u32::MAX;
        assert_eq!(
            stream.encode(rows.clone()).unwrap(),
            json!({"rev":0,"rows":rows})
        );
    }
}
