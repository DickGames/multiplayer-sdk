use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value as V};
use std::collections::BTreeSet;

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Schema {
    #[prost(message, repeated, tag = "1")]
    records: Vec<Record>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Record {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, repeated, tag = "2")]
    fields: Vec<Field>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Field {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint32, tag = "2")]
    number: u32,
    #[prost(string, tag = "3")]
    ty: String,
}

fn ident(s: &str) -> bool {
    s.len() <= 64
        && s.starts_with(|c: char| c.is_ascii_alphabetic())
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}
fn scalar(t: &str) -> bool {
    matches!(
        t,
        "uint32" | "uint64" | "sint32" | "sint64" | "float" | "double" | "bool" | "string"
    )
}
fn base(t: &str) -> Result<&str> {
    let mut s = t;
    for _ in 0..8 {
        if let Some(inner) = s.strip_suffix("[]").or_else(|| s.strip_suffix('?')) {
            s = inner
        } else {
            return Ok(s);
        }
    }
    bail!("nested type too deep")
}
impl Schema {
    pub fn parse(v: &V) -> Result<Self> {
        let map = v.as_object().context("wireSchema must be an object")?;
        ensure!(
            map.len() <= 64 && v.to_string().len() <= 32768,
            "schema too large"
        );
        for k in ["Input", "View", "Result"] {
            ensure!(map.contains_key(k), "missing {k}")
        }
        let mut records = vec![];
        for (name, body) in map {
            ensure!(ident(name) && !scalar(name), "invalid message {name}");
            let mut fields = vec![];
            let mut used = BTreeSet::new();
            for (key, pair) in body.as_object().context("expected fields")? {
                ensure!(
                    ident(key) && pair.as_array().is_some_and(|p| p.len() == 2),
                    "invalid field {key}"
                );
                let n = pair[0].as_u64().context("field number")?;
                ensure!(
                    (1..=536870911).contains(&n) && !(19000..=19999).contains(&n) && used.insert(n),
                    "invalid or duplicate field number {n}"
                );
                let ty = pair[1].as_str().context("field type")?;
                let b = base(ty)?;
                ensure!(scalar(b) || map.contains_key(b), "unknown type {ty}");
                ensure!(
                    name != "Round" || v["View"].get(key).is_none(),
                    "duplicate round field {key}"
                );
                fields.push(Field {
                    name: key.clone(),
                    number: n as u32,
                    ty: ty.into(),
                });
            }
            fields.sort_by_key(|f| f.number);
            records.push(Record {
                name: name.clone(),
                fields,
            })
        }
        Ok(Self { records })
    }
    pub fn json(&self) -> V {
        let mut v = json!({});
        for r in &self.records {
            let mut fields = json!({});
            for f in &r.fields {
                fields[&f.name] = json!([f.number, f.ty])
            }
            v[&r.name] = fields
        }
        v
    }
    fn record(&self, t: &str) -> Result<&Record> {
        self.records
            .iter()
            .find(|r| r.name == t)
            .context("unknown record")
    }
    pub fn split(&self, v: &mut V) -> Option<V> {
        let r = self.record("Round").ok()?;
        let mut slow = json!({});
        for f in &r.fields {
            if let Some(x) = v.as_object_mut()?.remove(&f.name) {
                slow[&f.name] = x
            }
        }
        Some(slow)
    }
    pub fn encode(&self, t: &str, v: &V) -> Result<Vec<u8>> {
        self.write(t, v, 0)
    }
    fn write(&self, t: &str, v: &V, d: usize) -> Result<Vec<u8>> {
        ensure!(d <= 24, "nesting limit");
        let mut out = vec![];
        if let Some(inner) = t.strip_suffix('?') {
            if !v.is_null() {
                put(&mut out, 1, inner, self.write(inner, v, d + 1)?)
            }
        } else if let Some(inner) = t.strip_suffix("[]") {
            let values = v.as_array().context("expected list")?;
            if wire(inner) == 2 {
                for x in values {
                    put(&mut out, 1, inner, self.write(inner, x, d + 1)?)
                }
            } else {
                let mut packed = vec![];
                for x in values {
                    packed.extend(self.write(inner, x, d + 1)?)
                }
                if !packed.is_empty() {
                    put(&mut out, 1, "string", packed)
                }
            }
        } else {
            match t {
                "string" => out.extend(v.as_str().context("string")?.as_bytes()),
                "bool" => out.push(v.as_bool().context("bool")? as u8),
                "uint32" | "uint64" => {
                    let n = v.as_u64().context("unsigned integer")?;
                    ensure!(t != "uint32" || u32::try_from(n).is_ok(), "uint32 overflow");
                    var(&mut out, n)
                }
                "sint32" | "sint64" => {
                    let n = v.as_i64().context("signed integer")?;
                    ensure!(t != "sint32" || i32::try_from(n).is_ok(), "sint32 overflow");
                    var(&mut out, ((n << 1) ^ (n >> 63)) as u64)
                }
                "float" => {
                    let n = v.as_f64().context("float")? as f32;
                    ensure!(n.is_finite(), "float overflow");
                    out.extend(n.to_le_bytes())
                }
                "double" => out.extend(v.as_f64().context("double")?.to_le_bytes()),
                _ => {
                    let r = self.record(t)?;
                    let object = v.as_object().context("expected record")?;
                    let mut written = 0;
                    for f in &r.fields {
                        let k = &f.name;
                        let Some(x) = object.get(k) else { continue };
                        written += 1;
                        put(
                            &mut out,
                            f.number,
                            &f.ty,
                            self.write(&f.ty, x, d + 1)
                                .with_context(|| format!("{t}.{k}"))?,
                        )
                    }
                    if written != object.len() {
                        let key = object
                            .keys()
                            .find(|k| !r.fields.iter().any(|f| f.name == **k))
                            .context("undeclared field")?;
                        bail!("undeclared {t}.{key}")
                    }
                }
            }
        }
        Ok(out)
    }
    pub fn decode(&self, t: &str, b: &[u8]) -> Result<V> {
        self.read(t, b, 0)
    }
    fn read(&self, t: &str, mut b: &[u8], d: usize) -> Result<V> {
        ensure!(d <= 24, "nesting limit");
        let number = |n: f64| {
            serde_json::Number::from_f64(n)
                .map(V::Number)
                .context("non-finite")
        };
        Ok(match t {
            "string" => std::str::from_utf8(b)?.into(),
            "float" => number(f32::from_le_bytes(b.try_into()?) as f64)?,
            "double" => number(f64::from_le_bytes(b.try_into()?))?,
            "bool" => (read_var(&mut b)? != 0).into(),
            "uint32" | "uint64" => {
                let n = read_var(&mut b)?;
                ensure!(t != "uint32" || u32::try_from(n).is_ok(), "uint32 overflow");
                n.into()
            }
            "sint32" | "sint64" => {
                let u = read_var(&mut b)?;
                let n = ((u >> 1) as i64) ^ -((u & 1) as i64);
                ensure!(t != "sint32" || i32::try_from(n).is_ok(), "sint32 overflow");
                n.into()
            }
            _ => {
                let list = t.strip_suffix("[]");
                let nullable = t.strip_suffix('?');
                let mut value = if list.is_some() {
                    json!([])
                } else if nullable.is_some() {
                    V::Null
                } else {
                    json!({})
                };
                while !b.is_empty() {
                    let tag = read_var(&mut b)?;
                    let id = u32::try_from(tag >> 3)?;
                    ensure!(id > 0 && id <= 536870911, "invalid tag");
                    let w = (tag & 7) as u8;
                    let mut bytes = take(&mut b, w)?;
                    if let Some(inner) = list.or(nullable) {
                        if id != 1 {
                            continue;
                        }
                        if let Some(a) = value.as_array_mut().filter(|_| list.is_some()) {
                            if w == 2 && wire(inner) != 2 {
                                while !bytes.is_empty() {
                                    a.push(self.read(
                                        inner,
                                        take(&mut bytes, wire(inner))?,
                                        d + 1,
                                    )?)
                                }
                            } else {
                                ensure!(w == wire(inner), "wrong list wire");
                                a.push(self.read(inner, bytes, d + 1)?)
                            }
                        } else {
                            ensure!(w == wire(inner), "wrong nullable wire");
                            value = self.read(inner, bytes, d + 1)?
                        }
                    } else if let Some(f) = self.record(t)?.fields.iter().find(|f| f.number == id) {
                        ensure!(w == wire(&f.ty), "wrong field wire");
                        value[&f.name] = self.read(&f.ty, bytes, d + 1)?
                    }
                }
                value
            }
        })
    }
}
fn wire(t: &str) -> u8 {
    match t {
        "bool" | "uint32" | "uint64" | "sint32" | "sint64" => 0,
        "double" => 1,
        "float" => 5,
        _ => 2,
    }
}
fn var(out: &mut Vec<u8>, n: u64) {
    prost::encoding::encode_varint(n, out)
}
fn read_var(b: &mut &[u8]) -> Result<u64> {
    Ok(prost::encoding::decode_varint(b)?)
}
fn put(out: &mut Vec<u8>, id: u32, t: &str, data: Vec<u8>) {
    let w = wire(t);
    var(out, u64::from(id) * 8 + u64::from(w));
    if w == 2 {
        var(out, data.len() as u64)
    }
    out.extend(data)
}
fn take<'a>(b: &mut &'a [u8], w: u8) -> Result<&'a [u8]> {
    let n = match w {
        0 => {
            let start = *b;
            read_var(b)?;
            return Ok(&start[..start.len() - b.len()]);
        }
        1 => 8,
        2 => usize::try_from(read_var(b)?)?,
        5 => 4,
        _ => bail!("unsupported wire"),
    };
    ensure!(n <= b.len(), "truncated field");
    let (data, rest) = b.split_at(n);
    *b = rest;
    Ok(data)
}
