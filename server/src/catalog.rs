//! Fixed catalog records for ordered snapshot fields. Both peers must pin the
//! same field names and choice ordering. Missing and explicit null are distinct.
use serde_json::Value;

const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// One URL-safe ASCII character per field, sorted by ASCII name. A means
/// absent. B through _ select one of up to 63 distinct JSON scalar choices.
pub fn pack(catalog: &Value, record: &Value) -> Option<String> {
    let catalog = catalog.as_object()?;
    let record = record.as_object()?;
    if record.keys().any(|k| !catalog.contains_key(k)) {
        return None;
    }
    let mut keys: Vec<_> = catalog.keys().collect();
    keys.sort_unstable();
    let mut out = String::with_capacity(keys.len());
    for key in keys {
        let choices = catalog[key].as_array()?;
        if !key.is_ascii()
            || choices.len() >= DIGITS.len()
            || choices
                .iter()
                .enumerate()
                .any(|(i, v)| v.is_array() || v.is_object() || choices[..i].contains(v))
        {
            return None;
        }
        let index = match record.get(key) {
            None => 0,
            Some(value) => 1 + choices.iter().position(|v| v == value)?,
        };
        out.push(DIGITS[index] as char);
    }
    Some(out)
}

#[test]
fn sparse_catalog_vector() {
    use serde_json::json;
    let c = json!({"z":[false,true],"a":[null],"m":[0,1]});
    assert_eq!(
        pack(&c, &json!({"z":true,"a":null})).as_deref(),
        Some("BAC")
    );
    assert_eq!(pack(&c, &json!({"z":false,"m":0})).as_deref(), Some("ABB"));
    assert!(pack(&c, &json!({"z":1})).is_none());
    assert!(pack(&c, &json!({"extra":0})).is_none());
    assert!(pack(&json!({"z":[0,0]}), &json!({})).is_none());
}
