pub(crate) fn put(mut n: u32, out: &mut Vec<u8>) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7
    }
    out.push(n as u8)
}
pub(crate) fn take(input: &mut &[u8]) -> Option<u32> {
    let mut n = 0;
    for shift in (0..=28).step_by(7) {
        let (&b, tail) = input.split_first()?;
        *input = tail;
        if shift == 28 && b > 15 {
            return None;
        }
        n |= u32::from(b & 127) << shift;
        if b < 128 {
            return Some(n);
        }
    }
    None
}
