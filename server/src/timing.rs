pub fn snapshot_tick(tick: i64, hz: u32, snapshots: u32) -> bool {
    if tick <= 0 || hz == 0 || snapshots == 0 {
        return false;
    }
    let slot = |t: i64| i128::from(t) * i128::from(snapshots) / i128::from(hz);
    slot(tick) != slot(tick - 1)
}
