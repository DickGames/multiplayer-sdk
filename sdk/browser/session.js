// Each attempt owns its socket, timers and asynchronous admission work.
// A new attempt invalidates callbacks from all older connections.
export function socketSession({ start, disconnected, initialDelay = 500, maxDelay = 10000, handshakeTimeout = 0 }) {
  let current, retry, delay = initialDelay

  function stop() {
    clearTimeout(retry)
    retry = undefined
    const previous = current
    current = undefined
    if (!previous) return
    previous.abort.abort()
    clearTimeout(previous.deadline)
    const ws = previous.socket
    if (ws) {
      ws.onopen = ws.onmessage = ws.onclose = null
      if (ws.readyState < 2) ws.close()
    }
  }

  function connect() {
    stop()
    const attempt = { abort: new AbortController() }
    current = attempt
    const active = () => current === attempt
    function fail() {
      if (!active()) return
      stop()
      const timer = setTimeout(() => { if (retry === timer) connect() }, delay)
      retry = timer
      delay = Math.min(maxDelay, delay * 2)
      disconnected?.()
    }
    function ready() {
      if (!active()) return
      delay = initialDelay
      clearTimeout(attempt.deadline)
    }
    function attach(ws, { open, message }) {
      if (!active() || attempt.socket) {
        ws.close()
        return
      }
      attempt.socket = ws
      if (handshakeTimeout > 0) attempt.deadline = setTimeout(fail, handshakeTimeout)
      function invoke(callback, event) {
        if (!active()) return
        try { callback(event) } catch { fail() }
      }
      ws.onclose = fail
      ws.onmessage = event => invoke(message, event)
      ws.onopen = () => invoke(open)
      if (ws.readyState === 1) ws.onopen()
      else if (ws.readyState >= 2) fail()
    }
    const halt = () => { if (active()) stop() }
    try {
      Promise.resolve(start({ attach, ready, stop: halt, active, signal: attempt.abort.signal })).catch(fail)
    } catch { fail() }
  }
  return { connect, stop, get socket() { return current?.socket } }
}

// Keep application objects alive across roster changes. Each row is
// [stable id, [x,y,z,yaw], ...application metadata].
export function peerRoster({ create, update, remove, smoothing, snapDistance }) {
  const peers = new Map()
  function sync(rows) {
    const ids = new Set(rows.map(row => row[0]))
    for (const [id, peer] of peers) {
      if (ids.has(id)) continue
      remove?.(peer.value)
      peers.delete(id)
    }
    for (const row of rows) {
      const [id, goal] = row
      let peer = peers.get(id)
      if (!peer) {
        peer = { value: create(row), pose: [...goal] }
        peers.set(id, peer)
      }
      peer.goal = goal
      update?.(peer.value, row)
    }
  }
  // Compact motion deltas can arrive between complete rosters. Only
  // membership snapshots create peers, so a delayed delta cannot revive one.
  function move(id, goal) {
    const peer = peers.get(id)
    if (peer) peer.goal = goal
  }
  function forEach(visit) {
    for (const [id, peer] of peers) visit(id, peer.value, peer.pose)
  }
  function sample(dt, visit) {
    const blend = 1 - Math.exp(-Math.max(0, dt) * smoothing)
    for (const [id, { pose, goal, value }] of peers) {
      const distance = Math.hypot(goal[0]-pose[0], goal[1]-pose[1], goal[2]-pose[2])
      const k = distance > snapDistance ? 1 : blend
      for (let i = 0; i < 3; i++) pose[i] += k * (goal[i] - pose[i])
      const yaw = goal[3] - pose[3]
      pose[3] += k * Math.atan2(Math.sin(yaw), Math.cos(yaw))
      visit(id, pose, value, goal)
    }
  }
  return { sync, move, forEach, sample, get size() { return peers.size } }
}
