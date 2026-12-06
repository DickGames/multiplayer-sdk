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
    function attach(ws, { open, message, close }) {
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
      ws.onclose = event => {
        if (close) invoke(close, event)
        fail()
      }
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

// One optional action per movement packet. Sequence numbers are scoped to
// a sender's visit. A repeated snapshot must not restart a visual effect.
export function signalChannel() {
  let pending
  const seen = new Map()
  return {
    queue(code, target = 0, invite) {
      if ((pending && !(code === 'release' && invite !== undefined)) || typeof code !== 'string' || !code || !Number.isSafeInteger(target) || target < 0) return false
      if (invite !== undefined && (!Number.isSafeInteger(invite) || invite < 1 || !target)) return false
      pending = invite === undefined ? {code, target} : {code, target, invite}
      return true
    },
    packet(pose) {
      if (!pending) return pose
      const action = pending
      pending = undefined
      return {pose, ...action}
    },
    receive(id, signal) {
      if (!Array.isArray(signal) || !Number.isSafeInteger(signal[0]) || signal[0] <= (seen.get(id) ?? 0)) return false
      seen.set(id, signal[0])
      return true
    },
    remove(id) {
      seen.delete(id)
      if (pending?.target === id) pending = undefined
    },
    reset() { pending = undefined; seen.clear() }
  }
}

// One decoder per reliable socket. Returned rows and nested values are read-only.
// A malformed patch invalidates the baseline until another full roster arrives.
export function rowStream() {
  let revision, rows
  const uint=n=>Number.isInteger(n)&&n>=0&&n<=0xffffffff
  function reset(){revision=rows=undefined}
  function invalid(){reset();throw Error('Invalid row stream or missing baseline')}
  return {reset,read(packet){
    if(!packet||!uint(packet.rev))invalid()
    if(Array.isArray(packet.rows)&&packet.patch===undefined){
      const ids=new Set()
      for(const row of packet.rows){
        if(!Array.isArray(row)||!uint(row[0])||ids.has(row[0]))invalid()
        ids.add(row[0])
      }
      rows=packet.rows
    }else{
      if(!rows||packet.rows!==undefined||!Array.isArray(packet.patch)||packet.rev!==revision+1)invalid()
      const next=rows.slice()
      let previous=-1
      for(const patch of packet.patch){
        if(!Array.isArray(patch)||patch.length<3||patch.length%2!==1)invalid()
        const slot=patch[0]
        if(!uint(slot)||slot<=previous||slot>=rows.length)invalid()
        previous=slot
        const row=next[slot]=rows[slot].slice()
        let column=0
        for(let i=1;i<patch.length;i+=2){
          const key=patch[i], index=Math.abs(key)
          if(!Number.isInteger(key)||!uint(index)||index<=column||index>=row.length)invalid()
          column=index
          if(key<0){
            const change=patch[i+1],base=row[column]
            if(!Array.isArray(base)||!Array.isArray(change)||change.length!==2||!uint(change[0])||change[0]>=base.length)invalid()
            row[column]=base.slice()
            row[column][change[0]]=change[1]
          }else row[column]=patch[i+1]
        }
      }
      rows=next
    }
    revision=packet.rev
    return rows
  }}
}

/** One independent outbound clock per negotiated socket. Sample only when
 * writable so reading an edge-triggered action cannot discard it under load.
 * A null idleKey forces delivery even if two actions encode identically. */
export function startSnapshotSender(socket, sample, {signal, period=100, heartbeat=1000, highWater=16384}={}) {
  if (![period,heartbeat,highWater].every(Number.isFinite)||period<=0||heartbeat<period||highWater<0)
    throw Error('Invalid snapshot clock')
  let timer, last=-Infinity, key, stopped=false
  function stop(){
    stopped=true
    clearInterval(timer)
    signal?.removeEventListener('abort',stop)
  }
  function send(){
    if(stopped||signal?.aborted||socket.readyState!==1)return stop()
    if(socket.bufferedAmount>highWater)return
    try{
      const next=sample(),now=performance.now()
      if(next.idleKey!=null&&next.idleKey===key&&now-last<heartbeat)return
      socket.send(next.data)
      last=now
      key=next.idleKey
    }catch{
      stop()
      socket.close()
    }
  }
  signal?.addEventListener('abort',stop,{once:true})
  timer=setInterval(send,period)
  send()
  return stop
}

/** Local presentation budget only. Stable ties and a distance margin prevent
 * nearby actors swapping slots every frame. Priority IDs precede distance. */
export function nearbySelection(limit,margin=1){
  if(!Number.isSafeInteger(limit)||limit<1||!Number.isFinite(margin)||margin<0)throw Error('Invalid presentation budget')
  let previous=new Set()
  return (rows,priority=[])=>{
    const rank=new Map(priority.map((id,i)=>[id,i]))
    const ordered=rows.map(([id,distance])=>({id,rank:rank.get(id)??priority.length,
      distance:distance-(previous.has(id)?margin:0)}))
    ordered.sort((a,b)=>a.rank-b.rank||a.distance-b.distance||a.id-b.id)
    previous=new Set(ordered.slice(0,limit).map(x=>x.id))
    return new Set(previous)
  }
}
