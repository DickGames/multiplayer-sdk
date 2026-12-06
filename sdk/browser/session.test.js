import test from 'node:test'
import assert from 'node:assert/strict'
import { socketSession, peerRoster } from './session.js'

test('replacing a socket fences delayed messages, admission and close', () => {
  const attempts = [], messages = []
  const session = socketSession({
    start(attempt) {
      attempts.push(attempt)
      attempt.attach({ readyState: 1, close() { this.readyState = 3 } }, {
        open: attempt.ready, message: event => messages.push(event.data)
      })
    }
  })
  session.connect()
  const first = session.socket
  const late = first.onmessage, close = first.onclose
  session.connect()
  late({ data: 'old' })
  close()
  attempts[0].stop()
  session.socket.onmessage({ data: 'new' })
  assert.equal(first.readyState, 3)
  assert.ok(attempts[0].signal.aborted)
  assert.deepEqual(messages, ['new'])
  session.stop()
  assert.equal(session.socket, undefined)
})

test('retry cancels on stop and resets after admission', t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const attempts = []
  const session = socketSession({
    initialDelay: 5, maxDelay: 20, handshakeTimeout: 10,
    start(attempt) {
      attempts.push(attempt)
      attempt.attach({ readyState: 0, close() {} }, { open() {}, message() {} })
    }
  })
  session.connect()
  t.mock.timers.tick(10)
  t.mock.timers.tick(5)
  assert.equal(attempts.length, 2)
  attempts[1].ready()
  session.socket.onclose()
  t.mock.timers.tick(5)
  assert.equal(attempts.length, 3)
  session.socket.onclose()
  session.stop()
  t.mock.timers.tick(100)
  assert.equal(attempts.length, 3)
})

test('roster follows identities, blends shortest yaw and snaps teleports', () => {
  const removed = []
  const peers = peerRoster({
    create: ([id]) => ({ id }), update: (peer, row) => { peer.name = row[2] },
    remove: peer => removed.push(peer.id), smoothing: Math.log(2), snapDistance: 4
  })
  peers.sync([[1,[0,0,0,3],'one'], [2,[0,0,0,0],'two']])
  peers.sync([[2,[50,0,0,0],'two'], [1,[2,0,0,-3],'renamed']])
  const poses = new Map()
  peers.sample(1, (id, pose, peer) => poses.set(id, {pose, peer}))
  assert.equal(poses.get(2).pose[0], 50)
  assert.equal(poses.get(1).pose[0], 1)
  assert.equal(poses.get(1).peer.name, 'renamed')
  assert.ok(Math.abs(poses.get(1).pose[3] - Math.PI) < 1e-6)
  peers.sync([[1,[2,0,0,-3],'renamed']])
  peers.move(2, [8,0,0,0])
  peers.move(1, [10,0,0,0])
  assert.equal(peers.size, 1)
  peers.sample(1, (id, pose) => assert.equal(pose[0], 10))
  assert.deepEqual(removed, [2])
})

test('terminal close can stop the attempt before automatic retry', () => {
  let failures = 0
  const session = socketSession({
    start({attach,stop}) {
      attach({readyState:1,close(){}}, {
        open(){}, message(){}, close(event){if(event.code===4001)stop()}
      })
    },
    disconnected(){failures++}
  })
  session.connect()
  session.socket.onclose({code:4001})
  assert.equal(failures,0)
  assert.equal(session.socket,undefined)
  session.connect()
  session.socket.onclose({code:1006})
  assert.equal(failures,1)
  session.stop()
})

test('independent sender survives delayed replies, skips idle and preserves pending edges under pressure',async()=>{
 const {startSnapshotSender,nearbySelection}=await import('./session.js')
 const sent=[],abort=new AbortController()
 let reads=0,edge=false
 const socket={readyState:1,bufferedAmount:20000,send:data=>sent.push(data)}
 const wait=()=>new Promise(r=>setTimeout(r,24))
 startSnapshotSender(socket,()=>{reads++;return {data:edge?'edge':'pose',idleKey:edge?null:'idle'}},{period:5,signal:abort.signal})
 await wait()
 assert.equal(reads,0)
 socket.bufferedAmount=0
 await wait()
 assert.deepEqual(sent,['pose'])
 edge=true
 await wait()
 abort.abort()
 const n=sent.length
 assert.ok(n>2)
 await wait()
 assert.equal(sent.length,n)
 const pick=nearbySelection(2,1)
 assert.deepEqual([...pick([[3,3],[2,2],[1,1]])],[1,2])
 assert.deepEqual([...pick([[3,1.5],[2,2],[1,1]])],[1,2])
 assert.deepEqual([...pick([[3,20],[2,2],[1,1]],[3])],[3,1])
})
