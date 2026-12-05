import test from 'node:test'
import assert from 'node:assert/strict'
import {signalChannel} from './session.js'
test('signals are sent once and replayed snapshots do not restart them',()=>{
 const s=signalChannel(),pose=[1,2,3,4]
 assert.ok(s.queue('a',2))
 assert.ok(!s.queue('b'))
 assert.deepEqual(s.packet(pose),{pose,code:'a',target:2})
 assert.equal(s.packet(pose),pose)
 assert.ok(s.receive(2,[2,'a',0]))
 assert.ok(!s.receive(2,[2,'a',0]))
 assert.ok(!s.receive(2,[1,'a',0]))
 assert.ok(s.receive(3,[1,'a',0]))
 s.queue('b',2);s.remove(2)
 assert.equal(s.packet(pose),pose)
 s.reset();assert.ok(s.receive(3,[1,'a',0]))
})
