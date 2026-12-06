import test from 'node:test'
import assert from 'node:assert/strict'
import {rowStream} from './session.js'
test('row stream clears revoked values, preserves previous snapshots and fences gaps',()=>{
 const stream=rowStream(),rows=[[7,[1,2],'private-to-recipient'],[8]]
 stream.read({rev:1,rows})
 stream.read({rev:2,patch:[]})
 assert.deepEqual(stream.read({rev:3,patch:[[0,1,[2,3],2,null]]}),[[7,[2,3],null],[8]])
 assert.equal(rows[0][2],'private-to-recipient')
 assert.throws(()=>stream.read({rev:5,patch:[]}))
 assert.throws(()=>stream.read({rev:4,patch:[]}))
 assert.deepEqual(stream.read({rev:6,rows:[]}),[])
 stream.reset()
 assert.throws(()=>stream.read({rev:7,patch:[]}))
})
test('reject ambiguous rows, identity mutations and invalid indices atomically',()=>{
 const s=rowStream()
 assert.throws(()=>s.read({rev:1,rows:[[7],[7]]}))
 for(const patch of [[[0,0,4]],[[0,2,4]],[[1,1,4]],[[0,1]],[[0,1,4],[0,1,5]]]){
  const rows=s.read({rev:1,rows:[[7,null]]})
  assert.throws(()=>s.read({rev:2,patch}))
  assert.deepEqual(rows,[[7,null]])
 }
})
test('component changes preserve baselines and cannot resize arrays or bypass column ordering',()=>{
 const s=rowStream(),rows=[[5,[1,2,3,4],true]]
 s.read({rev:1,rows})
 assert.deepEqual(s.read({rev:2,patch:[[0,-1,[3,9],2,false]]}),[[5,[1,2,3,9],false]])
 assert.equal(rows[0][1][3],4)
 for(const patch of [[0,-1,[4,0]],[0,-2,[0,1]],[0,-1,[1,2],1,null],[0,-1,[1]]]){
   s.read({rev:1,rows})
   assert.throws(()=>s.read({rev:2,patch:[patch]}))
 }
})
