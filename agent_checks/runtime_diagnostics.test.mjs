import test from 'node:test'
import assert from 'node:assert/strict'
import {RuntimeDiagnostics, STAGES} from '../harness/runtime/plugins/workspace/diagnostics.mjs'

test('diagnostics keep bounded successful samples and separate failures',()=>{
  let now=0
  const meter=new RuntimeDiagnostics({capacity:20,now:()=>now})
  for(let duration=1;duration<=21;duration++){const started=now;now+=duration;meter.record('read_queue',started)}
  const started=now;now+=100;meter.record('read_queue',started,'timeout')
  meter.record('not_a_stage',0)
  const result=meter.snapshot(),read=result.stages.read_queue
  assert.equal(read.samples,20)
  assert.equal(read.counts.ok,21)
  assert.equal(read.counts.timeout,1)
  assert.equal(read.p50_ms,11.5)
  assert.equal(read.p95_ms,20)
  assert.equal(read.last_ms,21)
  assert.deepEqual(Object.keys(result.stages),STAGES)
  assert.doesNotMatch(JSON.stringify(result),/session|prompt|message|token|model_name|path/i)
})

test('small samples do not claim a p95 and invalid outcomes are ignored',()=>{
  let now=0
  const meter=new RuntimeDiagnostics({capacity:200,now:()=>now})
  now=10;meter.record('model_stream',0)
  meter.record('model_stream',0,'made-up')
  assert.equal(meter.snapshot().stages.model_stream.p50_ms,10)
  assert.equal(meter.snapshot().stages.model_stream.p95_ms,null)
  assert.equal(meter.snapshot().stages.model_stream.counts.ok,1)
  now=30;meter.record('model_stream',10)
  assert.equal(meter.snapshot().stages.model_stream.p50_ms,15)
  assert.equal(meter.snapshot().stages.model_stream.last_ms,20)
})
