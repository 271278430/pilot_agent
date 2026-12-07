/** Bounded, in-memory timings; never store messages, IDs, model names or paths. */
import {performance} from 'node:perf_hooks'

export const STAGES = Object.freeze(['read_queue', 'read_execution', 'intent_classification', 'model_first_text', 'model_stream'])
const OUTCOMES = new Set(['ok', 'error', 'cancelled', 'timeout', 'interrupted'])

export class RuntimeDiagnostics {
  constructor({capacity=200, now=()=>performance.now()}={}) {
    if(!Number.isInteger(capacity)||capacity<1||capacity>10000)throw new Error('Invalid diagnostics capacity')
    this.capacity=capacity
    this.now=now
    this.started=now()
    this.stages=Object.fromEntries(STAGES.map(stage=>[stage,{samples:[],counts:{ok:0,error:0,cancelled:0,timeout:0,interrupted:0}}]))
  }
  record(stage,started,outcome='ok') {
    if(!this.stages[stage]||!OUTCOMES.has(outcome)||!Number.isFinite(started))return
    const elapsed=this.now()-started
    if(!Number.isFinite(elapsed)||elapsed<0)return
    const item=this.stages[stage]
    item.counts[outcome]++
    // Durations from failures are counted as outcomes but excluded from the
    // successful latency distribution so they cannot masquerade as successes.
    if(outcome==='ok') {
      if(item.samples.length===this.capacity)item.samples.shift()
      item.samples.push(elapsed)
    }
  }
  snapshot() {
    const result={}
    for(const stage of STAGES) {
      const {samples,counts}=this.stages[stage],sorted=[...samples].sort((a,b)=>a-b)
      const rounded=value=>Math.round(value*10)/10
      const mid=Math.floor(sorted.length/2)
      const median=sorted.length%2?sorted[mid]:(sorted[mid-1]+sorted[mid])/2
      const quantile=q=>rounded(sorted[Math.ceil(q*sorted.length)-1])
      result[stage]={samples:sorted.length,counts:{...counts},
        last_ms:samples.length?rounded(samples.at(-1)):null,
        p50_ms:sorted.length?rounded(median):null,p95_ms:sorted.length>=20?quantile(.95):null}
    }
    return {uptime_seconds:Math.max(0,Math.floor((this.now()-this.started)/1000)),window_size:this.capacity,stages:result}
  }
}
