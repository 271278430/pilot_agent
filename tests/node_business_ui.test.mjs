import assert from 'node:assert/strict'
import {resolveObjectURL} from 'node:buffer'
import {readFileSync} from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'

const nodes=t=>Array.isArray(t)?t.flatMap(nodes):!t||typeof t!=='object'?[]:[t,...t.children.flatMap(nodes)]
const text=t=>Array.isArray(t)?t.map(text).join(' '):typeof t==='string'?t:t&&typeof t==='object'?t.children.map(text).join(' '):''
const settle=async()=>{for(let i=0;i<30;i++)await Promise.resolve()}
const english=JSON.parse(readFileSync(new URL('../harness/runtime/plugins/brand/en.json',import.meta.url),'utf8'))
function fixture(handler,component,props={},language,timing={}){
 const values=[],effects=[],cleanups=[],calls=[],downloads=[],timers=new Set(),storage=new Map();let cursor=0,plugin,components,subscriptions=0,previousSubscriptions
 const React={createElement:(type,props,...children)=>({type,props:props??{},children}),useState:initial=>{const i=cursor++;if(!(i in values))values[i]=initial;return [values[i],v=>{values[i]=typeof v==='function'?v(values[i]):v}]},useRef:initial=>{const i=cursor++;return values[i]??={current:initial}},useEffect:(fn,deps)=>{const i=cursor++;if(!values[i]||deps.some((v,j)=>v!==values[i][j])){values[i]=deps;effects.push(()=>{cleanups[i]?.();cleanups[i]=fn()})}},useSyncExternalStore:(_subscribe,read)=>{subscriptions++;return read()}}
const code=readFileSync(new URL('../harness/runtime/plugins/infra-domain/client.js',import.meta.url),'utf8').replace('function BuildWorkbench(', 'window.capture({ServiceExit:({row,evidence,busy})=>serviceExitView(row,evidence,busy),OnlineServiceComparison,DistributedStandbyEnrollment,PairDraftAdoption,OnlineRequest,OrdinaryCandidatePicker,DistributedOnlineOperations,ServiceControlPanel,ServingObservation,ExpertRouting,PcpMeasurement,RankActivity,WorkloadEfficiency,comparisonDetails,SoftwareRecipeForm,ServiceProfileEvidence,DockerControl,AssetWorkbench,NetworkWorkbench,DistributedWorkbench,DistributedPreparation,DistributedLiveProbe,PDSiteCheck,PDRecommendation,SavedLayoutDecisions,PairRetestPreview,ProfileResults,BuildWorkbench,Resources,CalibrationTask,Body});function BuildWorkbench(')
 vm.runInNewContext(code,{window:{__pilotEnglish:english,__ModuleLoader__:{load:p=>{plugin=p}},capture:v=>{components=v}},localStorage:{getItem:k=>storage.get(k)??null,setItem:(k,v)=>storage.set(k,v),removeItem:k=>storage.delete(k)},document:{addEventListener(){},removeEventListener(){},createElement:()=>({remove(){},click(){downloads.push({filename:this.download,href:this.href,blob:resolveObjectURL(this.href)})}}),head:{append(){}}},crypto:globalThis.crypto,setInterval:fn=>{timers.add(fn);return fn},clearInterval:fn=>timers.delete(fn),setTimeout:fn=>fn(),clearTimeout(){},atob:globalThis.atob,structuredClone,Uint8Array,Date,Blob,URL,...timing})
 plugin.factory(()=>React).apply({locale:language?{getSnapshot:()=>({active:language}),subscribe:()=>()=>{}}:undefined,effect:fn=>fn(),slots:{inject:(_s,fn)=>fn(),register(){}},sidebarRightTabs:{register(){}},uiConversation:{events:{register(){}}},connection:{rpc:{call:async(_p,op,payload)=>{calls.push({op,payload});return handler(op,payload)}}}})
 return {calls,downloads,tick:()=>{for(const fn of timers)fn()},render:()=>{
  cursor=0;subscriptions=0
  const tree=components[component](props)
  if(previousSubscriptions!==undefined)assert.equal(subscriptions,previousSubscriptions,'React subscription hook count changed')
  previousSubscriptions=subscriptions
  for(const fn of effects.splice(0))fn()
  return tree
 }}
}
const server={id:'node-a',label:'Node A',enabled:true,revision:1}

test('adopting the first task keeps its verified view and leaving Tasks suspends task polling',async()=>{
 const view={task:{id:'accepted',plan:{title:'Test service',kind:'deploy_verify'},state:{status:'paused',session_id:'root'}}}
 const catalog={assets:{ready:true},tasks:[view]}
 const ui=fixture(op=>({ok:true,value:op==='catalog'?catalog:view}),'Body',{},'zh')
 ui.render();await settle()
 ui.render();await settle()
 assert.ok(nodes(ui.render()).some(node=>node.props.view===view))
 assert.deepEqual(ui.calls.map(call=>call.op),['catalog','view'])
 nodes(ui.render()).find(node=>node.type==='button'&&text(node)==='模型与镜像').props.onClick()
 ui.render();ui.tick();await settle()
 assert.deepEqual(ui.calls.map(call=>call.op),['catalog','view'])
 nodes(ui.render()).find(node=>node.type==='button'&&text(node)==='任务').props.onClick()
 ui.render();ui.tick();await settle()
 assert.deepEqual(ui.calls.map(call=>call.op),['catalog','view','catalog','view'])
})

test('a slow resource catalog survives background polls and an explicit session change wins',async()=>{
 const catalog={servers:[],assets:{models:[],images:[]},proposals:[],audit:[]}
 const pending=[],props={sessionId:'first'}
 const ui=fixture(()=>new Promise(resolve=>pending.push(resolve)),'Resources',props,'zh')
 ui.render()
 ui.tick();ui.tick()
 assert.deepEqual(ui.calls.map(call=>call.payload.session_id),['first'])
 props.sessionId='second'
 ui.render();ui.tick()
 assert.deepEqual(ui.calls.map(call=>call.payload.session_id),['first','second'])
 pending[1]({ok:true,value:catalog})
 await settle()
 assert.ok(text(ui.render()).includes('服务器资源与权限'))
 pending[0]({ok:false,error:{message:'stale failure'}})
 await settle()
 assert.ok(!text(ui.render()).includes('stale failure'))
 ui.tick()
 assert.deepEqual(ui.calls.map(call=>call.payload.session_id),['first','second','second'])
})
test('asset download progress separates arriving bytes from verified files and handles legacy workers',async()=>{
 for(const language of ['zh','en']){
  const asset={kind:'model',asset_id:'model-a',label:'Fixed model',server_id:server.id,revision:1,status:'preparing',source:{kind:'huggingface',location:'sample/model'},operation_id:'transfer'}
  const operation={id:'transfer',asset_id:asset.asset_id,status:'running',node:{progress:{received_bytes:900,downloaded_bytes:400,expected_bytes:999}}}
  const catalog={assets:[asset],operations:[operation],stacks:[]},ui=fixture(op=>({ok:true,value:op==='asset-catalog'?catalog:{servers:[server]}}),'AssetWorkbench',{},language)
  ui.render();await settle()
  const areas=()=>{const tree=nodes(ui.render());return [tree.find(n=>n.type==='section'&&n.props.key===asset.asset_id),tree.find(n=>n.type==='details'&&n.props.key===operation.id).children[0]].map(text)}
  const received=language==='zh'?'已接收（含当前文件）':'Received (including the current file)',verified=language==='zh'?'已核验完整文件':'Verified complete files'
  const total=language==='zh'?'本次需下载':'Total to download',legacy=language==='zh'?'执行器未上报传输中的字节数':'The worker did not report bytes in transit'
  for(const content of areas())for(const match of [received+' 900 B',verified+' 400 B',total+' 999 B'])assert.ok(content.includes(match))
  operation.node.progress.received_bytes=960
  for(const content of areas()){assert.ok(content.includes(received+' 960 B'));assert.ok(content.includes(verified+' 400 B'))}
  delete operation.node.progress.received_bytes
  for(const content of areas()){assert.ok(content.includes(verified+' 400 B'));assert.ok(content.includes(legacy));assert.ok(!content.includes(received))}
  operation.node.progress={received_bytes:0,downloaded_bytes:true,expected_bytes:2**53}
  for(const content of areas()){assert.ok(content.includes(received+' 0 B'));assert.ok(!content.includes(verified));assert.ok(!content.includes(total))}
  const raw=nodes(ui.render()).find(n=>n.type==='pre')
  assert.doesNotMatch(text(raw),/downloaded_bytes|expected_bytes/)
  operation.node.progress={scanned_bytes:9,expected_bytes:10}
  for(const content of areas())for(const match of [received,verified,total,legacy])assert.ok(!content.includes(match))
  asset.status=operation.status='failed';delete asset.operation_id;operation.revision=1
  operation.node.source_retry={http_status:429,not_before_epoch:1767225600}
  const retry=language==='zh'?'源站建议的最早重试时间':'Earliest retry advised by source'
  assert.ok(areas()[0].includes(retry)&&areas()[0].includes('HTTP 429'))
  delete operation.node.source_retry.not_before_epoch
  assert.ok(areas()[0].includes(language==='zh'?'源站未提供重试时间':'The source supplied no usable retry time'))
  asset.revision=2
  assert.ok(!areas()[0].includes('HTTP 429'))
 }
})
function onlineServicePair(includeRay=false){
 const sides=Array.isArray(includeRay)?includeRay:includeRay?['single','pd','ray']:['single','pd']
 const pair=sides.map((side,i)=>({service_id:side+'-service',revision:i+1,lifecycle:'active',model_digest:'a'.repeat(64),
   input_protocol:'openai_chat_messages_v1',policy:{max_input_bytes:12,max_output_tokens:16},members:[{role:'baseline',phase:'ready',
   task_id:String(i+1).repeat(32),max_output_tokens:8,...(side==='single'?{}:{backend:side==='ray'?'vllm_ray_cuda_v1':'pd_site_v1',deadline:Date.now()/1000+60})}]}))
 const services=Object.fromEntries(sides.map((side,i)=>[side,{service_id:pair[i].service_id,revision:i+1,task_id:pair[i].members[0].task_id,
   acceptance_sha256:String(i+1).repeat(64),launch_id:String(i+3).repeat(32),test_id:String(i+5).repeat(32)}]))
 function result(id,count,target,rounds){
   const order=[...sides,...Array.from({length:rounds??2},(_,i)=>i%2?[...sides].reverse():sides).flat()]
   const rows=order.map((side,step)=>({side,step,phase:step<sides.length?'warmup':'measured',
     ...(includeRay?{first_content_ms:step<count?3:null}:{}),
     service_id:services[side].service_id,request_id:'cmp-'+id+'-'+step,status:step<count?'succeeded':'pending',
     elapsed_ms:step<count?10:null,quality_passed:step<count?true:null,prompt_tokens:step<count?4:null,completion_tokens:step<count?2:null,reason:null}))
   if(target!==undefined)for(const r of rows){
     r.first_content_ms=null
     if(r.step>=count)continue
     r.elapsed_ms=r.phase==='warmup'?400:r.step<2*sides.length?10:30
     r.first_content_ms=r.phase==='warmup'?1:r.side==='pd'?8:r.side==='ray'||r.step<2*sides.length?3:8
   }
   if(rounds!==undefined)for(const r of rows){
     r.elapsed_ms=r.step>=count?null:r.phase==='warmup'?999:10*Math.floor(r.step/sides.length)+sides.indexOf(r.side)*3
     r.first_content_ms=r.step>=count?null:2
   }
   const complete=count===rows.length,first=includeRay||target!==undefined||rounds!==undefined
   const stats=side=>{
     const timed=rows.filter(r=>r.side===side&&r.phase==='measured'&&r.status==='succeeded'),n=timed.length
     const elapsed=timed.reduce((sum,r)=>sum+r.elapsed_ms,0),met=timed.filter(r=>r.first_content_ms<=target).length
     const p95=complete&&rounds!==undefined?10*Math.ceil(.95*rounds)+sides.indexOf(side)*3:null
     return {attempted:n,successful:n,elapsed_ms_mean:complete?elapsed/n:null,
       ...(rounds!==undefined?{timed_evidence:{planned:rounds,quality_matched:n,quality_checked:n,latency_samples:n,
         host_e2e_p95_ms:p95,delta_vs_single_ms:sides.includes('single')&&complete?sides.indexOf(side)*3:null,
         ...(sides.includes('single')?{}:{delta_vs_pd_ms:complete?sides.indexOf(side)*3:null})}}:{}),
       ...(first?{first_content_ms_mean:complete?timed.reduce((sum,r)=>sum+r.first_content_ms,0)/n:null}:{}),
       ...(target!==undefined?{first_content_goodput:complete?{target_ms:target,met,measured:n,active_seconds:elapsed/1000,requests_per_second:met/(elapsed/1000)}:null}:{})}
   }
   return {comparison_id:id,status:count===rows.length?'measured':'ready',reason:null,next_step:count===rows.length?null:count,timing_scope:'host_serving_call_e2e',
     ...(first?{first_content_scope:'host_first_nonempty_progress'}:{}),
     traffic_scope:'pilot_managed_services_during_calls',model_manifest_sha256:'a'.repeat(64),workload:{prompt_sha256:'b'.repeat(64),expected_sha256:'c'.repeat(64),max_tokens:4,timeout_seconds:10,
       ...(target!==undefined?{first_content_slo_ms:target}:{}),...(rounds!==undefined?{timed_calls_per_service:rounds}:{})},services,rows,
     summary:Object.fromEntries(sides.map(s=>[s,stats(s)])),other_requests:Object.fromEntries(sides.map(s=>[s,0]))}
 }
 return {pair,result}
}
test('any two available topologies can be compared, reopened and checked against their own baseline',async()=>{
 for(const sides of [['single','ray'],['pd','ray']])for(const lang of ['zh','en']){
   const {pair,result}=onlineServicePair(sides),tr=k=>lang==='zh'?k:english[k]
   const labels={single:'普通单机服务',pd:'PD 服务',ray:'Ray 服务'},id='d'.repeat(32),baseline=sides[0],relative='delta_vs_'+baseline+'_ms'
   const args=Object.fromEntries(sides.flatMap((side,i)=>[[side+'_service_id',pair[i].service_id],[side+'_revision',pair[i].revision]]))
   const other={...pair[0],service_id:'foreign-model',model_digest:'f'.repeat(64)}
   let corrupt=null,saved=2
   const ui=fixture((op,p)=>{
     if(op==='serving-list')return {ok:true,value:{services:[...pair,other]}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[{comparison_id:id,...args,status:'ready'}]}}
     const n=op==='serving-compare-get'?(p.comparison_id===id?saved:8):op==='serving-compare'?0:p.step+1
     if(op==='serving-compare-step'&&p.comparison_id===id)saved=n
     const row=structuredClone(result(p.comparison_id,n,undefined,3));corrupt?.(row)
     return {ok:true,value:row}
   },'OnlineServiceComparison',{},lang)
   const tree=()=>nodes(ui.render()),field=k=>tree().find(n=>n.type==='label'&&n.children[0]===tr(k))?.children[1]
   const change=(k,value)=>field(k).props.onChange({target:{value}}),button=label=>tree().find(n=>n.type==='button'&&text(n)===label)
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   assert.ok(text(field('最近的对照记录')).includes(pair.map(s=>s.service_id).join(' / ')))
   assert.equal(field(labels[baseline==='single'?'pd':'single']),undefined)
   change(labels.ray,'ray-service');assert.ok(!text(field(labels[baseline])).includes('foreign-model'))
   change(labels[baseline],baseline+'-service');change('对照输入','test');change('参考输出（须完全一致）','ok');change('本次请求输出 token 上限','4')
   change('每个服务计时请求数','3');await button(tr('运行 {count} 次对照请求').replace('{count}','8')).props.onClick()
   const issued=ui.calls.find(c=>c.op==='serving-compare').payload
   assert.deepEqual(Object.fromEntries(Object.entries(issued).filter(([k])=>k.endsWith('_service_id')||k.endsWith('_revision'))),args)
   assert.ok(text(ui.render()).includes(tr(baseline==='pd'?'相对 PD 的 P95 差值':'相对单机 P95 差值')+' +3.0 ms'))
   await field('最近的对照记录').props.onChange({target:{value:id}});await settle()
   await button(tr('继续剩余对照请求')).props.onClick()
   assert.deepEqual(ui.calls.filter(c=>c.op==='serving-compare-step'&&c.payload.comparison_id===id).map(c=>c.payload.step),[2,3,4,5,6,7])
   for(const bad of [r=>{r.summary.ray.timed_evidence[relative]=1000},r=>{r.services.ray.revision++},
     r=>{r.services[baseline==='pd'?'single':'pd']={...r.services.ray}}]){
     corrupt=bad;await button(tr('读取当前对照回执')).props.onClick()
     assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
   }
   if(baseline==='pd'){
     corrupt=r=>{r.summary.ray.timed_evidence.delta_vs_single_ms=3};await button(tr('读取当前对照回执')).props.onClick()
     assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
   }
 }
})
test('an unavailable selected topology cannot silently reduce a three-service workload',async()=>{
 const {pair}=onlineServicePair(true)
 const ui=fixture(op=>({ok:true,value:op==='serving-list'?{services:pair}:{comparisons:[]}}),'OnlineServiceComparison',{},'zh')
 const tree=()=>nodes(ui.render()),field=k=>tree().find(n=>n.type==='label'&&n.children[0]===k)?.children[1]
 const change=(k,v)=>field(k).props.onChange({target:{value:v}}),button=k=>tree().find(n=>n.type==='button'&&text(n)===k)
 ui.render().props.onToggle({currentTarget:{open:true}});await settle()
 change('PD 服务','pd-service');change('Ray 服务','ray-service');change('普通单机服务','single-service')
 change('对照输入','test');change('参考输出（须完全一致）','ok')
 assert.equal(button('运行九次对照请求').props.disabled,false)
 pair[1].members[0].deadline=1;await button('刷新服务与对照记录').props.onClick()
 assert.equal(button('运行九次对照请求').props.disabled,true)
 await button('运行九次对照请求').props.onClick()
 assert.ok(!ui.calls.some(c=>c.op==='serving-compare'))
 change('PD 服务','');assert.equal(button('运行六次对照请求').props.disabled,false)
 pair[0].model_digest='f'.repeat(64);await button('刷新服务与对照记录').props.onClick()
 assert.ok(text(ui.render()).includes('至少需要两种拓扑使用同一模型'))
 assert.equal(button('运行六次对照请求'),undefined)
})
test('Owner compares two compatible ready services once and reads the archived E2E report without dispatch',async()=>{
 for(const language of ['zh','en']){
   const {pair,result}=onlineServicePair(),tr=label=>language==='zh'?label:english[label]
   const ray=structuredClone(pair[1]);ray.service_id='ray';ray.members[0].backend='vllm_ray_cuda_v1'
   const expired=structuredClone(pair[1]);expired.service_id='expired';expired.members[0].deadline=1
   const wrong=structuredClone(pair[1]);wrong.service_id='wrong';wrong.model_digest='d'.repeat(64)
   const multiple=structuredClone(pair[0]);multiple.service_id='multiple';multiple.members.push({...multiple.members[0],task_id:'3'.repeat(32)})
   pair[0].members.unshift({...pair[0].members[0],task_id:'4'.repeat(32),phase:'cold',role:'standby',max_output_tokens:1})
   const ui=fixture((op,p)=>{
     if(op==='serving-list')return {ok:true,value:{services:[...pair,ray,expired,wrong,multiple]}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
     return {ok:true,value:result(p.comparison_id,op==='serving-compare'?0:op==='serving-compare-get'?6:p.step+1)}
   },'OnlineServiceComparison',{},language)
   const tree=()=>nodes(ui.render()),field=label=>tree().find(n=>n.type==='label'&&n.children[0]===tr(label))?.children[1]
   const button=label=>tree().find(n=>n.type==='button'&&text(n)===tr(label)),change=(node,value)=>node.props.onChange({target:{value}})
   assert.equal(ui.calls.length,0);ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   change(field('普通单机服务'),'single-service')
   assert.deepEqual(nodes(field('PD 服务')).filter(n=>n.type==='option').map(n=>n.props.value),['','pd-service'])
   assert.deepEqual(nodes(field('普通单机服务')).filter(n=>n.type==='option').map(n=>n.props.value),['','single-service'])
   change(field('PD 服务'),'pd-service');change(field('对照输入'),'这是超过限额的');change(field('参考输出（须完全一致）'),'ok')
   assert.equal(button('运行六次对照请求').props.disabled,true)
   change(field('对照输入'),'test');change(field('本次请求输出 token 上限'),'9');assert.equal(button('运行六次对照请求').props.disabled,true)
   change(field('本次请求输出 token 上限'),'4')
   const start=button('运行六次对照请求');await Promise.all([start.props.onClick(),start.props.onClick()])
   const create=ui.calls.find(c=>c.op==='serving-compare').payload,id=create.comparison_id
   assert.match(id,/^[a-f0-9]{32}$/)
   assert.deepEqual({...create},{comparison_id:id,single_service_id:'single-service',single_revision:1,pd_service_id:'pd-service',pd_revision:2,
     prompt:'test',expected_output:'ok',max_tokens:4,timeout_seconds:10})
   assert.deepEqual(ui.calls.filter(c=>c.op==='serving-compare-step').map(c=>({...c.payload})),[0,1,2,3,4,5].map(step=>({comparison_id:id,step})))
   assert.ok(text(ui.render()).includes(tr('平均业务耗时')+' 10.0 ms'))
   assert.ok(!text(ui.render()).includes(tr('首段内容达标请求')))
   await button('读取当前对照回执').props.onClick()
   assert.equal(ui.calls.at(-1).op,'serving-compare-get');assert.equal(ui.calls.filter(c=>c.op==='serving-compare-step').length,6)
   assert.ok(text(ui.render()).includes(tr('对照已测量')))
 }
})
test('approved Ray chat joins nine calls and first-content timings are checked when reopened',async()=>{
 for(const language of ['zh','en']){
   const {pair,result}=onlineServicePair(true),tr=k=>language==='zh'?k:english[k]
   let changed=false
   const ui=fixture((op,p)=>{
     if(op==='serving-list')return {ok:true,value:{services:pair}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
     const row=result(p.comparison_id,op==='serving-compare'?0:op==='serving-compare-get'?9:p.step+1)
     if(changed)row.rows[8].first_content_ms=11
     return {ok:true,value:row}
   },'OnlineServiceComparison',{},language)
   const tree=()=>nodes(ui.render()),field=k=>tree().find(n=>n.type==='label'&&n.children[0]===tr(k))?.children[1]
   const button=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k)),change=(k,v)=>field(k).props.onChange({target:{value:v}})
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   change('普通单机服务','single-service');change('PD 服务','pd-service');change('Ray 服务','ray-service')
   change('对照输入','test');change('参考输出（须完全一致）','ok');change('本次请求输出 token 上限','4')
   await button('运行九次对照请求').props.onClick()
   assert.equal(ui.calls.find(c=>c.op==='serving-compare').payload.ray_revision,3)
   assert.deepEqual(ui.calls.filter(c=>c.op==='serving-compare-step').map(c=>c.payload.step),[0,1,2,3,4,5,6,7,8])
   assert.ok(text(ui.render()).includes(tr('首段内容平均等待')+' 3.0 ms'))
   changed=true;await button('读取当前对照回执').props.onClick()
   assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
   assert.equal(button('运行六次对照请求'),undefined)
 }
})
test('an optional first-content target measures each service against its own two serial calls in both languages',async()=>{
 for(const language of ['zh','en'])for(const ray of [false,true]){
   const {pair,result}=onlineServicePair(ray),steps=pair.length*3,tr=k=>language==='zh'?k:english[k]
   const goal='首段内容目标（毫秒，可留空）',start=ray?'运行九次对照请求':'运行六次对照请求'
   let target,corrupt
   const ui=fixture((op,args)=>{
     if(op==='serving-list')return {ok:true,value:{services:pair}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
     if(op==='serving-compare')target=args.first_content_slo_ms
     const row=result(args.comparison_id,op==='serving-compare'?0:op==='serving-compare-get'?steps:args.step+1,target)
     corrupt?.(row)
     return {ok:true,value:row}
   },'OnlineServiceComparison',{},language)
   const tree=()=>nodes(ui.render()),button=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k))
   const field=k=>tree().find(n=>n.type==='label'&&n.children[0]===tr(k)).children[1]
   const change=(k,value)=>field(k).props.onChange({target:{value}})
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   change('普通单机服务','single-service');change('PD 服务','pd-service');if(ray)change('Ray 服务','ray-service')
   change('对照输入','test');change('参考输出（须完全一致）','ok');change('本次请求输出 token 上限','4')
   change('单个请求时限（秒）','1');assert.equal(field(goal).props.max,1000)
   for(const value of ['1','1000','']){change(goal,value);assert.equal(button(start).props.disabled,false)}
   for(const value of ['0','1.5','1001']){
     change(goal,value);assert.equal(field(goal).props['aria-invalid'],true);assert.equal(button(start).props.disabled,true)
     await button(start).props.onClick()
   }
   assert.ok(!ui.calls.some(c=>c.op==='serving-compare'))
   change('单个请求时限（秒）','10');change(goal,'3');await button(start).props.onClick()
   assert.equal(target,3);assert.equal(ui.calls.filter(c=>c.op==='serving-compare-step').length,steps)
   const read=()=>button('读取当前对照回执').props.onClick()
   await read()
   assert.ok(text(ui.render()).includes(tr('首段内容目标')+' 3 ms'))
   assert.ok(text(ui.render()).includes(tr('每秒达标请求数按同一 Host 串行完成该服务计时请求的总耗时计算。')))
   for(const [label,met] of [['普通单机服务',1],['PD 服务',0],...(ray?[['Ray 服务',2]]:[])]){
     const line=text(tree().find(n=>n.type==='p'&&text(n).startsWith(tr(label)+' · ')))
     assert.ok(line.includes(tr('首段内容达标请求')+' '+met+' / 2'));assert.ok(line.includes(tr('每秒达标请求数')+' '+(25*met).toFixed(2)))
   }
   for(const damage of [r=>{r.workload.first_content_slo_ms=2},r=>{delete r.workload.first_content_slo_ms},r=>{delete r.first_content_scope},
     r=>{r.summary.single.first_content_goodput.target_ms=4},r=>{r.summary.single.first_content_goodput.met=2},
     r=>{r.summary.single.first_content_goodput.measured=3},r=>{r.summary.single.first_content_goodput.active_seconds=.4},
     r=>{r.summary.single.first_content_goodput.requests_per_second=100},r=>{delete r.summary.single.first_content_goodput},
     r=>{r.status='incomplete';r.reason='concurrent_traffic'}]){
     corrupt=damage;await read()
     assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')));assert.ok(!text(ui.render()).includes(tr('首段内容达标请求')))
   }
   corrupt=r=>{r.status='incomplete';r.reason='concurrent_traffic';for(const s of Object.values(r.summary))s.first_content_goodput=null}
   await read();assert.ok(text(ui.render()).includes(tr('计时窗口内还有其他业务请求')))
   assert.ok(!text(ui.render()).includes(tr('首段内容达标请求')));assert.equal(ui.calls.filter(c=>c.op==='serving-compare-step').length,steps)
 }
})

test('a previous online goodput forecast uses a new batch and rejects inconsistent errors in both languages',async()=>{
 for(const language of ['zh','en']){
   const {pair,result}=onlineServicePair(false),tr=k=>language==='zh'?k:english[k]
   const prior='a'.repeat(32),label='使用历史对照预测本轮达标请求率'
   const entry={comparison_id:prior,status:'measured',single_service_id:'single-service',pd_service_id:'pd-service',
     forecast_protocol:{single_revision:1,pd_revision:2,max_tokens:4,timeout_seconds:10,first_content_slo_ms:3}}
   let source,damage
   const ui=fixture((op,args)=>{
     if(op==='serving-list')return {ok:true,value:{services:pair}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[entry]}}
     if(op==='serving-compare')source=args.forecast_from
     const row=result(args.comparison_id,op==='serving-compare'?0:op==='serving-compare-get'?6:args.step+1,3)
     row.workload.forecast_from=source
     const measured=row.status==='measured'
     row.goodput_validation={state:measured?'measured':'awaiting_holdout',sides:{}}
     for(const side of ['single','pd']){
       const rate=side==='single'?20:0,actual=row.summary[side].first_content_goodput?.requests_per_second
       row.goodput_validation.sides[side]={predicted_rps:rate,...(measured?{actual_rps:actual,actual_minus_predicted_rps:actual-rate,
         change_from_prediction_pct:rate===0?null:100*(actual-rate)/rate}:{})}
     }
     if(damage)row.goodput_validation.sides.single.actual_minus_predicted_rps=9000
     return {ok:true,value:row}
   },'OnlineServiceComparison',{},language)
   const tree=()=>nodes(ui.render()),button=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k))
   const field=k=>tree().find(n=>n.type==='label'&&n.children[0]===tr(k))?.children[1]
   const change=(name,value)=>field(name).props.onChange({target:{value}})
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   change('普通单机服务','single-service');change('PD 服务','pd-service');change('对照输入','test')
   change('参考输出（须完全一致）','ok');change('本次请求输出 token 上限','4')
   assert.equal(field(label),undefined)
   change('首段内容目标（毫秒，可留空）','3');change(label,prior)
   await button('运行六次对照请求').props.onClick()
   assert.equal(source,prior);assert.ok(text(ui.render()).includes(tr('实测减预测（请求/秒）')+' 5 (25.0%)'))
   damage=true;await button('读取当前对照回执').props.onClick()
   assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
 }
})

test('dedicated lifecycle cost uses the reviewed exposure and the correct timed denominator in both languages',async()=>{
 for(const language of ['zh','en'])for(const priced of [false,true]){
   const {pair,result}=onlineServicePair(false),tr=k=>language==='zh'?k:english[k]
   const label='整项成本对照允许的预留与归还时间差（秒，可留空）'
   pair[0].members[0].machine_id='alpha'
   pair[0].members[0].gpu_ids=[7]
   pair[1].members[0].allocated_nodes=[{server_id:'beta',gpu_ids:[0]},{server_id:'alpha',gpu_ids:[5]}]
   const cards={single:['alpha:gpu:7'],pd:['alpha:gpu:5','beta:gpu:0']}
   let skew,pricing,retired=false,damage
   const ui=fixture((op,args)=>{
     if(op==='serving-list')return {ok:true,value:{services:pair}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
     if(op==='serving-compare'){skew=args.lifecycle_skew_seconds;pricing=args.gpu_pricing}
     const row=result(args.comparison_id,op==='serving-compare'?0:op==='serving-compare-get'?6:args.step+1)
     row.workload.lifecycle_skew_seconds=skew
     if(pricing)Object.assign(row.workload,{gpu_pricing:pricing,gpu_resources_by_side:structuredClone(cards)})
     const cost=row.lifecycle_allocation={scope:'dedicated_pilot_task_reservations',reason:row.status==='measured'?'retirement_unconfirmed':'fixed_load_unverified',sides:{}}
     if(retired){
       cost.reason=null
       for(const [side,stats] of Object.entries(row.summary)){
         const gpus=side==='single'?1:2
         stats.task_allocation={scope:'task_device_reservations',status:'settled',intervals:gpus,gpu_seconds:gpus*120,
           online_requests:{assigned:3,succeeded:3,unsuccessful:0,unresolved:0,quality_checked:3,quality_passed:3,gpu_seconds_per_success:gpus*40}}
         stats.timed_allocation={scope:'host_timed_calls',gpus,successful:2,window_seconds:.02,gpu_seconds:.02*gpus,gpu_seconds_per_success:.01*gpus}
         cost.sides[side]={reservation_windows:Array.from({length:gpus},()=>[100,220]),gpus,gpu_seconds:120*gpus,correct_timed_replies:2,gpu_seconds_per_correct_reply:60*gpus}
         if(pricing)cost.sides[side].estimated_charge={currency:'USD',resources_in_window_order:[...cards[side]],
           total:side==='single'?0:1,per_correct_reply:side==='single'?0:.5}
       }
     }
     damage?.(row)
     return {ok:true,value:row}
   },'OnlineServiceComparison',{},language)
   const tree=()=>nodes(ui.render()),button=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k))
   const change=(k,v)=>tree().find(n=>n.type==='label'&&n.children[0]===tr(k)).children[1].props.onChange({target:{value:v}})
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   change('普通单机服务','single-service');change('PD 服务','pd-service');change('对照输入','test')
   change('参考输出（须完全一致）','ok');change('本次请求输出 token 上限','4')
   change(label,'-1');assert.equal(button('运行六次对照请求').props.disabled,true)
   change(label,'60')
   if(priced){
     tree().find(n=>n.type==='label'&&n.children[0]===tr('按节点单价估算 GPU 费用')).children[1].props.onChange({target:{checked:true}})
     assert.equal(button('运行六次对照请求').props.disabled,true)
     change('计价币种','usd')
     for(const [id,rate] of [['alpha','0'],['beta','30']])
       tree().find(n=>n.type==='label'&&n.children[0]===tr('每卡每小时单价')+' · '+id).children[1].props.onChange({target:{value:rate}})
     assert.equal(button('运行六次对照请求').props.disabled,false)
   }
   await button('运行六次对照请求').props.onClick()
   assert.equal(skew,60);assert.ok(text(ui.render()).includes(tr('等待所有服务退役并确认回收')))
   const read=()=>button('读取当前对照回执').props.onClick()
   retired=true;await read();assert.ok(text(ui.render()).includes(tr('整项 GPU·秒 / 正确计时回复')+' · 120'))
   if(priced){
     assert.ok(text(ui.render()).includes(tr('预估 GPU 费用')+' · 1 USD'))
     assert.ok(text(ui.render()).includes(tr('每个正确计时回复')+' 0.5 USD'))
     const swapCharges=r=>{
       const sides=r.lifecycle_allocation.sides
       Object.assign(sides.single.estimated_charge,{resources_in_window_order:['beta:gpu:0'],total:1,per_correct_reply:.5})
       Object.assign(sides.pd.estimated_charge,{resources_in_window_order:['alpha:gpu:5','alpha:gpu:7'],total:0,per_correct_reply:0})
     }
     for(const change of [r=>{r.lifecycle_allocation.sides.pd.estimated_charge.total=2},r=>{r.lifecycle_allocation.sides.pd.estimated_charge.resources_in_window_order=['alpha:gpu:5','alpha:gpu:7']},
       swapCharges,r=>{swapCharges(r);r.workload.gpu_resources_by_side={single:['beta:gpu:0'],pd:['alpha:gpu:5','alpha:gpu:7']}},
       r=>{r.lifecycle_allocation.sides.single.estimated_charge.resources_in_window_order=['alpha:gpu:5']},
       r=>{r.workload.gpu_pricing={...pricing,currency:'CNY'}}]){
       damage=change;await read();assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
     }
   }
   for(const mutate of [r=>{r.lifecycle_allocation.sides.pd.gpu_seconds_per_correct_reply=80},r=>{r.lifecycle_allocation.sides.single.reservation_windows[0][0]=1},
     r=>{r.summary.single.task_allocation.online_requests.assigned=4},r=>{delete r.lifecycle_allocation.sides.pd},r=>{r.workload.lifecycle_skew_seconds=0}]){
     damage=mutate;await read();assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
   }
 }
})

test('the same 20 timed calls per service determine host P95 and quality in both languages',async()=>{
 for(const language of ['zh','en']){
   const {pair,result}=onlineServicePair(true),tr=k=>language==='zh'?k:english[k]
   let corrupt
   const ui=fixture((op,p)=>{
     if(op==='serving-list')return {ok:true,value:{services:pair}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
     const row=result(p.comparison_id,op==='serving-compare'?0:op==='serving-compare-get'?63:p.step+1,undefined,20)
     for(const [side,s] of Object.entries(row.summary)){
       const gpus=side==='single'?1:2,seconds=row.rows.filter(r=>r.side===side&&r.phase==='measured').reduce((sum,r)=>sum+r.elapsed_ms,0)/1000
       s.task_allocation={scope:'task_device_reservations',status:side==='single'?'settled':'open',intervals:gpus,
         gpu_seconds:side==='single'?600:null,online_requests:{assigned:52,succeeded:50,unsuccessful:2,unresolved:0,quality_checked:45,quality_passed:43,gpu_seconds_per_success:side==='single'?12:null}}
       s.timed_allocation=row.status==='measured'?{scope:'host_timed_calls',gpus,successful:20,window_seconds:seconds,
         gpu_seconds:seconds*gpus,gpu_seconds_per_success:seconds*gpus/20}:null
     }
     corrupt?.(row)
     return {ok:true,value:row}
   },'OnlineServiceComparison',{},language)
   const tree=()=>nodes(ui.render()),button=name=>tree().find(n=>n.type==='button'&&text(n)===name)
   const change=(key,value)=>tree().find(n=>n.type==='label'&&n.children[0]===tr(key)).children[1].props.onChange({target:{value}})
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   for(const [key,value] of [['普通单机服务','single-service'],['PD 服务','pd-service'],['Ray 服务','ray-service'],['对照输入','test'],['参考输出（须完全一致）','ok'],['本次请求输出 token 上限','4']])change(key,value)
   for(const value of ['1','21','2.5','']){
     change('每个服务计时请求数',value)
     assert.equal(button(tr('运行对照请求')).props.disabled,true)
     await button(tr('运行对照请求')).props.onClick()
   }
   assert.ok(!ui.calls.some(c=>c.op==='serving-compare'))
   change('每个服务计时请求数','20');await button(tr('运行 {count} 次对照请求').replace('{count}','63')).props.onClick()
   assert.equal(ui.calls.find(c=>c.op==='serving-compare').payload.timed_calls_per_service,20)
   assert.deepEqual(ui.calls.filter(c=>c.op==='serving-compare-step').map(c=>c.payload.step),Array.from({length:63},(_,i)=>i))
   const read=()=>button(tr('读取当前对照回执')).props.onClick()
   await read()
   for(const [side,label,latency,delta] of [['single','普通单机服务',190,0],['pd','PD 服务',193,3],['ray','Ray 服务',196,6]]){
     const line=text(tree().find(n=>n.type==='p'&&text(n).startsWith(tr(label)+' · ')))
     assert.ok(line.includes(tr('Host 完整回复 P95')+' '+latency.toFixed(1)+' ms'))
     assert.ok(line.includes(tr('答案匹配 / 已核对')+' 20 / 20'))
     assert.ok(line.includes(tr('已尝试 / 计划计时请求')+' 20 / 20'))
     if(delta)assert.ok(line.includes(tr('相对单机 P95 差值')+' +'+delta.toFixed(1)+' ms'))
     const group=text(tree().find(n=>n.type==='div'&&n.props.key===side))
     assert.ok(group.includes(tr('每个正确回复的计时 GPU·秒')))
     assert.ok(group.includes(tr('成功生成 / 已分配请求')+' · 50 / 52'))
     assert.ok(group.includes(side==='single'?tr('每个成功在线请求分摊的任务 GPU·秒')+' · 12':tr('GPU 预留尚未结算')))
   }
   for(const update of [r=>{r.summary.pd.timed_evidence.quality_checked=19},r=>{r.summary.pd.timed_evidence.quality_matched=19},
     r=>{r.summary.pd.timed_evidence.latency_samples=19},r=>{r.summary.pd.timed_evidence.host_e2e_p95_ms=203},
     r=>{r.summary.pd.timed_evidence.delta_vs_single_ms=2},r=>{r.summary.single.elapsed_ms_mean=200},r=>{r.summary.pd.first_content_ms_mean=12},
     r=>{r.summary.pd.timed_evidence.planned=21},r=>{r.workload.timed_calls_per_service=19},r=>{delete r.summary.ray.timed_evidence},
     r=>{r.summary.pd.timed_allocation.gpu_seconds_per_success=2},r=>{r.summary.single.timed_allocation.gpus=2},
     r=>{r.summary.ray.timed_allocation.scope='host_timed_batch'}]){
     corrupt=update;await read()
     assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
     assert.ok(!text(ui.render()).includes(tr('Host 完整回复 P95')))
   }
   assert.equal(ui.calls.filter(c=>c.op==='serving-compare-step').length,63)
 }
})

test('concurrent comparisons advance once per service and verify the real batch window in both languages',async()=>{
 for(const language of ['zh','en']){
   const {pair,result}=onlineServicePair(true),tr=k=>language==='zh'?k:english[k],sides=['single','pd','ray']
   let corrupt,sustainedMs
   function read(id,count){
     const out=result(id,0,5,4),order=[...sides,...sides.flatMap(side=>Array(4).fill(side))]
     out.workload.concurrency=2;out.next_step=count===15?null:count;out.status=count===15?'measured':'ready';out.load_comparable=count===15?true:null
     for(const [i,r] of out.rows.entries()){
       const side=order[i],index=(i-3)%4,start=30*Math.floor(index/2),delay=side==='pd'&&index%2?7:0,ready=i<count
       Object.assign(r,{side,service_id:side+'-service',status:ready?'succeeded':'pending',elapsed_ms:ready?20:null,reason:null,quality_passed:ready?true:null,
         first_content_ms:ready?2+delay:null,prompt_tokens:ready?4:null,completion_tokens:ready?2:null})
       if(i>=3)r.batch_interval_ns=ready?[start,start+20,start+1+delay,start+(side==='pd'?7:17)+delay].map(v=>v*1e6):null
     }
     for(const [j,side] of sides.entries()){
       const n=Math.max(0,Math.min(4,count-3-j*4)),s=out.summary[side],done=count===15,limit=side==='pd'?1:2
       out.services[side].routing_limit=limit
       Object.assign(s,{attempted:n,successful:n,elapsed_ms_mean:done?20:null,first_content_ms_mean:done?(side==='pd'?5.5:2):null,
         timed_evidence:{planned:4,quality_checked:n,quality_matched:n,latency_samples:n,host_e2e_p95_ms:done?20:null,delta_vs_single_ms:done?0:null},
         first_content_goodput:done?{target_ms:5,met:side==='pd'?2:4,measured:4,active_seconds:.05,requests_per_second:side==='pd'?40:80}:null,
         batch:done?{requested:2,routing_limit:limit,window_seconds:.05,client_peak:2,dispatch_peak:limit,client_target_fraction:.8,
           dispatch_target_fraction:side==='pd'?0:.64,delivery:side==='pd'?'router_serialized':'dispatch_overlap',requests_per_second:80,completion_tokens_per_second:160}:null})
     }
     if(sustainedMs!==undefined){
       out.workload.min_sustained_dispatch_ms=sustainedMs
       if(count===15){
         out.load_comparable=false
         for(const [side,stats] of Object.entries(out.summary)){
           stats.timed_evidence.delta_vs_single_ms=null
           stats.batch.longest_dispatch_overlap_ns=side==='pd'?0:16e6
         }
       }
     }
     return out
   }
   const ui=fixture((op,p)=>{
     if(op==='serving-list')return {ok:true,value:{services:pair}}
     if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
     const row=read(p.comparison_id,op==='serving-compare'?0:op==='serving-compare-get'?15:p.step+(p.step<3?1:4));corrupt?.(row)
     return {ok:true,value:row}
   },'OnlineServiceComparison',{},language)
   const tree=()=>nodes(ui.render()),button=label=>tree().find(n=>n.type==='button'&&text(n)===label)
   const field=(key,value)=>tree().find(n=>n.type==='label'&&n.children[0]===tr(key)).children[1].props.onChange({target:{value}})
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   for(const [key,value] of [['普通单机服务','single-service'],['PD 服务','pd-service'],['Ray 服务','ray-service'],['对照输入','test'],['参考输出（须完全一致）','ok'],['本次请求输出 token 上限','4'],['首段内容目标（毫秒，可留空）','5']])field(key,value)
   field('每个服务并发请求数','3');assert.equal(button(tr('运行九次对照请求')).props.disabled,true)
   field('每个服务计时请求数','4');const run=()=>button(tr('运行 {count} 次对照请求').replace('{count}','15'))
   for(const invalid of ['5','0','1.5','']){field('每个服务并发请求数',invalid);assert.equal(run().props.disabled,true)}
   field('每个服务并发请求数','2');await run().props.onClick()
   assert.equal(ui.calls.find(c=>c.op==='serving-compare').payload.concurrency,2)
   assert.deepEqual(ui.calls.filter(c=>c.op==='serving-compare-step').map(c=>c.payload.step),[0,1,2,3,7,11])
   const reload=()=>button(tr('读取当前对照回执')).props.onClick()
   await reload();assert.ok(text(ui.render()).includes(tr('路由限为单流，请求排队')))
   assert.ok(text(ui.render()).includes(tr('相对单机 P95 差值')+' 0.0 ms'))
   assert.ok(text(ui.render()).includes(tr('达到目标并发的时间占比（Host / 转发）')+' 80.0% / 64.0%'))
   assert.ok(text(ui.render()).includes(tr('成功请求/秒')+' 80.00'));assert.ok(text(ui.render()).includes(tr('每秒达标请求数')+' 40.00'))
   for(const update of [r=>{r.summary.pd.batch.delivery='dispatch_overlap'},r=>{r.summary.single.batch.client_target_fraction=1},
     r=>{r.summary.single.batch.requests_per_second=50},r=>{r.summary.ray.batch.completion_tokens_per_second=80},
     r=>{r.rows[3].batch_interval_ns[1]+=1},r=>{r.rows[3].batch_interval_ns[2]=-1},r=>{r.summary.pd.first_content_goodput.active_seconds=.08},r=>{r.load_comparable=false}]){
     corrupt=update;await reload();assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
     assert.ok(!text(ui.render()).includes(tr('成功请求/秒')))
   }
   function underload(r){
     for(const [i,row] of r.rows.filter(r=>r.side==='pd'&&r.phase==='measured').entries()){
       const delta=20e6*i-row.batch_interval_ns[0];row.batch_interval_ns=row.batch_interval_ns.map(v=>v+delta)
     }
     r.load_comparable=false
     for(const s of Object.values(r.summary))s.timed_evidence.delta_vs_single_ms=null
     Object.assign(r.summary.pd.batch,{client_peak:1,client_target_fraction:0,window_seconds:.08,delivery:'host_below_target',requests_per_second:50,completion_tokens_per_second:100})
     Object.assign(r.summary.pd.first_content_goodput,{active_seconds:.08,requests_per_second:25})
   }
   corrupt=underload;await reload()
   assert.ok(text(ui.render()).includes(tr('有服务未达到请求并发。各端独立展示实测值，跨服务时延差值待复测。')))
   assert.ok(text(ui.render()).includes(tr('Host 完整回复 P95')+' 20.0 ms'));assert.ok(!text(ui.render()).includes(tr('相对单机 P95 差值')))
   corrupt=r=>{underload(r);r.summary.ray.timed_evidence.delta_vs_single_ms=0};await reload()
   assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
   assert.equal(ui.calls.filter(c=>c.op==='serving-compare-step').length,6)
   corrupt=undefined
   field('目标转发并发的最短连续时长（毫秒，可留空）','200001')
   assert.ok(run().props.disabled)
   sustainedMs=8
   field('目标转发并发的最短连续时长（毫秒，可留空）',String(sustainedMs))
   await run().props.onClick()
   assert.equal(ui.calls.filter(c=>c.op==='serving-compare').at(-1).payload.min_sustained_dispatch_ms,8)
   assert.ok(text(ui.render()).includes(tr('转发并发最长连续时长 / 目标')+' 16.00 / 8 ms'))
   assert.ok(text(ui.render()).includes(tr('有服务未维持约定的转发并发时长。请核对各端的独立测量。')))
   assert.ok(!text(ui.render()).includes(tr('相对单机 P95 差值')))
   corrupt=r=>{r.summary.single.batch.longest_dispatch_overlap_ns=32e6};await reload()
   assert.ok(text(ui.render()).includes(tr('回执与当前操作不符')))
 }
})

test('a failed timed generation keeps attempted and checked denominators separate',async()=>{
 const {result}=onlineServicePair(),id='a'.repeat(32)
 let mismatch=true
 const ui=fixture(op=>{
   if(op==='serving-list')return {ok:true,value:{services:[]}}
   if(op==='serving-compare-list')return {ok:true,value:{comparisons:[{comparison_id:id,single_service_id:'single-service',pd_service_id:'pd-service',status:'incomplete'}]}}
   const row=result(id,3,undefined,4),stats=row.summary.single
   Object.assign(row,{status:'incomplete',next_step:null,reason:mismatch?'quality_mismatch':'request_incomplete'})
   Object.assign(row.rows[2],{status:mismatch?'succeeded':'failed',quality_passed:false,reason:row.reason})
   stats.successful=0;Object.assign(stats.timed_evidence,{quality_checked:mismatch?1:0,quality_matched:0,latency_samples:0})
   return {ok:true,value:row}
 },'OnlineServiceComparison',{},'zh')
 ui.render().props.onToggle({currentTarget:{open:true}});await settle()
 nodes(ui.render()).find(n=>n.type==='select').props.onChange({target:{value:id}});await settle()
 const checked=()=>nodes(ui.render()).find(n=>n.type==='p'&&text(n).startsWith('普通单机服务 · '))
 const row=()=>nodes(ui.render()).find(n=>n.type==='li'&&text(n).includes('cmp-'+id+'-2'))
 assert.ok(text(checked()).includes('已尝试 / 计划计时请求 1 / 4'))
 assert.ok(text(checked()).includes('答案匹配 / 已核对 0 / 1'));assert.ok(text(row()).includes('输出与参考答案不符'))
 mismatch=false;await nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='读取当前对照回执').props.onClick()
 assert.ok(text(checked()).includes('答案匹配 / 已核对 0 / 0'));assert.ok(text(row()).includes('没有参考答案核对结果'))
 assert.ok(!text(row()).includes('输出与参考答案不符'));assert.ok(!text(ui.render()).includes('Host 完整回复 P95'))
 assert.ok(!ui.calls.some(c=>c.op==='serving-compare-step'))
})

test('a lost step response resumes the same comparison without repeating a request',async()=>{
 const {pair,result}=onlineServicePair();let count=0
 const ui=fixture((op,p)=>{
   if(op==='serving-list')return {ok:true,value:{services:pair}}
   if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
   if(op==='serving-compare-step'){assert.equal(p.step,count);count++
     if(count===1)throw new Error('response lost')}
   return {ok:true,value:result(p.comparison_id,count)}
 },'OnlineServiceComparison',{},'zh')
 ui.render().props.onToggle({currentTarget:{open:true}});await settle()
 for(const [label,value] of [['普通单机服务','single-service'],['PD 服务','pd-service'],['对照输入','test'],['参考输出（须完全一致）','ok'],['本次请求输出 token 上限','4']])
   nodes(ui.render()).find(n=>n.type==='label'&&n.children[0]===label).children[1].props.onChange({target:{value}})
 const run=()=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='运行六次对照请求').props.onClick()
 await run();assert.ok(text(ui.render()).includes('response lost'));assert.equal(ui.calls.at(-1).op,'serving-compare-get');await run()
 const creates=ui.calls.filter(c=>c.op==='serving-compare').map(c=>c.payload.comparison_id)
 assert.equal(creates.length,1);assert.ok(ui.calls.filter(c=>c.op==='serving-compare-get').every(c=>c.payload.comparison_id===creates[0]))
 assert.deepEqual(ui.calls.filter(c=>c.op==='serving-compare-step').map(c=>c.payload.step),[0,1,2,3,4,5])
 assert.ok(text(ui.render()).includes('对照已测量'))
})
test('archive recovery checks the original pair, resumes at the saved step and stops at incomplete evidence',async()=>{
 const {result}=onlineServicePair(),id='c'.repeat(32),entry={comparison_id:id,single_service_id:'single-service',pd_service_id:'pd-service',status:'ready'}
 let mismatch=true
 const ui=fixture((op,p)=>{
   if(op==='serving-list')return {ok:true,value:{services:[]}}
   if(op==='serving-compare-list')return {ok:true,value:{comparisons:[entry]}}
   const report=result(id,4)
   if(op==='serving-compare-get'&&mismatch)report.services={...report.services,pd:{...report.services.pd,service_id:'other'}}
   if(op==='serving-compare-step')Object.assign(report,{status:'incomplete',reason:'concurrent_traffic',next_step:null})
   return {ok:true,value:report}
 },'OnlineServiceComparison',{},'zh')
 const tree=()=>nodes(ui.render()),button=label=>tree().find(n=>n.type==='button'&&text(n)===label)
 ui.render().props.onToggle({currentTarget:{open:true}});await settle()
 assert.equal(button('运行六次对照请求'),undefined)
 tree().find(n=>n.type==='select').props.onChange({target:{value:id}});await settle()
 assert.ok(text(ui.render()).includes('回执与当前操作不符'));assert.equal(button('继续剩余对照请求'),undefined)
 mismatch=false;await button('读取当前对照回执').props.onClick();await button('继续剩余对照请求').props.onClick()
 assert.deepEqual(ui.calls.filter(c=>c.op==='serving-compare-step').map(c=>c.payload.step),[4])
 assert.ok(text(ui.render()).includes('计时窗口内还有其他业务请求'));assert.ok(!text(ui.render()).includes('平均业务耗时'))
 assert.equal(button('继续剩余对照请求'),undefined)
})
test('rejected comparison creation and a refused recovery read never dispatch a request',async()=>{
 const {pair}=onlineServicePair()
 const ui=fixture(op=>{
   if(op==='serving-list')return {ok:true,value:{services:pair}}
   if(op==='serving-compare-list')return {ok:true,value:{comparisons:[]}}
   return {ok:false,error:{message:op==='serving-compare'?'Review the original tasks for all selected services before comparing':'Online comparison task scope changed'}}
 },'OnlineServiceComparison',{},'zh')
 ui.render().props.onToggle({currentTarget:{open:true}});await settle()
 for(const [label,value] of [['普通单机服务','single-service'],['PD 服务','pd-service'],['对照输入','test'],['参考输出（须完全一致）','ok']])
   nodes(ui.render()).find(n=>n.type==='label'&&n.children[0]===label).children[1].props.onChange({target:{value}})
 const button=label=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label)
 await button('运行六次对照请求').props.onClick()
 assert.ok(text(ui.render()).includes('请先审阅所选服务各自的原任务。'))
 await button('运行六次对照请求').props.onClick();await button('读取当前对照回执').props.onClick()
 assert.ok(text(ui.render()).includes('对照涉及的任务范围已变化，请刷新所选服务。'))
 assert.deepEqual(ui.calls.slice(2).map(c=>c.op),['serving-compare','serving-compare-get','serving-compare-get','serving-compare-get'])
 assert.equal(button('继续剩余对照请求'),undefined)
})
test('a damaged comparison keeps healthy history available and exposes only its verified ID and reason',async()=>{
 for(const language of ['zh','en']){
   const {result}=onlineServicePair(),bad='b'.repeat(32),good='c'.repeat(32),tr=s=>language==='zh'?s:english[s]
   const archived=[{comparison_id:bad,status:'incomplete',single_service_id:null,pd_service_id:null},
     {comparison_id:good,status:'measured',single_service_id:'single-service',pd_service_id:'pd-service'}]
   const metrics={attempted:null,successful:null,elapsed_ms_mean:null}
   const damaged={comparison_id:bad,status:'incomplete',reason:'receipt_changed',next_step:null,rows:[],
     services:{single:{service_id:null},pd:{service_id:null}},summary:{single:metrics,pd:metrics},other_requests:{single:null,pd:null},note:'unverified-fields'}
   const ui=fixture((op,p)=>({ok:true,value:op==='serving-list'?{services:[]}:op==='serving-compare-list'?{comparisons:archived}:
     p.comparison_id===bad?damaged:result(good,6)}),'OnlineServiceComparison',{},language)
   ui.render().props.onToggle({currentTarget:{open:true}});await settle()
   const tree=()=>nodes(ui.render()),select=()=>tree().find(n=>n.type==='select')
   const options=nodes(select()).filter(n=>n.type==='option')
   assert.deepEqual(options.map(n=>n.props.value),['',bad,good]);assert.ok(!text(select()).includes('null'))
   select().props.onChange({target:{value:bad}});await settle()
   assert.ok(text(ui.render()).includes(tr('已保存的请求回执发生变化')))
   assert.ok(!text(ui.render()).includes('unverified-fields'));assert.ok(!text(ui.render()).includes(tr('成功计时请求')))
   assert.ok(!tree().some(n=>n.type==='button'&&text(n)===tr('继续剩余对照请求')))
   select().props.onChange({target:{value:good}});await settle()
   assert.ok(text(ui.render()).includes(tr('平均业务耗时')+' 10.0 ms'))
   assert.deepEqual(ui.calls.slice(2).map(c=>c.op),['serving-compare-get','serving-compare-get'])
 }
})
test('online generation respects the ready replica, UTF-8 budget and edited output limit',async()=>{
 const service={service_id:'svc',policy:{max_output_tokens:20,max_input_bytes:6},members:[
   {role:'baseline',phase:'ready',max_output_tokens:16},{role:'canary',phase:'ready',max_output_tokens:8},
   {role:'standby',phase:'cold',max_output_tokens:1}]}
 const ui=fixture((op,payload)=>({ok:true,value:{...payload,status:'succeeded',text:'ok'}}),'OnlineRequest',{service,sessionId:'root'})
 const tree=()=>nodes(ui.render())
 const send=()=>tree().find(n=>n.type==='button'&&text(n)==='发送请求')
 const limit=()=>tree().find(n=>n.type==='input'&&n.props.type==='number')
 tree().find(n=>n.type==='textarea').props.onChange({target:{value:'三个字'}})
 assert.equal(send().props.disabled,true)
 tree().find(n=>n.type==='textarea').props.onChange({target:{value:'你好'}})
 assert.deepEqual([limit().props.max,limit().props.placeholder],[8,'8'])
 await send().props.onClick()
 assert.equal(ui.calls.at(-1).payload.max_tokens,8)
 limit().props.onChange({target:{value:'9'}})
 assert.equal(send().props.disabled,true)
 limit().props.onChange({target:{value:'3'}})
 await send().props.onClick()
 assert.equal(ui.calls.at(-1).payload.max_tokens,3)
})
test('rank activity reports only measured forward windows and keeps older receipts readable',()=>{
 for(const language of ['zh','en']){
  const phase={phase:'decode'},rank={rank:1,gpu_id:4,phases:[phase]}
  const ui=fixture(()=>{},'RankActivity',{ranks:[rank]},language)
  assert.equal(ui.render(),null)
  phase.cuda_activity={status:'observed',scope:'rank_forward_to_device_sync',window_ns:10000000,active_ns:7500000,gap_ns:2500000}
  let body=text(ui.render());assert.ok(body.includes(language==='en'?'CUDA activity by rank':'逐 rank 的 CUDA 活动'))
  for(const value of ['Rank 1 / GPU 4 / decode','10.000','7.500','2.500','25.0%'])assert.ok(body.includes(value))
  phase.cuda_activity.gap_ns=5000000;body=text(ui.render());assert.ok(!body.includes('%')&&body.includes(language==='en'?english['缺测']:'缺测'))
 }
})
test('expert routing shows per-token agreement and gaps for old or inconsistent receipts in both languages',()=>{
 for(const language of ['zh','en']){
  const rows=[],ui=fixture(()=>{},'ExpertRouting',{rows},language)
  assert.equal(ui.render(),null)
  rows.push({status:'observed',phase:'prefill',pipeline_rank:0,layer:2,expert_count:8,active_experts:3,
   tokens:32,top_k:2,routes_sha256:'1'.repeat(64),
   assignments:64,max_expert_assignments:32,hottest_expert_ids:[0],hottest_expert_count:1,
   ranks:[{rank:0,gpu_id:3,assignments:62},{rank:1,gpu_id:5,assignments:2}]})
  const body=text(ui.render())
  for(const expected of ['32 / 64','3 / 8','Rank 0 / GPU 3 · 62',language==='en'?'Experts selected per token 2':'每个 token 选择的专家数 2'])assert.ok(body.includes(expected))
  const observed=rows[0]
  for(const change of [{active_experts:0},{routes_sha256:'invalid'},{tokens:16},{hottest_expert_ids:[8]},
   {ranks:[{rank:0,gpu_id:3,assignments:-1},{rank:1,gpu_id:5,assignments:65}]}]){
   rows[0]={...observed,...change}
   assert.ok(!text(ui.render()).includes('32 / 64'))
  }
  rows[0]=observed
  delete rows[0].routes_sha256
  assert.ok(text(ui.render()).includes(language==='en'?'The receipt lacks per-token expert selection details':'回执缺少逐 token 的专家选择明细'))
  for(const [reason,zh] of [['different_token_routes','各 rank 为同一 token 选择的专家不同'],['router_selection_calls','采样阶段未观测到唯一一次专家选择'],
   ['invalid_router_selection','专家选择的形状或逐 token 摘要无效']]){
   Object.assign(rows[0],{status:'unconfirmed',reason})
   assert.ok(text(ui.render()).includes(language==='en'?english[zh]:zh)&&!text(ui.render()).includes('32 / 64'))
  }
  rows[0]={status:'unconfirmed',phase:'prefill',pipeline_rank:0,layer:2,reason:'different_router_counts'}
  assert.ok(text(ui.render()).includes(language==='en'?'Ranks reported different router counts':'各 rank 的路由计数不一致'))
  assert.ok(!text(ui.render()).includes('32 / 64'))
 }
})
test('PD site checks are explicit, scoped to the selected node and translated',async()=>{
 for(const locale of ['zh','en']){
  let resolve
  const ui=fixture(()=>new Promise(done=>{resolve=done}),'PDSiteCheck',{serverId:'node-a'},locale)
  const button=()=>nodes(ui.render()).find(n=>n.type==='button')
  const check=()=>button().props.onClick()
  const result={server_id:'node-a',received_at:1800000000,pins:'missing',ssh:'verified',
    endpoints:{control:{status:'missing'},observer:{status:'unpinned'}}}
  assert.equal(ui.calls.length,0)
  const request=check();await check()
  assert.equal(button().props.disabled,true)
  assert.deepEqual(ui.calls.map(c=>[c.op,c.payload.server_id]),[['distributed-site-check','node-a']])
  resolve({ok:true,value:result});await request
  const body=text(ui.render())
  for(const value of locale==='en'?['Site directory or socket is missing','Register the control and observer service UIDs','Independent observer','Last checked']:
   ['缺少站点目录或套接字','请登记控制端和观察端的 UID','独立观察服务','最近检查'])assert.ok(body.includes(value),value)
  for(const invalid of [{...result,server_id:'node-b'},{...result,endpoints:{}},{...result,received_at:1e100}]){
   const retry=check();resolve({ok:true,value:invalid});await retry
   assert.ok(nodes(ui.render()).some(n=>n.props.role==='alert'))
   assert.ok(!nodes(ui.render()).some(n=>n.type==='time'))
  }
 }
})
test('PD owner registration verifies the scoped reply, versions changes, and confirms RDMA removal',async()=>{
 for(const locale of ['zh','en']){
  const cn=locale==='zh'
  const empty={server_id:'node-a',server_revision:7,version:'a'.repeat(64),control_uid:null,observer_uid:null,has_rdma:false,route_changed:false}
  const ready={...empty,version:'b'.repeat(64),control_uid:103,observer_uid:104}
  let reply=empty,finish
  const ui=fixture((op)=>op==='distributed-site-registration'?{ok:true,value:reply}:new Promise(done=>{finish=done}),
    'PDSiteCheck',{serverId:'node-a',registrationRevision:7},locale)
  const button=(zh,en)=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===(cn?zh:en))
  const details=()=>nodes(ui.render()).find(n=>n.type==='details')
  const set=(i,value)=>nodes(ui.render()).filter(n=>n.type==='input')[i].props.onChange({target:{value}})
  const reload=()=>button('重新读取站点登记','Reload site registration').props.onClick()
  const save=()=>button('保存服务身份','Save service identities')
  assert.equal(ui.calls.length,0)
  details().props.onToggle({currentTarget:{open:true}});await settle()
  assert.deepEqual(ui.calls.map(c=>[c.op,c.payload.server_id]),[['distributed-site-registration','node-a']])
  assert.equal(save().props.disabled,true)
  set(0,'103');set(1,'103');assert.equal(save().props.disabled,true)
  set(1,'4294967295');assert.equal(save().props.disabled,true)
  set(1,'104');const send=save().props.onClick();await save().props.onClick()
  assert.equal(ui.calls.length,2)
  assert.deepEqual({...ui.calls.at(-1).payload},{server_id:'node-a',server_revision:7,expected_version:empty.version,control_uid:103,observer_uid:104})
  finish({ok:true,value:ready});await send
  assert.equal(save().props.disabled,true)
  const pins={name:'assigned-roce',boot_id:'12345678-1111-2222-3333-123456789abc',device:4,inode:9001,hcas:{mlx5_0:{pci:'0000:41:01.0',port:1}}}
  const input=value=>nodes(ui.render()).find(n=>n.type==='textarea').props.onChange({target:{value}})
  input('{');const before=ui.calls.length
  await button('保存 RDMA 绑定','Save RDMA binding').props.onClick();assert.equal(ui.calls.length,before)
  input(JSON.stringify(pins))
  const rdmaSave=button('保存 RDMA 绑定','Save RDMA binding').props.onClick()
  assert.deepEqual(JSON.parse(JSON.stringify(ui.calls.at(-1).payload.rdma_namespace)),pins)
  finish({ok:true,value:{...ready,has_rdma:true,rdma_namespace:pins,version:'f'.repeat(64)}});await rdmaSave
  input('')
  const rdmaClear=button('移除 RDMA 绑定','Remove RDMA binding').props.onClick()
  assert.equal(ui.calls.at(-1).payload.rdma_namespace,null)
  finish({ok:true,value:ready});await rdmaClear
  const check=nodes(ui.render()).find(n=>n.type==='button')
  const diagnostic=check.props.onClick()
  assert.equal(ui.calls.at(-1).op,'distributed-site-check')
  finish({ok:true,value:{server_id:'node-a',received_at:1800000000,pins:'configured',ssh:'verified',
    endpoints:{control:{status:'verified'},observer:{status:'verified'}}}});await diagnostic
  assert.ok(nodes(ui.render()).some(n=>n.type==='time'))
  reply={...ready,has_rdma:true,route_changed:true,version:'c'.repeat(64)};await reload()
  assert.match(text(ui.render()),cn?/SSH 接入已变化/:/SSH route changed/);assert.equal(save().props.disabled,true)
  const count=ui.calls.length
  button('删除站点登记','Remove site registration').props.onClick()
  assert.match(text(ui.render()),cn?/已登记的 RDMA 绑定/:/registered RDMA binding/)
  button('取消','Cancel').props.onClick();assert.equal(ui.calls.length,count)
  button('删除站点登记','Remove site registration').props.onClick()
  const remove=button('确认删除站点登记','Confirm registration removal').props.onClick()
  assert.deepEqual({...ui.calls.at(-1).payload},{server_id:'node-a',server_revision:7,expected_version:reply.version,remove:true})
  finish({ok:true,value:empty});await remove
  assert.equal(button('删除站点登记','Remove site registration'),undefined)
  assert.ok(!nodes(ui.render()).some(n=>n.type==='time'))
  for(const bad of [{...ready,server_id:'node-b'},{...ready,server_revision:8},{...ready,version:'invalid'},{...ready,observer_uid:103}]){
   reply=bad;await reload()
   assert.ok(nodes(ui.render()).some(n=>n.props.role==='alert'));assert.equal(save(),undefined)
  }
  reply=empty;await reload();assert.ok(save())
  set(0,'103');set(1,'104')
  const conflict=save().props.onClick()
  finish({ok:false,error:{message:'站点登记已变化，请重新读取'}});await conflict
  assert.match(text(ui.render()),cn?/站点登记已变化，请重新读取/:/site registration changed. Reload it/)
  assert.equal(save(),undefined)
  await reload();assert.ok(save())
 }
 const readonly=fixture(()=>{throw Error('unexpected read')},'PDSiteCheck',{serverId:'draft-node'})
 assert.ok(!nodes(readonly.render()).some(n=>n.type==='details'))
})
test('server drafts preserve hook order and entered values when SSH endpoints change',async()=>{
 const catalog={servers:[],credentials:[],assets:{models:[],images:[],machines:[]},proposals:[],audit:[]}
 const ui=fixture(()=>({ok:true,value:catalog}),'Resources',{},'zh')
 const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===name)
 const field=(scope,name)=>nodes(nodes(scope).find(n=>n.type==='label'&&n.children[0]===name)).find(n=>['input','select'].includes(n.type))
 const transport=()=>field(ui.render(),'访问方式')
 const sections=()=>nodes(ui.render()).filter(n=>n.type==='fieldset')
 const change=(input,value)=>input.props.onChange({target:{value}})
 ui.render();await settle()
 button('添加服务器').props.onClick()
 change(field(sections()[0],'主机 / IP'),'target.example')
 change(transport(),'ssh_chain')
 button('添加跳板').props.onClick();button('添加跳板').props.onClick()
 assert.equal(sections().length,3)
 change(field(sections()[1],'主机 / IP'),'jump.example')
 button('移除此跳板').props.onClick()
 assert.deepEqual(sections().map(section=>field(section,'主机 / IP').props.value),['jump.example','target.example'])
 change(transport(),'local')
 assert.equal(transport().props.disabled,false)
 change(transport(),'ssh');assert.equal(sections().length,1)
 button('取消编辑').props.onClick()
 assert.equal(sections().length,0)
 const local={...server,connection:{transport:'local'},policy:{mode:'observe',approvable_gpu_ids:[]}}
 catalog.servers.push(local)
 button('添加服务器').props.onClick()
 assert.equal(nodes(transport()).find(n=>n.type==='option'&&n.props.value==='local').props.disabled,true)
 button('取消编辑').props.onClick();button(local.label).props.onClick();ui.render()
 button('编辑连接').props.onClick();assert.equal(transport().props.disabled,true)
 assert.deepEqual(ui.calls.map(c=>c.op),['resource-catalog'])
})
test('a distributed plan receipt opens that exact plan and reads per-role diagnostics in English',async()=>{
 const id='c'.repeat(32)
 const view=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers:[],assets:{images:[],models:[]}}:[{id,status:'draft',plan:{title:'Fixture',nodes:[]}}]}),
     'DistributedWorkbench',{taskId:id},'en')
 view.render();await settle()
 const workbench=view.render()
 const keys=workbench.children.map(n=>n?.props?.key).filter(k=>k!==undefined)
 assert.equal(keys.length,new Set(keys).size,'the selected task and its open detail must have distinct React keys')
 const detail=nodes(workbench).find(n=>n.type?.name==='DistributedPreparation')
 assert.equal(detail.props.taskId,id)
 const ui=fixture((op,payload)=>({ok:true,value:{task_id:payload.task_id,title:'方案甲',integrity:true,nodes:[
     {role:'prefill',server_id:'node-1',preparation:[{check:'server_cli',status:'blocked',action:'fix_image_dependencies',missing_modules:['sentencepiece']}],
       capacity_advice:{basis:'historical_model_estimate',operation_id:'a'.repeat(32),tensor_ranks:8,attention_tp_size:1,
         dp_groups:8,ep_size:8,even_shard_weight_bytes:48*1024**3,context_length:65536,
         single_request_full_kv_bytes_per_rank_fp16:2013265920,next_checks:['verify_local_asset','measure_state_pool']},
       historical_image_probe:{scope:'historical',probe_gpu_id:0,preparation:[
         {check:'server_cli',status:'passed',requested_flag_count:40},
         {check:'router_cli',status:'blocked',requested_flag_count:8,missing_flags:['--worker-startup-timeout-secs']}]}}
 ]}}),'DistributedPreparation',detail.props,'en')
 ui.render();await settle()
 const tree=ui.render(),value=text(tree)
 assert.match(value,/方案甲/);assert.match(value,/prefill · node-1/);assert.match(value,/Add the missing image dependencies/);assert.match(value,/sentencepiece/)
 const budget=nodes(tree).find(n=>n.props.className==='infra-capacity')
 assert.match(text(budget),/Per-device capacity plan/);assert.match(text(budget),/historical model verification/i)
 assert.match(text(budget),/Estimated weights with even sharding · 48.00 GiB/)
 assert.match(text(budget),/Verify the allocated linear-state pool/);assert.doesNotMatch(text(budget),/observed free memory/i)
 const history=nodes(tree).find(n=>n.props.className==='infra-probe-history')
 assert.match(text(history),/Last single-GPU image check/);assert.match(text(history),/GPU used 0/)
 assert.match(text(history),/Options in this plan 40/);assert.match(text(history),/Missing options --worker-startup-timeout-secs/)
 assert.doesNotMatch(text(history),/sentencepiece/);assert.doesNotMatch(text(nodes(tree).find(n=>n.type==='dl')),/Options in this plan/)
 assert.deepEqual(ui.calls.map(v=>v.op),['distributed-inspect'])
})
test('unequal TP details show per-layer head ranges, eligible replicas and planned GPUs in each language',async()=>{
 const id='c'.repeat(32)
 const layout={schema_version:1,basis:'static',status:'planned',architecture:'Qwen3ForCausalLM',layer_start:0,layer_end:24,
   roles:{prefill:{gpu_ids:[5,1,3,7]},decode:{gpu_ids:[6,0]}},routes:[{head_start:0,head_end:1,prefill_ranks:[0,1],decode_rank:0}],
   connector:{status:'replicated',connector_sha256:'c'.repeat(64),declared_element_bytes:2,slices:[{prefill_rank:0,decode_rank:0,source_offset_elements:0,destination_offset_elements:0,elements:16}]}}
 for(const [lang,heading,layers,stale,reason] of [
   ['en','KV shard plan for unequal TP widths','Layers','Shard record saved with this draft','runtime environment digests differ'],
   ['zh','非等宽 TP 的 KV 分片规划','适用层','保存草稿时的分片记录','运行环境摘要不一致']]){
   const ui=fixture(()=>({ok:true,value:{task_id:id,integrity:true,mode:'sglang_pd',nodes:[],kv_shard_layout:{
     basis:'static',status:'unavailable',reason:'different_runtime',matches_saved_layout:false,saved_layout:layout}}}),
     'DistributedPreparation',{taskId:id},lang)
   ui.render();await settle()
   const value=text(ui.render())
   for(const part of [heading,layers+' 0–23',stale,reason,'KV 0 · prefill 0 (GPU 5) / prefill 1 (GPU 1) → decode 0 (GPU 6)'])
     assert.ok(value.includes(part),part)
   const label=k=>lang==='zh'?k:english[k]
   assert.ok(value.includes(label('按模型声明类型估算的字节数')+' 32'))
   assert.ok(value.includes(label('此规划适用的连接器源码 SHA256'))&&value.includes('c'.repeat(64)))
   assert.ok(value.includes(label('存在副本，实际发送者和接收者需按请求确认')))
   const reject={...layout,connector:{status:'incompatible',conflict:{prefill_rank:0,decode_rank:1,required_heads:[4,6],source_heads:[4,8]}}}
   const blocked=fixture(()=>({ok:true,value:{task_id:id,integrity:true,mode:'sglang_pd',nodes:[],kv_shard_layout:reject}}),'DistributedPreparation',{taskId:id},lang)
   blocked.render();await settle();assert.ok(text(blocked.render()).includes(label('原版连接器无法覆盖该头区间')))
   assert.ok(text(blocked.render()).includes(label('连接器源区间')+' 4–7'))
   const reverse={...layout,connector:{status:'aligned',request_blocker:'shared_aux_slot_without_sender'}}
   const merge=fixture(()=>({ok:true,value:{task_id:id,integrity:true,mode:'sglang_pd',nodes:[],kv_shard_layout:reverse}}),'DistributedPreparation',{taskId:id},lang)
   merge.render();await settle();assert.ok(text(merge.render()).includes(label('TP4 → TP2 的原版辅助消息没有发送 rank。请为支持的 BF16 纯 KV 模型新建带来源编号的双端配方，或选择可用的等宽 TP。')))
   const physical=[0,0,1,1,2,2,3,3],routes=physical.map((source,target)=>{
     const head=Math.floor(target/4)
     return {prefill_ranks:[head*2,head*2+1],decode_rank:target,head_start:head,head_end:head+1}
   })
   const replicated={...layout,kv_heads:2,roles:{prefill:{gpu_ids:[1,3,5,7]},decode:{gpu_ids:[0,1,2,3,4,5,6,7]}},routes,
     connector:{...layout.connector,source_rank_by_target:physical,head_dim:16,slices:routes.flatMap(row=>row.prefill_ranks.map(src=>
       ({prefill_rank:src,decode_rank:row.decode_rank,source_offset_elements:0,destination_offset_elements:0,elements:16})))}}
   const show=async current=>{
     const screen=fixture(()=>({ok:true,value:{task_id:id,integrity:true,mode:'sglang_pd',nodes:[],kv_shard_layout:current}}),'DistributedPreparation',{taskId:id},lang)
     screen.render();await settle();return text(screen.render())
   }
   const mapped=await show(replicated)
   assert.ok(mapped.includes(label('规划发送者')+' prefill 1 (GPU 3) → decode 2 (GPU 2) · '+label('持有该头的 Prefill rank')+' 0, 1'))
   assert.ok(mapped.includes('Prefill 1 → Decode 2 ·')&&!mapped.includes('Prefill 0 → Decode 2 ·'))
   for(const invalid of [{...replicated,connector:{...replicated.connector,source_rank_by_target:[0,0,0,1,2,2,3,3]}},
     {...replicated,routes:routes.map((r,i)=>i===2?{...r,prefill_ranks:[1,1]}:r)},
     {...replicated,routes:[routes[1],...routes.slice(1)]},{...replicated,kv_heads:1},
     {...replicated,connector:{...replicated.connector,slices:replicated.connector.slices.slice(1)}}]){
     const hidden=await show(invalid)
     assert.ok(!hidden.includes(label('规划发送者'))&&!hidden.includes('Prefill 1 → Decode 2')&&hidden.includes(label('核验模型缓存布局')))
   }
   const damaged=fixture(()=>({ok:true,value:{task_id:id,integrity:true,nodes:[],kv_shard_layout:{...layout,roles:{}}}}),'DistributedPreparation',{taskId:id},lang)
   damaged.render();await settle();assert.ok(text(damaged.render()).includes(label('核验模型缓存布局')))
 }
})
test('reloading plan readiness immediately retires the previous result and allows retry after failure',async()=>{
 const id='c'.repeat(32)
 let respond
 const ui=fixture(()=>new Promise(resolve=>{respond=resolve}),'DistributedPreparation',{taskId:id},'en')
 const reload=tree=>nodes(tree).find(n=>n.type==='button'&&text(n)==='Reload')
 const result=title=>({ok:true,value:{task_id:id,title,integrity:true,nodes:[]}})
 ui.render();respond(result('Previous inspection'));await settle()
 const first=ui.render()
 assert.match(text(first),/Previous inspection/)
 reload(first).props.onClick()
 const pending=ui.render()
 assert.doesNotMatch(text(pending),/Previous inspection/)
 assert.equal(pending.props['aria-busy'],true)
 assert.equal(reload(pending).props.disabled,true)
 respond({ok:false,error:{message:'inspection unavailable'}});await settle()
 const failed=ui.render()
 assert.equal(failed.props['aria-busy'],false)
 assert.match(text(nodes(failed).find(n=>n.props.role==='alert')),/inspection unavailable/)
 reload(failed).props.onClick()
 const retry=ui.render()
 assert.doesNotMatch(text(retry),/inspection unavailable/)
 assert.equal(retry.props['aria-busy'],true)
 respond(result('Current inspection'));await settle()
 const latest=ui.render()
 assert.match(text(latest),/Current inspection/)
 assert.equal(latest.props['aria-busy'],false)
 assert.equal(reload(latest).props.disabled,false)
 assert.deepEqual(ui.calls.map(c=>[c.op,c.payload.task_id]),Array(3).fill(['distributed-inspect',id]))
})
test('operator device-event fallback is labelled separately from a kernel trace',()=>{
 const ui=fixture(()=>{},'ProfileResults',{profile:{method:'operator_events',platform:'musa',operator_calls:4,
   top:[{name:'aten.mul.Tensor',category:'operator',count:4,total_us:12.5}]}},'en')
 const table=text(ui.render())
 assert.match(table,/GPU operator hotspots/);assert.match(table,/4 operator calls/);assert.match(table,/12.50/);assert.doesNotMatch(table,/kernel executions/)
})
test('the comparison waits for the resource catalog and can recover a failed initial read',async()=>{
 let finish
 const ui=fixture(op=>op==='resource-catalog'?new Promise(resolve=>{finish=resolve}):{ok:true,value:[]},'DistributedWorkbench',{},'en')
 const tree=()=>nodes(ui.render())
 const recommendation=()=>tree().find(n=>n.type?.name==='PDRecommendation')
 assert.ok(!recommendation())
 assert.ok(tree().some(n=>n.props.role==='status'&&text(n)===english['正在读取任务与资产…']))
 finish({ok:false,error:{message:'catalog offline'}});await settle()
 assert.ok(tree().some(n=>n.props.role==='alert'));assert.ok(!recommendation())
 const retry=tree().find(n=>n.type==='button'&&text(n)===english['刷新任务状态']).props.onClick()
 finish({ok:true,value:{servers:[server],assets:{models:[{id:'weights'}],images:[]}}});await retry
 assert.equal(recommendation().props.servers[0].id,server.id)
 assert.equal(recommendation().props.models[0].id,'weights')
 assert.ok(ui.calls.every(c=>c.op==='resource-catalog'||c.op==='distributed-catalog'))
})
test('model recommendations compare explicit content and transport without saving or running a plan',async()=>{
 const opened=[],id='c'.repeat(32)
 const ui=fixture((op,payload)=>({ok:true,value:{model_asset:payload.model_asset,candidates:[{source_task_id:id,title:'Case A',
   pd_transport:'rdma',roles:[{role:'prefill',server_id:'node-a',gpu_ids:[1],next_checks:['verify_host_memory']}]}],nodes:[]}}),
   'PDRecommendation',{tasks:[],models:[{id:'pinned-model'}],openDraft:value=>opened.push(value)},'en')
 const tree=()=>nodes(ui.render())
 assert.equal(ui.calls.length,0)
 tree().find(n=>n.type==='input').props.onChange({target:{value:'pinned-model'}})
 tree().find(n=>n.props['aria-label']===english['PD 传输方式']).props.onChange({target:{value:'rdma'}})
 tree().find(n=>n.type==='input'&&n.props.min===512).props.onChange({target:{value:'1024'}})
 const parallel=()=>tree().find(n=>n.type==='input'&&n.props.max===8)
 parallel().props.onChange({target:{value:'9'}})
 assert.equal(tree().find(n=>n.type==='button'&&text(n).includes('Compare current conditions')).props.disabled,true)
 parallel().props.onChange({target:{value:'4'}})
 await tree().find(n=>n.type==='button'&&text(n).includes('Compare current conditions')).props.onClick()
 await settle()
 assert.equal(ui.calls.length,1);assert.equal(ui.calls[0].op,'distributed-readiness')
 assert.equal(ui.calls[0].payload.model_asset,'pinned-model');assert.equal(ui.calls[0].payload.pd_transport,'rdma')
 assert.equal(ui.calls[0].payload.context_length,1024);assert.equal(ui.calls[0].payload.concurrency,4)
 assert.match(text(ui.render()),/Check available host memory/)
 tree().find(n=>n.type==='button'&&text(n).includes('Inspect plan readiness')).props.onClick()
 assert.deepEqual(opened,[id]);assert.equal(ui.calls.length,1)
})
test('owner completes only private site fields for a PD recommendation and retries the original draft',async()=>{
 for(const [language,unequal,concurrent=false] of [['zh',false],['en',false],['zh',true],['en',true],['zh','merge'],['en','merge'],
    ['zh',false,true],['en',false,true]]){
  const merge=unequal==='merge'
  const tr=key=>language==='en'?english[key]:key
  const servers=[{id:'left'},{id:'right'}],query={model_asset:'weights',server_ids:[],objective:'resource_efficiency'}
  const proposal={adoption_sha256:'2'.repeat(64),context_length:1024,max_concurrency:concurrent?3:1,tensor_ranks_per_node:2,
   mem_fraction_static:0.45,proposed_transport:language==='zh'||concurrent?'ssh_tcp':'rdma',
   next_checks:concurrent?['review_musa_tcp_site','compose_pair_draft']:['compose_pair_draft'],
   limits_per_node:{cpu_cores:3,memory_gib:12,disk_gib:4,duration_seconds:600},
   roles:servers.map((s,i)=>({role:i?'decode':'prefill',server_id:s.id,gpu_ids:[i+2,i+4],model_asset:'m'+i,image_asset:'i'+i}))}
  if(unequal){
   delete proposal.tensor_ranks_per_node
   Object.assign(proposal,{proposed_transport:'ssh_tcp',tensor_ranks_by_role:{prefill:2,decode:4}})
   proposal.roles[1].gpu_ids=[0,2,3,6]
   if(merge){
    proposal.pd_aux_protocol='source_rank_v1'
    proposal.tensor_ranks_by_role={prefill:4,decode:2}
    proposal.roles[0].gpu_ids=[0,2,3,6]
    proposal.roles[1].gpu_ids=[3,5]
   }
  }
  let reply=proposal
  const jumps=[],selection=fixture((op,args)=>{
   assert.equal(op,'distributed-readiness')
   return {ok:true,value:{model_asset:args.model_asset,asset_proposal:reply,candidates:[],nodes:[]}}
  },'PDRecommendation',{tasks:[],models:[{id:'weights'}],servers,onAdopted:id=>jumps.push(id)},language)
  const choose=()=>nodes(selection.render()).find(n=>n.type==='input')
  choose().props.onChange({target:{value:'weights'}})
  if(concurrent)nodes(selection.render()).find(n=>n.type==='input'&&n.props.max===8).props.onChange({target:{value:'3'}})
  const compare=()=>nodes(selection.render()).find(n=>n.type==='button'&&text(n)===tr('比较当前条件')).props.onClick()
  await compare()
  const adoption=()=>nodes(selection.render()).find(n=>n.type?.name==='PairDraftAdoption')
  const offer=adoption().props;assert.equal(offer.proposal,proposal)
  if(unequal){
   assert.ok(text(selection.render()).includes(merge?'Prefill TP4 → Decode TP2':'Prefill TP2 → Decode TP4'))
   for(const bad of [{proposed_transport:'rdma'},{tensor_ranks_per_node:2},{tensor_ranks_by_role:{prefill:2,decode:3}},
     merge?{pd_aux_protocol:undefined}:{tensor_ranks_by_role:{prefill:4,decode:2}},{tensor_ranks_by_role:{prefill:2,decode:8}},
     {pd_aux_protocol:'other'},...(merge?[{pd_page_size:2}]:[]),
     {roles:[proposal.roles[0],{...proposal.roles[1],gpu_ids:[0,1,1,2]}]},{pd_online_serving:true}]){
    reply={...proposal,...bad};await compare()
    assert.equal(adoption(),undefined);assert.ok(text(selection.render()).includes(tr('部署建议与本次筛选条件不一致，请重新比较。')))
   }
   reply=proposal
  }
  choose().props.onChange({target:{value:'another-model'}});assert.equal(adoption(),undefined)
  const alien=proposal.roles[0].server_id;proposal.roles[0].server_id='foreign'
  await compare();assert.equal(adoption(),undefined)
  proposal.roles[0].server_id=alien
  let release,attempt=0
  const child=fixture(async(op,args)=>{
   assert.equal(op,'distributed-adopt')
   if(++attempt===1){await new Promise(done=>{release=done});return {ok:false,error:{message:'reply lost'}}}
   const returned=attempt===2?(concurrent?{...args.plan,pd_online_protocol:'pd-sse-v2'}:
     merge?{...args.plan,pd_aux_protocol:undefined}:{...args.plan,[language==='zh'?'pd_decode_radix_cache':'pd_online_serving']:true}):args.plan
   return {ok:true,value:{id:'a'.repeat(32),status:'draft',plan:returned,plan_digest:'b'.repeat(64),adoption:{sha256:args.expected_digest,query:args.query}}}
  },'PairDraftAdoption',offer,language)
  const tree=()=>nodes(child.render()),input=(label,target=tree())=>nodes(target.find(n=>n.type==='label'&&text(n).trim()===label)).find(n=>n.type==='input')
  const set=(field,value)=>field.props.onChange({target:{value}})
  const submit=()=>tree().find(n=>n.type==='form').props.onSubmit({preventDefault(){}})
  assert.ok(text(child.render()).includes(tr('采纳双机建议')))
  await submit();assert.equal(child.calls.length,0)
  set(input(tr('统一服务模型名')),'my-model')
  const page=tree().find(n=>n.type==='label'&&text(n).includes(tr('每个 KV 页的 token 数')))
  assert.equal(Boolean(page),Boolean(unequal&&!merge))
  if(merge)assert.ok(text(child.render()).includes(tr('按来源核对两个 Prefill rank 写入同一 Decode rank 的数据')))
  if(page)set(nodes(page).find(n=>n.type==='select'),'4')
  const online=input(tr('验收通过后允许在线请求'))
  if(proposal.proposed_transport==='ssh_tcp'&&!unequal){
    assert.equal(online.props.checked,false);online.props.onChange({target:{checked:true}})
  }else{assert.equal(online,undefined);assert.equal(input(tr('启用 Decode 设备前缀缓存')),undefined)}
  const evidence=()=>input(tr('按请求保存并发 KV 传输证据'))
  if(concurrent){
    const other=fixture(()=>assert.fail('No draft was submitted'),'PairDraftAdoption',
      {...offer,proposal:{...proposal,next_checks:['verify_site_backend','compose_pair_draft']}},language)
    const otherControls=()=>nodes(other.render()).filter(n=>n.type==='label')
    nodes(otherControls().find(n=>text(n).trim()===tr('验收通过后允许在线请求'))).find(n=>n.type==='input').props.onChange({target:{checked:true}})
    assert.ok(!otherControls().some(n=>text(n).includes(tr('按请求保存并发 KV 传输证据'))))
    assert.equal(evidence().props.checked,false);evidence().props.onChange({target:{checked:true}})
    const prefix=()=>input(tr('启用 Decode 设备前缀缓存'))
    prefix().props.onChange({target:{checked:true}});assert.equal(evidence(),undefined)
    prefix().props.onChange({target:{checked:false}});assert.equal(evidence().props.checked,false)
    evidence().props.onChange({target:{checked:true}})
  }else assert.equal(evidence(),undefined)
  for(const [i,role] of ['prefill','decode'].entries()){
   const fields=()=>nodes(tree().find(n=>n.type==='fieldset'&&text(n.children[0])===role+' · '+servers[i].id))
   set(input(tr('节点专用 IPv4'),fields()),'10.6.0.'+(i+1))
   for(const [j,k] of (i?['api']:['api','bootstrap','router']).entries())set(input(tr('端口')+' · '+k,fields()),String(30000+j))
   if(proposal.proposed_transport==='rdma')set(nodes(fields().find(n=>n.type==='label'&&text(n).includes(tr('RDMA 设备名')))).find(n=>n.type==='input'),'hca0,hca1')
  }
  const first=submit();await submit();assert.equal(child.calls.length,1)
  release();await first;await submit()
  assert.deepEqual(jumps,[]);assert.ok(text(child.render()).includes(tr('返回的准备状态与当前方案不一致。请重新读取。')))
  await submit();assert.deepEqual(child.calls[1].payload,child.calls[2].payload)
  assert.deepEqual(child.calls[0].payload,child.calls[1].payload)
  const sent=child.calls[1].payload
  assert.equal(sent.expected_digest,proposal.adoption_sha256)
  assert.equal(sent.plan.pd_online_serving,proposal.proposed_transport==='ssh_tcp'&&!unequal?true:undefined)
  assert.equal(sent.plan.pd_decode_radix_cache,undefined)
  assert.equal(sent.plan.pd_online_protocol,concurrent?'pd-sse-v3':undefined)
  assert.equal(sent.plan.pd_page_size,unequal&&!merge?4:undefined)
  assert.equal(sent.plan.pd_aux_protocol,merge?'source_rank_v1':undefined)
  assert.equal(sent.plan.pd_memory_fraction,0.45);assert.equal(sent.plan.max_concurrency,proposal.max_concurrency);assert.equal(sent.plan.duration_seconds,600)
  assert.deepEqual(Array.from(sent.plan.nodes,n=>[n.server_id,...n.gpu_ids,n.model_asset,n.image_asset,n.limits.memory_gib]),[['left',...(merge?[0,2,3,6]:[2,4]),'m0','i0',12],['right',...(unequal&&!merge?[0,2,3,6]:[3,5]),'m1','i1',12]])
  assert.equal(sent.plan.nodes[0].rdma_devices.length,proposal.proposed_transport==='rdma'?2:0)
  assert.equal(sent.plan.nodes[0].ports.router,30002);assert.equal(sent.plan.nodes[1].address,'10.6.0.2')
  assert.deepEqual(jumps,['a'.repeat(32)])
  assert.ok(text(child.render()).includes(tr('已保存待审阅的双机草稿')))
  assert.ok(!JSON.stringify(selection.calls).includes('10.6.0.'))
 }
})

test('resource selection shows scoped PCP eligibility without creating an executable placement',async()=>{
 for(const language of ['en','zh']){
  const tr=key=>language==='en'?english[key]:key
  const checks=[{server_id:'node-a',model_asset:'mla',image_asset:'pcp-image',engine_version:'0.35.0',reason:'pcp_mla_capacity_and_capture_unverified'},
   {server_id:'outside-site',model_asset:'other-model',image_asset:'outside-image',reason:'pcp_version_unsupported'}]
  const ui=fixture((_,args)=>({ok:true,value:{model_asset:args.model_asset,deployment_advice:{model_asset:'mla',objective:args.objective,
   context_length:args.context_length,concurrency:1,preferred:null,alternatives:[],status:'needs_evidence',blocking_checks:[],next_experiment:'verify_capacity',
   experiment_protocol:{ttft_slo_ms:null},prefill_context_checks:checks}}}),'PDRecommendation',
   {tasks:[],models:[{id:'mla'}],servers:[{id:'node-a'}],openDraft(){}},language)
  const tree=()=>nodes(ui.render())
  tree().find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:'mla'}})
  tree().find(n=>n.type==='input'&&n.props.min===512&&n.props.max===262144).props.onChange({target:{value:'8192'}})
  await tree().find(n=>n.type==='button'&&text(n)===tr('比较当前条件')).props.onClick()
  const rendered=text(ui.render())
  assert.ok(rendered.includes(tr('Prefill 上下文并行适用范围'))&&rendered.includes('node-a · mla · pcp-image · vLLM 0.35.0'))
  assert.ok(rendered.includes(tr('模型和镜像参数满足已核对的 MLA 静态条件，仍缺 MLA 缓存容量及逐 rank 切分与通信实测。')))
  assert.ok(!rendered.includes('outside-image')&&!rendered.includes(tr('资源申请草案')))
 }
})

test('FlashMLA task and comparison evidence distinguishes the short probe from the workload cache budget',()=>{
 for(const language of ['zh','en']){
  const tr=x=>language==='en'?english[x]??x:x
  const value={input_tokens:32,output_tokens:2,decode_owner_rank:0,replicated_kv_layers:3,kv_replica_ranks:[0,1],cache_sha256_by_phase:['a'.repeat(64),'b'.repeat(64)]}
  const budgets=[0,1].map(rank=>({rank,allocated_kv_bytes:6000,required_kv_bytes:5500}))
  const show=(v,b)=>text(fixture(()=>{},'PcpMeasurement',{value:v,budgets:b},language).render())
  const rendered=show(value,budgets)
  assert.ok(rendered.includes(tr('探针输入／输出 token')+' · 32 / 2')&&rendered.includes(tr('两卡均已核对的 KV 层数')+' · 3'))
  assert.ok(rendered.includes('Rank 1')&&rendered.includes('6000 / 5500'))
  for(const bad of [show({...value,kv_replica_ranks:[0,0]},budgets),show(value,budgets.slice(1)),show(value,[budgets[0],{...budgets[1],allocated_kv_bytes:30}])]){
   assert.ok(bad.includes(tr('缺测'))&&!bad.includes('6000 / 5500'))
  }
 }
})

test('resource selection opens the matching CUDA Ray draft for review in both languages',async()=>{
 for(const language of ['en','zh']){
  const tr=key=>language==='en'?english[key]:key,id='a'.repeat(32),opened=[]
  const servers=[{id:'head-node'},{id:'worker-node'}]
  const row={topology:'vllm_ray',engine:'vllm',basis:'reviewed_draft',source_task_id:id,ready_for_execution:false,
   static_review_passed:true,required_checks:['review_ray_site'],tensor_parallel_size:2,total_gpus:2,
   context_length:2048,max_concurrency:4,mem_fraction_static:0.4,memory_parameter:'--gpu-memory-utilization',
   nodes:servers.map((s,i)=>({server_id:s.id,role:i?'worker':'head',gpu_ids:[i],image_asset:'image-'+i,model_asset:'model-'+i}))}
  const advice={model_asset:'model-0',objective:'resource_efficiency',context_length:1024,concurrency:1,preferred:row,alternatives:[],
   status:'baseline_available',blocking_checks:[],experiment_protocol:{ttft_slo_ms:null},next_experiment:'review_ray_site'}
  const ui=fixture(()=>({ok:true,value:{model_asset:'model-0',deployment_advice:advice}}),'PDRecommendation',
   {tasks:[],models:[{id:'model-0'}],servers,openDraft:key=>opened.push(key)},language)
  const tree=()=>nodes(ui.render()),button=label=>tree().find(n=>n.type==='button'&&text(n)===tr(label))
  tree().find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:'model-0'}})
  await button('比较当前条件').props.onClick()
  for(const words of ['跨机 Ray 张量并行','审阅 Ray 草稿，核验两端的专用网络与 GPU','Ray 头节点','Ray 工作节点','最大并发']){
   assert.ok(tr(words)&&text(ui.render()).includes(tr(words)),words)
  }
  button('查看方案准备状态').props.onClick()
  assert.deepEqual(opened,[id])
  for(const invalid of [{ready_for_execution:true},{source_task_id:'invalid'},{context_length:512},{nodes:[row.nodes[0],row.nodes[0]]}]){
   advice.preferred={...row,...invalid}
   await button('比较当前条件').props.onClick()
   assert.ok(tree().some(n=>n.props.role==='alert'))
   assert.ok(!button('查看方案准备状态'))
  }
  assert.ok(ui.calls.every(c=>c.op==='distributed-readiness'))
 }
})
test('server comparison sends the selected engine and exact nodes and explains incompatible observations',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='en'?english[key]:key,servers=['first-site','second-site','outside-site'].map(id=>({id,label:id}))
  const ui=fixture((op,args)=>({ok:true,value:{model_asset:args.model_asset,deployment_advice:{objective:args.objective,context_length:1024,concurrency:1,
   status:'needs_evidence',preferred:null,alternatives:[],blocking_checks:[],next_experiment:'verify_capacity',comparison_engine:args.comparison_engine,
   experiment_protocol:{ttft_slo_ms:null},layout_comparison:{status:'not_comparable',comparison_scope:'across_servers',comparison_engine:args.comparison_engine,
    reason:'measurement_origin_mismatch',total_layouts:2,tested_layouts:2,objective:args.objective,metric:'gpu_seconds_per_success',context_length:1024,concurrency:1}}}}),
   'PDRecommendation',{servers,models:[{id:'weights'}],tasks:[],openDraft(){}},language)
  const tree=()=>nodes(ui.render())
  tree().find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:'weights'}})
  for(const server of servers.slice(0,2))tree().find(n=>n.props.type==='checkbox'&&n.props.value===server.id).props.onChange({target:{checked:true}})
  tree().find(n=>n.type==='select'&&n.props['aria-label']===tr('实测比较使用的引擎')).props.onChange({target:{value:'vllm'}})
  await tree().find(n=>n.type==='button'&&text(n)===tr('比较当前条件')).props.onClick()
  assert.deepEqual(JSON.parse(JSON.stringify(ui.calls[0])),{op:'distributed-readiness',payload:{
   model_asset:'weights',server_ids:['first-site','second-site'],objective:'resource_efficiency',comparison_engine:'vllm'}})
  assert.ok(text(ui.render()).includes(tr('计时客户端或连接方式不同，请用同一客户端和连接方式重新测量。')))
 }
})
test('deployment advice uses the selected nodes and returns a reviewable baseline without deploying',async()=>{
 for(const [locale,copy] of [['en',['First configuration to test','Single-node tensor parallelism','Compare goodput at the same latency target','Download resource request draft']],
                            ['zh',['建议先测的方案','单机张量并行','在相同延迟目标下比较有效吞吐','下载资源申请草案']]]){
  const servers=['lab-one','lab-two','lab-three'].map((id,i)=>({id,label:'Machine '+i}))
  const tr=key=>locale==='en'?english[key]:key
  let finish
  const ui=fixture(()=>new Promise(resolve=>{finish=resolve}),'PDRecommendation',{tasks:[],models:[{id:'weights'}],servers,openDraft(){}},locale)
  const tree=()=>nodes(ui.render()), button=(en,zh)=>tree().find(n=>n.type==='button'&&text(n)===(locale==='en'?en:zh))
  const model=()=>tree().find(n=>n.type==='input'&&n.props.list)
  const toggle=(id,checked)=>tree().find(n=>n.props.type==='checkbox'&&n.props.value===id).props.onChange({target:{checked}})
  const compare=()=>button('Compare current conditions','比较当前条件').props.onClick()
  const options=()=>tree().find(n=>n.type==='details'&&n.props['aria-label']===tr('节点、负载与传输'))
  assert.ok(!options().props.open)
  assert.equal(nodes(options()).filter(n=>n.type==='input'&&n.props.type==='checkbox').length,3)
  assert.ok(!nodes(options()).some(n=>n.props.list)&&!text(options()).includes(tr('比较当前条件')))
  model().props.onChange({target:{value:'weights'}})
  tree().find(n=>n.type==='select'&&n.props.value==='resource_efficiency').props.onChange({target:{value:'throughput'}})
  toggle('lab-two',true)
  assert.ok(text(options().children[0]).includes(tr('候选节点')+' 1'))
  assert.equal(ui.calls.length,0)
  let next=compare();await compare()
  assert.deepEqual(JSON.parse(JSON.stringify(ui.calls[0].payload)),{model_asset:'weights',server_ids:['lab-two'],objective:'throughput'})
  const node={server_id:'lab-two',role:'engine',gpu_ids:[2,4],model_asset:'weights',image_asset:'verified-image'}
  const plan={kind:'deploy_verify',machine_id:node.server_id,gpu_ids:node.gpu_ids,model_asset:node.model_asset,image_asset:node.image_asset,
    serving:{attention_backend:'triton',context_length:2048},workload:{concurrency:[2]}}
  const evidence={observation_digest:'a'.repeat(64),model_manifest_sha256:'b'.repeat(64),image_digest:'sha256:'+'c'.repeat(64),model_revision:3,image_revision:2}
  const proposal={plan,limits:{cpu_cores:4,duration_seconds:300},reason:'Measure the fixed workload',recommendation_evidence:evidence}
  const candidate={topology:'single_node_tp',engine:'sglang',nodes:[node],tensor_parallel_size:2,mem_fraction_static:0.7,memory_parameter:'--mem-fraction-static',total_gpus:2,basis:'capacity_estimate',proposal_template:proposal}
  const alternative={...candidate,engine:'vllm',nodes:[{...node,image_asset:'verified-vllm'}],proposal_template:null,memory_parameter:'--gpu-memory-utilization'}
  const result={model_asset:'weights',model_manifest_digest:evidence.model_manifest_sha256,next_checks:['verify_peer_model'],
    nodes:[{server_id:node.server_id,next_checks:['review_policy']}],deployment_advice:{objective:'throughput',status:'baseline_available',preferred:candidate,alternatives:[alternative],
    experiment_protocol:{ttft_slo_ms:null,needs_ttft_slo:true},blocking_checks:[],context_length:2048,concurrency:2,next_experiment:'compare_goodput'}}
  finish({ok:true,value:result});await next
  for(const label of [...copy,'lab-two','GPU 2, 4','TP 2','0.7','verified-image','triton','--mem-fraction-static','--gpu-memory-utilization',
    locale==='en'?'Fraction of total device memory':'设备总显存使用比例'])assert.ok(text(ui.render()).includes(label),label)
  const pd=tree().find(n=>n.type==='details'&&n.children[0].type==='summary'&&text(n.children[0])===(locale==='en'?english['双机 PD 的准备条件与历史记录']:'双机 PD 的准备条件与历史记录'))
  assert.ok(pd&&!pd.props.open)
  assert.ok(text(pd).includes(locale==='en'?english['核对节点权限和配额']:'核对节点权限和配额'))
  const advice=tree().find(n=>n.type==='section'&&n.props['aria-label']===tr('部署建议'))
  const candidateCard=nodes(advice).find(n=>n.type==='section'&&n.children.some(c=>c?.type==='h5'))
  assert.ok(candidateCard.children.some(n=>n?.type==='button'&&text(n)===copy[3]))
  assert.ok(candidateCard.children.some(n=>n?.type==='details'&&!n.props.open&&text(n).includes('--mem-fraction-static')))
  assert.ok(!text(advice).includes(locale==='en'?english['在另一个节点核验内容相同的模型']:'在另一个节点核验内容相同的模型'))
  assert.ok(text(advice).includes(locale==='en'?english['请设置首 token 延迟目标，以测量每秒达标请求。']:'请设置首 token 延迟目标，以测量每秒达标请求。'))
  button('Download resource request draft','下载资源申请草案').props.onClick()
  assert.deepEqual(JSON.parse(await ui.downloads[0].blob.text()),proposal);assert.equal(ui.calls.length,1)
  const threshold=()=>tree().find(n=>n.type==='input'&&n.props.max===600000)
  for(const invalid of ['0','-5','600001']){
   threshold().props.onChange({target:{value:invalid}})
   assert.equal(button('Compare current conditions','比较当前条件').props.disabled,true)
  }
  threshold().props.onChange({target:{value:'125.5'}})
  toggle('lab-one',true);toggle('lab-three',true);next=compare()
  assert.equal(ui.calls[1].payload.ttft_slo_ms,125.5)
  assert.deepEqual(Array.from(ui.calls[1].payload.server_ids),['lab-two','lab-one','lab-three'])
  button('Use all nodes','比较全部节点').props.onClick()
  finish({ok:true,value:result});await next
  assert.ok(!text(ui.render()).includes(copy[0]),'old three-node query returned after the filter was cleared')
  next=compare();assert.deepEqual(Array.from(ui.calls[2].payload.server_ids),[])
  finish({ok:true,value:{model_asset:'weights',deployment_advice:{...result.deployment_advice,experiment_protocol:{ttft_slo_ms:125.5,needs_ttft_slo:false},status:'needs_evidence',preferred:null,
    alternatives:[],blocking_checks:['verify_serving_image','inspect_cache_layout'],next_experiment:'verify_capacity'}}});await next
  const body=text(ui.render())
  assert.ok(body.includes(locale==='en'?'Verify a compatible serving image':'核验兼容的推理镜像'))
  assert.ok(body.includes(locale==='en'?'Verify device capacity and the model footprint':'核验设备容量与模型占用'))
  assert.ok(body.includes((locale==='en'?english['首 token 延迟目标（毫秒）']:'首 token 延迟目标（毫秒）')+' 125.5'))
  assert.ok(!body.includes(copy[0]));assert.deepEqual(ui.calls.map(c=>c.op),Array(3).fill('distributed-readiness'))
  threshold().props.onChange({target:{value:''}});toggle('lab-one',true)
  for(const response of [result,{...result,model_manifest_digest:'c'.repeat(64)},
    {...result,deployment_advice:{...result.deployment_advice,experiment_protocol:{ttft_slo_ms:7}}}]){
   next=compare();finish({ok:true,value:response});await next
   assert.ok(tree().some(n=>n.props.role==='alert'));assert.ok(!tree().some(n=>n.type==='button'&&text(n)===copy[3]))
   if(response===result)toggle('lab-two',true)
  }
  button('Use all nodes','比较全部节点').props.onClick()
  const foreign={...alternative,nodes:[{...node,server_id:'unregistered'}]}
  next=compare();finish({ok:true,value:{...result,deployment_advice:{...result.deployment_advice,alternatives:[foreign]}}});await next
  assert.ok(tree().some(n=>n.props.role==='alert'))
  assert.ok(!tree().some(n=>n.type==='button'&&text(n)===copy[3]))
 }
})
test('single-node capacity estimates submit the reviewed workload once and open its own resource approval',async()=>{
 for(const [language,engine,custom] of [['en','vllm',true],['zh','sglang',true],['en','vllm',false],['zh','sglang',false],['zh','vllm',false]]){
  const tr=k=>language==='zh'?k:english[k],root='ordinary-trial',node={server_id:server.id,role:'serve',gpu_ids:[2,4],model_asset:'weights',image_asset:engine}
  const memory=custom?0.74:0.24,context=custom?4354:512,concurrency=2,slo=125
  const recommendedServer={...server,policy:custom?{max_deployment_memory_fraction:.74}:{}}
  const serving={context_length:context,mem_fraction_static:memory,attention_backend:engine==='sglang'?'triton':'auto'}
  const evidence={model_manifest_sha256:'a'.repeat(64),image_digest:'sha256:'+'b'.repeat(64),observation_digest:'c'.repeat(64),
   ...(custom?{input_tokens:4096,output_tokens:256}:{})}
  const workload={input_lengths:[custom?4096:context-48-(engine==='sglang'?2:0)],max_new_tokens:custom?256:48,concurrency:[concurrency],requests_per_case:4}
  const plan={kind:'deploy_verify',title:'Inference baseline',goal:'Measure quality, latency and throughput at the selected load.',
   machine_id:node.server_id,model_asset:node.model_asset,image_asset:node.image_asset,gpu_ids:node.gpu_ids,serving,workload,ttft_slo_ms:slo,deadline_seconds:120}
  const limits={cpu_cores:2,memory_gib:4,disk_gib:1,duration_seconds:120},reason='Measure a resource-matched baseline.'
  const proposal={plan,limits,reason,recommendation_evidence:evidence}
  const candidate={basis:'capacity_estimate',topology:'single_node_tp',engine,nodes:[node],total_gpus:2,tensor_parallel_size:2,
   mem_fraction_static:memory,memory_parameter:engine==='sglang'?'--mem-fraction-static':'--gpu-memory-utilization',proposal_template:proposal}
  const advice={objective:'throughput',status:'baseline_available',preferred:candidate,alternatives:[],blocking_checks:[],context_length:context,
   concurrency,...(custom?{input_tokens:4096,output_tokens:256}:{}),experiment_protocol:{ttft_slo_ms:slo},next_experiment:'compare_goodput'}
  const saved={...proposal,plan:{strategy:'auto',candidate_ids:[],performance_required:true,...plan},id:'9'.repeat(32),digest:'8'.repeat(64),
   root_session:root,server_id:node.server_id,status:'pending',review_expires_at:Date.now()/1000+120,assets:{image:{engine}}}
  let receipt=saved,opened,loseResponse=true
  const ui=fixture(op=>{
   if(op==='distributed-readiness')return {ok:true,value:{model_asset:'weights',model_manifest_digest:evidence.model_manifest_sha256,deployment_advice:advice}}
   if(op==='new-session')return {ok:true,value:{sessionId:root}}
   assert.equal(op,'resource-propose')
   if(loseResponse){loseResponse=false;throw new Error('Lost response')}
   return {ok:true,value:receipt}
  },'PDRecommendation',{tasks:[],servers:[recommendedServer],models:[{id:'weights'}],openProposal:r=>opened=r},language)
  const tree=()=>nodes(ui.render()),button=key=>tree().find(n=>n.type==='button'&&text(n)===tr(key))
  const set=(control,value)=>control.props.onChange({target:{value}}),compare=()=>button('比较当前条件').props.onClick()
  set(tree().find(n=>n.props.list),'weights');set(tree().find(n=>n.props['aria-label']===tr('部署目标')),'throughput')
  if(custom){
   set(tree().find(n=>n.type==='input'&&n.props.max===16384),'4096')
   set(tree().find(n=>n.type==='input'&&n.props.max===512),'256')
  }
  set(tree().find(n=>n.props.max===600000),String(slo));await compare()
  const stale=button('提交部署试跑申请').props.onClick
  if(custom){
   recommendedServer.policy.max_deployment_memory_fraction=.73
   assert.equal(button('提交部署试跑申请'),undefined)
   assert.ok(text(ui.render()).includes(tr('单机部署显存比例超过节点所有者上限')))
   await stale()
   assert.deepEqual(ui.calls.map(c=>c.op),['distributed-readiness'])
   recommendedServer.policy.max_deployment_memory_fraction=.74
  }
  set(tree().find(n=>n.props.list),'unrelated');await stale()
  assert.deepEqual(ui.calls.map(c=>c.op),['distributed-readiness'])
  if(custom)assert.deepEqual([ui.calls[0].payload.input_tokens,ui.calls[0].payload.output_tokens],[4096,256])
  set(tree().find(n=>n.props.list),'weights')
  if(custom){
   candidate.proposal_template={...proposal,recommendation_evidence:{...evidence,input_tokens:4095}}
   await compare();assert.equal(button('提交部署试跑申请'),undefined);assert.equal(button('下载资源申请草案'),undefined)
  }
  for(const change of [{serving:{...serving,mem_fraction_static:0.45}},{serving:{...serving,context_length:1024}},
   {workload:undefined},{workload:{...workload,concurrency:[3]}},{workload:{...workload,max_new_tokens:64}},
   {deadline_seconds:240},{ttft_slo_ms:70}]){
   candidate.proposal_template={...proposal,plan:{...plan,...change}};await compare()
   assert.equal(button('提交部署试跑申请'),undefined)
   if(custom&&('workload' in change)&&change.workload?.max_new_tokens!==256)assert.equal(button('下载资源申请草案'),undefined)
   else assert.ok(button('下载资源申请草案'))
  }
  candidate.proposal_template={...proposal,limits:{cpu_cores:2,duration_seconds:120}};await compare()
  button('下载资源申请草案').props.onClick()
  assert.equal(button('提交部署试跑申请'),undefined)
  assert.deepEqual(JSON.parse(await ui.downloads[0].blob.text()),candidate.proposal_template)
  if(engine==='vllm'){
   const layers=custom?[5,2,4]:[5,6],gpu_ids=custom?[4,2,7]:[4,2]
   const layout={tensor_parallel_size:1,pipeline_parallel_size:layers.length,pipeline_layers:layers}
   const ppPlan={...plan,gpu_ids,serving:{...serving,parallel:layout}}
   const boundaries=[0]
   for(const length of layers)boundaries.push(boundaries.at(-1)+length)
   const geometry={placement:'planned',world_size:layers.length,pipeline_layers:layers,ranks:gpu_ids.map((gpu_id,rank)=>({rank,gpu_id,server_id:node.server_id,
    pipeline_rank:rank,layer_start:boundaries[rank],layer_end:boundaries[rank+1]}))}
   const budget={basis:'dense_safetensors_v1',profile_sha256:'f'.repeat(64),static_mib_by_rank:custom?[1800.375,2600.75,1700]:[1800.375,2600.75]}
   const pp={...candidate,total_gpus:gpu_ids.length,nodes:[{...node,gpu_ids}],topology:'single_node_pp',tensor_parallel_size:1,parallel_layout:geometry,
    pipeline_memory:budget,proposal_template:{...proposal,plan:ppPlan}}
   const frozen={...saved,plan:ppPlan,assets:{image:{engine},parallel_layout:geometry},pipeline_memory:budget}
   const catalog={assets:{models:[],images:[],machines:[]},servers:[],proposals:[frozen],audit:[]}
   const review=fixture(()=>({ok:true,value:catalog}),'Resources',{},language)
   review.render();await settle()
   const detail=tree=>nodes(tree).filter(n=>n.type==='details').find(n=>n.children[0]?.type==='summary'&&text(n.children[0])===tr('流水线逐卡显存预算'))
   const verifyText=(tree,expected)=>{const panel=detail(tree);assert.ok(panel);for(const value of expected)assert.ok(text(panel).includes(value),value)}
   advice.preferred=pp;await compare();assert.ok(button('提交部署试跑申请'))
   for(const tree of [ui.render(),review.render()])verifyText(tree,[tr('依据权重张量头和流水线分层估算。'),'Rank 0 · GPU 4 · PP 0 · 1800.38 MiB','Rank 1 · GPU 2 · PP 1 · 2600.75 MiB'])
   if(custom)for(const tree of [ui.render(),review.render()])verifyText(tree,['Rank 2 · GPU 7 · PP 2 · 1700.00 MiB'])
   for(const bad of [{...budget,static_mib_by_rank:[9]}, {...budget,profile_sha256:'bad'}, {...budget,basis:'unknown'}]){
    pp.pipeline_memory=bad;frozen.pipeline_memory=bad;await compare()
    assert.equal(button('提交部署试跑申请'),undefined)
    for(const tree of [ui.render(),review.render()])verifyText(tree,[tr('预算与当前卡序或分层无法核对。')])
    assert.equal(nodes(review.render()).find(n=>n.type==='button'&&text(n)===tr('批准此方案一次')).props.disabled,true)
   }
   frozen.pipeline_memory=pp.pipeline_memory={basis:'whole_model_fallback',static_mib_by_rank:gpu_ids.map(()=>999)};await compare()
   for(const tree of [ui.render(),review.render()])verifyText(tree,[tr('缺少逐层权重记录，沿用整模型的保守估算。'),'GPU 2 · PP 1 · 999.00 MiB'])
   delete pp.pipeline_memory;delete frozen.pipeline_memory;await compare()
   assert.ok(button('提交部署试跑申请'))
   for(const tree of [ui.render(),review.render()])verifyText(tree,[tr('此记录未保存逐卡预算。')])
   assert.equal(nodes(review.render()).find(n=>n.type==='button'&&text(n)===tr('批准此方案一次')).props.disabled,false)
   for(const change of [{topology:'single_node_dcp'},{tensor_parallel_size:2},{parallel_layout:{...geometry,ranks:[...geometry.ranks].reverse()}},
    {parallel_layout:{...geometry,pipeline_layers:[4,7]}}]){
    advice.preferred={...pp,...change};await compare();assert.equal(button('提交部署试跑申请'),undefined)
   }
   advice.preferred=candidate
  }
  candidate.proposal_template=proposal;await compare()
  const submit=button('提交部署试跑申请').props.onClick;await Promise.all([submit(),submit()])
  assert.ok(text(ui.render()).includes('Lost response'))
  for(const damage of [{root_session:'other-root'},{limits:{...limits,cpu_ids:[1]}},
    {plan:{...saved.plan,gpu_ids:[4,2]}},{plan:{...saved.plan,serving:{...serving,mem_fraction_static:0.55}}}]){
   receipt={...saved,...damage};await button('提交部署试跑申请').props.onClick()
   assert.ok(text(ui.render()).includes(tr('请重新核对部署试跑申请的会话与回执。')))
   assert.equal(button('查看这份部署试跑申请'),undefined)
  }
  receipt=saved;await button('提交部署试跑申请').props.onClick();button('查看这份部署试跑申请').props.onClick()
  assert.deepEqual({...opened},{id:saved.id,root_session:root})
  const sent=ui.calls.filter(c=>c.op==='resource-propose')
  assert.equal(sent.length,6);assert.equal(new Set(sent.map(c=>c.payload.request_id)).size,1)
  assert.ok(sent.every(c=>c.payload.session_id===root));assert.equal(ui.calls.filter(c=>c.op==='new-session').length,1)
  assert.deepEqual(JSON.parse(JSON.stringify(sent[0].payload)),{...proposal,session_id:root,request_id:sent[0].payload.request_id})
  const catalog={assets:{machines:[],models:[],images:[]},servers:[],audit:[],proposals:[{...saved,id:'7'.repeat(32),root_session:'other-root'},saved]}
  const review=fixture(op=>({ok:true,value:op==='resource-catalog'?catalog:{}}),'Resources',{sessionId:root,proposalId:opened.id},language)
  review.render();await settle()
  const card=nodes(review.render()).find(n=>n.props['aria-label']===tr('当前部署试跑申请')+' '+saved.id)
  for(const value of [tr('单机推理基线'),tr('用当前资源测量推理基线。'),'GPU 2,4',context+' tokens',tr('目标并发')+' 2',tr('授权时限 秒')+' 120',
   tr(engine==='vllm'?'设备总显存使用比例':'静态显存比例')+' '+memory])assert.ok(text(card).includes(value),value)
  await nodes(card).find(n=>n.type==='button'&&text(n)===tr('批准此方案一次')).props.onClick()
  const decision=review.calls.find(c=>c.op==='resource-decision')
  assert.equal(decision.payload.proposal_id,saved.id);assert.equal(decision.payload.expected_digest,saved.digest)
  assert.ok(!review.calls.some(c=>c.op==='resource-execute'))
 }
})

test('MLA PCP recommendation, adoption and resource review bind each physical rank and its workload budget',async()=>{
 for(const language of ['zh','en']){
  const tr=k=>language==='zh'?k:english[k],model='deepseek',image='cuda-vllm',root='pcp-session',gpu_ids=[4,2]
  const evidence={model_manifest_sha256:'a'.repeat(64),image_digest:'sha256:'+'b'.repeat(64),observation_digest:'c'.repeat(64)}
  const node={role:'serve',server_id:server.id,gpu_ids,model_asset:model,image_asset:image}
  const layout={tensor_parallel_size:1,prefill_context_parallel_size:2}
  const plan={kind:'deploy_verify',title:'Inference baseline',goal:'Measure quality at the selected load.',machine_id:server.id,gpu_ids,
   model_asset:model,image_asset:image,deadline_seconds:120,serving:{context_length:8192,attention_backend:'flashmla',disable_cuda_graph:true,mem_fraction_static:0.3,parallel:layout},
   workload:{input_lengths:[1024],max_new_tokens:48,concurrency:[2],requests_per_case:4}}
  const proposal={plan,limits:{cpu_cores:2,memory_gib:4,disk_gib:1,duration_seconds:120},reason:'Measure a resource-matched baseline.',recommendation_evidence:evidence}
  const geometry={placement:'planned',world_size:2,ranks:gpu_ids.map((gpu_id,rank)=>({gpu_id,rank,prefill_context_rank:rank,server_id:server.id}))}
  const placement={machine_fingerprint:'f'.repeat(64),devices:gpu_ids.map(gpu_id=>({gpu_id,uuid:'GPU-00000000-0000-0000-0000-00000000000'+gpu_id,compute_capability:[9,0]}))}
  const capacity={model_manifest_sha256:evidence.model_manifest_sha256,image_digest:evidence.image_digest,context_length:8192,concurrency:2,
   ...layout,cache_dtype:'torch.bfloat16',cache_block_size:64,layers:4,required_cache_blocks:257,cache_bytes_per_block_per_rank:294912,
   required_kv_bytes_per_rank:257*294912,planning_static_mib_per_rank:1200.5,planning_instance_mib_per_rank:3248.5}
  const row={topology:'single_node_pcp',basis:'capacity_estimate',engine:'vllm',nodes:[node],total_gpus:2,tensor_parallel_size:1,parallel_layout:geometry,
   mla_pcp_capacity:capacity,mla_pcp_placement:placement,mem_fraction_static:0.3,memory_parameter:'--gpu-memory-utilization',proposal_template:proposal}
  const advice={objective:'resource_efficiency',preferred:row,alternatives:[],blocking_checks:[],context_length:8192,concurrency:2,
   status:'baseline_available',next_experiment:'compare_goodput'}
  const saved={...proposal,root_session:root,server_id:server.id,id:'8'.repeat(32),digest:'7'.repeat(64),capacity_rule:'vllm-035-mla-pcp-budget-v1',
   status:'pending',review_expires_at:Date.now()/1000+120,mla_pcp_capacity:capacity,mla_pcp_placement:placement,
   assets:{image:{engine:'vllm',platform:'cuda',environment:{packages:{vllm:'0.35.0'}},digest:evidence.image_digest},
    model:{manifest_digest:evidence.model_manifest_sha256},parallel_layout:geometry}}
  let receipt=saved,opened
  const ui=fixture(op=>{
   if(op==='distributed-readiness')return {ok:true,value:{model_asset:model,model_manifest_digest:evidence.model_manifest_sha256,deployment_advice:advice}}
   if(op==='new-session')return {ok:true,value:{sessionId:root}}
   assert.equal(op,'resource-propose');return {ok:true,value:receipt}
  },'PDRecommendation',{models:[{id:model}],servers:[server],tasks:[],openProposal:r=>opened=r},language)
  const catalog={servers:[],assets:{models:[],images:[],machines:[]},proposals:[saved],audit:[]}
  const review=fixture(()=>({ok:true,value:catalog}),'Resources',{},language)
  review.render();await settle()
  const button=(view,key)=>nodes(view.render()).find(n=>n.type==='button'&&text(n)===tr(key))
  nodes(ui.render()).find(n=>n.props.list).props.onChange({target:{value:model}})
  const compare=()=>button(ui,'比较当前条件').props.onClick()
  await compare()
  const panel=view=>nodes(view.render()).find(n=>n.type==='details'&&text(n.children[0])===tr('MLA PCP 逐卡预算与算力'))
  for(const view of [review,ui]){
   const details=panel(view);assert.ok(details)
   for(const [rank,card] of placement.devices.entries()){
    const line=nodes(details).find(n=>n.type==='p'&&text(n).includes('Rank '+rank+' · GPU '+card.gpu_id+' · SM 9.0'))
    for(const token of [card.uuid,tr('负载所需 KV')+' 72.28 MiB',tr('计划实例预算下限')+' 3248.50 MiB'])assert.ok(text(line).includes(token),token)
   }
  }
  assert.equal(button(review,'批准此方案一次').props.disabled,false)
  for(const change of [{mla_pcp_capacity:{...capacity,required_kv_bytes_per_rank:42}},{mla_pcp_placement:{...placement,devices:[...placement.devices].reverse()}},{mla_pcp_placement:null}]){
   advice.preferred={...row,...change};catalog.proposals=[{...saved,...change}];await compare()
   assert.equal(button(ui,'提交部署试跑申请'),undefined)
   for(const view of [review,ui])assert.ok(text(panel(view)).includes(tr('无法核对两张卡的身份、算力或逐卡预算。')))
   assert.equal(button(review,'批准此方案一次').props.disabled,true)
  }
  advice.preferred=row;await compare()
  for(const change of [{mla_pcp_placement:{...placement,devices:[placement.devices[0],{...placement.devices[1],compute_capability:[9,1]}]}},
   {mla_pcp_capacity:{...capacity,planning_static_mib_per_rank:1210.5,planning_instance_mib_per_rank:3258.5}},{capacity_rule:'vllm-instance-budget-v1'}]){
   receipt={...saved,...change};await button(ui,'提交部署试跑申请').props.onClick()
   assert.ok(text(ui.render()).includes(tr('请重新核对部署试跑申请的会话与回执。')))
   assert.equal(button(ui,'查看这份部署试跑申请'),undefined)
  }
  receipt=saved;await button(ui,'提交部署试跑申请').props.onClick();button(ui,'查看这份部署试跑申请').props.onClick()
  assert.deepEqual({...opened},{id:saved.id,root_session:root})
  catalog.proposals=[{...saved,status:'approved',mla_pcp_capacity:null}]
  assert.equal(button(review,'生成待启动任务').props.disabled,true)
  catalog.proposals=[{...saved,status:'approved'}];assert.equal(button(review,'生成待启动任务').props.disabled,false)
 }
})

test('deployment recommendations show original matching measurements and keep incomplete jobs separate',async()=>{
 for(const language of ['en','zh']){
  const tr=key=>language==='zh'?key:english[key]
  const node={server_id:server.id,role:'serve',gpu_ids:[2],model_asset:'weights',image_asset:'image'}
  const evidence={model_manifest_sha256:'a'.repeat(64),image_digest:'sha256:'+'b'.repeat(64),observation_digest:'c'.repeat(64)}
  const workload={input_lengths:[128],concurrency:[1],max_new_tokens:48}
  const plan={kind:'deploy_verify',machine_id:node.server_id,gpu_ids:[2],model_asset:'weights',image_asset:'image',workload}
  const row={topology:'single_gpu',basis:'capacity_estimate',engine:'sglang',tensor_parallel_size:1,total_gpus:1,nodes:[node],
   proposal_template:{limits:{},plan,reason:'Baseline',recommendation_evidence:evidence}}
  const sample={input_length:128,concurrency:1,expected_output_tokens:48,attempted:4,successful:4,warmup_attempted:2,
   gpu_count:1,elapsed_seconds:3.75,ttft_p95_ms:41,latency_p95_ms:351,output_tokens_per_second:51.2,gpu_seconds_per_success:0.9375}
  const observed={status:'measured',action:'test',server_id:node.server_id,gpu_ids:[2],model_manifest_sha256:evidence.model_manifest_sha256,
   image_digest:evidence.image_digest,task_id:'1'.repeat(32),job_id:'2'.repeat(32),evidence_sha256:'3'.repeat(64),
   launch_job_id:'4'.repeat(32),launch_evidence_sha256:'5'.repeat(64),tp_size:1,quality:{attempted:4,passed:4},cases:[sample]}
  const advice={context_length:1024,concurrency:1,objective:'resource_efficiency',status:'baseline_available',preferred:row,
   alternatives:[],blocking_checks:[],next_experiment:'measure_baseline'}
  const ui=fixture(()=>({ok:true,value:{model_asset:'weights',model_manifest_digest:evidence.model_manifest_sha256,deployment_advice:advice}}),
   'PDRecommendation',{tasks:[],servers:[server],models:[{id:'weights'}],openDraft(){}},language)
  const tree=()=>nodes(ui.render())
  tree().find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:'weights'}})
  async function display(record){
   row.observed_baseline=record
   await tree().find(n=>n.type==='button'&&text(n)===tr('比较当前条件')).props.onClick()
   return text(ui.render())
  }
  const success=await display(observed)
  for(const value of [tr('同配置部署实测'),tr('质量检查')+' 4/4',tr('计时请求')+' 4/4','TTFT P95 41 ms','51.2',observed.job_id])assert.ok(success.includes(value),value)
  for(const invalid of [{gpu_ids:[1]},{server_id:'other'},{image_digest:evidence.model_manifest_sha256},{cases:[{...sample,input_length:64}]},
   {cases:[{...sample,successful:0}]},{cases:[{...sample,attempted:1,successful:1}]},{quality:{passed:1,attempted:1}},
   {cases:[{...sample,latency_p95_ms:9}]},{launch_evidence_sha256:null}])assert.ok(!(await display({...observed,...invalid})).includes(tr('同配置部署实测')))
  const failed=await display({...observed,status:'incomplete',reason:'job_failed',action:'launch',cases:undefined})
  assert.ok(failed.includes(tr('最近同配置作业缺少完整测量'))&&failed.includes(tr('作业执行失败'))&&failed.includes(observed.job_id)&&!failed.includes('TTFT P95 41 ms'))
  tree().find(n=>n.type==='input'&&n.props.max===600000).props.onChange({target:{value:'35'}})
  plan.ttft_slo_ms=35
  advice.experiment_protocol={ttft_slo_ms:35}
  const goodput={ttft_slo_ms:35,met:3,exceeded:1,unmeasured:0,failed:0,requests_per_second:0.8}
  const measured={...observed,ttft_target_met:false,ttft_slo_ms:35,cases:[{...sample,ttft_goodput:goodput}]}
  const withTarget=await display(measured)
  for(const value of ['P95 '+tr('超过目标'),tr('目标内完成')+' 3/4',tr('每秒达标请求')+' 0.8'])assert.ok(withTarget.includes(value),value)
  for(const invalid of [{ttft_target_met:true},{cases:[sample]},{cases:[{...sample,ttft_goodput:{...goodput,met:4}}]}])
   assert.ok(!(await display({...measured,...invalid})).includes(tr('同配置部署实测')))
  const parallel={tensor_parallel_size:1,pipeline_parallel_size:2,pipeline_layers:[5,6]}
  Object.assign(row,{engine:'vllm',topology:'single_node_pp',total_gpus:2,layout_sha256:'6'.repeat(64)})
  node.gpu_ids=plan.gpu_ids=[2,4];plan.serving={parallel}
  const pipeline={...measured,parallel,gpu_ids:node.gpu_ids,layout_sha256:row.layout_sha256,
   rank_evidence_sha256:'7'.repeat(64),cases:measured.cases.map(c=>({...c,gpu_count:2}))}
  assert.ok((await display(pipeline)).includes(tr('同配置部署实测')))
  for(const invalid of [{layout_sha256:'8'.repeat(64)},{rank_evidence_sha256:null},{tp_size:2}]){
   assert.ok(!(await display({...pipeline,...invalid})).includes(tr('同配置部署实测')))
  }
  assert.ok(ui.calls.every(call=>call.op==='distributed-readiness'))
 }
})
test('hybrid capacity explains the weight files and conventional KV estimate for this model and load',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key]
  const digest='a'.repeat(64)
  const capacity={model_manifest_sha256:digest,weights_bytes:68*1024**3,full_attention_layers:10,linear_attention_layers:30,
    full_attention_kv_bytes_per_token_fp16:30720,full_attention_kv_bytes_at_load_fp16:125829120,context_length:2048,concurrency:2,
    unknown:['linear_state_pool','runtime_peak_memory'],next_check:'measure_state_pool'}
  const advice={context_length:2048,concurrency:2,objective:'resource_efficiency',status:'needs_evidence',preferred:null,
    alternatives:[],blocking_checks:['measure_state_pool'],next_experiment:'measure_state_pool',hybrid_capacity:capacity}
  const ui=fixture(()=>({ok:true,value:{model_asset:'weights',model_manifest_digest:digest,deployment_advice:advice}}),
    'PDRecommendation',{tasks:[],servers:[server],models:[{id:'weights'}],openDraft(){}},language)
  const tree=()=>nodes(ui.render()),panel=()=>tree().find(n=>n.props['aria-label']===tr('混合注意力模型容量'))
  tree().find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:'weights'}})
  const compare=()=>tree().find(n=>n.type==='button'&&text(n)===tr('比较当前条件')).props.onClick()
  await compare()
  const size={server_id:server.id,gpu_count:2,nominal_bytes:32*1024**3,weight_bytes:68*1024**3,
    observation_sha256:'b'.repeat(64),manifest_basis:'historical'}
  advice.checkpoint_capacity={model_manifest_sha256:digest,nodes:[size]}
  await compare()
  assert.ok(text(ui.render()).includes(tr('历史清单权重文件')+' 68.00 GiB'))
  assert.ok(text(ui.render()).includes(tr('策略内物理显存')+' 32.00 GiB (2 GPU)'))
  assert.ok(text(ui.render()).includes(tr('权重显存差额')+' 36.00 GiB'))
  size.whole_node={gpu_count:6,nominal_bytes:96*1024**3,minimum_weight_gpu_count:5}
  await compare()
  assert.ok(text(ui.render()).includes(tr('存放权重至少需要的卡数')+' 5'))
  const widthsLabel=tr('通过权重总量和注意力头数初筛的 TP 宽度')
  size.whole_node.attention_tp_widths=[6]
  await compare()
  assert.ok(text(ui.render()).includes(widthsLabel+' 6'))
  size.whole_node.attention_tp_widths=[]
  await compare()
  assert.ok(text(ui.render()).includes(tr('TP1–TP8 中没有宽度同时满足权重总量和注意力头数。')))
  for(const invalid of [[4],[6,6],[7],'6']){
   size.whole_node.attention_tp_widths=invalid
   await compare()
   assert.ok(!text(ui.render()).includes(widthsLabel))
  }
  size.whole_node={gpu_count:4,nominal_bytes:64*1024**3,minimum_weight_gpu_count:null}
  await compare()
  assert.ok(text(ui.render()).includes(tr('全节点显存仍低于权重文件大小')+' 4.00 GiB'))
  for(const corrupt of [{minimum_weight_gpu_count:0},{nominal_bytes:16*1024**3},{gpu_count:1}]){
   advice.checkpoint_capacity.nodes=[{...size,whole_node:{...size.whole_node,...corrupt}}]
   await compare()
   assert.ok(!text(ui.render()).includes(tr('整机物理显存')))
  }
  for(const other of [{...size,server_id:'outside'},{...size,nominal_bytes:size.weight_bytes},{...size,observation_sha256:''}]){
   advice.checkpoint_capacity.nodes=[other]
   await compare()
   assert.ok(!text(ui.render()).includes(tr('历史清单权重文件')))
  }
  advice.checkpoint_capacity={model_manifest_sha256:'d'.repeat(64),nodes:[size]}
  await compare()
  assert.ok(!text(ui.render()).includes(tr('历史清单权重文件')))
  const visible=text(panel())
  assert.equal(panel().type,'details');assert.ok(!panel().props.open)
  for(const value of [tr('权重分片文件总大小'),'68.00 GiB',tr('完整注意力层')+' 10',tr('线性注意力层')+' 30',
    '30720 B/token × 2048 tokens × 2 = 125829120 B (120.00 MiB)',
    tr('以上 KV 按所有并发请求占满上下文估算。线性状态池和运行时显存峰值须在目标设备上测量。')])assert.ok(visible.includes(value),value)
  assert.equal(nodes(panel()).filter(n=>n.type==='button').length,0)
  assert.ok(text(ui.render()).includes(tr('下一项优化实验')+' · '+tr('核对线性状态池的实际槽数和数据类型')))
  for(const other of [undefined,{...capacity,model_manifest_sha256:'b'.repeat(64)},{...capacity,concurrency:1},
    {...capacity,full_attention_kv_bytes_at_load_fp16:1},{...capacity,unknown:[]}]){
   advice.hybrid_capacity=other
   await compare()
   assert.equal(panel(),undefined)
  }
  assert.ok(ui.calls.every(call=>call.op==='distributed-readiness'))
 }
})
test('capacity calibration shows scoped planning requirements and identifies the historical log without enabling execution',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key]
  const digest='a'.repeat(64),run='2'.repeat(32)
  const log={schema:1,source:'sglang_mamba_allocation_log',log_sha256:'f'.repeat(64),
    rows:[{tp_label:0,slots:32,conv_gb_x100:3,ssm_gb_x100:8}]}
  const target={server_id:server.id,model_asset:'weights',model_manifest_sha256:digest,image_asset:'image',image_digest:'sha256:'+'b'.repeat(64),
    engine:'sglang',gpu_ids:[2],observation_digest:'c'.repeat(64),context_length:2048,concurrency:2,
    state_pool_observation:{source_task_id:'1'.repeat(32),run_id:run,recipe_sha256:'d'.repeat(64),state_pool_log:log}}
  const calibration={target_count:1,ready_for_execution:false,targets:[target],required_measurements:['linear_state_pool','rank_device_mapping','runtime_peak_memory'],
    phases:['load','warmup','request'],execution_blockers:['managed_calibration_sandbox','phase_peak_collector']}
  const advice={objective:'resource_efficiency',context_length:2048,concurrency:2,status:'needs_evidence',preferred:null,alternatives:[],
    blocking_checks:['verify_state_pool_collector'],next_experiment:'measure_state_pool',calibration}
  const ui=fixture(()=>({ok:true,value:{model_asset:'weights',model_manifest_digest:digest,deployment_advice:advice}}),
    'PDRecommendation',{tasks:[],models:[{id:'weights'}],servers:[server,{...server,id:'unused'}],openDraft(){}},language)
  const tree=()=>nodes(ui.render()),panel=()=>tree().find(n=>n.props['aria-label']===tr('容量校准计划'))
  tree().find(n=>n.props.list).props.onChange({target:{value:'weights'}})
  tree().find(n=>n.props.type==='checkbox'&&n.props.value===server.id).props.onChange({target:{checked:true}})
  const compare=()=>tree().find(n=>n.type==='button'&&text(n)===tr('比较当前条件')).props.onClick()
  await compare()
  assert.equal(panel().type,'details');assert.ok(!panel().props.open)
  for(const expected of [server.id,'GPU 2','2048 tokens',tr('目标并发')+' 2',tr('线性状态池槽数与数据类型'),tr('Rank 与物理设备的对应关系'),
    tr('分阶段显存峰值'),tr('模型加载'),tr('预热'),tr('请求处理'),tr('受管校准沙箱'),tr('分阶段显存采集器'),
    tr('分配量按引擎日志的精度显示。'),tr('槽数')+' 32',run,log.log_sha256])assert.ok(text(panel()).includes(expected),expected)
  assert.ok(text(ui.render()).includes(tr('核验引擎的状态池采集能力')))
  assert.ok(!nodes(panel()).some(n=>n.type==='button'))
  for(const change of [{ready_for_execution:true},{target_count:0},{required_measurements:['unknown']},
    ...[{server_id:'unused'},{context_length:1024},{concurrency:1},{model_manifest_sha256:'b'.repeat(64)},{gpu_ids:[2,2]}].map(patch=>({targets:[{...target,...patch}]}))]){
   advice.calibration={...calibration,...change};await compare()
   assert.equal(panel(),undefined)
  }
  for(const invalid of [{run_id:'bad'},{state_pool_log:{...log,log_sha256:'bad'}}]){
   advice.calibration={...calibration,targets:[{...target,state_pool_observation:{...target.state_pool_observation,...invalid}}]}
   await compare()
   assert.ok(text(panel()).includes(tr('分阶段显存峰值'))&&!text(panel()).includes(tr('槽数')+' 32'))
  }
  assert.ok(ui.calls.every(call=>call.op==='distributed-readiness'))
 }
})
function calibrationExample(){
 const evidence={model_manifest_sha256:'a'.repeat(64),image_digest:'sha256:'+'b'.repeat(64),observation_digest:'c'.repeat(64),
  executor_binding_sha256:'d'.repeat(64),model_revision:1,image_revision:1}
 const target={server_id:server.id,engine:'sglang',model_asset:'weights',image_asset:'image',gpu_ids:[2,4],context_length:2048,concurrency:2,...evidence}
 const proposal={plan:{kind:'capacity_calibration',title:'Measured workload',strategy:'single',performance_required:false,machine_id:server.id,
  model_asset:'weights',image_asset:'image',gpu_ids:[2,4],deadline_seconds:120,serving:{context_length:2048,max_new_tokens:48},workload:{input_lengths:[1024],max_new_tokens:48,concurrency:[2],requests_per_case:2}},
  limits:{cpu_cores:2,memory_gib:4,disk_gib:1,duration_seconds:120},reason:'Measure the fixed workload.',recommendation_evidence:evidence}
 target.proposal_template=proposal
 const advice={objective:'resource_efficiency',context_length:2048,concurrency:2,status:'needs_evidence',preferred:null,alternatives:[],blocking_checks:[],next_experiment:'measure_state_pool',
  calibration:{target_count:1,ready_for_execution:false,targets:[target],required_measurements:['rank_device_mapping'],phases:['load','warmup','request'],execution_blockers:[]}}
 return {proposal,target,advice}
}
test('service exit evidence localizes verified Docker fields and keeps an unknown cause separate',()=>{
 for(const language of ['zh','en']){
  const checked=[],job='a'.repeat(32),row={job_id:job,status:'verified',sha256:'a'.repeat(64),
   started_at:'2026-12-01T00:00:01.113456789Z',finished_at:'2026-12-01T00:01:20Z',exit_code:247,oom_killed:true}
  const ui=fixture(()=>{},'ServiceExit',{row,evidence:path=>checked.push(path)},language)
  const label=language==='en'?'Open exit receipt':'查看退出回执'
  const unknown=language==='en'?'The container exit state for this job is unknown.':'该作业的容器退出状态尚未核实。'
  const render=()=>ui.render()
  assert.ok(text(render()).includes('OOMKilled true')&&text(render()).includes('247')&&text(render()).includes(row.finished_at))
  nodes(render()).find(n=>n.type==='button'&&text(n)===label).props.onClick()
  assert.deepEqual(checked,[`jobs/${job}/service-exit.json`])
  row.oom_killed=false;assert.ok(text(render()).includes('OOMKilled false'))
  for(const update of [{status:'unavailable'},{status:'verified',oom_killed:null},{oom_killed:true,sha256:'invalid'}]){
   Object.assign(row,update);assert.ok(text(render()).includes(unknown)&&!text(render()).includes('OOMKilled')&&!text(render()).includes(label))
  }
 }
})
function calibrationSamples(){
 return {loaded:{sample_count:3,failed_samples:0,window_ms:2400,max_gap_ms:1000,sampled_max_used_mib:[5600,7300]},
  warmed:{sample_count:0,failed_samples:2,window_ms:600,max_gap_ms:600,sampled_max_used_mib:null},
  generated:{sample_count:1,failed_samples:1,window_ms:350,max_gap_ms:350,sampled_max_used_mib:[5000,6300]}}
}
test('single-node GPU count filters an eight-GPU server and rejects mismatched reviews',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key],{target,advice,proposal}=calibrationExample()
  const gpus=Array.from({length:8},(_,index)=>index)
  const machine={...server,node_readiness:{registered_model_ids:['weights']},observation:{gpus:gpus.map(index=>({index}))}}
  let returned={...advice,single_node_gpu_count:2},extra={},savedIds=gpus
  const ui=fixture((op,input)=>{
   if(op==='distributed-readiness')return {ok:true,value:{...extra,model_asset:'weights',model_manifest_digest:target.model_manifest_sha256,deployment_advice:returned}}
   if(op==='new-session')return {ok:true,value:{sessionId:'two-gpu-test'}}
   assert.equal(op,'resource-propose');assert.deepEqual(Array.from(input.plan.gpu_ids),[2,4])
   return {ok:true,value:{...proposal,plan:{...proposal.plan,gpu_ids:savedIds},root_session:'two-gpu-test',server_id:server.id,
    id:'1'.repeat(32),digest:'2'.repeat(64)}}
  },'PDRecommendation',{tasks:[],models:[{id:'weights'}],servers:[machine],openProposal(){}},language)
  const tree=()=>nodes(ui.render()),button=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k))
  const control=k=>tree().find(n=>n.props['aria-label']===tr(k))
  const set=(n,value)=>n.props.onChange({target:{value}}),width=()=>control('单机 GPU 数（可选）'),transport=()=>control('PD 传输方式')
  const compare=()=>button('比较当前条件').props.onClick()
  set(tree().find(n=>n.props.list),'weights');set(transport(),'rdma')
  for(const value of ['0','2.5','9']){
   set(width(),value);assert.ok(width().props['aria-invalid']&&button('比较当前条件').props.disabled)
   assert.ok(text(ui.render()).includes(tr('单机 GPU 数须为 1 到 8 之间的整数。')))
  }
  set(width(),'2');assert.equal(transport().props.value,'');await compare()
  const query=ui.calls.at(-1).payload
  assert.equal(query.single_node_gpu_count,2);assert.equal(query.pd_transport,undefined)
  assert.ok(text(control('节点、负载与传输').children[0]).includes(tr('单机 GPU 数')+' 2'))
  assert.ok(text(control('部署建议')).includes(tr('单机 GPU 数')+' 2')&&text(ui.render()).includes('GPU 2, 4'))
  await button('提交校准申请').props.onClick()
  assert.ok(text(ui.render()).includes(tr('请重新核对校准申请的会话与回执。'))&&!button('查看这份校准申请'))
  savedIds=[2,4];await button('提交校准申请').props.onClick();assert.ok(button('查看这份校准申请'))
  const wrong={topology:'single_node_tp',engine:'sglang',basis:'capacity_estimate',nodes:[{...target,gpu_ids:gpus}],total_gpus:8}
  for(const patch of [{single_node_gpu_count:undefined},{single_node_gpu_count:1},{preferred:wrong},
   {alternatives:[wrong]},{preferred:{...wrong,nodes:[{...target,gpu_ids:[2]},{...target,server_id:'other',gpu_ids:[4]}],total_gpus:2}},
   {calibration:{...advice.calibration,targets:[{...target,gpu_ids:gpus}]}},{layout_comparison:{single_node_gpu_count:4}},
   {layout_comparison:{single_node_gpu_count:2,results:[{gpu_ids:gpus}]}}]){
   returned={...advice,single_node_gpu_count:2,...patch};await compare()
   assert.ok(text(ui.render()).includes(tr('部署建议与本次筛选条件不一致，请重新比较。'))&&!button('查看这份校准申请'))
  }
  returned={...advice,single_node_gpu_count:2};extra={asset_proposal:{roles:[]}};await compare()
  assert.ok(!control('部署建议'));extra={}
  const toggle=control('指定本次单机主机配额')
  toggle.props.onChange({target:{checked:true}})
  set(control('CPU 核数'),'0');assert.ok(button('比较当前条件').props.disabled)
  set(control('CPU 核数'),'12');set(control('内存 GiB'),'48.5')
  const host={cpu_cores:12,memory_gib:48.5,disk_gib:5,duration_seconds:2400}
  await compare()
  assert.deepEqual({...ui.calls.at(-1).payload.single_node_host_limits},host)
  assert.ok(!control('部署建议'))
  const chosen={...proposal,limits:host,plan:{...proposal.plan,deadline_seconds:2400},
   recommendation_evidence:{...proposal.recommendation_evidence,single_node_host_limits:host}}
  returned={...advice,single_node_gpu_count:2,single_node_host_limits:host,
   calibration:{...advice.calibration,targets:[{...target,proposal_template:chosen}]}}
  await compare();assert.ok(control('部署建议')&&button('提交校准申请'))
  returned.calibration.targets[0].proposal_template={...chosen,limits:{...host,memory_gib:16}}
  await compare();assert.ok(!control('部署建议'))
  const pid=k=>set(control('本次单机 PID 配额（可选）'),k)
  pid('1025');assert.ok(button('比较当前条件').props.disabled)
  pid('740');await compare();assert.ok(!control('部署建议'));assert.equal(ui.calls.at(-1).payload.single_node_pid_limit,740)
  const selectedPid={...chosen,limits:{...host,pid_limit:740},recommendation_evidence:{...chosen.recommendation_evidence,single_node_pid_limit:740,pid_parent_sha256:'a'.repeat(64)}}
  returned={...returned,single_node_pid_limit:740,calibration:{...advice.calibration,targets:[{...target,proposal_template:selectedPid}]}}
  await compare();assert.ok(control('部署建议')&&button('提交校准申请'))
  selectedPid.limits.pid_limit=741;await compare();assert.ok(!control('部署建议'))
  set(transport(),'ssh_tcp');assert.equal(width().props.value,'')
  returned=advice;await compare();assert.equal(ui.calls.at(-1).payload.pd_transport,'ssh_tcp')
  assert.equal(ui.calls.at(-1).payload.single_node_gpu_count,undefined);assert.equal(ui.calls.at(-1).payload.single_node_host_limits,undefined);assert.equal(ui.calls.at(-1).payload.single_node_pid_limit,undefined)
 }
})
test('calibrated trials submit separate reviews and layout decisions stay tied to the selected workload and jobs',async()=>{
 for(const language of ['zh','en']){
  const tr=k=>language==='zh'?k:english[k],{advice,target,proposal}=calibrationExample()
  const source={task_id:'1'.repeat(32),job_id:'2'.repeat(32),evidence_sha256:'3'.repeat(64)}
  function candidate(gpus,i){
   const plan={...proposal.plan,kind:'deploy_verify',performance_required:true,gpu_ids:gpus,workload:{...proposal.plan.workload,requests_per_case:4}}
   const node={role:'serve',server_id:target.server_id,model_asset:target.model_asset,image_asset:target.image_asset,gpu_ids:gpus}
   const sample={input_length:1024,concurrency:2,expected_output_tokens:48,attempted:4,successful:4,warmup_attempted:2,peak_client_concurrency:2,gpu_count:gpus.length,
    elapsed_seconds:2,ttft_p95_ms:100,latency_p95_ms:200,output_tokens_per_second:96,gpu_seconds_per_success:gpus.length/2}
   return {basis:'calibrated_trial',topology:gpus.length===1?'single_gpu':'single_node_tp',total_gpus:gpus.length,tensor_parallel_size:gpus.length,engine:'sglang',nodes:[node],required_free_mib:gpus.map(()=>12345),
    proposal_template:{...proposal,plan,recommendation_evidence:{...proposal.recommendation_evidence,calibration:source}},
    observed_baseline:{status:'measured',action:'test',task_id:String(i).repeat(32),job_id:String(i+1).repeat(32),evidence_sha256:String(i).repeat(64),launch_job_id:'a'.repeat(32),
      server_id:node.server_id,gpu_ids:gpus,model_manifest_sha256:target.model_manifest_sha256,image_digest:target.image_digest,launch_evidence_sha256:'b'.repeat(64),tp_size:gpus.length,
      quality:{attempted:4,passed:4},cases:[sample]}}
  }
  const left=candidate([2],3),right=candidate([2,4],5),options=[left,right]
  left.proposal_template.limits={...left.proposal_template.limits,pid_limit:640}
  left.proposal_template.plan.serving={...left.proposal_template.plan.serving,weight_load_mode:'sequential'}
  const results=options.map(o=>{const b=o.observed_baseline;return {server_id:b.server_id,gpu_ids:b.gpu_ids,job_id:b.job_id,task_id:b.task_id,evidence_sha256:b.evidence_sha256,
    launch_job_id:b.launch_job_id,launch_evidence_sha256:b.launch_evidence_sha256,model_manifest_sha256:b.model_manifest_sha256,image_digest:b.image_digest,
    input_tokens:1024,output_tokens:48,peak_client_concurrency:2,attempted:4,successful:4,value:b.cases[0].gpu_seconds_per_success}})
  const report={status:'measured',metric:'gpu_seconds_per_success',objective:'resource_efficiency',model_asset:'weights',context_length:2048,concurrency:2,
    tested_layouts:2,total_layouts:2,winner:results[0],results,evidence_sha256:'a'.repeat(64)}
  advice.preferred=left;advice.alternatives=[right];advice.layout_comparison=report;advice.status='baseline_available'
  const wrap={model_asset:'weights',model_manifest_digest:target.model_manifest_sha256,deployment_advice:advice}
  let damage=false,saved,origin
  const ui=fixture((op,args)=>{
   if(op==='distributed-readiness')return {ok:true,value:wrap}
   if(op==='new-session')return {ok:true,value:{sessionId:'trial-root'}}
   if(op==='resource-propose')return {ok:true,value:{...left.proposal_template,server_id:server.id,root_session:'trial-root',id:'9'.repeat(32),digest:'a'.repeat(64)}}
   assert.equal(op,'layout-decision-save')
   return {ok:true,value:{id:report.evidence_sha256,source_status:'verified',report:damage?{...report,results:[]}:report}}
  },'PDRecommendation',{tasks:[],servers:[server],models:[{id:'weights'}],openProposal:r=>saved=r,openTask:id=>origin=id},language)
  const tree=()=>nodes(ui.render()),btn=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k)),compare=()=>btn('比较当前条件').props.onClick()
  tree().find(n=>n.props.list).props.onChange({target:{value:'weights'}})
  await compare();assert.ok(text(ui.render()).includes(tr('本批实测优选')))
  btn('查看验收任务').props.onClick();assert.equal(origin,results[0].task_id)
  btn('查看校准任务').props.onClick();assert.equal(origin,source.task_id)
  const submit=btn('提交部署试跑申请').props.onClick;await Promise.all([submit(),submit()])
  btn('查看这份部署试跑申请').props.onClick();assert.equal(saved.root_session,'trial-root')
  const request=ui.calls.find(c=>c.op==='resource-propose')
  assert.deepEqual(request.payload.recommendation_evidence.calibration,source);assert.deepEqual(request.payload.plan.gpu_ids,[2])
  assert.equal(request.payload.limits.pid_limit,640);assert.ok(text(ui.render()).includes('PID 640'))
  damage=true;await btn('保存比较结论').props.onClick();assert.ok(text(ui.render()).includes(tr('未能核对已保存的比较结论。')))
  damage=false;await btn('保存比较结论').props.onClick();assert.ok(text(ui.render()).includes(tr('比较结论已保存。')))
  const call=ui.calls.at(-1);assert.deepEqual(JSON.parse(JSON.stringify(call.payload)),{expected_sha256:report.evidence_sha256,query:{model_asset:'weights',server_ids:[],objective:'resource_efficiency'}})
  left.proposal_template.recommendation_evidence.pid_limit_failure={...source,pid_limit:512}
  await compare();assert.ok(!btn('提交部署试跑申请')&&!btn('查看这份部署试跑申请'))
  delete left.proposal_template.recommendation_evidence.pid_limit_failure
  for(const [patch,expected] of [[{status:'awaiting_tests',reason:'awaiting_tests',tested_layouts:1},'请完成其余布局的独立验收后再次比较。'],
    [{status:'not_comparable',reason:'node_mismatch'},'实验节点或节点启动身份不同。'],[{status:'not_comparable',reason:'concurrency_unverified'},'客户端请求的重叠时段未能证明达到目标并发。'],
    [{results:[{...results[0],peak_client_concurrency:1},results[1]]},'比较结论与本次实测作业不一致。'],[{winner:null,reason:'tied'},'本批测量的最优值并列。'],
    [{winner:null,reason:'slo_unmet'},'本批布局都未满足首 token 延迟目标。'],[{winner:{...results[0],task_id:source.task_id}},'比较结论与本次实测作业不一致。'],
    [{results:[results[0],{...results[1],evidence_sha256:'9'.repeat(64)}]},'比较结论与本次实测作业不一致。']]){
   advice.layout_comparison={...report,...patch};await compare();assert.ok(text(ui.render()).includes(tr(expected)),expected)
  }
  const entry={id:report.evidence_sha256,created:'2026-01-10T10:20:00Z',model_asset:'weights',objective:report.objective}
  let damaged=false,sourceStatus='verified',shared=false,wrongTarget=false,archivedReport=report
  const conversation={id:'task-root',title:'Fixture trial'}
  const archive=fixture((op,args)=>{
   if(op==='layout-decision-list')return {ok:true,value:{decisions:[entry]}}
   assert.equal(args.session_id,conversation.id)
   if(op==='layout-decision-get')return {ok:true,value:{id:args.id,report:damaged?{...report,model_asset:'unrelated'}:archivedReport,source_status:sourceStatus,shared}}
   assert.ok(['layout-decision-share','layout-decision-unshare'].includes(op))
   if(!wrongTarget)shared=op==='layout-decision-share'
   return {ok:true,value:{id:args.id,session_id:wrongTarget?'other-root':conversation.id,shared}}
  },'SavedLayoutDecisions',{conversation},language)
  archive.render();await settle();assert.deepEqual(archive.calls,[])
  archive.render().props.onToggle({currentTarget:{open:true}});archive.render();await settle()
  const entryButton=()=>nodes(archive.render()).find(n=>n.type==='button'&&text(n).startsWith('weights · '))
  const accessButton=key=>nodes(archive.render()).find(n=>n.type==='button'&&text(n)===tr(key))
  await entryButton().props.onClick();assert.ok(text(archive.render()).includes(tr('验收原件已核对')))
  assert.ok(text(archive.render()).includes(conversation.title)&&text(archive.render()).includes(conversation.id))
  wrongTarget=true;await accessButton('供此任务对话引用').props.onClick();assert.ok(text(archive.render()).includes(tr('请重新核对结论与目标对话。')))
  wrongTarget=false;const grant=accessButton('供此任务对话引用').props.onClick;await Promise.all([grant(),grant()])
  assert.equal(archive.calls.filter(c=>c.op==='layout-decision-share').length,2)
  await entryButton().props.onClick();assert.ok(accessButton('撤销对话引用'))
  sourceStatus='changed_or_missing';await entryButton().props.onClick();assert.ok(text(archive.render()).includes(tr('验收原件已变更或缺失。以下为保存时的结论。')))
  await accessButton('撤销对话引用').props.onClick();assert.ok(!accessButton('供此任务对话引用'))
  archivedReport={...report,results:report.results.map(({peak_client_concurrency,...record})=>record)}
  await entryButton().props.onClick();assert.ok(!text(archive.render()).includes(tr('客户端在途请求峰值'))&&text(archive.render()).includes(results[0].job_id))
  const peers=report.results.map((row,i)=>({...row,server_id:'site-'+i,engine:'vllm',platform:'cuda',gpu_model:'fixture GPU',gpu_seconds_per_success:row.value}))
  archivedReport={...report,comparison_scope:'across_servers',server_ids:['site-0','site-1'],precision:'bfloat16',transport:'ssh',
   timing_scope:'host_client_end_to_end',cost_scope:'timed_gpu_seconds_only',results:peers,winner:peers[0]}
  await entryButton().props.onClick()
  assert.ok(text(archive.render()).includes(tr('同负载跨服务器比较'))&&text(archive.render()).includes('bfloat16'))
  assert.ok(text(archive.render()).includes(tr('从同一客户端测量端到端请求，包含到各服务器的网络耗时。成本按计时批次的 GPU 秒计。')))
  archivedReport={...archivedReport,server_ids:['site-0','other']}
  await entryButton().props.onClick()
  assert.ok(text(archive.render()).includes(tr('未能核对已保存的比较结论。')))
  const sameNode=peers.map(row=>({...row,server_id:'site-0',mem_fraction_static:0.4}))
  archivedReport={...archivedReport,comparison_scope:'within_server',server_ids:undefined,results:sameNode,winner:sameNode[0]}
  await entryButton().props.onClick()
  assert.ok(text(archive.render()).includes(tr('同负载布局比较'))&&text(archive.render()).includes(tr('vLLM 总显存使用比例')))
  const ranked=sameNode.map((row,i)=>({...row,gpu_ids:[2,4],topology:i?'single_node_tp':'single_node_pp',
   layout_sha256:String(i+3).repeat(64),parallel:i?{tensor_parallel_size:2}:{tensor_parallel_size:1,pipeline_parallel_size:2,pipeline_layers:[5,6]},
   rank_evidence_sha256:String(i+5).repeat(64)}))
  archivedReport={...archivedReport,results:ranked,winner:ranked[0]}
  await entryButton().props.onClick()
  assert.ok(text(archive.render()).includes('TP 1 · PP 2')&&text(archive.render()).includes(tr('独立请求的 rank 记录')))
  const rankedSites=ranked.map((row,i)=>({...row,server_id:peers[i].server_id}))
  archivedReport={...archivedReport,comparison_scope:'across_servers',server_ids:['site-0','site-1'],results:rankedSites,winner:rankedSites[0]}
  await entryButton().props.onClick()
  assert.ok(text(archive.render()).includes(tr('同负载跨服务器比较'))&&text(archive.render()).includes('TP 1 · PP 2'))
  assert.ok(rankedSites.every(row=>text(archive.render()).includes(row.rank_evidence_sha256)))
  archivedReport={...archivedReport,comparison_scope:'within_server',server_ids:undefined,results:ranked,winner:ranked[0]}
  archivedReport={...archivedReport,single_node_gpu_count:2}
  await entryButton().props.onClick();assert.ok(text(archive.render()).includes(tr('单机 GPU 数')+' 2'))
  archivedReport={...archivedReport,single_node_gpu_count:8}
  await entryButton().props.onClick();assert.ok(!accessButton('供此任务对话引用')&&text(archive.render()).includes(tr('未能核对已保存的比较结论。')))
  archivedReport={...archivedReport,single_node_gpu_count:2}
  for(const invalid of [{parallel:{tensor_parallel_size:2}},{rank_evidence_sha256:null},{topology:'single_node_mixed'}]){
   archivedReport={...archivedReport,results:[{...ranked[0],...invalid},ranked[1]]}
   await entryButton().props.onClick();assert.ok(text(archive.render()).includes(tr('未能核对已保存的比较结论。')))
  }
  archivedReport={...archivedReport,results:peers}
  await entryButton().props.onClick()
  assert.ok(text(archive.render()).includes(tr('未能核对已保存的比较结论。')))
  damaged=true;await entryButton().props.onClick();assert.ok(text(archive.render()).includes(tr('未能核对已保存的比较结论。')))
 }
})
test('calibration proposals stay in the reviewed scope and retry against the same root and request',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key],{target,proposal,advice}=calibrationExample()
  const failedJob='7'.repeat(32)
  proposal.plan.serving.weight_load_mode='sequential'
  proposal.recommendation_evidence.calibration_failure={task_id:'8'.repeat(32),job_id:failedJob,evidence_sha256:'c'.repeat(64),failure_log_sha256:'d'.repeat(64)}
  const saved={...proposal,id:'2'.repeat(32),root_session:'calibration-root',digest:'9'.repeat(64),server_id:server.id,status:'pending',
   review_expires_at:Date.now()/1000+120}
  let first=true,damaged=false,opened
  const ui=fixture((op,args)=>{
   if(op==='distributed-readiness')return {ok:true,value:{model_asset:'weights',model_manifest_digest:target.model_manifest_sha256,deployment_advice:advice}}
   if(op==='new-session')return {ok:true,value:{sessionId:saved.root_session}}
   if(op==='resource-propose'){
    if(first){first=false;throw new Error('Connection lost')}
    return {ok:true,value:damaged?{...saved,limits:{...saved.limits,disk_gib:10}}:saved}
   }
   assert.fail(op)
  },'PDRecommendation',{tasks:[],models:[{id:'weights'}],servers:[server],openProposal:r=>opened=r},language)
  const tree=()=>nodes(ui.render()),button=key=>tree().find(n=>n.type==='button'&&text(n)===tr(key))
  const input=value=>tree().find(n=>n.props.list).props.onChange({target:{value}})
  const compare=()=>button('比较当前条件').props.onClick()
  input('weights');await compare()
  assert.deepEqual(ui.calls.map(c=>c.op),['distributed-readiness'])
  assert.ok(text(ui.render()).includes(tr('授权时限 秒')+' 120'))
  assert.ok(text(ui.render()).includes(tr('逐个加载权重分片'))&&text(ui.render()).includes(failedJob))
  for(const [status,label] of [['matched','镜像已匹配调度器接口。各 rank 所在的物理卡由作业实测。'],['unmatched','镜像调度器接口与采集器不匹配。本次可测生成和整卡占用，逐 rank 驻卡还需适配。'],['unverified','镜像尚缺调度器接口核验。镜像检查可在加载权重前核对该接口。']]){
   target.scheduler_hook=status
   assert.ok(text(ui.render()).includes(tr(label)))
   assert.ok(button('提交校准申请'))
  }
  const stale=button('提交校准申请').props.onClick
  input('other');await stale();assert.equal(ui.calls.length,1)
  input('weights')
  for(const patch of [{limits:{...proposal.limits,memory_gib:0}},{limits:{...proposal.limits,pid_limit:0}},
    {plan:{...proposal.plan,kind:'deploy_verify'}},{plan:{...proposal.plan,machine_id:'node-b'}},{plan:{...proposal.plan,gpu_ids:[4,2]}},
    {plan:{...proposal.plan,workload:{...proposal.plan.workload,concurrency:[1]}}},{plan:{...proposal.plan,deadline_seconds:240}},
    {recommendation_evidence:{...proposal.recommendation_evidence,image_digest:'sha256:'+'1'.repeat(64)}},
    {recommendation_evidence:{...proposal.recommendation_evidence,calibration_failure:null}},
    {recommendation_evidence:{...proposal.recommendation_evidence,executor_binding_sha256:null}}]){
   target.proposal_template={...proposal,...patch};await compare();assert.equal(button('提交校准申请'),undefined)
  }
  target.proposal_template=proposal;await compare()
  for(const check of ['verify_local_asset','verify_serving_image','verify_rank_capacity','verify_calibration_executor']){
   target.review_blocker=check
   advice.calibration.execution_blockers=[check];await compare()
   assert.ok(tree().some(n=>n.props['aria-label']===tr('容量校准计划')));assert.equal(button('提交校准申请'),undefined)
   advice.calibration.execution_blockers=[];await compare()
   assert.ok(text(ui.render()).includes(tr('执行校准还需准备')));assert.equal(button('提交校准申请'),undefined)
  }
  delete target.review_blocker
  delete target.proposal_template
  advice.next_experiment='review_weight_loading_retry';advice.blocking_checks=['review_weight_loading_retry']
  await compare()
  const stopped=text(ui.render())
  assert.ok(stopped.includes(tr('下一项优化实验')+' · '+tr('同条件的串行加载已尝试，请核对原作业后再调整方案')))
  assert.ok(!stopped.includes('review_weight_loading_retry'));assert.equal(button('提交校准申请'),undefined)
  target.proposal_template=proposal;advice.next_experiment='measure_state_pool';advice.blocking_checks=[]
  const prior={...target,task_id:'3'.repeat(32),job_id:'4'.repeat(32),evidence_sha256:'e'.repeat(64),cleanup_confirmed:true,capacity_verified:false,
   workload:{input_tokens:1024,output_tokens:48,concurrency:2},observations:{device_free_mib:{loaded:[700,800]}},missing_measurements:['phase_memory_peaks']}
  target.calibration_observation=prior;await compare()
  assert.ok(text(ui.render()).includes(tr('匹配本次负载的校准回执')));assert.match(text(ui.render()),/GPU 4 800 MiB/)
  assert.ok(!text(ui.render()).includes(tr('阶段内采到的最大已用显存')))
  prior.observations.rank_device_mapping=[{rank:0,gpu_id:2},{rank:1,gpu_id:4}]
  prior.observations.phase_memory_samples=calibrationSamples()
  prior.missing_measurements.push('phase_memory_samples')
  await compare()
  const history=text(ui.render())
  assert.match(history,/Rank 0 → GPU 2 \/ Rank 1 → GPU 4/)
  assert.match(history,/GPU 2 5600 MiB \/ GPU 4 7300 MiB/)
  for(const key of ['分阶段显存峰值','阶段内显存采样不完整','无有效样本'])assert.ok(history.includes(tr(key)),key)
  target.calibration_observation={...prior,workload:{...prior.workload,concurrency:1}};await compare()
  assert.ok(!text(ui.render()).includes(tr('匹配本次负载的校准回执')))
  const click=button('提交校准申请').props.onClick
  await Promise.all([click(),click()]);assert.match(text(ui.render()),/Connection lost/)
  damaged=true;await button('提交校准申请').props.onClick()
  assert.ok(text(ui.render()).includes(tr('请重新核对校准申请的会话与回执。')));assert.equal(button('查看这份校准申请'),undefined)
  damaged=false;await button('提交校准申请').props.onClick()
  button('查看这份校准申请').props.onClick()
  assert.equal(opened.id,saved.id);assert.equal(opened.root_session,saved.root_session)
  const submissions=ui.calls.filter(c=>c.op==='resource-propose')
  assert.equal(submissions.length,3);assert.equal(new Set(submissions.map(c=>c.payload.request_id)).size,1)
  assert.ok(submissions.every(c=>c.payload.session_id===saved.root_session));assert.equal(ui.calls.filter(c=>c.op==='new-session').length,1)
  const catalog={assets:{models:[],images:[],machines:[]},servers:[],proposals:[{...saved,id:'3'.repeat(32),root_session:'other-root'},saved],audit:[]}
  const review=fixture((op,args)=>({ok:true,value:op==='resource-catalog'?catalog:{}}),'Resources',{sessionId:opened.root_session,proposalId:opened.id},language)
  review.render();await settle()
  const selected=nodes(review.render()).find(n=>n.props['aria-label']===tr('当前校准申请')+' '+saved.id)
  assert.ok(selected&&text(selected).includes('GPU 2,4')&&text(selected).includes(tr('工作区磁盘 GiB')+' 1'))
  assert.ok(text(selected).includes(tr('线程创建失败的原作业'))&&text(selected).includes(failedJob))
  await nodes(selected).find(n=>n.type==='button'&&text(n)===tr('批准此方案一次')).props.onClick()
  const decision=review.calls.find(c=>c.op==='resource-decision')
  assert.equal(decision.payload.proposal_id,saved.id);assert.equal(decision.payload.expected_digest,saved.digest)
  assert.ok(!review.calls.some(c=>['resource-execute','start'].includes(c.op)))
 }
})
test('collector replay binds the original measurement and approval to one independent PID-scoped review',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key],{target,proposal,advice}=calibrationExample()
  const source={task_id:'1'.repeat(32),job_id:'2'.repeat(32),evidence_sha256:'3'.repeat(64),approval_sha256:'4'.repeat(64)}
  const after={task_id:'a'.repeat(32),job_id:'b'.repeat(32),settlement_sha256:'c'.repeat(64)}
  const collector='8'.repeat(64)
  const evidence={...proposal.recommendation_evidence,single_node_pid_limit:740,pid_parent_sha256:'5'.repeat(64),calibration_replay:source,collector_sha256:collector}
  proposal.recommendation_evidence=evidence;proposal.limits.pid_limit=740;proposal.plan.serving.weight_load_mode='sequential'
  target.calibration_replay=source;target.collector_sha256=collector;Object.assign(advice,{single_node_gpu_count:2,single_node_pid_limit:740})
  const saved={...proposal,id:'6'.repeat(32),digest:'7'.repeat(64),status:'pending',server_id:server.id,root_session:'replay-root',review_expires_at:Date.now()/1000+60}
  let returned=source,returnedCollector=collector,returnedAfter,failure=''
  const ui=fixture((op,input)=>{
   if(op==='distributed-readiness')return {ok:true,value:{model_asset:'weights',model_manifest_digest:target.model_manifest_sha256,deployment_advice:advice}}
   if(op==='new-session')return {ok:true,value:{sessionId:saved.root_session}}
   assert.equal(op,'resource-propose');assert.deepEqual({...input.recommendation_evidence.calibration_replay},source)
   if(failure)throw new Error(failure)
   return {ok:true,value:{...saved,recommendation_evidence:{...evidence,calibration_replay:returned,collector_sha256:returnedCollector,calibration_replay_after:returnedAfter}}}
  },'PDRecommendation',{tasks:[],models:[{id:'weights'}],servers:[server],openProposal(){}},language)
  const tree=()=>nodes(ui.render()),button=key=>tree().find(n=>n.type==='button'&&text(n)===tr(key))
  const change=(n,value)=>n.props.onChange({target:{value}}),set=(key,value)=>change(tree().find(n=>n.props['aria-label']===tr(key)),value)
  const compare=()=>button('比较当前条件').props.onClick()
  change(tree().find(n=>n.props.list),'weights');set('单机 GPU 数（可选）','2');set('本次单机 PID 配额（可选）','740');await compare()
  assert.equal(ui.calls.at(-1).payload.single_node_pid_limit,740);assert.equal(ui.calls.at(-1).payload.calibration_pid_limit,undefined)
  const details=tree().find(n=>n.type==='details'&&text(n.children[0])===tr('采集器复测的原校准'))
  for(const value of [...Object.values(source),collector])assert.ok(details&&text(details).includes(value))
  assert.ok(text(ui.render()).includes('PID 740'))
  returnedAfter=after;await button('提交校准申请').props.onClick();assert.ok(!button('查看这份校准申请'))
  target.calibration_replay_after=after;evidence.calibration_replay_after=after;await compare()
  for(const value of [tr('上次失败或取消的复测'),after.task_id,after.job_id,after.settlement_sha256])assert.ok(text(ui.render()).includes(value))
  for(const invalid of [null,{...after,job_id:'e'.repeat(32)},{...after,extra:true}]){
   target.calibration_replay_after=invalid;await compare();assert.ok(!button('提交校准申请'))
  }
  target.calibration_replay_after=after;await compare()
  for(returnedAfter of [null,{...after,extra:true},{...after,settlement_sha256:'d'.repeat(64)}]){
   await button('提交校准申请').props.onClick();assert.ok(!button('查看这份校准申请'))
  }
  returnedAfter=after
  for(const wrong of [{...source,approval_sha256:'a'.repeat(64)},{...source,extra:true},{...source,job_id:'bad'},null]){
   target.calibration_replay=wrong;await compare();assert.ok(!button('提交校准申请'))
   assert.ok(text(ui.render()).includes(tr('采集器复测来源或配额不符，请重新比较。')))
  }
  target.calibration_replay=source
  for(const invalid of ['a'.repeat(64),null,'bad']){
   target.collector_sha256=invalid;await compare();assert.ok(!button('提交校准申请'))
  }
  target.collector_sha256=collector;await compare()
  for(failure of ['采集器复测需要 Owner 单独提交','采集器复测需要 Owner 独立审批','原校准已经绑定一项采集器复测',
    '采集器复测绑定的来源或原审批已变化','采集器复测来源与 Owner 批准的回执不符','此前的采集器复测尚未确认回收']){
   await button('提交校准申请').props.onClick();assert.ok(text(ui.render()).includes(tr(failure)))
  }
  failure=''
  for(returned of [{...source,extra:true},{...source,approval_sha256:'a'.repeat(64)},null]){
   await button('提交校准申请').props.onClick();assert.ok(!button('查看这份校准申请'))
   assert.ok(text(ui.render()).includes(tr('请重新核对校准申请的会话与回执。')))
  }
  returned=source;returnedCollector='b'.repeat(64);await button('提交校准申请').props.onClick();assert.ok(!button('查看这份校准申请'))
  returnedCollector=collector;await button('提交校准申请').props.onClick();assert.ok(button('查看这份校准申请'))
  delete target.proposal_template
  for(const [blocker,label] of [['review_collector_replay','请核对同版本采集器已有的复测结果和回收记录。'],
   ['review_pending_collector_replay','另一版本的采集器复测尚待结束或确认回收，请核对原复测作业。']]){
   target.review_blocker=blocker;await compare()
   assert.ok(!button('提交校准申请')&&text(ui.render()).includes(tr(label)))
   assert.ok(text(ui.render()).includes(source.approval_sha256)&&text(ui.render()).includes(collector))
  }
  const catalog={assets:{models:[],images:[],machines:[]},servers:[],proposals:[saved],audit:[]}
  const review=fixture(op=>({ok:true,value:op==='resource-catalog'?catalog:{}}),'Resources',{sessionId:saved.root_session,proposalId:saved.id},language)
  review.render();await settle()
  const action=key=>nodes(review.render()).find(n=>n.type==='button'&&text(n)===tr(key))
  for(const [status,key] of [['pending','批准此方案一次'],['approved','生成待启动任务']]){
   saved.status=status;saved.recommendation_evidence=evidence;assert.ok(!action(key).props.disabled&&text(review.render()).includes(source.job_id))
   for(const fields of [{calibration_replay:null},{calibration_replay:{...source,extra:true}},{single_node_pid_limit:641},
    {pid_parent_sha256:null},{collector_sha256:null},{collector_sha256:'bad'},{calibration_failure:source},{pid_limit_failure:source},{calibration:source},
    {calibration_replay_after:{...after,task_id:source.task_id}},{calibration_replay_after:{...after,extra:true}}]){
    saved.recommendation_evidence={...evidence,...fields}
    assert.ok(action(key).props.disabled&&text(review.render()).includes(tr('采集器复测来源或配额不符，请重新比较。')))
   }
  }
  assert.ok(![...review.calls,...ui.calls].some(c=>['resource-execute','start'].includes(c.op)))
 }
})
test('PID comparison requires a targeted observation and an explicit Owner selection',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key],{target,proposal,advice}=calibrationExample()
  const failure={task_id:'1'.repeat(32),job_id:'2'.repeat(32),evidence_sha256:'3'.repeat(64),failure_log_sha256:'4'.repeat(64)}
  const pid={...failure,task_id:'5'.repeat(32),job_id:'6'.repeat(32),pid_limit:512,counter:'pids.events.max',first:0,last:2,sample_count:211}
  Object.assign(proposal.recommendation_evidence,{calibration_failure:failure,pid_limit_failure:pid})
  proposal.plan.serving.weight_load_mode='sequential';proposal.limits.pid_limit=640
  const blocked={...target,proposal_template:undefined,review_blocker:'review_pid_limit',pid_limit_review_available:true,pid_limit_failure:pid}
  const allowed={...target,pid_limit_failure:pid,proposal_template:proposal}
  let stale=false,unexpected=false
  const ui=fixture((op,args)=>{
   if(op==='resource-observe'){
    assert.equal(args.server_id,server.id);assert.equal(args.pid_limit_failure_task_id,pid.task_id)
    return {ok:true,value:{ready:true}}
   }
   if(op==='distributed-readiness'){
    const selected=args.calibration_pid_limit===640||unexpected
    const row=selected?allowed:blocked
    return {ok:true,value:{model_asset:'weights',model_manifest_digest:target.model_manifest_sha256,
     deployment_advice:{...advice,next_experiment:selected?'measure_state_pool':'review_pid_limit',
      calibration:{...advice.calibration,execution_blockers:selected?[]:['review_pid_limit'],targets:[row]}}}}
   }
   if(op==='new-session')return {ok:true,value:{sessionId:'pid-owner'}}
   if(op==='resource-propose'){
    assert.equal(args.limits.pid_limit,640);assert.equal(args.recommendation_evidence.pid_limit_failure.job_id,pid.job_id)
    return {ok:true,value:{...proposal,id:'7'.repeat(32),digest:'8'.repeat(64),root_session:'pid-owner',server_id:server.id,
     ...(stale?{limits:{...proposal.limits,pid_limit:512}}:{})}}
   }
   assert.fail(op)
  },'PDRecommendation',{tasks:[],models:[{id:'weights'}],servers:[server],openProposal(){}},language)
  const tree=()=>nodes(ui.render()),button=key=>tree().find(n=>n.type==='button'&&text(n)===tr(key))
  const compare=()=>button('比较当前条件').props.onClick(),select='核验余量并审阅一次 640 PID 校准'
  tree().find(n=>n.props.list).props.onChange({target:{value:'weights'}});await compare()
  assert.ok(button(select)&&!button('提交校准申请'))
  blocked.pid_limit_review_available=false;await compare();assert.ok(!button(select));blocked.pid_limit_review_available=true
  blocked.pid_limit_failure={...pid,last:0};await compare();assert.ok(!button(select));blocked.pid_limit_failure=pid
  unexpected=true;await compare();assert.ok(!button('提交校准申请'));unexpected=false
  await compare();await button(select).props.onClick()
  assert.deepEqual(ui.calls.slice(-2).map(c=>c.op),['resource-observe','distributed-readiness'])
  assert.equal(ui.calls.at(-1).payload.calibration_pid_limit,640)
  assert.ok(text(ui.render()).includes('PID 512 → 640')&&text(ui.render()).includes(pid.job_id))
  stale=true;await button('提交校准申请').props.onClick();assert.ok(!button('查看这份校准申请'))
  stale=false;await button('提交校准申请').props.onClick();assert.ok(button('查看这份校准申请'))
 }
})
test('calibration tasks distinguish observations from capacity and keep recovery on the owning session',()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key],{target,proposal}=calibrationExample()
  const job='1'.repeat(32),id='2'.repeat(32),path='jobs/'+job+'/result.json',candidate={kind:'capacity_calibration',id:'c1',digest:'3'.repeat(64),image_digest:target.image_digest,model_manifest_digest:target.model_manifest_sha256}
  const outcome={kind:'capacity_calibration',task_id:id,job_id:job,evidence:path,capacity_verified:false,cleanup_confirmed:true,passed:true,missing_measurements:['phase_memory_peaks']}
  const observation={gpu_ids:target.gpu_ids,server_id:server.id,task_id:id,job_id:job,passed:true,capacity_verified:false,cleanup_confirmed:true,candidate_digest:candidate.digest,
   model_manifest_sha256:target.model_manifest_sha256,image_digest:target.image_digest,workload:{input_tokens:1024,output_tokens:48,concurrency:2},
   evidence_sha256:'4'.repeat(64),missing_measurements:outcome.missing_measurements,observations:{device_free_mib:{before_start:[4096,4097],warmed:null,generated:[1024,1023]}}}
  const state={session_id:'root',status:'completed',outcome},actions=['open','report']
  const event={kind:'job_settled',data:{action:'calibrate',id:job,candidate_id:'c1',status:'completed',evidence:path,result:observation}}
  const inspected=[],view={task:{id,plan:proposal.plan,revision:4,state},candidates:[candidate],actions,events:[event],authority:{valid:true,grant:{limits:proposal.limits}}}
  const props={view,sessionId:'root',evidence:p=>inspected.push(p),run:(a,v)=>inspected.push([a,v]),assets:{ready:true}}
  const ui=fixture(()=>{},'CalibrationTask',props,language)
  const button=key=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===tr(key))
  const content=text(ui.render())
  for(const key of ['已核实本次容器回收。','分阶段显存峰值','阶段结束时的剩余显存','固定负载测量已完成，部署容量仍待核验。'])assert.ok(content.includes(tr(key)),key)
  assert.match(content,/GPU 2 4096 MiB \/ GPU 4 4097 MiB/);assert.ok(!content.includes(tr('模型容器')))
  button('查看原始结果').props.onClick();assert.deepEqual(inspected,[path])
  outcome.missing_measurements.push('rank_device_mapping')
  observation.rank_diagnostic={expected_ranks:2,marker_count:0,markers_match:false,checkpoints:{
    loaded:{reason:'scheduler_markers',residents:4,marker_count:0},warmed:{reason:'inspection_denied',residents:4}}}
  assert.ok(text(ui.render()).includes(tr('实收 / 预期标记')+' · 0 / 2')&&text(ui.render()).includes(tr('进程检查权限不足')))
  for(const [reason,description] of Object.entries({visibility_absent:'调度进程缺少可见设备声明',visibility_duplicate:'调度进程的可见设备声明重复',
    visibility_limit:'调度进程的环境大小超出读取上限',visibility_invalid:'调度进程的可见设备声明无效',visibility_denied:'无权读取调度进程的可见设备声明'})){
    observation.rank_diagnostic.checkpoints.warmed.reason=reason
    assert.ok(text(ui.render()).includes(tr(description)))
  }
  Object.assign(observation.rank_diagnostic,{marker_count:2,markers_match:true,checkpoints:Object.fromEntries(['loaded','warmed'].map(p=>[p,{reason:'sampled',marker_count:2,residents:4}]))})
  assert.ok(text(ui.render()).includes(tr('两个阶段均有采样，调度器身份与物理设备的对应关系未通过交叉核验。')))
  observation.rank_diagnostic.checkpoints.warmed.reason='unexpected-private-path'
  assert.ok(!text(ui.render()).includes(tr('调度器身份核验'))&&!text(ui.render()).includes('unexpected-private-path'))
  delete observation.rank_diagnostic;outcome.missing_measurements.pop()
  observation.gpu_ids=[4,2];assert.ok(!text(ui.render()).includes(tr('阶段结束时的剩余显存')))
  proposal.plan.gpu_ids=[4,2]
  const mapping=[{rank:0,gpu_id:4,pid:984421,uuid:'internal-device-a'},{rank:1,gpu_id:2,pid:984422,uuid:'internal-device-b'}]
  const observed=observation.observations
  Object.assign(observed,{rank_device_mapping:mapping,phase_memory_samples:calibrationSamples()})
  outcome.missing_measurements.push('phase_memory_samples','internal-device-a')
  const measured=text(ui.render())
  assert.match(measured,/Rank 0 → GPU 4 \/ Rank 1 → GPU 2/)
  assert.match(measured,/GPU 4 5600 MiB \/ GPU 2 7300 MiB/)
  for(const value of [tr('最长采样空档')+' 1000 ms',tr('采样窗口')+' 2400 ms',tr('有效样本')+' 3',tr('无有效样本'),tr('采样失败')+' 2',
   tr('阶段内显存采样不完整'),tr('分阶段显存峰值')])assert.ok(measured.includes(value),value)
  assert.doesNotMatch(measured,/internal-device-|98442[12]/)
  for(const invalid of [mapping.toReversed(),[mapping[0]],[mapping[0],mapping[0]],[mapping[0],{rank:1,gpu_id:4}]]){
   observed.rank_device_mapping=invalid
   assert.ok(!text(ui.render()).includes(tr('已核验的 TP 设备')))
  }
  observed.rank_device_mapping=mapping
  const checkpoints=Object.fromEntries(['loaded','warmed','generated'].map((key,i)=>[key,{
   allocated_peak_bytes:(i+1)*1048576,reserved_peak_bytes:(i+2)*1048576}]))
  const allocator={source:'torch_cuda_native_allocator',scope:'process_since_init_or_last_reset',
   ranks:mapping.map(({rank,gpu_id})=>({rank,gpu_id,checkpoints}))}
  observed.rank_allocator_high_water=allocator
  assert.ok(text(ui.render()).includes(tr('已分配峰值')+' 3 MiB · '+tr('已预留峰值')+' 4 MiB'))
  assert.ok(text(ui.render()).includes(tr('各检查点读取本进程分配器自初始化或上次重置以来的峰值。')))
  for(const invalid of [{scope:'whole_device'},{ranks:allocator.ranks.toReversed()},{ranks:[allocator.ranks[0]]}]){
   observed.rank_allocator_high_water={...allocator,...invalid}
   assert.ok(!text(ui.render()).includes(tr('已分配峰值')))
  }
  const musa={torch:'2.13.0',torch_musa:'2.13.0.post1',sglang:'0.5.17',backend:'native',memory_sha256:'e23e7cca09209771069586452f1edae5233ca0ebc873b29ec85a5c6bbde400ba'}
  observed.rank_allocator_high_water={...allocator,source:'torch_musa_native_allocator',allocator:musa}
  assert.ok(text(ui.render()).includes('MUSA · torch_musa 2.13.0.post1 · PyTorch 2.13.0'))
  assert.ok(text(ui.render()).includes(tr('已分配峰值')+' 3 MiB'))
  observed.rank_allocator_high_water.allocator={...musa,backend:'cuda'}
  assert.ok(!text(ui.render()).includes(tr('已分配峰值')))
  observed.rank_allocator_high_water.allocator={...musa,torch_musa_runtime:'unverified module'}
  assert.ok(!text(ui.render()).includes('unverified module')&&!text(ui.render()).includes(tr('已分配峰值')))
  const vendor={torch:'2.9.0.post1',torch_musa:'2.9.0.post1',torch_musa_runtime:'2.9.0.post1+0217ad8',sglang:'0.0.0.dev15644+gba75c5389.d20261021',
   backend:'native',memory_sha256:'ca19fa2b5416e5314e53678b65cc4a6613ab615a8851c76a3b254dbf29c4b4ba'}
  observed.rank_allocator_high_water.allocator=vendor
  assert.ok(text(ui.render()).includes('MUSA · torch_musa 2.9.0.post1+0217ad8 · PyTorch 2.9.0.post1 · SGLang '+vendor.sglang)&&text(ui.render()).includes(tr('已分配峰值')))
  for(const invalid of [{sglang:'0.5.16'},{torch_musa_runtime:vendor.torch_musa},{memory_sha256:musa.memory_sha256}]){
    observed.rank_allocator_high_water.allocator={...vendor,...invalid}
    assert.ok(!text(ui.render()).includes(tr('已分配峰值')))
  }
  observed.rank_allocator_high_water=null
  const accounting={source:'nvidia_smi_accounting',scope:'process_lifetime_to_checkpoint',ranks:mapping.map(({rank,gpu_id})=>({rank,gpu_id,
   checkpoints:{loaded:{max_used_mib:3512},warmed:{max_used_mib:4612},generated:{max_used_mib:7137+rank}}}))}
  observed.rank_driver_high_water=accounting
  const description=tr('各检查点显示驱动从该进程启动以来在对应物理卡上记录的最大显存占用。')
  assert.ok(text(ui.render()).includes(description)&&text(ui.render()).includes('7138 MiB'))
  assert.ok(text(ui.render()).includes(tr('分阶段显存峰值')))
  for(const invalid of [{scope:'whole_device'},{ranks:accounting.ranks.toReversed()},
   {ranks:[accounting.ranks[0],{...accounting.ranks[1],checkpoints:{...accounting.ranks[1].checkpoints,generated:{max_used_mib:5}}}]}]){
   observed.rank_driver_high_water={...accounting,...invalid}
   assert.ok(!text(ui.render()).includes(description))
  }
  observed.rank_driver_high_water=null
  outcome.missing_measurements.push('rank_driver_high_water')
  assert.ok(text(ui.render()).includes(tr('NVIDIA 驱动记录的进程显存高水位'))&&!text(ui.render()).includes(description))
  const base=observed.phase_memory_samples.loaded
  for(const invalid of [{sampled_max_used_mib:[7300]},{sampled_max_used_mib:[-1,7300]},{sample_count:0},{max_gap_ms:4000}]){
   observed.phase_memory_samples.loaded={...base,...invalid}
   const body=text(ui.render())
   assert.ok(!body.includes('7300 MiB')&&body.includes('GPU 4 5000 MiB'))
  }
  event.data.evidence='jobs/'+'7'.repeat(32)+'/result.json'
  assert.ok(!text(ui.render()).includes(tr('已核验的 TP 设备')));event.data.evidence=path
  Object.assign(state,{status:'paused',phase:'recover',active_job:job,outcome:null});view.actions=['open','recover']
  assert.ok(text(ui.render()).includes(tr('容器回收尚待核对。请从原任务恢复。')));assert.equal(button('下载校准报告'),undefined)
  state.recovery_check={job_id:job,action:'probe',reason:'timeout',checked_at:1700000000}
  assert.ok(text(ui.render()).includes(tr('核对原执行器身份'))&&text(ui.render()).includes(tr('连接检查超时')))
  assert.ok(nodes(ui.render()).some(n=>n.type==='time'&&n.props.dateTime==='2023-11-14T22:13:20.000Z'))
  state.recovery_check.job_id='stale'
  assert.ok(!text(ui.render()).includes(tr('连接检查超时')))
  props.sessionId='another';assert.equal(button('核对并回收本次校准容器').props.disabled,true)
  assert.equal(button('查看原始结果'),undefined);props.sessionId='root'
  button('核对并回收本次校准容器').props.onClick();assert.equal(inspected[1][0],'recover');assert.equal(inspected[1][1].expected_revision,4)
 }
})
test('a calibration dispatch failure offers the original report without container recovery or missing artifacts',()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key],{proposal}=calibrationExample(),calls=[]
  const taskId='3'.repeat(32),job='4'.repeat(32)
  const outcome={task_id:taskId,job_id:job,kind:'capacity_calibration',dispatch_state:'not_started',dispatch_stage:'spawn',
   passed:false,capacity_verified:false,error:'Worker failed to start'}
  const view={task:{id:taskId,revision:1,plan:proposal.plan,state:{session_id:'root',status:'failed',phase:'failed',error:outcome.error,outcome}},
   actions:['open','report'],candidates:[],events:[{kind:'job_start_failed',data:{id:job,action:'calibrate',...outcome}}]}
  const props={view,sessionId:'root',assets:{ready:true},run:action=>calls.push(action)}
  const ui=fixture(()=>{},'CalibrationTask',props,language)
  const button=key=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===tr(key))
  for(const [stage,label] of [['log','准备作业日志'],['environment','准备运行环境'],['spawn','启动执行器进程']]){
   outcome.dispatch_stage=stage
   const body=text(ui.render())
   for(const key of ['校准未派发，尚未创建容器。','执行器进程未能启动。',label])assert.ok(body.includes(tr(key)))
   assert.ok(body.includes(job)&&!body.includes(tr('已核实本次容器回收。'))&&!body.includes(tr('容器回收尚待核对。请从原任务恢复。')))
   assert.equal(button('查看原始结果'),undefined);assert.equal(button('核对并回收本次校准容器'),undefined)
  }
  button('下载校准报告').props.onClick();assert.deepEqual(calls,['report'])
  props.sessionId='other';assert.equal(button('下载校准报告'),undefined);assert.ok(!text(ui.render()).includes(job))
 }
})
test('a settled calibration failure shows its verified cause or missing evidence without rendering stderr',()=>{
 for(const [language,cause,exit,missing] of [
  ['zh','权重加载器创建线程失败','容器退出码','本次失败的诊断原件未能核实。'],
  ['en','The weight loader could not create a thread','Container exit code','The evidence for this calibration failure could not be verified.']]){
  const {proposal}=calibrationExample(),id='3'.repeat(32),job='4'.repeat(32),path=`jobs/${job}/result.json`
  const raw='private-stderr-sentinel',encoded=Buffer.from(raw).toString('base64'),inspected=[]
  const failure={status:'captured',sha256:'a'.repeat(64),failure_layer:'weight_loader_thread_creation',container_state:'exited',exit_code:247,oom_killed:false}
  const outcome={task_id:id,job_id:job,kind:'capacity_calibration',evidence:path,evidence_sha256:'b'.repeat(64),passed:false,
   capacity_verified:false,cleanup_confirmed:true,failure_log:failure}
  const receipt={...outcome,failure_log:{...failure},failure_archive:{stderr:{tail_b64:encoded}},stderr:raw}
  const view={task:{id,plan:proposal.plan,state:{session_id:'root',status:'failed',outcome}},actions:['report'],candidates:[],
   events:[{kind:'job_settled',data:{id:job,action:'calibrate',status:'failed',evidence:path,result:receipt}}]}
  const ui=fixture(()=>{},'CalibrationTask',{view,sessionId:'root',assets:{ready:true},evidence:p=>inspected.push(p)},language)
  const render=()=>{const tree=ui.render();assert.ok(!JSON.stringify(tree).includes(raw)&&!JSON.stringify(tree).includes(encoded));return tree}
  const captured=render();assert.ok(text(captured).includes(cause)&&text(captured).includes(exit+' 247')&&!text(captured).includes(missing))
  const streamLayer='musa_tp_stream_resource_unavailable',streamCheck='inspect_device_stream_and_pid_events'
  const streamLabel=language==='zh'?'TP 通信器创建 MUSA 设备流时资源暂不可用':'Resources were temporarily unavailable while the TP communicator was creating a MUSA device stream'
  const guidance=language==='zh'?'核对通信器初始化时的设备流和线程资源':'Check device stream and thread resources'
  const streamFailure={...failure,failure_layer:streamLayer,next_check:streamCheck}
  outcome.failure_log=streamFailure;receipt.failure_log={...streamFailure}
  assert.ok(text(render()).includes(streamLabel)&&text(render()).includes(guidance))
  const procedure=Object.keys(english).find(key=>key.startsWith('两组各用一个新沙箱'))
  const interpretation=Object.keys(english).find(key=>key.startsWith('逐 rank 记录失败调用'))
  assert.ok(procedure&&interpretation)
  const comparison={tp_ranks:2,procedure,interpretation},header=language==='zh'?'建议的空载对照 · 2 个 rank':'Suggested comparison without model weights · 2 ranks'
  streamFailure.stream_comparison=comparison;receipt.failure_log.stream_comparison={...comparison}
  const advice=text(render())
  assert.ok(advice.includes(header)&&advice.includes(language==='zh'?procedure:english[procedure])&&
   advice.includes(language==='zh'?interpretation:english[interpretation]))
  for(const change of [{tp_ranks:4},{interpretation:'stale'},{procedure:'stale'}]){
   receipt.failure_log.stream_comparison={...comparison,...change}
   assert.ok(!text(render()).includes(header))
  }
  receipt.failure_log.stream_comparison={...comparison}
  view.task.plan.gpu_ids.push(6);assert.ok(!text(render()).includes(header));view.task.plan.gpu_ids.pop()
  delete receipt.failure_log.next_check
  assert.ok(text(render()).includes(streamLabel)&&!text(render()).includes(guidance)&&!text(render()).includes(header))
  outcome.failure_log=failure;receipt.failure_log={...failure}
  const window={counter:'pids.events.max',first:0,last:1,first_at:20,last_at:35,sample_count:12}
  failure.pid_limit_window=window
  assert.ok(!text(render()).includes('pids.events.max'))
  receipt.failure_log.pid_limit_window={...window}
  assert.ok(text(render()).includes('pids.events.max 0 → 1')&&text(render()).includes('15 s'))
  assert.ok(text(render()).includes(language==='en'?'Observed duration':'覆盖时长'))
  receipt.failure_log.pid_limit_window.last=2
  assert.ok(!text(render()).includes('pids.events.max'))
  delete failure.pid_limit_window
  delete receipt.failure_log.pid_limit_window
  nodes(captured).find(n=>n.type==='button'&&text(n)===(language==='zh'?'查看原始结果':english['查看原始结果'])).props.onClick()
  assert.deepEqual(inspected,[path])
  for(const change of [{status:'unavailable'},{sha256:'c'.repeat(64)},{failure_layer:'container_oom'},{exit_code:137},
   {oom_killed:true},{container_state:'running'}]){
   receipt.failure_log={...failure,...change}
   const conflict=text(render());assert.ok(conflict.includes(missing)&&!conflict.includes(cause)&&!conflict.includes(exit+' 247'))
  }
  receipt.failure_log={...failure};view.events[0].data.status='completed'
  assert.ok(!text(render()).includes(cause));view.events[0].data.status='failed'
  outcome.failure_log={status:'unavailable'};receipt.failure_log={status:'unavailable'}
  const unavailable=text(render());assert.ok(unavailable.includes(missing)&&!unavailable.includes(cause)&&!unavailable.includes(exit+' 247'))
 }
})
test('deployment knowledge scopes import receipts and workload-matched measurements to the requested nodes',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key]
  const receipt={platform:'musa',server_id:'node-a',image_asset:'serving-image',engine:'sglang',check:'model_class_import',
    status:'observed_failure',operation_id:'a'.repeat(32),evidence_sha256:'b'.repeat(64),missing_modules:['einops'],
    incompatible_imports:['sgl_kernel.gelu_and_mul'],missing_distributions:['example-wheel'],missing_libraries:['libexample.so'],
    loaded_kernel:{schema:1,package:{source:'pilot_packages',sha256:'3'.repeat(64)},gelu_and_mul:false,
      native_modules:[{name:'sgl_kernel._C',source:'image',sha256:'4'.repeat(64)}]}}
  const previous={...receipt,status:'needs_revalidation',reason:'image_changed',operation_id:'c'.repeat(32),missing_modules:['obsolete']}
  const comparison={platform:'musa',server_id:'node-a',image_asset:'serving-image',setting:'gemv_autotune_max_tokens',baseline_value:null,candidate_value:8,
    baseline_run_id:'1'.repeat(32),candidate_run_id:'2'.repeat(32),context_length:2048,concurrency:2,requests_per_setting:4,evidence_sha256:'d'.repeat(64),
    current_image_prepared:false,weight_evidence:'registered_manifest_and_matching_launch_metadata',
    limitations:['single_node_only','small_sample_descriptive_only','one_engine_start_per_setting','engine_ready_excludes_first_inference_and_jit','unset_is_not_a_verified_engine_default'],
    metrics:{ttft_p95_ms:{baseline:22,candidate:19,delta:-3},output_tokens_per_second:{baseline:35,candidate:38,delta:3}}}
  const reference={platform:'musa',title:'Moore Threads MUSA SDK',url:'https://docs.mthreads.com/musa-sdk/musa-sdk-doc-online/',guidance:'musa_stack_and_device_mapping'}
  const versions={...receipt,drivers:['2.8.1'],toolkit_source:'musa_toolkit_package',toolkit_version:'4.3.3',
    guide_version:'4.3.x',guide_url:'https://docs.mthreads.com/musa-sdk/version-4.3.x/introduction/',engine_version:'0.5.17'}
  const knowledge={method:'controlled_baseline',platforms:['musa'],references:[reference,{...reference,title:'unsafe',url:'javascript:alert(1)'},
      {...reference,platform:'cuda',guidance:'cuda_driver_and_topology',title:'other_vendor'}],
    version_scopes:[versions,{...versions,server_id:'node-b',image_asset:'other_node'}, {...versions,image_asset:'old-image',
      toolkit_version:'5.2.2',guide_version:'5.2.0',guide_url:'https://docs.mthreads.com/musa-sdk/version-5.2.0/introduction/'}],
    experience:[receipt,previous,{...receipt,server_id:'node-b',missing_modules:['other_node']},{...receipt,evidence_sha256:'invalid',missing_modules:['no_proof']}],
    performance:[comparison,{...comparison,setting:'bad_metrics',metrics:{ttft_p95_ms:{}}},
      {...comparison,setting:'other_context',context_length:8192},{...comparison,setting:'other_load',concurrency:1}],next_step:'check_model_dependency'}
  const advice={objective:'resource_efficiency',context_length:2048,concurrency:2,status:'needs_evidence',preferred:null,
    alternatives:[],blocking_checks:[],next_experiment:'verify_capacity',knowledge}
  const ui=fixture(()=>({ok:true,value:{model_asset:'weights',deployment_advice:advice}}),'PDRecommendation',{
    tasks:[],models:[{id:'weights'}],servers:[server,{...server,id:'node-b'}],openDraft(){}},language)
  const tree=()=>nodes(ui.render()),section=()=>tree().find(n=>n.props['aria-label']===tr('部署知识与实测经验'))
  tree().find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:'weights'}})
  tree().find(n=>n.type==='input'&&n.props.type==='checkbox'&&n.props.value==='node-a').props.onChange({target:{checked:true}})
  const compare=()=>tree().find(n=>n.type==='button'&&text(n)===tr('比较当前条件')).props.onClick()
  await compare()
  const visible=text(section())
  assert.equal(section().type,'details');assert.ok(!section().props.open)
  assert.ok(text(section().children[0]).includes(tr('已观测到模型类导入失败')))
  for(const label of ['已观测到模型类导入失败','历史导入结果待复验','镜像已变更','按回执核对缺失依赖或不兼容的接口，再用同一模型复测导入。',
    '不兼容的导入接口','缺少的动态库','缺少的 Python 发行包','已加载的 sgl_kernel','未找到导出符号','本次冻结的依赖',
    '厂商参考资料','历史同负载 A/B','每组仅启动一次引擎，建议在目标负载下复测。','未显式设置','配方省略的参数仍需核对引擎的实际默认值。',
    '样本较少，分位数仅描述本批请求。','权重依据为登记清单和启动时匹配的元数据，尚缺启动权重的完整内容核验。','历史镜像匹配。复测前请重新核验当前镜像、权重和运行依赖。']){
   assert.ok(visible.includes(tr(label)),label)
  }
  for(const value of ['einops','sgl_kernel.gelu_and_mul','example-wheel','libexample.so',receipt.operation_id,receipt.evidence_sha256,comparison.evidence_sha256,'TTFT P95 22 → 19 ms',
    '35 → 38','gemv_autotune_max_tokens','2048 tokens',tr('每组请求数')+' 4'])assert.ok(visible.includes(value),value)
  for(const value of ['obsolete','other_node','no_proof','bad_metrics','other_context','other_load','unsafe','other_vendor'])assert.ok(!visible.includes(value),value)
  assert.ok(visible.includes(tr('GPU 驱动')+' · 2.8.1')&&visible.includes('MUSA Toolkit · 4.3.3')&&visible.includes('sglang 0.5.17'))
  assert.ok(visible.includes(tr('此版本暂无收录的专版资料。')))
  assert.deepEqual(nodes(section()).filter(n=>n.type==='a').map(n=>n.props.href),[versions.guide_url,reference.url])
  advice.knowledge={...knowledge,experience:[{...receipt,status:'observed_success',missing_modules:undefined}],
    performance:[{...comparison,current_image_prepared:true}],next_step:'measure_baseline'}
  await compare()
  assert.ok(text(section()).includes(tr('已观测到模型类导入成功')))
  assert.ok(text(section()).includes(tr('用固定的请求和并发测量服务质量、延迟与吞吐。')))
  assert.ok(!text(section()).includes(tr('历史镜像匹配。复测前请重新核验当前镜像、权重和运行依赖。')))
  advice.knowledge={...knowledge,experience:[{...receipt,status:'observed_success',
    runtime_import:{status:'observed_failure',missing_modules:['jsonschema']},next_step:'check_runtime_dependency'}],
    next_step:'check_runtime_dependency'}
  await compare()
  assert.ok(text(section()).includes(tr('引擎入口导入失败'))&&text(section()).includes('jsonschema'))
  assert.ok(text(section()).includes(tr('按引擎入口的错误核对依赖，然后复测服务启动入口。')))
  advice.knowledge={method:'controlled_baseline',platforms:[],references:[],experience:[],next_step:'verify_environment'}
  await compare()
  assert.ok(text(section()).includes(tr('当前条件下暂无可复用的实测记录。')))
  assert.ok(text(section()).includes(tr('核对当前节点的设备、驱动、模型和镜像，运行最小导入验证。')))
  assert.ok(text(section()).includes(tr('通用验证流程')))
  assert.equal(nodes(section()).filter(n=>n.type==='a'||n.type==='button').length,0)
  assert.deepEqual(ui.calls.map(call=>call.op),Array(4).fill('distributed-readiness'))
 }
})
test('a model-matched native failure links to its trial and distinguishes single-node output from PD evidence',async()=>{
 const id='d'.repeat(32),opened=[]
 const ui=fixture(()=>({ok:true,value:{candidates:[],nodes:[],prior_native_failures:[{source_task_id:id,run_id:'e'.repeat(32),
   stage:'native_crash_with_pending_extra_state',pd_transport:'ssh_tcp',native_failure:{signal:'SIGSEGV',records_by_role:{prefill:8},
     pending_extra_logical_gpus:[0,2]},next_checks:['compare_state_transfer_layout_and_transport_in_isolation','verify_single_node_then_same_request_pd']}]}}),
   'PDRecommendation',{tasks:[],models:[{id:'weights'}],openDraft:x=>opened.push(x)},'en')
 const tree=()=>nodes(ui.render())
 tree().find(n=>n.type==='input').props.onChange({target:{value:'weights'}})
 await tree().find(n=>n.type==='button'&&text(n).includes('Compare current conditions')).props.onClick()
 await settle()
 const body=text(ui.render())
 assert.match(body,/outstanding extra-state calls/);assert.match(body,/SIGSEGV/);assert.match(body,/0, 2/)
 assert.match(body,/original service restoration/);assert.match(body,/Check model output on one node/);assert.match(body,/same two-node request/)
 tree().find(n=>n.type==='button'&&text(n).includes('Inspect plan readiness')).props.onClick()
 assert.deepEqual(opened,[id]);assert.deepEqual(ui.calls.map(c=>c.op),['distributed-readiness'])
})
test('matched PD receipts show request return codes and untagged process timings separately',async()=>{
 const id='b'.repeat(32),opened=[]
 const receipt={source_task_id:id,run_id:'c'.repeat(32),stage:'extra_state_transfer_incomplete',pd_transport:'ssh_tcp',http_status:500,
   request_transfer_failures:{extra:[{rank:2,return_code:-1}]},cleanup_confirmed:true,
   prefill_timeout_log:{records:8,min_wait_ns:30006291459,max_wait_ns:30006291642,
     incomplete_batches:[{rank:2,batch_blocks:12,completed_blocks:48,total_blocks:90}]},
   next_checks:['measure_transfer_bytes_and_time_per_batch']}
 const ui=fixture(()=>({ok:true,value:{candidates:[],nodes:[],prior_pd_transfers:[receipt]}}),'PDRecommendation',
   {tasks:[],models:[{id:'weights'}],openDraft:x=>opened.push(x)},'en')
 const tree=()=>nodes(ui.render())
 tree().find(n=>n.type==='input').props.onChange({target:{value:'weights'}})
 await tree().find(n=>n.type==='button'&&text(n).includes('Compare current conditions')).props.onClick()
 await settle()
 const body=text(ui.render())
 for(const phrase of ['matching nodes, model and base images','HTTP 500','rank 2 → -1','no request ID',
   'Completed transfer blocks 48 / 90','Blocks per batch 12','retest one change'])assert.ok(body.includes(phrase),phrase)
 tree().find(n=>n.type==='button'&&text(n).includes('Inspect plan readiness')).props.onClick()
 assert.deepEqual(opened,[id]);assert.equal(ui.calls.length,1)
})
test('transport diagnostics show concurrent native writes and remote readbacks without implying model inference',async()=>{
 const id='b'.repeat(32),opened=[]
 const report={source_task_id:id,run_id:'c'.repeat(32),bytes_per_rank:6291456,relay_window_frames:8,data_path:'peer_ssh_stdio',
   rounds:[{rank_count:1,native_successes:1,receiver_matches:1,max_rank_seconds:9.984},
     {rank_count:8,native_successes:0,receiver_matches:0,max_rank_seconds:30.220}],
   next_check:'check_concurrent_data_path',evidence_sha256:'d'.repeat(64)}
 const ui=fixture(()=>({ok:true,value:{prior_transport_benchmarks:[report]}}),'PDRecommendation',
   {tasks:[],models:[{id:'weights'}],openDraft:x=>opened.push(x)},'en')
 const tree=()=>nodes(ui.render())
 tree().find(n=>n.type==='input').props.onChange({target:{value:'weights'}})
 await tree().find(n=>n.type==='button'&&text(n).includes('Compare current conditions')).props.onClick()
 await settle()
 const body=text(ui.render())
 for(const phrase of ['Two-node GPU transfer benchmark','6 MiB','transfer workers only','8','1 / 1','0 / 8',
    'Matching receiver readbacks','30.220','Retest concurrent transfers','Node-to-node SSH','Download transfer measurements','SHA256'])assert.ok(body.includes(phrase),phrase)
 tree().find(n=>n.type==='button'&&text(n).includes('Inspect plan readiness')).props.onClick()
 assert.deepEqual(opened,[id]);assert.deepEqual(ui.calls.map(c=>c.op),['distributed-readiness'])
})
test('the model planner displays matched single-node sampling and the temporary dependency layer',async()=>{
 const id='b'.repeat(32),opened=[]
 const observation={source_task_id:id,run_id:'e'.repeat(32),server_id:'node-a',image_asset:'pinned-image',gpu_ids:[0,1],
   http_status:200,output:'OK',context_length:1024,engine_startup_seconds:27.3,first_probe_seconds:14.3,
   tuning_settings:{loader_threads:0,gemv_autotune_max_tokens:null},requested_limits:{cpu_cores:4,memory_gib:16,disk_gib:8},
   sample_outcome:{attempted:4,successful:4,concurrency:1},metrics:{latency_p95_ms:14,ttft_p95_ms:8,output_tokens_per_second:9.2},
   runtime_binding:'run_overlay'}
 const ui=fixture(()=>({ok:true,value:{candidates:[],nodes:[],prior_single_node_baselines:[observation]}}),'PDRecommendation',
   {tasks:[],models:[{id:'weights'}],openDraft:x=>opened.push(x)},'en')
 const tree=()=>nodes(ui.render())
 tree().find(n=>n.type==='input').props.onChange({target:{value:'weights'}})
 await tree().find(n=>n.type==='button'&&text(n).includes('Compare current conditions')).props.onClick()
 await settle()
 const body=text(ui.render())
 for(const value of ['Previous single-node baseline','Engine startup to readiness','27.3','4 / 4','TTFT P95 8 ms',
   'First generation request (s) · 14.3','loader_threads = 0','gemv_autotune_max_tokens = Unset in recipe',
   'Reverify the temporary dependency layer','same request on two nodes'])assert.ok(body.includes(value),value)
 tree().find(n=>n.type==='button'&&text(n).includes('Inspect plan readiness')).props.onClick()
 assert.deepEqual(opened,[id]);assert.equal(ui.calls.length,1)
})

test('model request advice shows its source settings, request and workload IDs in both languages',async()=>{
 for (const [locale,action,conditional,source,stage] of [
  ['en','Retest the workload at the target context','Conditions required to reuse','Inspect the original request','KV transfer'],
  ['zh','按目标上下文和并发复测工作负载','复用这条建议所需的冻结条件','查看来源请求记录','KV 传输']]){
  const evidence={action:'retest_target_workload',source_run_id:'benchmark-run',rank_count:8,successful_ranks:8,
    model_run_id:'model-run',model_task_id:'source-task',request_stage:'request_kv_observed',probe_id:'probe-id',
    workload_observation_ids:['workload-id'],settings_basis:'suggested_from_history',request_checks:[],
    frozen_model_settings:{prefill_memory_fraction:0.74},frozen_transfer_settings:{transfer_batch_blocks:12}}
  const opened=[]
  const ui=fixture(()=>({ok:true,value:{candidates:[{source_task_id:'draft',title:'Candidate',roles:[],transport_advice:evidence}]}}),
    'PDRecommendation',{tasks:[],models:[{id:'weights'}],openDraft:id=>opened.push(id)},locale)
  const tree=()=>nodes(ui.render())
  tree().find(n=>n.type==='input').props.onChange({target:{value:'weights'}})
  await tree().find(n=>n.type==='button'&&/Compare current conditions|比较当前条件/.test(text(n))).props.onClick()
  await settle()
  const body=text(ui.render())
  for(const part of [action,conditional,stage,'benchmark-run','model-run','probe-id','workload-id',
    'prefill_memory_fraction','0.74','transfer_batch_blocks','12'])assert.ok(body.includes(part),part)
  tree().find(n=>n.type==='button'&&text(n).includes(source)).props.onClick()
  assert.deepEqual(opened,['source-task']);assert.deepEqual(ui.calls.map(c=>c.op),['distributed-readiness'])
 }
})
test('hotspot advice shows candidate, run and matching recipe without executing it',()=>{
 const next={action:'test_rmsnorm',event:'aten.rms_norm.default',candidate_id:'c3',operation_id:'b'.repeat(32),
  template:'rmsnorm_musa',registered_profile_ids:['reviewed-rms']}
 const ui=fixture(()=>{},'ProfileResults',{profile:{method:'operator_events',platform:'musa',operator_calls:4,shape:[256,1024],dtype:'torch.float32',
  top:[{name:next.event,category:'operator',count:4,total_us:12.5}],next_experiment:next}},'en')
 const result=text(ui.render())
 for(const label of ['Suggested experiment','Profiled input 256×1024 · torch.float32',next.event,next.candidate_id,next.operation_id,next.template,'reviewed-rms'])
  assert.ok(result.includes(label),label)
 assert.deepEqual(ui.calls,[])
})
test('imported PD receipt must match the open plan and reloads its own diagnostics',async()=>{
 const taskId='d'.repeat(32)
 let stored=[]
 const ui=fixture((op,payload)=>{
   if(op==='distributed-record-trial'){
     assert.equal(payload.task_id,taskId)
     stored=[{run_id:'a'.repeat(32),stage:'runtime_dependency_missing',missing_modules:{decode:['einops']},cleanup_confirmed:true}]
   }
   return {ok:true,value:{task_id:taskId,title:'demo',integrity:true,mode:'sglang_pd',nodes:[],trial_observations:stored,
     rehearsal_runs:[{run_id:'b'.repeat(32),stage:'probe_dispatched',elapsed_s:40,container_cleanup_confirmed:false}]}}
 },'DistributedPreparation',{taskId},'en')
 ui.render();await settle()
 assert.match(text(ui.render()),/Verification request submitted/)
 assert.match(text(ui.render()),/GPU and port locks are held for this run/)
 const upload=async input=>{
   const picker=nodes(ui.render()).find(n=>n.props?.type==='file')
   await picker.props.onChange({target:{files:[input],value:'chosen'}})
   ui.render();await settle()
 }
 await upload({size:10,text:async()=>JSON.stringify({task_id:'other'})})
 assert.match(text(ui.render()),/Receipt belongs to another task/)
 assert.equal(ui.calls.length,1)
 await upload({size:10,text:async()=>JSON.stringify({task_id:taskId})})
 assert.match(text(ui.render()),/Missing runtime dependency/)
 assert.match(text(ui.render()),/einops/)
 assert.match(text(ui.render()),/Environment restoration recorded on both nodes/)
 nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Download this request diagnosis').props.onClick()
 assert.equal(ui.downloads[0].filename,'pilot-pd-request-'+stored[0].run_id+'.json')
 assert.deepEqual(ui.calls.map(c=>c.op),['distributed-inspect','distributed-record-trial','distributed-inspect'])
})
test('a lost HTTP terminal retains observed state returns in the trial view',async()=>{
 const taskId='1'.repeat(32)
 const trial={run_id:'2'.repeat(32),probe_id:'3'.repeat(32),stage:'prefill_transfer_incomplete',http_status:null,
   generation_observed:false,partial_state_returned_ranks:{extra:[4],aux:[4]},cleanup_confirmed:true}
 const ui=fixture(()=>({ok:true,value:{task_id:taskId,title:'example',integrity:true,mode:'sglang_pd',nodes:[],
   trial_observations:[trial]}}),'DistributedPreparation',{taskId},'en')
 ui.render();await settle()
 const report=text(ui.render())
 assert.match(report,/final HTTP status is unknown/)
 assert.match(report,/Prefill ranks with a successful return 4/)
 assert.doesNotMatch(report,/Expected model output was not received/i)
})
test('PD workload import offers per-request measurements only for the selected task',async()=>{
 const taskId='1'.repeat(32), observation_id='2'.repeat(32)
 let saved=false
 const summary={observation_id,source:'owner_workload_on_existing_service',phase:'warm',concurrency:1,
   metrics:{attempted:2,successful:2,latency_p95_ms:18,ttft_p95_ms:null,output_tokens_per_second:50}}
 const ui=fixture((op,payload)=>{
   if(op==='distributed-record-workload')saved=true
   if(op==='distributed-workload-result'){
     assert.deepEqual({...payload},{task_id:taskId,observation_id})
     return {ok:true,value:{receipt:{task_id:taskId,observation_id,samples:[{latency_ms:18}]},sha256:'a'.repeat(64),
       transfer_timing:{complete_requests:1,total_requests:2,next_check:'collect_more_timing',
         samples:[{request_id:'b'.repeat(32),state:'observed',longest_rank_ms:13.4,ttft_ms:17},
           {request_id:'c'.repeat(32),state:'incomplete',ttft_ms:null}]}}}
   }
   return {ok:true,value:{task_id:taskId,title:'example',integrity:true,mode:'sglang_pd',nodes:[],
     workload_observations:saved?[summary]:[]}}
 },'DistributedPreparation',{taskId},'en')
 ui.render();await settle()
 const picker=nodes(ui.render()).filter(n=>n.props?.type==='file')[1]
 await picker.props.onChange({target:{files:[{size:200,text:async()=>JSON.stringify({task_id:taskId})}],value:'selected'}})
 ui.render();await settle()
 const result=ui.render()
 for(const word of ['Inference workload measurement','Existing service measurement','Verified outputs','2 / 2','18.00','—'])
   assert.ok(text(result).includes(word),word)
 await nodes(result).find(n=>n.type==='button'&&text(n)==='Inspect individual requests').props.onClick()
 await settle()
 assert.match(text(ui.render()),/latency_ms/)
 assert.match(text(ui.render()),/Prefill hybrid-state transfer timing/)
 assert.match(text(ui.render()),/13.4 ms \/ TTFT 17.0 ms/)
 nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Download individual request measurements').props.onClick()
 assert.equal(ui.downloads[0].filename,'pilot-workload-'+observation_id+'.json')
 assert.deepEqual(ui.calls.map(c=>c.op),['distributed-inspect','distributed-record-workload','distributed-inspect','distributed-workload-result'])
})
test('mismatched readiness and sample identities show a recoverable error and never display foreign evidence',async()=>{
 const id='1'.repeat(32),obs='2'.repeat(32),foreign='f'.repeat(32)
 let correctPlan=false,correctSample=false
 const ui=fixture((op)=>({ok:true,value:op==='distributed-inspect'?{task_id:correctPlan?id:foreign,title:'selected',integrity:true,mode:'sglang_pd',nodes:[],
   workload_observations:[{observation_id:obs,metrics:{successful:0,attempted:1},concurrency:1}]}:
   {receipt:{task_id:correctSample?id:foreign,observation_id:obs,samples:[]},sha256:'a'.repeat(64)}}),'DistributedPreparation',{taskId:id},'en')
 ui.render();await settle()
 assert.match(text(ui.render()),/readiness record does not match/)
 assert.ok(!text(ui.render()).includes('selected'))
 correctPlan=true;nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Reload').props.onClick();ui.render();await settle()
 const samples=()=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Inspect individual requests')
 await samples().props.onClick();await settle()
 assert.match(text(ui.render()),/measurement does not match your selection/)
 assert.doesNotMatch(text(ui.render()),/Download individual request measurements/)
 correctSample=true;await samples().props.onClick();await settle()
 assert.match(text(ui.render()),/Download individual request measurements/)
})
test('TTFT target table distinguishes zero goodput, missing timing and historical metrics',()=>{
 const rows=[{input_length:32,concurrency:1,ttft_goodput:{ttft_slo_ms:200,met:0,exceeded:2,unmeasured:0,failed:1,requests_per_second:0}},
   {input_length:64,concurrency:2,ttft_goodput:{ttft_slo_ms:200,met:2,exceeded:0,unmeasured:1,failed:0,requests_per_second:null}}]
 const table=fixture(()=>{},'WorkloadEfficiency',{cases:rows},'en').render()
 assert.match(text(table),/Requests meeting the TTFT target/)
 const cells=nodes(table).filter(n=>n.type==='td').map(text)
 assert.deepEqual(cells,['200','0','2','0','1','0','200','2','0','1','0','—'])
 assert.equal(fixture(()=>{},'WorkloadEfficiency',{cases:[{input_length:32,concurrency:1}]},'en').render(),null)
 const measured=[{input_length:32,concurrency:1,allocated_gpu_count:2,gpu_seconds_per_success:0.005},
   {input_length:256,concurrency:2,allocated_gpu_count:2,gpu_seconds_per_success:null}]
 for(const locale of ['zh','en']){
  const cost=fixture(()=>{},'WorkloadEfficiency',{cases:measured},locale).render()
  assert.ok(text(cost).includes(locale==='en'?'GPU-seconds per successful request':'每个成功请求的 GPU·秒'))
  assert.deepEqual(nodes(cost).filter(n=>n.type==='td').map(text),['2','0.005','2','—'])
 }
 const both=fixture(()=>{},'WorkloadEfficiency',{cases:[{...rows[0],...measured[0]}]},'en').render()
 assert.ok(text(both).includes('Target attainment and resource efficiency'))
 assert.deepEqual(nodes(both).filter(n=>n.type==='td').map(text),['200','0','2','0','1','0','2','0.005'])
})
test('paired results label the frozen TTFT target, qualified requests and rates in either language',()=>{
 const metrics={baseline:4,candidate:4,delta:0},base={input_length:128,concurrency:2,requests:4,ttft_p95_ms:metrics,output_tokens_per_second:metrics}
 const sample={...base,allocated_gpu_count:2,gpu_seconds_per_success:{baseline:2,candidate:1.5,delta:-0.5},
  ttft_goodput:{ttft_slo_ms:125.5,met:{baseline:0,candidate:2},requests_per_second:{baseline:0,candidate:0.0012,delta:0.0012}}}
 for(const locale of ['zh','en']){
  const tr=s=>locale==='en'?english[s]:s
  const show=(cases,reason=null)=>text(fixture(()=>{},'comparisonDetails',{baseline:'A',candidate:'B',status:reason?'not_comparable':'paired_observation',cases,reason},locale).render())
  const body=show([sample])
  assert.ok(body.includes(tr('首 token 目标 (ms)')+' · 125.5'))
  assert.ok(body.includes(tr('目标内完成')+' · 0 / 4 → 2 / 4'))
  assert.ok(body.includes(tr('每秒达标请求')+' · 0 → 0.0012 (Δ 0.0012)'))
  assert.ok(body.includes(tr('实测分配卡数')+' · 2'))
  assert.ok(body.includes(tr('每个成功请求的 GPU·秒')+' · 2 → 1.5 (Δ -0.5)'))
  assert.ok(!show([base]).includes(tr('每秒达标请求')))
  assert.ok(!show([base]).includes(tr('每个成功请求的 GPU·秒')))
  assert.ok(show([],'ttft_goodput_unconfirmed').includes(tr('无法核验两次测量在同一首 token 目标下的达标吞吐。')))
 }
})
test('a late response for an earlier measurement cannot replace the selected download',async()=>{
 const taskId='a'.repeat(32), ids=['b'.repeat(32),'c'.repeat(32)], pending=new Map()
 const workloads=ids.map(observation_id=>({observation_id,phase:'warm',concurrency:1,metrics:{attempted:1,successful:1}}))
 const ui=fixture((op,payload)=>{
   if(op==='distributed-inspect')return {ok:true,value:{task_id:taskId,integrity:true,nodes:[],workload_observations:workloads}}
   return new Promise(resolve=>pending.set(payload.observation_id,resolve))
 },'DistributedPreparation',{taskId},'en')
 ui.render();await settle()
 const buttons=nodes(ui.render()).filter(n=>n.type==='button'&&text(n)==='Inspect individual requests')
 const reads=buttons.map(button=>button.props.onClick())
 for(const id of [...ids].reverse()){
   pending.get(id)({ok:true,value:{receipt:{task_id:taskId,observation_id:id},sha256:'f'.repeat(64)}})
   await settle()
 }
 await Promise.all(reads)
 nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Download individual request measurements').props.onClick()
 assert.equal(ui.downloads[0].filename,'pilot-workload-'+ids[1]+'.json')
})
test('batch width comparisons show why attribution failed or which run to retest for a measured objective',async()=>{
 const taskId='1'.repeat(32)
 const pending={status:'not_comparable',baseline:'a'.repeat(32),reason:'batch_engine_changed'}
 const verified={baseline:pending.baseline,status:'single_factor_observation',changed_settings:['transfer_batch_blocks'],
   transfer_batch_proof:{verified:true,baseline:{width:12},candidate:{width:24}},
   metrics:{pair_route_ready_seconds:{baseline:100,candidate:90}},
   retest_by_objective:{pair_route_ready_seconds:{preferred:'candidate'}}}
 const workloads=[pending,verified].map((comparison,i)=>({observation_id:String(i+2).repeat(32),source:'pilot_router_channel',
   phase:'warm',concurrency:1,metrics:{attempted:4,successful:4},comparison}))
 const ui=fixture(()=>({ok:true,value:{task_id:taskId,integrity:true,nodes:[],workload_observations:workloads}}),
   'DistributedPreparation',{taskId},'en')
 ui.render();await settle()
 const report=text(ui.render())
 for(const word of ['The engine source changed beyond batch width','Segments per transfer batch','12 → 24','100.00','90.00','Candidate'])
   assert.ok(report.toLowerCase().includes(word.toLowerCase()),word)
})
test('single-node comparison keeps the selected pair and displays a measured delta only for comparable runs',async()=>{
 const taskId='1'.repeat(32),candidate='a'.repeat(32),base='b'.repeat(32)
 let comparable=false
 const ui=fixture((op,payload)=>{
   if(op==='distributed-workload-result'){
     assert.deepEqual({...payload},{task_id:taskId,run_id:candidate,baseline_run_id:base})
     return {ok:true,value:{candidate:{task_id:taskId,run_id:candidate},baseline:{task_id:'3'.repeat(32),run_id:base},
       comparison:{status:comparable?'single_factor_observation':'not_comparable',reason:comparable?null:'weight_content_unconfirmed',
         changed_settings:[{key:'gemv_autotune_max_tokens',baseline:null,candidate:2}],
         engine_ready_seconds:{baseline:55,candidate:50,delta:-5},warm_metrics:{ttft_p95_ms:{baseline:19,candidate:17,delta:-2}}}}}
   }
   return {ok:true,value:{task_id:taskId,integrity:true,nodes:[],rehearsal_runs:[{execution_mode:'single_node_baseline',
     run_id:candidate,stage:'workload_measured',metrics:{attempted:2,successful:2}}]}}
 },'DistributedPreparation',{taskId},'en')
 const button=label=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label)
 const setBase=id=>nodes(ui.render()).find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:id}})
 ui.render();await settle()
 button('Compare with another single-node run').props.onClick()
 setBase(candidate);assert.equal(button('Compare the two runs').props.disabled,true)
 setBase(base);await button('Compare the two runs').props.onClick()
 assert.match(text(ui.render()),/Weight contents are unconfirmed/);assert.ok(!nodes(ui.render()).some(n=>n.type==='table'))
 comparable=true;await button('Compare the two runs').props.onClick()
 const table=nodes(ui.render()).find(n=>n.type==='table')
 assert.match(text(table),/Time to engine readiness \(s\).*55.00.*50.00.*-5.00/)
 assert.match(text(ui.render()),/Unset in recipe.*2/)
})
test('retest selects the objective and changed sampler before exporting settings without starting a run',async()=>{
 const task='1'.repeat(32),candidate='a'.repeat(32),base='b'.repeat(32),run='2'.repeat(32),sampler='d'.repeat(64)
 const ui=fixture((op,payload)=>{
   if(op==='distributed-inspect')return {ok:true,value:{task_id:task,integrity:true,nodes:[],
     rehearsal_runs:[{execution_mode:'single_node_baseline',run_id:candidate,metrics:{attempted:4,successful:4}}]}}
   assert.equal(op,'distributed-workload-result')
   assert.equal(payload.objective,'output_tokens_per_second')
   const retest={objective:payload.objective,status:'retest_observed_setting',preferred:'baseline',source_task_id:task,source_run_id:base,
     worse_metrics:['ttft_p95_ms'],max_retest_duration_seconds:1200,sampler:{changed:true,installed_sha256:sampler}}
   if(payload.retest_duration_seconds!==undefined){
     assert.equal(payload.retest_duration_seconds,900)
     assert.equal(payload.retest_sampler_sha256,sampler)
     retest.material={settings:{run_id:run,expected_sampler_sha256:sampler}}
   }
   return {ok:true,value:{sha256:'f'.repeat(64),candidate:{task_id:task,run_id:candidate},baseline:{task_id:task,run_id:base},
     comparison:{status:'single_factor_observation',changed_settings:[],warm_metrics:{}},retest}}
 },'DistributedPreparation',{taskId:task},'en')
 const button=label=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label)
 ui.render();await settle()
 button('Compare with another single-node run').props.onClick()
 nodes(ui.render()).find(n=>n.type==='input'&&n.props.list).props.onChange({target:{value:base}})
 nodes(ui.render()).find(n=>n.type==='select').props.onChange({target:{value:'output_tokens_per_second'}})
 await button('Compare the two runs').props.onClick()
 assert.match(text(ui.render()),/Metrics that were worse with this setting.*Time to first token P95/)
 button('Download comparison receipt').props.onClick()
 assert.equal(ui.downloads[0].filename,'pilot-comparison-'+base+'-'+candidate+'.json')
 const prepare='Prepare settings with the current sampler'
 assert.equal(button(prepare).props.disabled,true)
 const setDuration=n=>nodes(ui.render()).find(e=>e.type==='input'&&e.props.type==='number').props.onChange({target:{value:n}})
 setDuration('1201');assert.equal(button(prepare).props.disabled,true)
 setDuration('900');await button(prepare).props.onClick()
 button('Download retest settings').props.onClick()
 assert.equal(ui.downloads[1].filename,'pilot-retest-'+run+'.json')
 setDuration('1000');assert.equal(button('Download retest settings'),undefined)
 assert.deepEqual(ui.calls.map(c=>c.op),['distributed-inspect','distributed-workload-result','distributed-workload-result'])
})

test('two-node preview downloads just the next-run settings, scoped to the source task, run and response',async()=>{
 for(const [locale,prepare,download,note] of [['en','Preview two-node retest settings','Download retest settings','fresh check of node permissions'],
        ['zh','预览双机复测设置','下载复测设置','重新核对当前节点授权']]){
  const trial={run_id:'1'.repeat(32),probe_id:'2'.repeat(32),http_status:500,generation_observed:false,cleanup_confirmed:true,
    stage:'extra_state_transfer_incomplete',owner_request:{dispatch_basis:'owner_response',response_sha256:'a'.repeat(64)}}
  const task='3'.repeat(32),max=900
  const ownerCard=fixture(()=>({ok:true,value:{task_id:task,integrity:true,nodes:[],trial_observations:[trial],
    rehearsal_runs:[{run_id:trial.run_id,paired_retest:{materials_retained:true,max_duration_seconds:max}}]}}),'DistributedPreparation',{taskId:task},locale)
  ownerCard.render();await settle()
  const props=nodes(ownerCard.render()).find(n=>n.type?.name==='PairRetestPreview').props
  assert.equal(props.maxSeconds,max)
  const pending=[]
  const ui=fixture((op,payload)=>{assert.equal(op,'distributed-paired-settings');return new Promise(resolve=>pending.push({resolve,payload}))},'PairRetestPreview',props,locale)
  const button=label=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label)
  const change=value=>nodes(ui.render()).find(n=>n.type==='input').props.onChange({target:{value}})
  ui.render();change('119');assert.equal(button(prepare).props.disabled,true)
  change('901');assert.equal(button(prepare).props.disabled,true)
  change('240');const first=button(prepare).props.onClick();await settle()
  assert.deepEqual({...pending[0].payload},{task_id:task,run_id:trial.run_id,duration_seconds:240})
  const response=(p,t,id,extra={})=>({ok:true,value:{source_task_id:p.task_id,source_run_id:p.run_id,source_probe_id:t.probe_id,
    source_result:{stage:t.stage,http_status:t.http_status,generation_observed:false,response_sha256:t.owner_request.response_sha256},
    execution_started:false,requires_current_admission:true,settings:{run_id:id.repeat(32),probe_id:'f'.repeat(32),
      deadline:Math.floor(Date.now()/1000)+p.duration_seconds,transfer_batch_blocks:12},...extra}})
  const next={...trial,run_id:'4'.repeat(32),probe_id:'5'.repeat(32)}
  props.taskId='6'.repeat(32);props.trial=next;ui.render();change('320')
  const second=button(prepare).props.onClick();await settle()
  const result=response(pending[1].payload,next,'7')
  pending[1].resolve(result);await second
  pending[0].resolve(response(pending[0].payload,trial,'8'));await first
  const body=text(ui.render())
  assert.ok(body.includes(next.probe_id)&&body.includes(note)&&body.includes('HTTP 500'));assert.ok(!body.includes(trial.probe_id))
  button(download).props.onClick()
  assert.equal(ui.downloads[0].filename,'pilot-pair-retest-'+result.value.settings.run_id+'.json')
  assert.deepEqual(JSON.parse(await ui.downloads[0].blob.text()),result.value.settings)
  change('300');assert.equal(button(download),undefined)
  const third=button(prepare).props.onClick();await settle()
  pending[2].resolve(response(pending[2].payload,trial,'9'));await third
  assert.equal(button(download),undefined);assert.ok(nodes(ui.render()).some(n=>n.props.role==='alert'))
 }
})
test('single-node trial displays direct generation and opens the runner samples by run ID',async()=>{
 const taskId='1'.repeat(32),runId='3'.repeat(32)
 const ui=fixture((op,payload)=>{
   if(op==='distributed-workload-result'){
     assert.deepEqual({...payload},{task_id:taskId,run_id:runId})
     return {ok:true,value:{receipt:{task_id:taskId,run_id:runId,samples:[{latency_ms:24}]},sha256:'a'.repeat(64)}}
   }
   return {ok:true,value:{task_id:taskId,title:'example',integrity:true,mode:'sglang_pd',nodes:[],
     rehearsal_runs:[{run_id:runId,execution_mode:'single_node_baseline',server_id:'one',gpu_ids:[1,3],
       state_pool_log:{schema:1,source:'sglang_mamba_allocation_log',log_sha256:'e'.repeat(64),log_bytes:1304,
         rows:[{tp_label:0,slots:6,conv_gb_x100:0,ssm_gb_x100:15},{tp_label:1,slots:6,conv_gb_x100:0,ssm_gb_x100:16}]},
       stage:'workload_measured',probe:{output:'OK',http_status:200},metrics:{successful:2,attempted:2,ttft_p95_ms:12.3}}]}}
 },'DistributedPreparation',{taskId},'en')
 ui.render();await settle()
 const tree=ui.render()
 for(const label of ['Single-node inference baseline','GPU 1, 3','HTTP 200','OK','Successful requests 2/2','TTFT P95 12.3 ms',
   'State pools at engine startup','TP 0 · Slots 6 · Conv 0.00 GB · SSM 0.15 GB','TP 1 · Slots 6','e'.repeat(64)])
   assert.ok(text(tree).includes(label),label)
 await nodes(tree).find(n=>n.type==='button'&&text(n)==='Inspect individual requests').props.onClick()
 await settle()
 assert.match(text(ui.render()),/latency_ms/)
})
test('live PD host measurements run only on request and render partial node results',async()=>{
 const id='e'.repeat(32)
 const ui=fixture((op,payload)=>{
   assert.equal(op,'distributed-probe');assert.equal(payload.task_id,id)
   return {ok:true,value:{task_id:id,distinct_nodes:null,nodes:[
     {role:'prefill',server_id:'a',status:'observed',registered_identity_match:true,devices:[{gpu_id:1,
       occupancy:'busy',free_mib:340,total_mib:1000}],tcp_ports:{api:'no_listener'},rdma:null},
     {role:'decode',server_id:'b',status:'unavailable'},
   ]}}
 },'DistributedLiveProbe',{taskId:id},'en')
 const button=nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Check both nodes live')
 assert.equal(ui.calls.length,0)
 await button.props.onClick();await settle()
 const result=text(ui.render())
 assert.match(result,/Busy/);assert.match(result,/340 \/ 1000 MiB/);assert.match(result,/No listener observed/)
 assert.match(result,/Node unavailable/);assert.equal(ui.calls.length,1)
})

test('RDMA site checks bind both roles, distinguish archived evidence and require every observation',async()=>{
 const id='e'.repeat(32),rdmaNodes=[{server_id:'a',role:'prefill'},{server_id:'b',role:'decode'}]
 const checks={namespace_identity:true,exclusive_vf:true,verbs_devices:true,peer_route:true}
 for(const locale of ['zh','en']){
  let defect=''
  const ui=fixture((op,payload)=>{
   assert.equal(op,'distributed-probe');assert.equal(payload.task_id,id)
   const archived=payload.check==='rdma_record'
   const rows=rdmaNodes.map(n=>({...n,status:archived?'no_record':'verified',checks:archived?{}:{...checks}}))
   if(!archived)for(const row of rows)row.vf_routes=['test0','test1'].map(hca=>({hca,port:1,status:'verified'}))
   if(defect==='missing' || defect==='partial')rows[0].vf_routes[1].status='unobserved'
   if(defect==='partial'){rows[0].status='evidence_incomplete';rows[0].checks.peer_route=false}
   if(defect==='duplicate')rows[0].vf_routes[1].hca='test0'
   if(defect==='role')rows[1].role='prefill'
   if(defect==='observation')delete rows[0].checks.peer_route
   return {ok:true,value:{task_id:id,scope:payload.check,ready_for_execution:defect==='scope',request_transport_verified:false,nodes:rows}}
  },'DistributedLiveProbe',{taskId:id,rdmaNodes},locale)
  const t=key=>locale==='en'?english[key]:key
  const click=async label=>{await nodes(ui.render()).find(n=>n.type==='button'&&text(n)===t(label)).props.onClick();await settle()}
  assert.equal(ui.calls.length,0)
  await click('查看最近的 RDMA 站点核验')
  assert.ok(text(ui.render()).includes(t('尚无站点核验记录')))
  await click('核验 RDMA 隔离站点')
  assert.ok(text(ui.render()).includes(t('站点四项检查通过')))
  assert.ok(text(ui.render()).includes(t('正式部署仍需站点后端、当前租约和真实请求的 RDMA 传输证据。')))
  assert.match(text(ui.render()),/test0.*test1/)
  defect='partial';await click('核验 RDMA 隔离站点')
  assert.ok(text(ui.render()).includes(t('未取得该 VF 的路由记录')))
  for(defect of ['role','observation','scope','missing','duplicate']){
   await click('核验 RDMA 隔离站点')
   assert.ok(nodes(ui.render()).some(n=>n.props.role==='alert'))
   assert.ok(!text(ui.render()).includes(t('站点四项检查通过')))
  }
 }
})
test('image stack form records ordered in-image Python module paths',async()=>{
 const ui=fixture(op=>({ok:true,value:op==='asset-catalog'?{assets:[],stacks:[],operations:[]}:op==='resource-catalog'?{servers:[server]}:{}}),'AssetWorkbench')
 ui.render();await settle();nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='添加兼容栈').props.onClick()
 const field=nodes(ui.render()).find(n=>n.type==='label'&&text(n).startsWith('镜像内 Python 模块目录'))
 nodes(field).find(n=>n.type==='input').props.onChange({target:{value:'/opt/pilot-deps:/opt/engine/python'}})
 nodes(ui.render()).find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()
 assert.equal(ui.calls.find(c=>c.op==='asset-stack-save').payload.recipe.python_path,'/opt/pilot-deps:/opt/engine/python')
})
test('ordered image module paths have an English label',async()=>{
 const ui=fixture(op=>({ok:true,value:op==='asset-catalog'?{assets:[],stacks:[],operations:[]}:op==='resource-catalog'?{servers:[server]}:{}}),'AssetWorkbench',{},'en')
 ui.render();await settle();nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Add compatibility stack').props.onClick()
 assert.ok(nodes(ui.render()).some(n=>n.type==='label'&&text(n).startsWith('Python module directories in the image (colon-separated, optional)')))
})
for(const language of ['zh','en'])for(const kind of ['model','image','stack']){
 test(`owner reviews and retires an experimental ${kind} registration in ${language}`,async()=>{
  const label=key=>language==='en'?english[key]:key
  const asset=kind!=='stack',id='fixture-'+kind
  const payload=asset?{asset_id:id,label:'Fixture asset',server_id:server.id,kind,source:{kind:'existing',location:'fixture'}}:
    {recipe:{id,label:'Fixture stack',platform:'musa',engine:'sglang',evidence_note:'Fixture reference'}}
  const p={kind:asset?'asset':'stack',id:'1'.repeat(32),digest:'a'.repeat(64),status:'pending',root_session:'fixture-root',payload:{...payload,expected_revision:0}}
  const catalog={assets:[],stacks:[],operations:[],proposals:[p]},request={proposal_id:p.id,expected_digest:p.digest}
  const tasks=asset?[{task_id:'2'.repeat(32),status:'completed',lease_status:'revoked',server_id:server.id},
    {task_id:'3'.repeat(32),status:'cancelled',lease_status:'expired',server_id:server.id}]:[]
  const review={task_ids:tasks.map(t=>t.task_id),digest:'b'.repeat(64)}
  let referenced=true
  const ui=fixture((op,body)=>{
   if(op==='asset-catalog')return {ok:true,value:catalog}
   if(op==='resource-catalog')return {ok:true,value:{servers:[server]}}
   if(op==='asset-register-proposal'){
    assert.deepEqual({...body},{...request,decision:'register_experiment'})
    Object.assign(p,{status:'registered',experiment:true})
    const entries=asset?catalog.assets:catalog.stacks
    entries.push({...payload,status:'registered',revision:1})
    return {ok:true,value:p}
   }
   if(op==='asset-review-retirement'){
    assert.deepEqual({...body},{...request,expected_revision:1})
    return {ok:true,value:{...request,kind:p.kind,registration_id:id,expected_revision:1,tasks,consumer_review:review}}
   }
   assert.equal(op,'asset-retire-registration')
   assert.deepEqual(JSON.parse(JSON.stringify(body)),{...request,expected_revision:1,consumer_review:review})
   if(referenced)return {ok:false,error:{message:'资产仍被分布式任务引用'}}
   catalog.assets=[];catalog.stacks=[];p.status='retired'
   return {ok:true,value:{retired:true,registration_id:id}}
  },'AssetWorkbench',{},language)
  const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label(name))
  ui.render();await settle()
  assert.equal(button('退役实验登记'),undefined)
  await button('登记为实验').props.onClick()
  assert.ok(text(ui.render()).includes(label('已登记为实验')))
  await button('退役实验登记').props.onClick()
  const confirm=nodes(ui.render()).find(n=>n.props.role==='group'&&n.props['aria-label']===label('退役实验登记'))
  assert.ok(text(confirm).includes(label('退役将从资产目录移除此登记。服务器文件、镜像和实验记录保留。')))
  for(const task of tasks)assert.ok(text(confirm).includes(task.task_id))
  button('取消').props.onClick()
  assert.equal(ui.calls.filter(c=>c.op==='asset-retire-registration').length,0)
  await button('退役实验登记').props.onClick();await button('确认退役').props.onClick()
  assert.ok(text(ui.render()).includes(label('资产仍被分布式任务引用')))
  assert.equal(p.status,'registered')
  referenced=false;await button('重新核对任务引用').props.onClick();await button('确认退役').props.onClick()
  assert.ok(text(ui.render()).includes(label('实验登记已退役')))
  assert.equal(button('退役实验登记'),undefined)
 })
}
test('a cancelled or mismatched retirement review cannot confirm another task set',async()=>{
 const id='trial-model',original={proposal_id:'1'.repeat(32),expected_digest:'a'.repeat(64),expected_revision:1}
 const payload={asset_id:id,kind:'model',label:'Trial model',server_id:server.id,source:{kind:'existing',location:'fixture'},expected_revision:0}
 const proposal={id:original.proposal_id,digest:original.expected_digest,kind:'asset',status:'registered',experiment:true,root_session:'root',payload}
 let finish
 const ui=fixture(op=>{
  if(op==='asset-catalog')return {ok:true,value:{assets:[{...payload,status:'registered',revision:1}],stacks:[],operations:[],proposals:[proposal]}}
  if(op==='resource-catalog')return {ok:true,value:{servers:[server]}}
  assert.equal(op,'asset-review-retirement');return new Promise(resolve=>{finish=resolve})
 },'AssetWorkbench',{},'zh')
 const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===name)
 ui.render();await settle()
 let pending=button('退役实验登记').props.onClick()
 assert.equal(button('确认退役'),undefined);button('取消').props.onClick()
 const preview={...original,kind:'asset',registration_id:id,tasks:[],consumer_review:{task_ids:[],digest:'b'.repeat(64)}}
 finish({ok:true,value:preview});await pending
 assert.equal(button('确认退役'),undefined)
 pending=button('退役实验登记').props.onClick()
 finish({ok:true,value:{...preview,consumer_review:{task_ids:['2'.repeat(32)],digest:'b'.repeat(64)}}});await pending
 assert.ok(text(ui.render()).includes('引用核对结果与当前登记不一致。'));assert.equal(button('确认退役'),undefined)
 assert.equal(ui.calls.some(c=>c.op==='asset-retire-registration'),false)
})
test('ordinary, edited, running and prepared registrations cannot be retired from their cards',async()=>{
 const payload={asset_id:'fixture-model',label:'Fixture model',server_id:server.id,kind:'model',source:{kind:'existing',location:'fixture'},expected_revision:1}
 const p={kind:'asset',id:'2'.repeat(32),digest:'b'.repeat(64),status:'pending',root_session:'fixture-root',payload}
 const item={...payload,status:'registered',revision:1}
 const catalog={assets:[item],stacks:[],operations:[],proposals:[p]}
 const ui=fixture(op=>({ok:true,value:op==='asset-catalog'?catalog:{servers:[server]}}),'AssetWorkbench')
 const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===name)
 ui.render();await settle()
 assert.equal(button('登记为实验'),undefined)
 p.status='registered';assert.equal(button('退役实验登记'),undefined)
 p.experiment=true;item.revision=2;assert.equal(button('退役实验登记'),undefined)
 item.revision=1;item.operation_id='op';assert.equal(button('退役实验登记'),undefined)
 delete item.operation_id;item.status='ready';assert.equal(button('退役实验登记'),undefined)
 assert.deepEqual(ui.calls.map(c=>c.op),['asset-catalog','resource-catalog'])
})
test('PD capability enables the bounded full-import image profile',async()=>{
 const ui=fixture(op=>({ok:true,value:op==='asset-catalog'?{assets:[],stacks:[],operations:[]}:op==='resource-catalog'?{servers:[server]}:{}}),'AssetWorkbench')
 ui.render();await settle();nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='添加兼容栈').props.onClick()
 const capability=nodes(ui.render()).find(n=>n.type==='label'&&text(n).trim()==='pd')
 nodes(capability).find(n=>n.type==='input').props.onChange({target:{checked:true}})
 const profile=nodes(ui.render()).find(n=>n.type==='label'&&text(n).startsWith('镜像核验方案'))
 nodes(profile).find(n=>n.type==='select').props.onChange({target:{value:'sglang_pd'}})
 assert.match(text(ui.render()),/无GPU、无网络容器/)
 nodes(ui.render()).find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()
 const saved=ui.calls.find(c=>c.op==='asset-stack-save').payload.recipe
 assert.ok(saved.capabilities.includes('pd'));assert.equal(saved.image_probe_profile,'sglang_pd')
})
test('PD image displays missing server checks as unchecked in both languages',async()=>{
 const asset={asset_id:'image-a',label:'Image A',server_id:'node-a',kind:'image',status:'ready',revision:1,
  source:{kind:'existing',location:'image-id'},prepared:{digest:'image-id',environment:{probe_profile:'sglang_pd',
    cli_checks:{sglang_rdma_map_import:true,transformers_config_import:false,sglang_runtime_import:true,sglang_model_class_import:false},
    cli_diagnostics:{sglang_model_class_import:{status:'not_checked'}}}}}
 for(const language of ['zh','en']){
  const ui=fixture(op=>({ok:true,value:op==='asset-catalog'?{assets:[asset],stacks:[],operations:[]}:op==='resource-catalog'?{servers:[server]}:{}}),'AssetWorkbench',{},language)
  ui.render();await settle();const shown=text(ui.render())
  assert.match(shown,language==='en'?/PD server launch command:.*not checked/:/PD服务启动命令：.*尚未核验/)
  assert.match(shown,language==='en'?/Model configuration import:.*failed/i:/模型配置导入：.*未通过/)
  assert.match(shown,language==='en'?/Selected model class import:.*not checked/i:/所选模型类导入：.*尚未核验/)
 }
})
test('software PD form saves fixed node model and bounded template without launching',async()=>{
 const calls=[]
 const ui=fixture((op,payload)=>{calls.push({op,payload});return {ok:true,value:op==='resource-catalog'?{servers:[server]}:op==='asset-catalog'?{assets:[{asset_id:'model-a',label:'Model A',server_id:'node-a',kind:'model',status:'ready'}]}:op==='asset-docker-inventory'?{images:[{Id:'sha256:'+'a'.repeat(64),RepoTags:['fixed:1']}]}:{}}},'SoftwareRecipeForm',{onSaved:async()=>{}})
 for(let i=0;i<4;i++){ui.render();await settle()}
 const fields=nodes(ui.render()).filter(n=>n.type==='label')
 for(const [label,value] of [['配方ID','pd-fixture'],['配方名称','PD fixture'],['独立验证模板','pd_vllm_shared']]){
  const field=fields.find(n=>text(n).startsWith(label));nodes(field).find(n=>['input','select'].includes(n.type)).props.onChange({target:{value}})
 }
 const tree=ui.render();nodes(tree).find(n=>n.type==='label'&&text(n).startsWith('本节点已核验模型')).children.find(n=>n?.type==='select').props.onChange({target:{value:'model-a'}})
 nodes(ui.render()).find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()
 const saved=calls.find(c=>c.op==='workbench-save-profile').payload.recipe
 assert.equal(saved.model_asset_id,'model-a');assert.equal(saved.server_id,'node-a');assert.equal(saved.timeout,600)
 assert.ok(!calls.some(c=>c.op==='workbench-run'||c.op==='workbench-prepare'))
})
test('BF16 workbench binds a bounded hotspot shape; other recipes keep their original contract',async()=>{
 for(const language of ['zh','en']){
  const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers:[server]}:op==='asset-catalog'?{assets:[]}:
    op==='asset-docker-inventory'?{images:[{Id:'sha256:'+'a'.repeat(64)}]}:{}}),'SoftwareRecipeForm',{onSaved:async()=>{}},language)
  for(let i=0;i<3;i++){ui.render();await settle()}
  const template=()=>nodes(ui.render()).find(n=>n.type==='select'&&nodes(n).some(o=>o.props.value==='rmsnorm_bf16_cuda'))
  template().props.onChange({target:{value:'rmsnorm_bf16_cuda'}})
  const change=(i,value)=>nodes(ui.render()).filter(n=>n.type==='input'&&n.props.type==='number')[i].props.onChange({target:{value}})
  change(0,'8192');change(1,'4096')
  const submit=()=>nodes(ui.render()).find(n=>n.type==='form').props.onSubmit({preventDefault(){}})
  assert.equal(nodes(ui.render()).find(n=>n.type==='button'&&n.props.type==='submit').props.disabled,true)
  await submit();assert.ok(!ui.calls.some(c=>c.op==='workbench-save-profile'))
  change(0,'64');change(1,'2048')
  assert.match(text(ui.render()),language==='en'?/Service hotspot input width/:/服务热点输入宽度/)
  await submit()
  assert.deepEqual(Array.from(ui.calls.at(-1).payload.recipe.benchmark_shape),[64,2048])
  template().props.onChange({target:{value:'rmsnorm_bf16_musa'}})
  await submit()
  assert.equal(ui.calls.at(-1).payload.recipe.template,'rmsnorm_bf16_musa')
  assert.deepEqual(Array.from(ui.calls.at(-1).payload.recipe.benchmark_shape),[64,2048])
  template().props.onChange({target:{value:'swiglu_bf16_cuda'}})
  change(1,'2050')
  assert.match(text(ui.render()),language==='en'?/Combined gate and up input width/:/拼接后 gate 与 up 的总宽度/)
  const previous=ui.calls.length
  await submit();assert.equal(ui.calls.length,previous)
  change(1,'4096');await submit()
  assert.equal(ui.calls.at(-1).payload.recipe.template,'swiglu_bf16_cuda')
  assert.deepEqual(Array.from(ui.calls.at(-1).payload.recipe.benchmark_shape),[64,4096])
  template().props.onChange({target:{value:'rmsnorm_torch'}})
  await submit();assert.ok(!Object.hasOwn(ui.calls.at(-1).payload.recipe,'benchmark_shape'))
 }
})

test('recipe form renders backend validation in the current language and retains ordinary messages',async()=>{
 const reason='只有 CUDA BF16 算子配方支持选择基准形状'
 for(const language of ['zh','en']){
  let message='recipe: '+reason
  const ui=fixture(op=>op==='workbench-save-profile'?{ok:false,error:{message}}:{ok:true,value:
    op==='resource-catalog'?{servers:[server]}:op==='asset-catalog'?{assets:[]}:op==='asset-docker-inventory'?{images:[{Id:'sha256:'+'a'.repeat(64)}]}:{}
  },'SoftwareRecipeForm',{onSaved:()=>assert.fail('rejected recipe was saved')},language)
  for(let i=0;i<3;i++){ui.render();await settle()}
  const submit=()=>nodes(ui.render()).find(n=>n.type==='form').props.onSubmit({preventDefault(){}})
  const alert=()=>text(nodes(ui.render()).find(n=>n.props.role==='alert'))
  await submit();assert.equal(alert(),'recipe: '+(language==='zh'?reason:english[reason]))
  message='第三方工具的原始提示';await submit();assert.equal(alert(),message)
 }
})

test('retiring a software recipe reviews its exact node and revision before an Owner confirms',async()=>{
 for(const language of ['zh','en']){
  const tr=s=>language==='en'?english[s]:s
  const p={id:'registered-rms',label:'RMS',server_id:'node-a',revision:3,profile_digest:'a'.repeat(64)}
  const reason='请先清理并复核使用该配方的工作区任务'
  let failed=true,refreshes=0
  const ui=fixture(op=>op==='workbench-retire-profile'&&failed?{ok:false,error:{message:reason}}:{ok:true,value:
   op==='resource-catalog'?{servers:[server]}:op==='asset-catalog'?{assets:[]}:op==='asset-docker-inventory'?{images:[]}:{}},
   'SoftwareRecipeForm',{onSaved:async()=>{refreshes++},profiles:[p]},language)
  const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===tr(name))
  ui.render();await settle()
  button('退役软件配方').props.onClick()
  assert.match(text(ui.render()),/registered-rms · node-a · v3/)
  button('取消').props.onClick()
  assert.ok(!button('确认配方退役'))
  assert.ok(!ui.calls.some(c=>c.op==='workbench-retire-profile'))
  button('退役软件配方').props.onClick()
  await button('确认配方退役').props.onClick()
  assert.equal(text(nodes(ui.render()).find(n=>n.props.role==='alert')),tr(reason))
  failed=false
  await button('确认配方退役').props.onClick()
  const calls=ui.calls.filter(c=>c.op==='workbench-retire-profile')
  assert.equal(calls.length,2)
  for(const {payload} of calls)assert.deepEqual({...payload},{profile_id:p.id,expected_revision:3,expected_digest:p.profile_digest})
  assert.equal(refreshes,1)
  assert.ok(!button('确认配方退役'))
 }
})
test('reviewed service profile shows primary input shapes only for the lead kernel',async()=>{
 const task='a'.repeat(32),job='b'.repeat(32)
 const record={task_id:task,job_id:job,status:'verified_service_profile',request_id:'r',
  suggested_operator_recipes:[{template:'rmsnorm_bf16_cuda',benchmark_shape:[64,2048]},{template:'swiglu_bf16_cuda',benchmark_shape:[32,4096]},
   {template:'rmsnorm_bf16_musa',benchmark_shape:[16,1024]},{template:'rmsnorm_bf16_musa',benchmark_shape:[-1,64]}],traces:[{summary:{
  top:[{name:'copy',category:'gpu_memcpy'},{name:'fast_norm',category:'kernel'},{name:'other',category:'kernel'}],
  operator_shapes:[{kernel:'fast_norm',operator:'aten::rms_norm',input_shapes:[[64,2048],[2048]],input_dtypes:['c10::BFloat16','Half']},
   {kernel:'other',operator:'different',input_shapes:[[1,32]],input_dtypes:['Half']}]}}]}
 for(const lang of ['en','zh']){
  const ui=fixture(()=>({ok:true,value:record}),'ServiceProfileEvidence',{taskId:task,sessionId:'root',jobs:[{job_id:job,candidate_id:'c1'}]},lang)
  await nodes(ui.render()).find(n=>n.type==='button').props.onClick()
  const tree=ui.render(),summary=nodes(tree).find(n=>n.type==='ul')
  assert.match(text(summary),/aten::rms_norm · c10::BFloat16 · 64 × 2048/)
  assert.doesNotMatch(text(summary),/different|Half/)
  assert.match(text(tree),lang==='en'?/Primary inputs linked to the top kernel/:/首位内核关联的主输入/)
  assert.match(text(tree),lang==='en'?/Suggested workbench recipe for this shape/:/建议在软件工作区登记 CUDA BF16 RMSNorm 配方/)
  assert.match(text(tree),/SwiGLU.*32 × 4096/)
  assert.match(text(tree),/MUSA BF16 RMSNorm.*16 × 1024/)
  assert.doesNotMatch(text(tree),/-1 × 64/)
 }
})
test('large service traces show verified per-rank counts and durations without offering operator recipes',async()=>{
 const task='a'.repeat(32),job='b'.repeat(32)
 const record={task_id:task,job_id:job,status:'verified_service_profile',request_id:'r',analysis_scope:'pilot-gpu-duration-ranking-v1',
  suggested_operator_recipes:[{template:'rmsnorm_bf16_cuda',benchmark_shape:[64,2048]}],operator_recipe_requirement:'musa_weighted_rmsnorm',
  traces:[{file:'rank-00.json.gz',summary:{top:[{name:'copy',category:'gpu_memcpy',count:4,total_us:16},{name:'norm',category:'kernel',count:2,total_us:5.5}],
    operator_shapes:[{kernel:'norm',operator:'aten::rms_norm',input_shapes:[[64,2048]],input_dtypes:['Half']}]}},
   {file:'rank-01.json.gz',summary:{top:[{name:'fill',category:'gpu_memset',count:3,total_us:6}]}}]}
 for(const lang of ['zh','en']){
  const ui=fixture(()=>({ok:true,value:record}),'ServiceProfileEvidence',{taskId:task,sessionId:'root',jobs:[{job_id:job,candidate_id:'c1'}]},lang)
  await nodes(ui.render()).find(n=>n.type==='button').props.onClick()
  const tree=ui.render(),ranks=nodes(tree).filter(n=>n.type==='section').map(text)
  assert.equal(ranks.length,2)
  assert.match(ranks[0],/rank-00.json.gz.*copy · ×4 · 16 µs.*norm · ×2 · 5.5 µs/)
  assert.match(ranks[1],/rank-01.json.gz.*fill · ×3 · 6 µs/)
  const paragraphs=nodes(tree).filter(n=>n.type==='p').map(text).join(' ')
  assert.match(paragraphs,lang==='en'?/Use this ranking to locate hotspots/:/该排名用于定位热点/)
  assert.doesNotMatch(paragraphs,/Suggested workbench recipe|建议在软件工作区登记|residual in place|原位更新残差/)
  assert.ok(!nodes(tree).some(n=>n.type==='h4'))
 }
})
test('service profile shows MT-Perf connection counts only for a recognized diagnostic in the reviewed job',async()=>{
 const task='a'.repeat(32),job='b'.repeat(32),code='musa_mt_perf_connection_failed'
 for(const lang of ['zh','en']){
  const record={task_id:task,job_id:job,status:'verified_service_profile',request_id:'r',traces:[],
   recorded_operator_gate:true,operator_gate_qualified:false,compute_coverage:{status:'compute_kernels_missing',next_step:'profile_known_device_kernel'}}
  const ui=fixture(()=>({ok:true,value:record}),'ServiceProfileEvidence',{taskId:task,sessionId:'root',jobs:[{job_id:job,candidate_id:'c1'}]},lang)
  for(const [diagnostic,counts] of [[undefined,null],[{code,km_errors:0,hw_errors:0},null],[{code,km_errors:3},null],
   [{code:'unknown',km_errors:2,hw_errors:4},null],[{code,km_errors:-1,hw_errors:1},null],
   [{code,km_errors:2,hw_errors:5},'km 2 · hw 5'],[{code,km_errors:0,hw_errors:1},'km 0 · hw 1']]){
   record.compute_coverage.profiler_diagnostic=diagnostic
   await nodes(ui.render()).find(n=>n.type==='button').props.onClick()
   const visible=text(ui.render())
   if(counts){
    assert.ok(visible.includes((lang==='zh'?'本作业日志中的 MUPTI MT-Perf 连接失败次数':'MUPTI MT-Perf connection failures in this job’s log')+' · '+counts))
    assert.match(visible,lang==='zh'?/单独采样一个已知计算算子.*MUPTI 日志.*关联 ID/:/known compute operator separately.*MUPTI log.*correlation ID/)
   }else{
    assert.doesNotMatch(visible,/MUPTI|MT-Perf/)
    assert.match(visible,lang==='zh'?/同一镜像和设备.*关联 ID/:/same image and GPU.*correlation ID/)
   }
  }
 }
})
test('service profile qualification distinguishes a legacy passing gate from transfers and host launches',async()=>{
 const task='a'.repeat(32),job='c'.repeat(32)
 const record={task_id:task,job_id:job,status:'verified_service_profile',request_id:'r',analysis_scope:'pilot-gpu-duration-ranking-v1',
  recorded_operator_gate:true,operator_gate_qualified:false,compute_coverage:{status:'compute_kernels_missing',next_step:'profile_known_device_kernel'},
  traces:[{file:'rank-00.json.gz',activity:{transfers:13,host_kernel_launches:61,gpu_annotations:2},
   summary:{kernel_events:0,top:[{category:'gpu_memcpy',name:'copy',count:13,total_us:16.263}]}}]}
 for(const lang of ['zh','en']){
  const ui=fixture(()=>({ok:true,value:record}),'ServiceProfileEvidence',{taskId:task,sessionId:'root',jobs:[{job_id:job,candidate_id:'c1'}]},lang)
  await nodes(ui.render()).find(n=>n.type==='button').props.onClick()
  const tree=ui.render(),visible=nodes(tree).filter(n=>n.type==='p').map(text).join(' ')
  assert.match(visible,lang==='en'?/Device compute kernel timing is missing/:/采样缺少设备计算内核计时/)
  assert.match(visible,lang==='en'?/Recorded profile gate · Pass · Current profile qualification · failed/:/原作业采样门槛 · 通过 · 按当前规则复核 · 未通过/)
  assert.match(visible,lang==='en'?/Device compute kernels 0 · Device transfers 13 · Host kernel launches 61 · GPU annotations 2/:/设备计算内核 0 · 设备传输 13 · 主机内核发射 61 · GPU 注解事件 2/)
  assert.match(visible,lang==='en'?/same image and GPU.*correlation ID/:/同一镜像和设备.*关联 ID/)
  assert.doesNotMatch(visible,/Use this ranking to locate hotspots|该排名用于定位热点/)
  assert.match(nodes(tree).filter(n=>n.type==='li').map(text).join(' '),/copy · ×13 · 16.263 µs/)
  const {group}=onlinePDCase()
  for(const [reason,zh,en] of [['profile_review_required','原服务采样待复核','The original service profile needs review'],
                              ['profile_retest_required','缺少计算内核证据，请重新验收','Compute kernel evidence is missing. Retest the service']]){
   const members=group.members.map(m=>({...m,reason}))
   const panel=fixture(()=>{},'ServiceControlPanel',{service:{...group,members},tasks:[],act:()=>{}},lang)
   assert.ok(nodes(panel.render()).filter(n=>n.type==='li').map(text).some(line=>line.includes(lang==='en'?en:zh)))
  }
 }
})
test('a BF16 hotspot with incomplete arguments explains the missing evidence in both languages',async()=>{
 const task='a'.repeat(32),job='b'.repeat(32)
 const reasons=[
  ['unweighted_bf16_rmsnorm_arguments',/absent weight and epsilon of 1e-6/,/空权重和 epsilon 1e-6/],
  ['musa_weighted_rmsnorm',/updates the residual in place/,/原位更新残差/]]
 for(const lang of ['zh','en'])for(const [reason,en,zh] of reasons){
  const record={task_id:task,job_id:job,status:'verified_service_profile',request_id:'r',traces:[],operator_recipe_requirement:reason}
  const ui=fixture(()=>({ok:true,value:record}),'ServiceProfileEvidence',{taskId:task,sessionId:'root',jobs:[{job_id:job,candidate_id:'c1'}]},lang)
  await nodes(ui.render()).find(n=>n.type==='button').props.onClick()
  const visible=nodes(ui.render()).filter(n=>n.type==='p').map(text).join(' ')
  assert.match(visible,lang==='en'?en:zh)
  assert.doesNotMatch(visible,/Suggested workbench recipe|建议在软件工作区登记/)
 }
})
test('Docker view offers no mutation to an external container',async()=>{
 const ui=fixture(()=>({ok:true,value:{daemon:{version:'1',root:'/data/docker',data_disk:true},image_storage:{scope:'node_docker_daemon',shared_images_preserved:true},management_boundary:'外部仅查看',containers:[{id:'foreign',name:'production',state:'running',owned:false}],images:[]}}),'DockerControl',{server})
 nodes(ui.render()).find(n=>n.type==='button').props.onClick();await settle()
 const tree=ui.render();assert.match(text(tree),/production.*外部容器，仅查看/)
 assert.match(text(tree),/共享镜像仍占用节点存储/)
 assert.deepEqual(nodes(tree).filter(n=>n.type==='button').map(text),['读取 Docker 状态'])
 assert.equal(ui.calls.length,1);assert.equal(ui.calls[0].op,'asset-docker-inventory')
})
test('Docker storage isolation only presents observed scope and never leaks runtime identifiers',async()=>{
 const digest='a'.repeat(64)
 for(const locale of ['zh','en']){
  for(const isolation of [undefined,{status:'unverified',observed_external_containers:0,inventory_complete:true,daemon_identity_sha256:digest,docker_root_on_data_disk:true},
    {status:'external_containers_observed',observed_external_containers:2,inventory_complete:false,daemon_identity_sha256:null,docker_root_on_data_disk:null}]){
   const data={daemon:{version:'test',root:'/fixture/private-root',data_disk:null},image_storage:{shared_images_preserved:true,isolation},management_boundary:'',containers:[],images:[]}
   const ui=fixture(()=>({ok:true,value:data}),'DockerControl',{server},locale)
   nodes(ui.render()).find(n=>n.type==='button').props.onClick();await settle()
   const output=text(ui.render()),external=isolation?.observed_external_containers===2
   assert.ok(output.includes(external?(locale==='zh'?'已观察到外部容器':'External containers observed'):(locale==='zh'?'运行时独占性未核验':'Dedicated runtime unverified')))
   if(isolation)assert.ok(output.includes(locale==='zh'?'已观察到的外部容器数 '+isolation.observed_external_containers:'External containers observed '+isolation.observed_external_containers))
   if(!isolation?.docker_root_on_data_disk)assert.ok(output.includes(locale==='zh'?'存储位置未核验':'Storage location unverified'))
   assert.ok(!output.includes('private-root')&&!output.includes(digest))
  }
 }
})
test('owned Docker container opens its task without issuing a Docker mutation',async()=>{
 let selected
 const ui=fixture(()=>({ok:true,value:{daemon:{version:'1',root:'/data/docker',data_disk:true},management_boundary:'外部仅查看',containers:[{id:'own',name:'pilot',state:'running',owned:true,kind:'software',task_id:'a'.repeat(32)},{id:'foreign',name:'production',state:'running',owned:false}],images:[]}}),'DockerControl',{server,onOpenTask:c=>{selected=c}})
 nodes(ui.render()).find(n=>n.type==='button').props.onClick();await settle()
 const buttons=nodes(ui.render()).filter(n=>n.type==='button'&&text(n)==='查看所属任务')
 assert.equal(buttons.length,1);buttons[0].props.onClick();assert.equal(selected.task_id,'a'.repeat(32));assert.equal(selected.kind,'software')
 assert.deepEqual(ui.calls.map(c=>c.op),['asset-docker-inventory'])
})
test('inference container navigation resolves the existing task session',async()=>{
 let opened
 const node={...server,connection:{transport:'ssh'},policy:{mode:'observe',operations:[],network_ports:[],approvable_gpu_ids:[],gpu_sharing:'exclusive',max_cpu_cores:2,max_memory_gib:4,max_disk_gib:5,max_duration_seconds:90,allow_source_edit:false}}
 const catalog={servers:[node],assets:{models:[],images:[],machines:[]},proposals:[],audit:[]}
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?catalog:op==='open'?{sessionId:'existing-session'}:{}}),'Resources',{onTask:(id,show)=>{opened={id,show}}})
 for(let i=0;i<4;i++){ui.render();await settle()}
 const docker=nodes(ui.render()).find(n=>typeof n.type==='function'&&n.type.name==='DockerControl')
 await docker.props.onOpenTask({kind:'inference',task_id:'a'.repeat(32)})
 assert.deepEqual(opened,{id:'existing-session',show:true})
 assert.equal(ui.calls.at(-1).op,'open');assert.equal(ui.calls.at(-1).payload.task_id,'a'.repeat(32))
})
async function resourceReviewForm(language) {
  const servers=['a','b'].map(id=>({...server,id,label:'Node '+id,executor_available:true,connection:{transport:'local'},
   policy:{mode:'review',approvable_gpu_ids:[0],network_ports:[],distributed_networks:[]},
   observation:{received_at:1,identity:{},cpu:{affinity_cores:4,affinity_ids:[0,1,32,33]},memory:{},gpus:[],gpu_processes:[]}}))
  const limits={cpu_cores:4,memory_gib:16,disk_gib:5,duration_seconds:2400}
  const catalog={servers,assets:{machines:servers,models:[{id:'model'}],images:[{id:'image'}]},proposals:[],audit:[]}
  const ui=fixture((op,args)=>{
   if(op==='resource-policy'){
    const node=servers.find(s=>s.id===args.server_id)
    assert.equal(args.expected_revision,node.revision)
    node.policy={...args.policy};node.revision++
    return {ok:true,value:node}
   }
   return {ok:true,value:op==='resource-catalog'?catalog:op==='resource-assess'?{
   server_id:args.server_id,requirements:{reason:'review'},suggested_gpu_ids:[0],suggested_limits:limits,
   engines:[{id:'image',compatible:true}],limitations:[],recommendation_ready:true}:{root_session:'session'}}
  },'Resources',{onTask(){}},language)
  const label=key=>{if(language==='zh')return key;assert.ok(english[key],key);return english[key]}
  const button=key=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label(key))
  const input=key=>nodes(nodes(ui.render()).find(n=>n.type==='label'&&n.children[0]===label(key))).find(n=>n.type==='input')
  const editor=()=>nodes(ui.render()).find(n=>n.type?.name==='Editor')
  const change=(key,value)=>input(key).props.onChange({target:{value}})
  const plan=async()=>{await button('分析整机与适配方案').props.onClick();button('制定资源审批方案').props.onClick()}
  const proposals=()=>ui.calls.filter(c=>c.op==='resource-propose')
  for(let i=0;i<3;i++){ui.render();await settle()}
  return {ui,servers,catalog,label,button,input,editor,change,plan,proposals}
}
test('each node stores its optional deployment memory limit and submits higher fractions for resource approval',async()=>{
 for(const language of ['zh','en']){
  const {ui,servers,label,button,input,editor,change,plan,proposals}=await resourceReviewForm(language)
  const field='单机部署显存比例上限（可留空）',save=()=>button('保存权限上限')
  const submit=fraction=>{const {initial,onSave}=editor().props;return onSave({...initial,serving:{...initial.serving,mem_fraction_static:fraction}})}
  assert.equal(input(field).props.value,'')
  for(const value of ['0.049','1','1.2','-0.2','nan','0x1','1e-']){
   change(field,value)
   assert.ok(input(field).props['aria-invalid']&&save().props.disabled)
   assert.ok(text(ui.render()).includes(label('单机部署显存比例须大于等于 0.05 且小于 1。')))
   await save().props.onClick()
  }
  assert.equal(ui.calls.filter(c=>c.op==='resource-policy').length,0)
  change(field,'.725');await plan();await submit(.725)
  assert.equal(proposals().length,0)
  await save().props.onClick();ui.render();await plan()
  assert.equal(servers[0].policy.max_deployment_memory_fraction,.725)
  assert.equal(editor().props.assets.machines[0].max_deployment_memory_fraction,.725)
  await submit(.726);assert.equal(proposals().length,0)
  await submit(.725);assert.equal(proposals().length,1)
  assert.equal(proposals()[0].payload.plan.serving.mem_fraction_static,.725)
  nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Node b').props.onClick();ui.render();ui.render()
  assert.equal(input(field).props.value,'')
  change(field,'.05');await save().props.onClick();ui.render();await plan()
  assert.equal(editor().props.initial.serving.mem_fraction_static,.05)
  await submit(.06);assert.equal(proposals().length,1)
  change(field,'');await save().props.onClick();ui.render();await plan()
  assert.ok(!Object.hasOwn(servers[1].policy,'max_deployment_memory_fraction'))
  assert.equal(editor().props.assets.machines[0].max_deployment_memory_fraction,.6)
  assert.ok(ui.calls.every(c=>!['resource-approve','resource-execute','create','start'].includes(c.op)))
 }
})
test('resource review freezes only explicit supported CPU IDs and clears the editor on a node change',async()=>{
 for(const language of ['zh','en']){
  const {ui,servers,label,button,input,editor,change,plan,proposals}=await resourceReviewForm(language)
  const field='固定容器 CPU 编号（可留空）'
  await plan()
  assert.ok(text(ui.render()).includes(label('当前允许的 CPU 编号')+' · 0, 1, 32, 33'))
  for(const invalid of ['2','1,1','2-1','0-8192','0-4','32,','1e0','-1']){
   change(field,invalid)
   assert.equal(editor().props.saveBlocked,true)
   assert.ok(nodes(ui.render()).find(n=>n.props.role==='alert'))
   await editor().props.onSave(editor().props.initial);assert.equal(proposals().length,0)
  }
  change(field,'32-33，0-1');change('CPU核心','3')
  assert.equal(editor().props.saveBlocked,true)
  change('CPU核心','4');assert.equal(editor().props.saveBlocked,false)
  await editor().props.onSave(editor().props.initial)
  assert.deepEqual(Array.from(proposals()[0].payload.limits.cpu_ids),[0,1,32,33])
  button('制定资源审批方案').props.onClick();change(field,'33')
  nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Node b').props.onClick()
  ui.render();ui.render();delete servers[1].observation.cpu.affinity_ids
  await plan();assert.equal(input(field).props.value,'')
  change(field,'0');assert.equal(editor().props.saveBlocked,true)
  change(field,'');assert.equal(editor().props.saveBlocked,false)
  await editor().props.onSave(editor().props.initial)
  assert.ok(!Object.hasOwn(proposals()[1].payload.limits,'cpu_ids'))
 }
})
test('owner PID ceilings and deployment requests enforce saved node policy in both languages',async()=>{
 for(const language of ['zh','en']){
  const {ui,servers,catalog,label,button,input,editor,change,plan,proposals}=await resourceReviewForm(language)
  const ceiling='普通部署 PID 配额上限（可留空）',field='本次部署 PID 配额（可留空）'
  const save=()=>button('保存权限上限'),submit=()=>editor().props.onSave(editor().props.initial)
  assert.equal(input(ceiling).props.value,'')
  await plan()
  assert.equal(input(field).props.value,'')
  assert.ok(text(ui.render()).includes(label('已登记的节点 PID 上限')+' · 512'))
  for(const value of ['63','-1','1025','512.0','1e3','0x200','none']){
   change(ceiling,value);change(field,value)
   assert.equal(save().props.disabled,true);assert.equal(editor().props.saveBlocked,true)
   assert.ok(text(ui.render()).includes(label('PID 配额须为 64–1024 的整数。')))
   await save().props.onClick();await submit()
  }
  assert.equal(ui.calls.filter(c=>c.op==='resource-policy').length,0);assert.equal(proposals().length,0)
  change(ceiling,'1024');change(field,'768')
  assert.ok(text(ui.render()).includes(label('申请的 PID 配额超过已登记的节点上限。')))
  assert.equal(editor().props.saveBlocked,true);await submit();assert.equal(proposals().length,0)
  await save().props.onClick();ui.render()
  assert.equal(servers[0].policy.max_pid_limit,1024)
  assert.equal(editor(),undefined)
  await plan()
  assert.equal(input(field).props.value,'')
  for(const value of ['1024','512','']){
   change(field,value);assert.equal(editor().props.saveBlocked,false)
   await submit()
   const payload=proposals().at(-1).payload.limits
   assert.equal(Object.hasOwn(payload,'pid_limit'),Boolean(value))
   if(value)assert.equal(payload.pid_limit,Number(value))
   button('制定资源审批方案').props.onClick()
  }
  change(field,'1000');change(ceiling,'900')
  servers[1].policy.max_pid_limit=64
  nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='Node b').props.onClick()
  ui.render();ui.render();await plan()
  assert.equal(input(ceiling).props.value,64);assert.equal(input(field).props.value,'')
  assert.equal(editor().props.saveBlocked,true);await submit()
  change(field,'65');assert.equal(editor().props.saveBlocked,true)
  change(field,'64');assert.equal(editor().props.saveBlocked,false);await submit()
  assert.equal(proposals().length,4);assert.equal(proposals().at(-1).payload.limits.pid_limit,64)
  change(ceiling,'');await save().props.onClick();ui.render()
  assert.ok(!Object.hasOwn(servers[1].policy,'max_pid_limit'))
  await plan();assert.equal(editor().props.saveBlocked,false)
  const pending={id:'frozen',plan:{title:'Frozen draft',gpu_ids:[0]},status:'pending',review_expires_at:1}
  catalog.proposals.push({...pending,limits:{pid_limit:768}},{...pending,id:'legacy',limits:{}})
  for(const frozen of ['768',label('512（默认）')])assert.ok(text(ui.render()).includes(label('容器 PID 配额')+' · '+frozen))
 }
})
test('owner resource review displays the frozen SGLang page size in both languages',async()=>{
 for(const locale of ['zh','en']){
  const plan={title:'Reviewed deployment',gpu_ids:[0],serving:{page_size:1}}
  const proposal={id:'frozen',plan,status:'pending',review_expires_at:1}
  const catalog={assets:{models:[],images:[],machines:[]},servers:[],proposals:[proposal],audit:[]}
  const ui=fixture(()=>({ok:true,value:catalog}),'Resources',{},locale)
  ui.render();await settle()
  const label=(locale==='zh'?'SGLang KV 缓存页大小':'SGLang KV cache page size')+' · 1 token'
  assert.ok(text(ui.render()).includes(label))
  delete plan.serving.page_size;assert.ok(!text(ui.render()).includes(label))
 }
})
test('Restored software task downloads its complete archive without a remote mutation',async()=>{
 const task={id:'a'.repeat(32),plan:{title:'Archived code',goal:'Keep complete source'},status:'restored',restored:true,candidates:[{candidate_id:'c1',source_archive:'local/c1.tar.gz'}],results:[]}
 const ui=fixture(op=>({ok:true,value:op==='workbench-catalog'?{profiles:[],tasks:[task]}:op==='workbench-source-download'?{filename:'source.tar.gz',data:Buffer.from('source fixture').toString('base64')}: {}}),'BuildWorkbench',{taskId:task.id})
 ui.render();await settle();const tree=ui.render()
 nodes(tree).find(n=>n.type==='button'&&text(n)==='下载 c1 源码归档').props.onClick();await settle()
 assert.equal(ui.downloads.length,1);assert.equal(ui.downloads[0].filename,'source.tar.gz')
 assert.ok(ui.calls.some(c=>c.op==='workbench-source-download'))
 assert.ok(!ui.calls.some(c=>['workbench-run','workbench-prepare','workbench-source-export'].includes(c.op)))
})
test('single-run operator speedup prompts an independent repeat without launching a job',async()=>{
 const task={id:'b'.repeat(32),plan:{title:'RMSNorm',goal:'Measure a candidate'},status:'restored',candidates:[],results:[],
  validation:{candidate_id:'c1',pipeline:'passed',business_goal:'partial',gpu_numerical:'passed',operator_performance:'improved',operator_retest:'needs_retest',inference_service:'not_validated'}}
 const ui=fixture(op=>({ok:true,value:op==='workbench-catalog'?{profiles:[],tasks:[task]}:{}}),'BuildWorkbench',{taskId:task.id})
 ui.render();await settle();const content=text(ui.render())
 assert.match(content,/业务检查：部分通过/);assert.match(content,/算子复测：在同一卡上重新构建该候选以复测加速/)
 assert.deepEqual(ui.calls.map(c=>c.op),['workbench-catalog'])
})
test('software tasks show frozen server and can be filtered without executing',async()=>{
 const task=(id,server_id,kind)=>({id:id.repeat(32),server_id,kind,plan:{title:'同名任务',goal:'验证'},status:'draft',candidates:[],results:[]})
 const ui=fixture(op=>({ok:true,value:op==='workbench-catalog'?{profiles:[],tasks:[task('a','node-a','operator'),task('b','node-b','profile')]}:{}}),'BuildWorkbench')
 ui.render();await settle()
 let tree=ui.render()
 assert.match(text(tree),/同名任务 · node-a · 算子/);assert.match(text(tree),/同名任务 · node-b · 性能剖析/)
 nodes(tree).find(n=>n.type==='select'&&n.props['aria-label']==='按服务器筛选工作区任务').props.onChange({target:{value:'node-b'}})
 tree=ui.render();assert.doesNotMatch(text(tree),/同名任务 · node-a/);assert.match(text(tree),/同名任务 · node-b/)
 assert.deepEqual(ui.calls.map(c=>c.op),['workbench-catalog'])
})
test('Network port editing preserves a trailing comma until a second port is entered',async()=>{
 const node={...server,connection:{transport:'ssh'},policy:{mode:'review',operations:['network'],network_ports:[23181],approvable_gpu_ids:[],gpu_sharing:'exclusive',max_cpu_cores:2,max_memory_gib:4,max_disk_gib:5,max_duration_seconds:90,allow_source_edit:false}}
 const catalog={servers:[node],assets:{models:[],images:[],machines:[]},proposals:[],audit:[]}
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?catalog:{}}),'Resources',{})
 for(let i=0;i<4;i++){ui.render();await settle()}
 const portField=()=>nodes(ui.render()).find(n=>n.type==='label'&&text(n).startsWith('允许网络检查端口'))
 const input=()=>nodes(portField()).find(n=>n.type==='input')
 input().props.onChange({target:{value:'23181,'}})
 assert.equal(input().props.value,'23181,')
 input().props.onChange({target:{value:'23181，23182'}})
 assert.equal(input().props.value,'23181，23182')
 nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='保存权限上限').props.onClick();await settle()
 const saved=ui.calls.find(c=>c.op==='resource-policy')
 assert.deepEqual(Array.from(saved.payload.policy.network_ports),[23181,23182])
})
test('owner can enter extra routed networks without implicitly granting network access',async()=>{
 const node={...server,connection:{transport:'ssh'},policy:{mode:'observe',operations:[],network_ports:[],approvable_gpu_ids:[],gpu_sharing:'exclusive',max_cpu_cores:2,max_memory_gib:4,max_disk_gib:5,max_duration_seconds:90,allow_source_edit:false}}
 const catalog={servers:[node],assets:{models:[],images:[],machines:[]},proposals:[],audit:[]}
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?catalog:{}}),'Resources',{})
 for(let i=0;i<4;i++){ui.render();await settle()}
 const field=nodes(ui.render()).find(n=>n.type==='label'&&text(n).startsWith('额外允许的跨机 IPv4 网段'))
 nodes(field).find(n=>n.type==='input').props.onChange({target:{value:'100.63.105.0/24，100.63.106.0/24'}})
 nodes(ui.render()).find(n=>n.type==='button'&&text(n)==='保存权限上限').props.onClick();await settle()
 const saved=ui.calls.find(c=>c.op==='resource-policy').payload.policy
 assert.deepEqual(Array.from(saved.distributed_networks),['100.63.105.0/24','100.63.106.0/24'])
 assert.equal(saved.mode,'observe');assert.deepEqual(Array.from(saved.network_ports),[]);assert.deepEqual(Array.from(saved.approvable_gpu_ids),[])
})
test('missing GPU process evidence is shown as unknown, not an idle GPU',async()=>{
 const node={...server,connection:{transport:'ssh'},policy:{mode:'observe',operations:[],network_ports:[],approvable_gpu_ids:[],gpu_sharing:'exclusive',max_cpu_cores:2,max_memory_gib:4,max_disk_gib:5,max_duration_seconds:90,allow_source_edit:false},
  observation:{received_at:1,identity:{hostname:'fixture'},accelerator_platform:'cuda',cpu:{logical_cores:8},memory:{available_bytes:1024},gpus:[{index:0,uuid:'gpu-0',name:'GPU',free_mib:7000,total_mib:8000}],gpu_processes:[],gpu_processes_known:false}}
 const catalog={servers:[node],assets:{models:[],images:[],machines:[]},proposals:[],audit:[]}
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?catalog:{}}),'Resources',{})
 for(let i=0;i<4;i++){ui.render();await settle()}
 const tree=ui.render();assert.match(text(tree),/GPU进程占用未知/);assert.match(text(tree),/7000 \/ 8000 未知/)
})
test('distributed topology can be reviewed without launching or changing authority',async()=>{
 const servers=[{id:'node-a',label:'Node A'},{id:'node-b',label:'Node B'}]
 const assets={models:servers.map((s,i)=>({id:'model-'+i,label:'Model '+i,server_id:s.id})),images:servers.map((s,i)=>({id:'image-'+i,label:'Image '+i,server_id:s.id}))}
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers,assets}:op==='distributed-catalog'?[]:op==='distributed-preflight'?{ready_for_review:false,issues:['节点仅允许观察'],execution_blockers:['远端跨机执行器尚未接入'],limitations:['未执行实际任务'],nodes:[{server_id:'node-a',rdma_gpu_paths:[{gpu_id:0,rdma_device:'hca0',distance:'NODE',closer_active_devices:['hca1']}]}]}:{id:'draft'}}),'DistributedWorkbench')
 for(let i=0;i<3;i++){ui.render();await settle()}
 const main=()=>ui.render()
 const modelField=()=>nodes(main()).find(n=>n.type==='label'&&text(n).startsWith('统一服务模型名'))
 const picker=()=>nodes(main()).find(n=>n.type==='label'&&text(n).startsWith('PD 传输方式')).children[1]
 assert.equal(picker().props.value,'')
 picker().props.onChange({target:{value:'rdma'}})
 nodes(modelField()).find(n=>n.type==='input').props.onChange({target:{value:'example'}})
 const change=(index,label,value)=>{const fieldsets=nodes(main()).filter(n=>n.type==='fieldset');const field=nodes(fieldsets[index]).find(n=>n.type==='label'&&text(n).startsWith(label));nodes(field).find(n=>['input','select'].includes(n.type)).props.onChange({target:{value}})}
 for(const [index,ip,gpu] of [[0,'10.0.0.1','1'],[1,'10.0.0.2','2']]){
  change(index,'节点专用 IPv4',ip);change(index,'GPU 编号',gpu);change(index,'RDMA 设备名','mlx5_0');change(index,'已核验模型','model-'+index);change(index,'已核验镜像','image-'+index)
 }
 nodes(main()).find(n=>n.type==='button'&&text(n)==='静态预检').props.onClick();await settle()
 const request=ui.calls.find(c=>c.op==='distributed-preflight').payload
 assert.equal(request.mode,'sglang_pd');assert.equal(request.nodes[0].role,'prefill');assert.equal(request.nodes[1].role,'decode')
 assert.deepEqual(Array.from(request.nodes[0].gpu_ids),[1]);assert.equal(request.nodes[0].ports.bootstrap,31002)
 assert.match(text(main()),/节点仅允许观察/);assert.ok(!nodes(main()).some(n=>n.type==='button'&&text(n)==='批准并启动此方案'));assert.match(text(main()),/执行待完成：远端跨机执行器尚未接入/)
 assert.match(text(main()),/GPU 0 → hca0 · NODE/);assert.match(text(main()),/更近的启用网卡：hca1/);assert.match(text(main()),/不证明实际映射或跨机通信/)
 const transport=nodes(main()).find(n=>n.type==='label'&&text(n).startsWith('PD 传输方式'))
 nodes(transport).find(n=>n.type==='select').props.onChange({target:{value:'ssh_tcp'}})
 assert.doesNotMatch(text(main()),/RDMA 设备名/)
 nodes(main()).find(n=>n.type==='button'&&text(n)==='静态预检').props.onClick();await settle()
 const tcp=ui.calls.filter(c=>c.op==='distributed-preflight').at(-1).payload
 assert.equal(tcp.pd_transport,'ssh_tcp');assert.equal(tcp.nodes[0].rdma_device,null);assert.equal(tcp.nodes[1].rdma_device,null)
 change(0,'GPU 编号','3');assert.doesNotMatch(text(main()),/节点仅允许观察/)
 assert.ok(!ui.calls.some(c=>['distributed-start','resource-policy','network-run'].includes(c.op)))
})

test('new PD drafts suggest SSH/TCP only for a registered MUSA SSH pair',async()=>{
 for(const [platform,connection,expected] of [['musa','ssh','ssh_tcp'],['cuda','ssh',''],['musa','local','']]){
  const servers=['a','b'].map((id,i)=>({id,label:id,observation:{accelerator_platform:i?platform:'musa'},connection:{transport:i?connection:'ssh_chain'}}))
  const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers,assets:{models:[],images:[]}}:[]}),'DistributedWorkbench',{},'en')
  for(let i=0;i<3;i++){ui.render();await settle()}
  const picker=nodes(ui.render()).find(n=>n.type==='label'&&text(n).startsWith(english['PD 传输方式'])).children[1]
  assert.equal(picker.props.value,expected)
  assert.match(text(picker),/RDMA \(recipe preflight\)/)
  assert.ok(ui.calls.every(c=>['resource-catalog','distributed-catalog'].includes(c.op)))
 }
})

test('two-group DP drafts display their review scope and cannot use a legacy response or start approval',async()=>{
 for(const language of ['en','zh']){
  const tr=key=>language==='en'?english[key]:key
  const servers=['a','b'].map(id=>({id,label:id,observation:{accelerator_platform:'musa'},connection:{transport:'ssh'}}))
  let stale=false,task=null,completeGateway=false
  const ui=fixture((op,args)=>{
   if(op==='resource-catalog')return {ok:true,value:{servers,assets:{models:[],images:[]}}}
   if(op==='distributed-catalog')return {ok:true,value:task?[task]:[]}
   if(op==='distributed-create'){
    task={id:'a'.repeat(32),status:'draft',plan_digest:'c'.repeat(64),plan:args}
    return {ok:true,value:task}
   }
   if(op==='distributed-review'){
    const review={digest:'b'.repeat(64),scope:{plan_digest:task.plan_digest}}
    if(completeGateway){
     const cross_dp_review={roles:[],material_sha256:'d'.repeat(64),dp_size:2}
     review.scope.dp_material_sha256=cross_dp_review.material_sha256
     review.scope.nodes=task.plan.nodes.map((n,i)=>({role:n.role,server_id:n.server_id,dp_gateway_profile_sha256:String(i+1).repeat(64)}))
     const site_checks=review.scope.nodes.map(n=>({...n,inventory:'verified',admission:'verified'}))
     return {ok:true,value:{task:{...task,review},review_digest:review.digest,preflight:{site_checks,cross_dp_review,ready_for_review:true,ready_for_execution:true}}}
    }
    return {ok:true,value:{task:{...task,review},review_digest:review.digest,preflight:{ready_for_review:true,ready_for_execution:true}}}
   }
   assert.equal(op,'distributed-preflight')
   return {ok:true,value:{plan:stale?{...args,pd_dp_protocol:undefined}:args,nodes:[],ready_for_review:true,ready_for_execution:false}}
  },'DistributedWorkbench',{},language)
  const tree=()=>nodes(ui.render()), control=(label,root=tree())=>nodes(root.find(n=>n.type==='label'&&text(n).trimStart().startsWith(tr(label)))).find(n=>n.type==='input')
  const gpu=(role,value)=>control('GPU 编号（逗号分隔）',nodes(tree().find(n=>n.type==='fieldset'&&text(n.children[0])===role))).props.onChange({target:{value}})
  const option=()=>control('审阅双组 Attention DP 单请求配方')
  const button=key=>tree().find(n=>n.type==='button'&&text(n)===tr(key))
  const check=async()=>{await button('静态预检').props.onClick();await settle();return ui.calls.at(-1).payload}
  ui.render();await settle();ui.render();await settle()
  gpu('prefill','1,3');gpu('decode','2,6')
  assert.equal(option().props.checked,false)
  option().props.onChange({target:{checked:true}})
  assert.equal(control('启用 Decode 设备前缀缓存'),undefined)
  assert.equal(control('验收通过后允许在线请求'),undefined)
  const payload=await check()
  assert.equal(payload.pd_dp_protocol,'attention_dp2_tcp_v1')
  assert.equal(payload.max_concurrency,1)
  assert.deepEqual(Array.from(payload.nodes,n=>n.ports.dist_init),[31004,31004])
  stale=true;await check()
  assert.ok(text(ui.render()).includes(tr('返回的准备状态与当前方案不一致。请重新读取。')))
  await tree().find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle();ui.render();await settle()
  await button('重新预检').props.onClick();await settle()
  assert.equal(button('批准并启动此方案'),undefined)
  gpu('decode','6')
  assert.equal(option(),undefined);assert.equal((await check()).pd_dp_protocol,undefined)
  gpu('decode','2,6');assert.equal(option().props.checked,false)
  option().props.onChange({target:{checked:true}})
  const picker=tree().find(n=>n.type==='select'&&n.props.value==='attention_dp2_tcp_v1')
  assert.ok(text(picker).includes(tr('使用已登记的双端网关')))
  picker.props.onChange({target:{value:'attention_dp2_gateway_v1'}})
  stale=false
  assert.equal((await check()).pd_dp_protocol,'attention_dp2_gateway_v1')
  await tree().find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle();ui.render();await settle()
  await button('重新预检').props.onClick();await settle()
  assert.equal(button('批准并启动此方案'),undefined)
  completeGateway=true
  await button('重新预检').props.onClick();await settle()
  assert.ok(button('批准并启动此方案'))
 }
})

test('manual TP4 to TP2 drafts bind the auxiliary protocol and clear it when the layout changes',async()=>{
 for(const language of ['en','zh']){
  const tr=key=>language==='en'?english[key]:key
  const servers=['a','b'].map(id=>({id,label:id,observation:{accelerator_platform:'musa'},connection:{transport:'ssh'}}))
  let stale=false
  const ui=fixture((op,args)=>{
   if(op==='resource-catalog')return {ok:true,value:{servers,assets:{models:[],images:[]}}}
   if(op==='distributed-catalog')return {ok:true,value:[]}
   assert.equal(op,'distributed-preflight')
   return {ok:true,value:{plan:stale?{...args,pd_aux_protocol:undefined}:args,nodes:[],ready_for_review:true,ready_for_execution:false}}
  },'DistributedWorkbench',{},language)
  const tree=()=>nodes(ui.render()),control=(label,root=tree())=>nodes(root.find(n=>n.type==='label'&&text(n).trimStart().startsWith(tr(label)))).find(n=>n.type==='input')
  const gpu=(role,value)=>control('GPU 编号（逗号分隔）',nodes(tree().find(n=>n.type==='fieldset'&&text(n.children[0])===role))).props.onChange({target:{value}})
  const option=()=>control('按来源核对两个 Prefill rank 写入同一 Decode rank 的数据')
  const check=async()=>{await tree().find(n=>n.type==='button'&&text(n)===tr('静态预检')).props.onClick();await settle();return ui.calls.at(-1).payload}
  ui.render();await settle();ui.render();await settle()
  gpu('prefill','1,2,4,6');gpu('decode','0,7')
  assert.equal(option().props.checked,false)
  option().props.onChange({target:{checked:true}})
  assert.equal((await check()).pd_aux_protocol,'source_rank_v1')
  stale=true;await check()
  assert.ok(text(ui.render()).includes(tr('返回的准备状态与当前方案不一致。请重新读取。')))
  gpu('decode','0,3,5,7');assert.equal(option(),undefined)
  assert.equal((await check()).pd_aux_protocol,undefined)
  gpu('decode','0,7');assert.equal(option().props.checked,false)
 }
})

test('Ray drafts retain their recipe or review the exact managed site before launch in both languages',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key]
  const servers=[{id:'left',label:'Left'},{id:'right',label:'Right'}]
  const assets=Object.fromEntries(['models','images'].map(kind=>[kind,servers.map(s=>({id:kind+'-'+s.id,label:s.label,server_id:s.id}))]))
  const site={network_id:'a'.repeat(25),head_address:'10.40.0.3',worker_address:'10.40.0.4'}
  const tasks=[],digest='c'.repeat(64)
  const reviewedNodes=plan=>servers.map(s=>({server_id:s.id,ray_site_binding:{gpu_uuid:'GPU-'+s.id},
   capacity_inputs:{mem_fraction_static:plan.ray_gpu_memory_utilization??0.18,max_running_requests:plan.max_concurrency,attention_tp_size:2}}))
  const ui=fixture((op,args)=>{
   if(op==='resource-catalog')return {ok:true,value:{servers,assets}}
   if(op==='distributed-catalog')return {ok:true,value:tasks}
   if(op==='distributed-create'){
    const task={id:(tasks.length?'b':'a').repeat(32),status:'draft',plan:{...args,duration_seconds:1800},plan_digest:(tasks.length?'b':'a').repeat(64)}
    tasks.push(task);return {ok:true,value:task}
   }
   if(op==='distributed-preflight')return {ok:true,value:{plan:args,nodes:reviewedNodes(args),ready_for_review:true,ready_for_execution:false}}
   if(op==='distributed-review'){
    const task=tasks.find(t=>t.id===args.task_id),managed=Boolean(task.plan.ray_site)
    const scope={plan_digest:task.plan_digest,nodes:reviewedNodes(task.plan)}
    return {ok:true,value:{task:{...task,review:{digest,scope}},preflight:{ready_for_review:true,ready_for_execution:managed},review_digest:digest}}
   }
   assert.equal(op,'distributed-start');return {ok:true,value:{}}
  },'DistributedWorkbench',{},language)
  const tree=()=>nodes(ui.render()),button=(name,root=tree())=>root.find(n=>n.type==='button'&&text(n)===tr(name))
  const control=(name,root=tree())=>nodes(root.find(n=>n.type==='label'&&text(n).trimStart().startsWith(tr(name)))).find(n=>['input','select'].includes(n.type))
  const set=(field,value)=>field.props.onChange({target:{value}})
  const toggle=checked=>control('使用站点隔离网络运行双节点 CUDA TP2').props.onChange({target:{checked}})
  const save=async()=>{tree().find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()}
  const recipeHint=tr('此配方可保存并静态预检。使用内置双机执行器时请选择 vLLM + Ray 并勾选站点隔离网络。')
  ui.render();await settle()
  set(control('部署类型'),'sglang_ray')
  assert.equal(control('vLLM 总显存使用比例'),undefined)
  assert.ok(text(ui.render()).includes(recipeHint));assert.equal(control('使用站点隔离网络运行双节点 CUDA TP2'),undefined)
  set(control('部署类型'),'vllm_ray');set(control('统一服务模型名'),'shared-model')
  for(const [index,role] of ['head','worker'].entries()){
   const group=()=>nodes(tree().find(n=>n.type==='fieldset'&&text(n.children[0])===role))
   set(control('节点专用 IPv4',group()),'10.1.0.'+(index+1));set(control('GPU 编号（逗号分隔）',group()),String(index+2))
   set(control('已核验模型',group()),assets.models[index].id);set(control('已核验镜像',group()),assets.images[index].id)
  }
  await save()
  assert.equal(Object.hasOwn(tasks[0].plan,'ray_site'),false)
  assert.equal(tasks[0].plan.max_concurrency,2);assert.equal(Object.hasOwn(tasks[0].plan,'ray_gpu_memory_utilization'),false)
  await button('重新预检').props.onClick()
  assert.equal(button('批准并启动此方案'),undefined)
  toggle(true)
  control('验收通过后允许在线请求').props.onChange({target:{checked:true}})
  assert.equal(control('Ray 请求协议').props.value,'text');set(control('Ray 请求协议'),'chat')
  set(control('每次请求输出 token 上限'),'48')
  set(control('vLLM 总显存使用比例'),'1');await save()
  assert.ok(text(ui.render()).includes(tr('显存使用比例须大于 0 且小于 1。')))
  set(control('vLLM 总显存使用比例'),'0.43');set(control('Ray 并发请求上限'),'2.5');await save()
  assert.ok(text(ui.render()).includes(tr('请核对在线请求的并发、输出和租约上限。')));assert.equal(tasks.length,1)
  set(control('Ray 并发请求上限'),'4')
  for(const [key,label] of [['network_id','站点 overlay 网络 ID'],['head_address','Head 容器地址'],['worker_address','Worker 容器地址']])set(control(label),site[key])
  button('静态预检').props.onClick();await settle()
  const preflight=ui.calls.find(c=>c.op==='distributed-preflight').payload
  assert.deepEqual({...preflight.ray_site},site);assert.equal(Object.hasOwn(preflight,'ray_parallel'),false)
  assert.equal(preflight.ray_gpu_memory_utilization,0.43);assert.equal(preflight.max_concurrency,4)
  assert.equal(preflight.ray_online_serving,true);assert.equal(preflight.ray_online_protocol,'ray-chat-sse-v1');assert.equal(preflight.max_new_tokens,48)
  assert.ok(preflight.nodes.every(n=>n.limits.duration_seconds===preflight.duration_seconds))
  assert.ok(text(ui.render()).includes(tr('vLLM 总显存使用比例')+' 0.43'))
  assert.deepEqual(Array.from(preflight.nodes,n=>[n.role,n.server_id,n.address,...n.gpu_ids]),[['head','left','10.1.0.1',2],['worker','right','10.1.0.2',3]])
  assert.equal(button('批准并启动此方案'),undefined)
  await save();assert.deepEqual({...tasks[1].plan.ray_site},site)
  const managed=tree().find(n=>n.type==='section'&&n.props.key===tasks[1].id)
  await button('重新预检',nodes(managed)).props.onClick()
  const scope=tree().find(n=>n.type==='section'&&n.children[0]?.type==='h4'&&text(n.children[0])===tr('本次启动范围'))
  const summary=scope.children.filter(n=>n?.type==='p').map(text).join(' ')
  for(const value of ['TP 2',tr('vLLM 总显存使用比例')+' 0.43',tr('Ray 并发请求上限')+' 4',tr('站点 overlay 网络 ID'),site.network_id,tr('Head 容器地址'),site.head_address,'GPU-left',tr('Worker 容器地址'),site.worker_address,'GPU-right'])assert.ok(summary.includes(value))
  assert.equal(ui.calls.filter(c=>c.op==='distributed-start').length,0)
  await button('批准并启动此方案').props.onClick()
  assert.deepEqual({...ui.calls.find(c=>c.op==='distributed-start').payload},{task_id:tasks[1].id,expected_digest:digest})
  set(control('部署类型'),'sglang_ray');button('静态预检').props.onClick();await settle()
  assert.ok(!Object.hasOwn(ui.calls.filter(c=>c.op==='distributed-preflight').at(-1).payload,'ray_online_serving'))
  assert.equal(Object.hasOwn(ui.calls.filter(c=>c.op==='distributed-preflight').at(-1).payload,'ray_gpu_memory_utilization'),false)
  assert.ok(text(ui.render()).includes(tr('SGLang 静态显存比例')+' 0.18'))
 }
})

test('Ray plan readiness shows both ranks for the verified request and preserves drafts without receipts in both languages',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='zh'?key:english[key],id='a'.repeat(32)
  const data={task_id:id,title:'Ray TP2',mode:'vllm_ray',integrity:true,nodes:[],formal_execution_blocker:'需要审阅独占 Ray 网络和 CUDA 卡。'}
  const run={run_id:'b'.repeat(32),request_id:'c'.repeat(32),prompt_tokens:12,completion_tokens:1,restored:false,workers:[
   {rank:0,server_id:'first',gpu_id:3,bundle_index:1,scheduled_tokens:12},
   {rank:1,server_id:'second',gpu_id:7,bundle_index:0,scheduled_tokens:12}]}
  const ui=fixture((op,args)=>{assert.equal(op,'distributed-inspect');assert.equal(args.task_id,id);return {ok:true,value:{...data}}},'DistributedPreparation',{taskId:id},language)
  const read=async()=>{nodes(ui.render()).find(n=>n.type==='button'&&text(n)===tr('重新读取')).props.onClick();ui.render();await settle()}
  const receipt=()=>nodes(ui.render()).find(n=>n.props['aria-label']===tr('Ray 模型请求验收'))
  ui.render();await settle()
  assert.equal(receipt(),undefined);assert.ok(text(ui.render()).includes(tr(data.formal_execution_blocker)))
  data.ray_model_run=run;await read()
  assert.ok(!text(ui.render()).includes(tr(data.formal_execution_blocker)))
  for(const value of [run.run_id,run.request_id,tr('输入 / 输出 token')+' 12 / 1',tr('查看两个 rank 的模型前向记录'),
   'Rank 0 · first · GPU 3 · Ray bundle 1','Rank 1 · second · GPU 7 · Ray bundle 0',tr('已调度 token')+' 12',tr('未确认')])assert.ok(text(receipt()).includes(value))
  data.ray_model_run={...run,restored:true};await read()
  assert.ok(text(receipt()).includes(tr('已确认')));assert.ok(!text(receipt()).includes(tr('未确认')))
  delete data.ray_model_run;data.formal_execution_blocker='Ray 模型推理需要选用已登记的 CUDA Ray 站点。';await read()
  assert.equal(receipt(),undefined);assert.ok(text(ui.render()).includes(tr(data.formal_execution_blocker)))
  data.task_id='d'.repeat(32);data.ray_model_run=run;await read();assert.equal(receipt(),undefined)
 }
})

test('PD parallel requirements are saved explicitly and never start a service',async()=>{
 const servers=[{id:'node-a',label:'Node A'},{id:'node-b',label:'Node B'}]
 const assets={models:servers.map((s,i)=>({id:'model-'+i,label:'Model '+i,server_id:s.id})),images:servers.map((s,i)=>({id:'image-'+i,label:'Image '+i,server_id:s.id}))}
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers,assets}:op==='distributed-catalog'?[]:op==='distributed-preflight'?{ready_for_review:false,issues:['PD并行配置仅记录部分需求；运行配方与逐请求参与设备验收尚未实现'],execution_blockers:[],limitations:[]}:{id:'draft'}}),'DistributedWorkbench')
 for(let i=0;i<3;i++){ui.render();await settle()}
 const main=()=>ui.render()
 const field=(label)=>nodes(main()).find(n=>n.type==='label'&&text(n).trimStart().startsWith(label))
 nodes(field('统一服务模型名')).find(n=>n.type==='input').props.onChange({target:{value:'example'}})
 nodes(main()).find(n=>n.type==='label'&&text(n).startsWith('PD 传输方式')).children[1].props.onChange({target:{value:'rdma'}})
 const changeNode=(index,label,value)=>{const fields=nodes(main()).filter(n=>n.type==='fieldset');const f=nodes(fields[index]).find(n=>n.type==='label'&&text(n).startsWith(label));nodes(f).find(n=>['input','select'].includes(n.type)).props.onChange({target:{value}})}
 for(const [index,ip] of [[0,'10.0.0.1'],[1,'10.0.0.2']]){
  changeNode(index,'节点专用 IPv4',ip);changeNode(index,'GPU 编号','0,1,2,3,4,5,6,7');changeNode(index,'RDMA 设备名','hca0,hca1,hca2,hca3,hca4,hca5,hca6,hca7');changeNode(index,'已核验模型','model-'+index);changeNode(index,'已核验镜像','image-'+index)
 }
 nodes(field('记录 PD 并行需求')).find(n=>n.type==='input').props.onChange({target:{checked:true}})
 for(const [label,value] of [['DP 数量','8'],['EP 数量','8'],['Prefill 显存比例','0.8'],['Decode 显存比例','0.85'],['Prefill 请求上限','64'],['Decode 请求上限','32']])nodes(field(label)).find(n=>n.type==='input').props.onChange({target:{value}})
 for(const label of ['启用 DP attention','启用 DP LM head','Decode 使用 NEXTN'])nodes(field(label)).find(n=>n.type==='input').props.onChange({target:{checked:true}})
 nodes(field('MoE 通信后端')).find(n=>n.type==='select').props.onChange({target:{value:'deepep'}})
 nodes(main()).find(n=>n.type==='button'&&text(n)==='静态预检').props.onClick();await settle()
 const saved=ui.calls.find(c=>c.op==='distributed-preflight').payload.pd_parallel
 assert.equal(saved.dp_size,8);assert.equal(saved.ep_size,8);assert.equal(saved.prefill_memory_fraction,0.8);assert.equal(saved.decode_memory_fraction,0.85)
 assert.equal(saved.prefill_max_running_requests,64);assert.equal(saved.decode_max_running_requests,32);assert.equal(saved.decode_nextn,true);assert.equal(saved.moe_a2a_backend,'deepep')
 const selected=ui.calls.find(c=>c.op==='distributed-preflight').payload.nodes[0]
 assert.equal(selected.rdma_device,null);assert.equal(selected.rdma_devices.length,8)
 assert.match(text(main()),/仅记录部分需求/);assert.ok(!ui.calls.some(c=>['distributed-start','resource-policy','network-run'].includes(c.op)))
})

test('PD parallel requirements have English labels',async()=>{
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers:[],assets:{models:[],images:[]}}:[]}),'DistributedWorkbench',{},'en')
 ui.render();await settle()
 const checkbox=nodes(ui.render()).find(n=>n.type==='label'&&text(n).includes(english['记录 PD 并行需求']))
 nodes(checkbox).find(n=>n.type==='input').props.onChange({target:{checked:true}})
 const output=text(ui.render())
 for(const key of ['PD 并行需求（仅记录）','这些字段只记录部分需求，尚无完整配方和按请求核验，不能用于启动或证明兼容。','DP 数量','EP 数量','Decode 使用 NEXTN'])assert.ok(output.includes(english[key]))
})

test('distributed cleanup remains available for the original uncertain task',async()=>{
 const task={id:'a'.repeat(32),plan:{title:'PD task'},status:'unknown',restored:false}
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers:[],assets:{models:[],images:[]}}:op==='distributed-catalog'?[task]:{status:'unknown',restored:false}}),'DistributedWorkbench',{},'en')
 ui.render();await settle()
 const button=nodes(ui.render()).find(n=>n.type==='button'&&text(n)===english['重试原任务清理'])
 assert.ok(button);button.props.onClick();await settle()
 assert.equal(ui.calls.find(c=>c.op==='distributed-recover').payload.task_id,task.id)
 assert.ok(text(ui.render()).includes(english['未确认']))
 assert.ok(!ui.calls.some(c=>c.op==='distributed-start'))
})

test('site enrollment downloads each reviewed node in the selected language and never enables launch',async()=>{
 const taskId='a'.repeat(32),planDigest='b'.repeat(64),digest='d'.repeat(64)
 const plan={title:'运营草稿',pd_transport:'rdma',nodes:[{server_id:'node-a',role:'prefill'},{server_id:'node-b',role:'decode'}]}
 const task={id:taskId,status:'draft',plan,plan_digest:planDigest}
 const profiles=plan.nodes.map(node=>({schema:1,task_id:taskId,plan_digest:planDigest,review_digest:digest,...node,
   plan,model_path:'/models/example',recipe:{model_path:'/models/example',node,material:{commands:{[node.role]:['python3']}}}}))
 const blocker='两端控制服务尚未全部确认准入。请核对站点登记、资产、设备与租约后重新审阅。'
 const pending={task,preflight:{plan,ready_for_review:true,ready_for_execution:false,execution_blockers:[blocker]},
   review_digest:null,site_enrollment:{unconfirmed_server_id:'node-a',review_digest:digest,nodes:profiles}}
 for(const language of ['zh','en']){
   const label=key=>language==='en'?english[key]:key
   let reply=structuredClone(pending),finish
   const ui=fixture(op=>{
     if(op==='resource-catalog')return {ok:true,value:{servers:[],assets:{models:[],images:[]}}}
     if(op==='distributed-catalog')return {ok:true,value:[task]}
     assert.equal(op,'distributed-review')
     return reply?{ok:true,value:reply}:new Promise(resolve=>{finish=resolve})
   },'DistributedWorkbench',{},language)
   const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===name)
   const review=()=>button(label('重新预检')).props.onClick()
   const download=profile=>button(label('下载节点登记配方')+' · '+profile.role+' · '+profile.server_id)
   ui.render();await settle();await review()
   for(const key of ['待登记的站点配方','首个未确认节点',blocker])assert.ok(text(ui.render()).includes(label(key)))
   assert.ok(text(ui.render()).includes(plan.title)&&text(ui.render()).includes(digest))
   assert.equal(button(label('批准并启动此方案')),undefined)
   for(const profile of profiles){
     download(profile).props.onClick()
     const result=ui.downloads.at(-1)
     assert.equal(result.filename,'pilot-pd-'+profile.role+'-'+taskId+'.json')
     assert.deepEqual(JSON.parse(await result.blob.text()),profile)
   }
   const qualification=structuredClone(pending)
   delete qualification.site_enrollment.unconfirmed_server_id
   Object.assign(qualification.site_enrollment,{purpose:'rdma_runtime_qualification',requires_site_approval:true,model_launch_authorized:false})
   for(const profile of qualification.site_enrollment.nodes)profile.purpose=qualification.site_enrollment.purpose
   reply=qualification;await review()
   assert.ok(text(ui.render()).includes(label('RDMA 资格实验配方'))&&!text(ui.render()).includes(label('首个未确认节点')))
   download(profiles[0]).props.onClick()
   assert.equal(JSON.parse(await ui.downloads.at(-1).blob.text()).purpose,'rdma_runtime_qualification')
   assert.equal(button(label('批准并启动此方案')),undefined)
   for(const corrupt of [x=>{x.model_launch_authorized=true},x=>{delete x.nodes[1].purpose},x=>{x.requires_site_approval=false}]){
     reply=structuredClone(qualification);corrupt(reply.site_enrollment);await review()
     assert.equal(download(profiles[0]),undefined);assert.equal(button(label('批准并启动此方案')),undefined)
   }
   const deployment=structuredClone(qualification),modelPurpose='rdma_model_deployment'
   Object.assign(deployment.site_enrollment,{purpose:modelPurpose,unconfirmed_server_id:'node-b'})
   for(const [i,profile] of deployment.site_enrollment.nodes.entries()){
     profile.purpose=modelPurpose
     profile.rdma_model={holder_profile_sha256:String(i+1).repeat(64),native_elf_sha256:String(i+3).repeat(64),sglang_package:'/opt/site/sglang'}
     if(profile.role==='decode')profile.rdma_model.decode_source_sha256='5'.repeat(64)
     profile.recipe.rdma_model=structuredClone(profile.rdma_model)
   }
   reply=deployment;await review()
   for(const key of ['受管 RDMA 模型的节点登记配方','请两端管理员分别审批配方中的 VF、模型镜像和传输库，登记完成后重新审阅启动。','首个未确认节点'])
     assert.ok(text(ui.render()).includes(label(key)))
   assert.ok(!text(ui.render()).includes(label('RDMA 资格实验配方')))
   assert.equal(button(label('批准并启动此方案')),undefined)
   for(const profile of deployment.site_enrollment.nodes){
     download(profile).props.onClick()
     assert.deepEqual(JSON.parse(await ui.downloads.at(-1).blob.text()),profile)
   }
   for(const corrupt of [x=>{delete x.unconfirmed_server_id},x=>{x.nodes[0].purpose='rdma_runtime_qualification'},
     x=>{x.nodes[1].recipe.rdma_model=x.nodes[0].rdma_model},x=>{delete x.nodes[0].rdma_model.native_elf_sha256},
     x=>{x.nodes[1].rdma_model.native_elf_sha256=x.nodes[1].recipe.rdma_model.native_elf_sha256='invalid'},
     x=>{x.nodes[0].rdma_model.sglang_package=x.nodes[0].recipe.rdma_model.sglang_package='/tmp/../model/sglang'}]){
     reply=structuredClone(deployment);corrupt(reply.site_enrollment);await review()
     assert.ok(nodes(ui.render()).some(n=>n.props.role==='alert'))
     assert.equal(download(profiles[0]),undefined);assert.equal(button(label('批准并启动此方案')),undefined)
   }
   for(const corrupt of [
     x=>{x.task.id='c'.repeat(32)},x=>{x.site_enrollment.nodes[0].task_id='c'.repeat(32)},
     x=>{x.site_enrollment.nodes[1].role='prefill'},x=>{x.site_enrollment.nodes[1].review_digest='c'.repeat(64)},
     x=>{x.site_enrollment.nodes[1].recipe.node=plan.nodes[0]},x=>{x.site_enrollment.unconfirmed_server_id='foreign'},
     x=>{x.review_digest=digest;x.task.review={digest};x.preflight.ready_for_execution=true},
   ]){
     reply=structuredClone(pending);corrupt(reply);await review()
     assert.ok(nodes(ui.render()).some(n=>n.props.role==='alert'))
     assert.equal(download(profiles[0]),undefined)
     assert.equal(button(label('批准并启动此方案')),undefined)
   }
   reply=null
   const older=review()
   await button(label('刷新任务状态')).props.onClick()
   finish({ok:true,value:pending});await older
   assert.ok(!nodes(ui.render()).some(n=>n.props.role==='alert'))
   assert.equal(download(profiles[0]),undefined)
   assert.equal(button(label('批准并启动此方案')),undefined)
   assert.equal(ui.downloads.length,5)
   assert.ok(!ui.calls.some(c=>c.op==='distributed-start'))
 }
})

test('cross-DP preparation and review display the configured GPUs, verified groups and request evidence for each role',async()=>{
 const id='a'.repeat(32),plan={mode:'sglang_pd',title:'DP2',nodes:[
   {role:'prefill',server_id:'left',gpu_ids:[1,3],ports:{api:31001}},
   {role:'decode',server_id:'right',gpu_ids:[2,6],ports:{api:31002}}]}
 const task={id,status:'draft',plan,plan_digest:'c'.repeat(64)}
 const source='核对每个参与 rank 唯一登记的进程、GPU、传输端点和最终发送记录。'
 const target='核对目标 GPU 收到的 K/V、辅助槽内容及 Decode 对该请求的提交。'
 const scope='内置站点的逐请求采集器目前只支持单个 DP 组。单组配方仍需通过模型、设备和传输审阅。'
 const loaded='按角色核对本次进程实际加载的源码版本，覆盖 room 选组、rank 映射、缓冲区注册、数据传输与状态帧。'
 const review={dp_size:2,runtime_configured:true,builtin_site_scope:scope,required_source_evidence:loaded,roles:plan.nodes.map((node,i)=>({
   role:node.role,server_id:node.server_id,configured_gpu_ids:node.gpu_ids,required_request_evidence:[i?target:source],
   reviewed_groups:i?null:[{attention_dp_rank:0,gpu_ids:[3]},{attention_dp_rank:1,gpu_ids:[1]}]}))}
 for(const language of ['zh','en']){
   const label=s=>language==='en'?english[s]:s
   const detail=fixture(op=>{
     assert.equal(op,'distributed-inspect')
     return {ok:true,value:{task_id:id,integrity:true,status:'draft',mode:plan.mode,nodes:[],cross_dp_review:review}}
   },'DistributedPreparation',{taskId:id},language)
   const workbench=fixture(op=>{
     if(op==='resource-catalog')return {ok:true,value:{servers:[],assets:{models:[],images:[]}}}
     if(op==='distributed-catalog')return {ok:true,value:[task]}
     assert.equal(op,'distributed-review')
     return {ok:true,value:{task,review_digest:null,preflight:{ready_for_review:true,ready_for_execution:false,cross_dp_review:review}}}
   },'DistributedWorkbench',{},language)
   detail.render();workbench.render();await settle()
   await nodes(workbench.render()).find(n=>n.type==='button'&&text(n)===label('重新预检')).props.onClick()
   for(const ui of [detail,workbench]){
     const results=nodes(ui.render()).find(n=>n.type==='details'&&n.children.some(c=>c?.type==='summary'&&text(c).includes(label('跨 DP 请求取证'))))
     assert.ok(text(results).includes(label('已填写运行配方'))&&text(results).includes(label(scope)))
     assert.ok(text(results).includes(label(loaded)))
     const [prefill,decode]=nodes(results).filter(n=>n.type==='section')
     assert.ok(text(prefill).includes('Prefill · left')&&text(prefill).includes('DP 0 → GPU 3 / DP 1 → GPU 1')&&text(prefill).includes(label(source)))
     assert.ok(text(decode).includes('Decode · right')&&text(decode).includes('2, 6')&&text(decode).includes(label('待核验该角色的设备分组清单'))&&text(decode).includes(label(target)))
     assert.equal(nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label('批准并启动此方案')),undefined)
   }
 }
})

test('PD review shows the inventory and admission result on each node before offering a launch',async()=>{
 const id='a'.repeat(32),digest='b'.repeat(64)
 const plan={title:'PD',mode:'sglang_pd',nodes:[
   {role:'prefill',server_id:'left',ports:{api:31001},gpu_ids:[0]},
   {role:'decode',server_id:'right',ports:{api:31002},gpu_ids:[1]}]}
 const task={id,status:'draft',plan,plan_digest:'c'.repeat(64)}
 const missing='请登记该节点的 PD 控制与独立观察服务身份。',busy='本站获准的 GPU 当前被占用、已预留或缺少可用显存。'
 const rows=(inventory,admission)=>plan.nodes.map(({role,server_id})=>({role,server_id,inventory,admission}))
 for(const language of ['en','zh']){
   let checks,granted
   const label=s=>language==='en'?english[s]:s
   const ui=fixture(op=>{
     if(op==='resource-catalog')return {ok:true,value:{servers:[],assets:{models:[],images:[]}}}
     if(op==='distributed-catalog')return {ok:true,value:[task]}
     assert.equal(op,'distributed-review')
     return {ok:true,value:{task:granted?{...task,review:{digest}}:task,review_digest:granted?digest:null,
       preflight:{ready_for_review:true,ready_for_execution:granted,site_checks:checks}}}
   },'DistributedWorkbench',{},language)
   const button=s=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label(s))
   const review=async (result,ready=false)=>{checks=result;granted=ready;await button('重新预检').props.onClick()}
   const rowFor=role=>nodes(ui.render()).find(n=>n.type==='div'&&n.children?.some(child=>child?.type==='dt'&&text(child).startsWith(role+' · ')))
   ui.render();await settle()
   const noInventory=rows('verified','unchecked')
   Object.assign(noInventory[1],{inventory:'unconfirmed',issue_code:'registration_missing',issue:missing})
   await review(noInventory)
   assert.ok(text(rowFor('Prefill')).includes(label('控制端准入')+' · '+label('尚未检查')))
   assert.ok(text(rowFor('Decode')).includes(label(missing)))
   assert.equal(button('批准并启动此方案'),undefined)
   const pending=rows('verified','verified')
   Object.assign(pending[0],{admission:'unconfirmed',issue_code:'gpu_unavailable',issue:busy})
   await review(pending)
   assert.ok(text(rowFor('Prefill')).includes(label(busy)))
   assert.ok(text(rowFor('Decode')).includes(label('控制端准入')+' · '+label('已确认')))
   for(const malformed of [[pending[0],pending[0]],pending.slice(1),[{...pending[0],server_id:'other'},pending[1]],pending]){
     await review(malformed,true)
     assert.ok(nodes(ui.render()).some(n=>n.props.role==='alert'))
     assert.equal(button('批准并启动此方案'),undefined)
   }
   await review(rows('verified','verified'),true)
   assert.ok(button('批准并启动此方案'))
   assert.ok(!ui.calls.some(call=>call.op==='distributed-start'))
   let saved={review_revision:2,checked_at:1760000000,site_checks:pending}
   const detail=fixture(op=>{
     assert.equal(op,'distributed-inspect')
     return {ok:true,value:{task_id:id,integrity:true,status:'draft',mode:plan.mode,nodes:plan.nodes,last_site_review:saved}}
   },'DistributedPreparation',{taskId:id},language)
   detail.render();await settle()
   const history=nodes(detail.render()).find(n=>n.type==='details'&&text(n).includes(label('上次双机站点审阅')))
   assert.ok(text(history).includes(label(busy)))
   assert.equal(nodes(history).find(n=>n.type==='time').props.dateTime,new Date(saved.checked_at*1000).toISOString())
   assert.equal(nodes(history).filter(n=>n.type==='button').length,0)
   saved={...saved,site_checks:[pending[0],pending[0]]}
   nodes(detail.render()).find(n=>n.type==='button'&&text(n)===label('重新读取')).props.onClick()
   detail.render();await settle()
   assert.ok(nodes(detail.render()).some(n=>n.props.role==='alert'))
 }
})

test('a reviewed distributed launch shows its actual scope and reconciles a lost reply without a replay',async()=>{
 const taskId='a'.repeat(32),digest='c'.repeat(64),probeId='d'.repeat(32)
 const plan={title:'Reviewed service',served_model_name:'example',duration_seconds:900,nodes:[
   {role:'prefill',server_id:'left',gpu_ids:[1,3],ports:{api:8310,router:8340},image_asset:'image-a',model_asset:'model-a'},
   {role:'decode',server_id:'right',gpu_ids:[2,4],ports:{api:8410},image_asset:'image-b',model_asset:'model-b'},
 ]}
 const task={id:taskId,plan,review:{digest},status:'draft',restored:true}
 const check={ready_for_review:true,ready_for_execution:true,plan}
 let reviewMatches=true,ready=true,loseReply,finishRecovery
 const ui=fixture((op,args)=>{
   if(op==='resource-catalog')return {ok:true,value:{servers:[],assets:{models:[],images:[]}}}
   if(op==='distributed-catalog')return {ok:true,value:[task]}
   if(op==='distributed-review')return {ok:true,value:{task,preflight:{...check,ready_for_execution:ready},review_digest:reviewMatches?digest:'b'.repeat(64)}}
   if(op==='distributed-recover'){
     assert.equal(args.task_id,taskId)
     Object.assign(task,{status:'stopping',cleanup_receipts:{left:{fenced:true,restored:true},right:{fenced:true,restored:false}}})
     return new Promise(resolve=>{finishRecovery=()=>{task.status='unknown';resolve({ok:true,value:task})}})
   }
   assert.equal(op,'distributed-start');assert.equal(args.task_id,taskId);assert.equal(args.expected_digest,digest)
   Object.assign(task,{status:'starting',restored:false,run_id:probeId,started_nodes:['left'],execution_backend:'pd_site_v1',site_readiness_at:1760000000,
     site_readiness:{left:{engine:{state:'loading'},router:{state:'boot'}}}})
   return new Promise(resolve=>{loseReply=()=>{
     resolve({ok:false,error:{message:'Lost connection'}})
   }})
 },'DistributedWorkbench',{},'en')
 const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===english[name])
 ui.render();await settle()
 assert.equal(button('批准并启动此方案'),undefined)
 ready=false;await button('重新预检').props.onClick();assert.equal(button('批准并启动此方案'),undefined)
 ready=true;reviewMatches=false;await button('重新预检').props.onClick();assert.equal(button('批准并启动此方案'),undefined)
 reviewMatches=true;await button('重新预检').props.onClick()
 const scope=text(ui.render())
 for(const value of [digest,'example','900','1, 3','2, 4','8310','8410','image-a','model-b'])assert.ok(scope.includes(value))
 const start=button('批准并启动此方案'),submitted=start.props.onClick()
 await start.props.onClick()
 assert.equal(button('刷新任务状态').props.disabled,false)
 await button('刷新任务状态').props.onClick()
 assert.ok(text(ui.render()).includes(english['启动中']))
 assert.ok(text(ui.render()).includes(english['已记录启动意图的节点']+' · left'))
 const progress=nodes(ui.render()).find(n=>n.props['aria-label']===english['冷启动最近观测'])
 assert.equal(nodes(progress).find(n=>n.type==='time').props.dateTime,new Date(1760000000*1000).toISOString())
 assert.ok(text(progress).includes('prefill · left · engine Loading · Router Booting'))
 assert.ok(text(progress).includes('decode · right · engine Awaiting observation'))
 const recover=button('中止启动并恢复两端')
 assert.equal(recover.props.disabled,false)
 const recovering=recover.props.onClick()
 await recover.props.onClick()
 await button('刷新任务状态').props.onClick()
 assert.ok(!text(ui.render()).includes(english['正在执行已审阅的部署，可刷新任务状态查看进度。']))
 loseReply();await submitted
 assert.equal(button('重试原任务清理').props.disabled,true)
 finishRecovery();await recovering
 assert.equal(ui.calls.filter(call=>call.op==='distributed-recover').length,1)
 assert.equal(ui.calls.filter(call=>call.op==='distributed-start').length,1)
 assert.equal(button('批准并启动此方案'),undefined);assert.ok(button('重试原任务清理'))
 const receipts=nodes(ui.render()).find(n=>n.type==='details'&&text(n).includes(english['运行与恢复回执']))
 assert.ok(text(receipts).includes(probeId))
 assert.ok(text(receipts).includes('prefill · left · '+english['已确认']))
 assert.ok(text(receipts).includes('decode · right · '+english['已隔离，等待确认恢复']))
 await button('刷新任务状态').props.onClick()
 assert.equal(ui.calls.filter(call=>call.op==='distributed-start').length,1)
 assert.equal(ui.calls.filter(call=>call.op==='resource-catalog').length,1)
})

test('PD online limits and Decode prefix caching are opt-in on eligible drafts and bound to the exact approval',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='en'?english[key]:key
  const servers=['a','b'].map(id=>({id,label:id})),assets={models:[],images:[]},tasks=[],digest='7'.repeat(64)
  let stale=''
  const ui=fixture((op,args)=>{
   if(op==='resource-catalog')return {ok:true,value:{servers,assets}}
   if(op==='distributed-catalog')return {ok:true,value:tasks}
   if(op==='distributed-preflight')return {ok:true,value:{plan:args,nodes:[],ready_for_review:true,ready_for_execution:false}}
   if(op==='distributed-create'){
    tasks.push({id:'1'.repeat(32),status:'draft',plan:{...args},plan_digest:'8'.repeat(64)})
    return {ok:true,value:tasks[0]}
   }
   if(op==='distributed-review'){
    const task=tasks[0],scope={plan_digest:stale==='scope'?'9'.repeat(64):task.plan_digest,nodes:[]}
    const plan=stale==='configuration'?{...task.plan,pd_decode_radix_cache:false}:stale==='online'?{...task.plan,pd_online_serving:false}:
      stale==='limits'?{...task.plan,max_new_tokens:task.plan.max_new_tokens+1}:task.plan
    return {ok:true,value:{task:{...task,plan,review:{digest,scope}},review_digest:digest,preflight:{ready_for_review:true,ready_for_execution:true}}}
   }
   assert.equal(op,'distributed-start');return {ok:true,value:{}}
  },'DistributedWorkbench',{},language)
  const tree=()=>nodes(ui.render()),control=(label,root=tree())=>nodes(root.find(n=>n.type==='label'&&text(n).trimStart().startsWith(tr(label)))).find(n=>['input','select'].includes(n.type))
  const button=name=>tree().find(n=>n.type==='button'&&text(n)===tr(name))
  const set=(field,value)=>field.props.onChange({target:{value}}),toggle=(field,checked)=>field.props.onChange({target:{checked}})
  const prefix=()=>control('启用 Decode 设备前缀缓存')
  const online=()=>control('验收通过后允许在线请求')
  const gpu=role=>control('GPU 编号（逗号分隔）',nodes(tree().find(n=>n.type==='fieldset'&&text(n.children[0])===role)))
  const preflight=async()=>{button('静态预检').props.onClick();await settle();return ui.calls.filter(c=>c.op==='distributed-preflight').at(-1)?.payload}
  ui.render();await settle()
  assert.equal(prefix(),undefined);assert.equal(online(),undefined)
  set(control('PD 传输方式'),'ssh_tcp');set(gpu('prefill'),'1');set(gpu('decode'),'3')
  assert.equal(prefix().props.checked,false);assert.equal(online().props.checked,false)
  const basic=await preflight();assert.equal(Object.hasOwn(basic,'pd_decode_radix_cache'),false);assert.equal(Object.hasOwn(basic,'pd_online_serving'),false)
  toggle(online(),true);set(gpu('decode'),'3,4')
  assert.equal(online(),undefined);assert.equal(prefix(),undefined)
  assert.equal(Object.hasOwn(await preflight(),'pd_online_serving'),false)
  set(gpu('decode'),'3');assert.equal(online().props.checked,false);toggle(online(),true)
  const count=ui.calls.length;set(control('最大并发'),'9');await preflight();assert.equal(count,ui.calls.length)
  set(control('最大并发'),'3');set(control('每次请求输出 token 上限'),'24');set(control('任务时限（秒）'),'600')
  const bounded=await preflight();assert.equal(bounded.pd_online_serving,true)
  assert.deepEqual([bounded.max_concurrency,bounded.max_new_tokens,bounded.duration_seconds,...bounded.nodes.map(n=>n.limits.duration_seconds)],[3,24,600,600,600])
  assert.ok(text(ui.render()).includes(tr('在线请求限于本次双端验收通过的运行和原租约')))
  toggle(prefix(),true);set(gpu('decode'),'3,4')
  assert.equal(prefix(),undefined);assert.equal(Object.hasOwn(await preflight(),'pd_decode_radix_cache'),false)
  set(gpu('decode'),'3');assert.equal(prefix().props.checked,false);toggle(prefix(),true);assert.equal((await preflight()).pd_decode_radix_cache,true)
  assert.ok(text(ui.render()).includes(tr('本方案启用 Decode 设备前缀缓存')))
  toggle(control('记录 PD 并行需求'),true);assert.equal(prefix(),undefined)
  assert.equal(online(),undefined)
  assert.equal(Object.hasOwn(await preflight(),'pd_decode_radix_cache'),false)
  toggle(control('记录 PD 并行需求'),false);assert.equal(prefix().props.checked,false);assert.equal(online().props.checked,false)
  toggle(prefix(),true);set(control('PD 传输方式'),'rdma');assert.equal(prefix(),undefined)
  assert.equal(Object.hasOwn(await preflight(),'pd_decode_radix_cache'),false)
  set(control('PD 传输方式'),'ssh_tcp');assert.equal(prefix().props.checked,false)
  toggle(prefix(),true);set(control('部署类型'),'vllm_ray');assert.equal(prefix(),undefined)
  assert.equal(Object.hasOwn(await preflight(),'pd_decode_radix_cache'),false)
  set(control('部署类型'),'sglang_pd');assert.equal(prefix().props.checked,false)
  toggle(prefix(),true);toggle(online(),true);set(control('静态显存比例（两端共用）'),'0.55')
  tree().find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()
  assert.equal(tasks[0].plan.pd_decode_radix_cache,true);assert.equal(tasks[0].plan.pd_memory_fraction,0.55)
  assert.equal(button('批准并启动此方案'),undefined)
  for(const mismatch of ['scope','configuration','online','limits']){
   stale=mismatch;await button('重新预检').props.onClick();assert.equal(button('批准并启动此方案'),undefined)
   assert.ok(text(ui.render()).includes(tr('返回的准备状态与当前方案不一致。请重新读取。')))
  }
  stale='';await button('重新预检').props.onClick()
  const review=tree().find(n=>n.type==='section'&&text(n.children[0])===tr('本次启动范围'))
  assert.ok(review.children.some(n=>n?.type==='p'&&text(n)===tr('本方案启用 Decode 设备前缀缓存')))
  assert.ok(text(review).includes(tr('在线请求限于本次双端验收通过的运行和原租约')))
  assert.equal(ui.calls.filter(c=>c.op==='distributed-start').length,0)
  await button('批准并启动此方案').props.onClick()
  assert.deepEqual({...ui.calls.find(c=>c.op==='distributed-start').payload},{task_id:tasks[0].id,expected_digest:digest})
 }
})

test('manual concurrent PD capture submits the chosen limit and refuses mismatched preflight, draft and approval',async()=>{
 for(const language of ['zh','en']){
  const tr=key=>language==='en'?english[key]:key
  const servers=['left','right'].map(id=>({id,label:id,observation:{accelerator_platform:'musa'},connection:{transport:'ssh'}}))
  const assets={models:servers.map(s=>({id:'weights',label:'weights',server_id:s.id})),images:servers.map(s=>({id:'sglang',label:'sglang',server_id:s.id}))}
  const digest='a'.repeat(64),taskId='b'.repeat(32)
  let changed={},tasks=[]
  const ui=fixture((op,args)=>{
   if(op==='resource-catalog')return {ok:true,value:{servers,assets}}
   if(op==='distributed-catalog')return {ok:true,value:tasks}
   if(op==='distributed-preflight')return {ok:true,value:{plan:{...args,...changed},ready_for_review:true,nodes:[]}}
   if(op==='distributed-create'){
    const task={id:taskId,status:'draft',plan_digest:digest,plan:{...args,...changed}}
    if(!Object.keys(changed).length)tasks=[task]
    return {ok:true,value:task}
   }
   assert.equal(op,'distributed-review')
   return {ok:true,value:{task:{...tasks[0],plan:{...tasks[0].plan,...changed},review:{digest,scope:{plan_digest:digest,nodes:[]}}},
    review_digest:digest,preflight:{ready_for_execution:true,ready_for_review:true,nodes:[]}}}
  },'DistributedWorkbench',{},language)
  const tree=()=>nodes(ui.render())
  const field=(name,within=tree())=>nodes(within.find(n=>n.type==='label'&&text(n).trimStart().startsWith(tr(name)))).find(n=>['input','select'].includes(n.type))
  const set=(input,value)=>input.props.onChange({target:{value}}),toggle=(input,checked)=>input.props.onChange({target:{checked}})
  const btn=name=>tree().find(n=>n.type==='button'&&text(n)===tr(name))
  const capture=()=>field('按请求保存并发 KV 传输证据'),prefix=()=>field('启用 Decode 设备前缀缓存')
  const preflight=async()=>{btn('静态预检').props.onClick();await settle();return ui.calls.filter(c=>c.op==='distributed-preflight').at(-1).payload}
  const submit=async()=>{tree().find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()}
  const bad=()=>tree().some(n=>n.props.role==='alert'&&text(n).includes(tr('返回的准备状态与当前方案不一致。请重新读取。')))
  ui.render();await settle()
  set(field('统一服务模型名'),'kv-service')
  for(const [i,role] of ['prefill','decode'].entries()){
   const controls=()=>nodes(tree().find(n=>n.type==='fieldset'&&text(n.children[0])===role))
   set(field('节点专用 IPv4',controls()),'10.8.0.'+(i+1));set(field('GPU 编号（逗号分隔）',controls()),i?'2,4':'1,3')
   set(field('已核验模型',controls()),'weights');set(field('已核验镜像',controls()),'sglang')
  }
  assert.equal(capture(),undefined)
  toggle(field('验收通过后允许在线请求'),true)
  assert.equal(capture().props.checked,false);toggle(capture(),true)
  set(field('最大并发'),'8')
  let sent=await preflight();assert.equal(sent.pd_online_protocol,'pd-sse-v3');assert.equal(sent.max_concurrency,8)
  set(field('最大并发'),'1');assert.equal(capture(),undefined);assert.equal((await preflight()).pd_online_protocol,undefined)
  set(field('最大并发'),'2');assert.equal(capture().props.checked,false);toggle(capture(),true)
  toggle(prefix(),true);assert.equal(capture(),undefined)
  sent=await preflight();assert.equal(sent.pd_decode_radix_cache,true);assert.equal(sent.pd_online_protocol,undefined)
  toggle(prefix(),false);assert.equal(capture().props.checked,false);toggle(capture(),true)
  for(changed of [{pd_online_protocol:'pd-sse-v2'},{max_concurrency:1},{pd_decode_radix_cache:true},{pd_online_serving:false}]){
   await preflight();assert.ok(bad())
   await submit();assert.ok(bad());assert.equal(tasks.length,0)
  }
  changed={};await submit();assert.equal(tasks.length,1)
  assert.equal(tasks[0].plan.pd_online_protocol,'pd-sse-v3');assert.equal(tasks[0].plan.max_concurrency,2)
  assert.equal(tasks[0].plan.pd_decode_radix_cache,undefined)
  for(changed of [{pd_online_protocol:'pd-sse-v2'},{max_concurrency:3},{pd_decode_radix_cache:true}]){
   await btn('重新预检').props.onClick();assert.ok(bad());assert.equal(btn('批准并启动此方案'),undefined)
  }
  changed={};await btn('重新预检').props.onClick();assert.ok(btn('批准并启动此方案'))
  const review=tree().find(n=>n.type==='section'&&text(n.children[0])===tr('本次启动范围'))
  assert.ok(text(review).includes(tr('按请求保存并发 KV 传输证据')))
  assert.equal(ui.calls.filter(c=>c.op==='distributed-start').length,0)
 }
})

function onlinePDCase(){
 const digest='c'.repeat(64),model='d'.repeat(64),id='a'.repeat(32),run='b'.repeat(32)
 const nodes=[{server_id:'left',role:'prefill',gpu_ids:[1,3]},{server_id:'right',role:'decode',gpu_ids:[2,4]}]
 const task={id,run_id:run,status:'running',execution_backend:'pd_site_v1',deadline:Math.floor(Date.now()/1000)+300,plan_digest:digest,
  plan:{mode:'sglang_pd',pd_transport:'ssh_tcp',pd_online_serving:true,title:'PD pair',max_concurrency:3,max_new_tokens:24,duration_seconds:600,nodes},
  review:{scope:{plan_digest:digest,nodes:nodes.map(n=>({server_id:n.server_id,model_digest:model}))}}}
 const target={task_id:id,run_id:run,deadline:task.deadline,max_concurrency:3,max_output_tokens:24,model_digest:model,allocated_nodes:nodes}
 const group={service_id:'existing',revision:3,lifecycle:'active',policy:{max_output_tokens:32,max_input_bytes:8192},metrics:{sample_count:8},
  release:{},model_digest:model,members:[{task_id:'f'.repeat(32),role:'baseline',phase:'ready',max_output_tokens:32}]}
 return {task,target,group}
}

test('PD and both Ray standby protocols require a current grant, pin the topology and replay one enrollment',async()=>{
 for(const lang of ['zh','en'])for(const mode of ['pd','ray-chat','ray-text']){
  const {task,target,group}=onlinePDCase(),tr=k=>lang==='en'?english[k]:k
  delete task.run_id;task.status='draft';task.review.digest='e'.repeat(64)
  const ray=mode!=='pd',protocol=mode==='ray-text'?'openai_text_completion_v1':'openai_chat_messages_v1'
  const otherProtocol=mode==='ray-text'?'openai_chat_messages_v1':'openai_text_completion_v1'
  if(ray){
   task.plan={mode:'vllm_ray',ray_site:{network_id:'a'.repeat(25)},ray_online_serving:true,
    ...(mode==='ray-chat'?{ray_online_protocol:'ray-chat-sse-v1'}:{}),max_concurrency:3,max_new_tokens:24,
    nodes:task.plan.nodes.map((n,i)=>({...n,role:i?'worker':'head',gpu_ids:[n.gpu_ids[0]]}))}
   target.allocated_nodes=task.plan.nodes
  }else task.plan.pd_online_protocol='pd-sse-v2'
  group.input_protocol=protocol
  const pin='d'.repeat(64),added=[],attempts=[]
  const proof={...target,service_id:group.service_id,revision:group.revision,review_digest:task.review.digest,standby_pin:pin,
   ...(ray?{backend:'vllm_ray_cuda_v1',input_protocol:protocol}:{})}
  let returned=null,lost=true
  const enrolled=new Set()
  const ui=fixture(async(op,args)=>{
   if(op==='serving-list')return {ok:true,value:{services:[structuredClone(group),{...group,service_id:'other-protocol',input_protocol:otherProtocol}]}}
   if(op==='distributed-standby-target'){
    assert.deepEqual({...args},{task_id:task.id,service_id:group.service_id,expected_revision:group.revision})
    return {ok:true,value:returned}
   }
   assert.equal(op,'serving-scale');attempts.push(args)
   if(!enrolled.has(args.request_id)){
    enrolled.add(args.request_id);group.members.push({task_id:task.id,role:'standby',phase:'cold'})
   }
   if(lost){lost=false;return {ok:false,error:{message:'response lost'}}}
   return {ok:true,value:{}}
  },'DistributedStandbyEnrollment',{task,onRegistered:id=>added.push(id)},lang)
  const tree=()=>nodes(ui.render()),button=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k))
  assert.ok(text(ui.render()).includes(tr(ray?'按负载冷启动这套 Ray 拓扑':'按负载冷启动这套 PD 拓扑')))
  await button('查找同模型在线服务').props.onClick()
  const picker=tree().find(n=>n.type==='select')
  assert.deepEqual(nodes(picker).filter(n=>n.type==='option').map(n=>n.props.value),['',group.service_id])
  picker.props.onChange({target:{value:group.service_id}})
  for(const bad of [null,{...proof,standby_pin:undefined},{...proof,deadline:1},{...proof,allocated_nodes:[]},
   {...proof,input_protocol:otherProtocol},{...proof,review_digest:'0'.repeat(64)},{...proof,revision:group.revision+1},
   {...proof,backend:ray?'pd_site_v1':'vllm_ray_cuda_v1'},...(ray?[{...proof,input_protocol:undefined},{...proof,backend:undefined}]:[])]){
   returned=bad;await button('核对冷启动范围').props.onClick()
   assert.equal(button('批准一次按需冷启动'),undefined);assert.ok(tree().some(n=>n.props.role==='alert'))
  }
  assert.deepEqual(attempts,[])
  returned=proof;await button('核对冷启动范围').props.onClick()
  assert.match(text(ui.render()),ray?/head · left · GPU 1/:/prefill · left · GPU 1, 3/)
  assert.match(text(ui.render()),ray?/worker · right · GPU 2/:/decode · right · GPU 2, 4/)
  await button('批准一次按需冷启动').props.onClick();assert.equal(added.length,0)
  await button('批准一次按需冷启动').props.onClick()
  assert.deepEqual(added,[group.service_id]);assert.deepEqual(attempts[0],attempts[1])
  assert.equal(enrolled.size,1);assert.equal(group.members.filter(m=>m.task_id===task.id).length,1)
  assert.deepEqual({...attempts[0][ray?'standby_reviews':'standby_pd_reviews']},{[task.id]:pin})
  assert.equal(Object.hasOwn(attempts[0],ray?'standby_pd_reviews':'standby_reviews'),false)
  assert.match(attempts[0].request_id,/^[a-f0-9-]{36}$/)
  assert.deepEqual([...attempts[0].standby_task_ids],[task.id])
  assert.deepEqual([...attempts[0].task_ids],[group.members[0].task_id])
 }
})

test('online Ray enrollment requires the reviewed two CUDA ranks, input protocol and current run',async()=>{
 for(const lang of ['zh','en'])for(const chat of [false,true]){
  const {task,target,group}=onlinePDCase(),tr=k=>lang==='en'?english[k]:k
  const chatInput='openai_chat_messages_v1',textInput='openai_text_completion_v1'
  task.execution_backend='vllm_ray_cuda_v1'
  task.plan={mode:'vllm_ray',max_new_tokens:24,max_concurrency:3,ray_site:{network_id:'a'.repeat(25)},ray_online_serving:true,
   ...(chat?{ray_online_protocol:'ray-chat-sse-v1'}:{}),nodes:task.plan.nodes.map((n,i)=>({...n,role:i?'worker':'head',gpu_ids:[i]}))}
  target.backend=task.execution_backend;target.allocated_nodes=task.plan.nodes;target.input_protocol=chat?chatInput:textInput
  const groups=[group,{...group,service_id:'chat-input',input_protocol:chatInput},{...group,service_id:'raw-input',input_protocol:textInput}]
  let observed
  const ui=fixture(async(op,args)=>{
   if(op==='serving-list')return {ok:true,value:{services:groups}}
   if(op==='serving-create'){
    assert.deepEqual({...args.policy},{max_concurrency:3,per_replica:3,max_output_tokens:24,max_gpus:2})
    assert.equal(args.task_id,task.id);assert.equal(args.service_id,'bound-ray')
    groups.push({...group,service_id:args.service_id,input_protocol:target.input_protocol,members:[{...target,role:'baseline',phase:'ready'}]})
    return {ok:true,value:{}}
   }
   assert.equal(op,'distributed-online-target');assert.equal(args.task_id,task.id)
   return {ok:true,value:observed}
  },'DistributedOnlineOperations',{task},lang)
  const tree=()=>nodes(ui.render()),button=k=>tree().find(n=>n.type==='button'&&text(n)===tr(k))
  tree()[0].props.onToggle({currentTarget:{open:true}});await settle()
  for(const mismatch of [{backend:'pd_site_v1'},{run_id:'9'.repeat(32)},{input_protocol:chat?textInput:chatInput},
   {input_protocol:undefined},{allocated_nodes:[target.allocated_nodes[0],{...target.allocated_nodes[1],gpu_ids:[4]}]}]){
   observed={...target,...mismatch};await button('核对当前 Ray 接流资格').props.onClick()
   assert.equal(button('绑定已验收部署'),undefined);assert.ok(tree().some(n=>n.props?.role==='alert'))
  }
  observed=target;await button('核对当前 Ray 接流资格').props.onClick()
  assert.match(text(ui.render()),/head · left · GPU 0.*worker · right · GPU 1/)
  assert.ok(text(ui.render()).includes(tr('每个 Ray 运行最多登记 4096 次尝试，含撤回。用满后须排空并启动新运行。')))
  assert.ok(button('绑定已验收部署'))
  task.status='recovered'
  assert.equal(button('绑定已验收部署'),undefined)
  task.status='running'
  const compatible=tree().find(n=>n.type==='select')
  assert.deepEqual(nodes(compatible).filter(n=>n.type==='option').map(n=>n.props.value),chat?['','existing','chat-input']:['','raw-input'])
  compatible.props.onChange({target:{value:chat?'chat-input':'raw-input'}})
  assert.equal(tree().find(n=>n.type?.name==='ServiceControlPanel'&&n.props.attachOnly).props.distributedTarget.input_protocol,target.input_protocol)
  const name=nodes(tree().find(n=>n.type==='label'&&text(n).startsWith(tr('在线服务名称')))).find(n=>n.type==='input')
  name.props.onChange({target:{value:'bound-ray'}})
  assert.equal(button('绑定已验收部署').props.disabled,false)
  await button('绑定已验收部署').props.onClick()
  assert.equal(tree().find(n=>n.type?.name==='ServiceControlPanel'&&!n.props.attachOnly).props.service.service_id,'bound-ray')
  assert.equal(ui.calls.filter(c=>c.op==='serving-create').length,1)
 }
})

test('Owner binds or progressively releases a live PD pair and retains its receipt and drain controls in both languages',async()=>{
 for(const language of ['zh','en']){
  const {task,target,group}=onlinePDCase(),tr=k=>language==='en'?english[k]:k
  let groups=[group,{...group,service_id:'other-weights',model_digest:'9'.repeat(64)}],lost=true
  const ui=fixture(async(op,payload)=>{
   if(op==='serving-list')return {ok:true,value:{services:groups}}
   if(op==='distributed-online-target'){assert.deepEqual({...payload},{task_id:task.id});return {ok:true,value:target}}
   assert.ok(!Object.hasOwn(payload,'session_id'))
   if(op==='serving-create'){
    assert.deepEqual({...payload.policy},{max_concurrency:3,per_replica:3,max_output_tokens:24,max_gpus:6})
    groups=[...groups,{...group,service_id:payload.service_id,members:[{task_id:task.id,role:'baseline',phase:'ready',...target}]}]
   }else if(op==='serving-release'){
    if(lost){lost=false;return {ok:false,error:{message:'lost response'}}}
    assert.equal(payload.candidate_task_id,task.id);assert.equal(payload.expected_revision,3)
    assert.equal(payload.min_samples,11);assert.equal(payload.max_ttft_p95_ms,125)
    groups=[{...group,revision:4,release:{state:'active',percent:10},members:[...group.members,{...target,role:'canary',phase:'ready'}]}]
   }else{
    assert.equal(op,'serving-retire');groups=groups.map(s=>s.service_id!==payload.service_id?s:{...s,lifecycle:'retiring'})
   }
   return {ok:true,value:{}}
  },'DistributedOnlineOperations',{task},language)
  const tree=()=>nodes(ui.render()),button=(key,list=tree())=>list.find(n=>n.type==='button'&&text(n)===tr(key))
  const field=(key,list=tree())=>nodes(list.find(n=>n.type==='label'&&text(n).trimStart().startsWith(tr(key)))).find(n=>['input','select'].includes(n.type))
  const set=(n,value)=>n.props.onChange({target:{value}})
  tree()[0].props.onToggle({currentTarget:{open:true}});await settle()
  assert.deepEqual(ui.calls.map(c=>c.op),['serving-list'])
  assert.equal(field('在线服务名称'),undefined);assert.equal(field('加入同一模型的服务'),undefined)
  const verify=async()=>{await button('核对当前 PD 接流资格').props.onClick();assert.ok(text(ui.render()).includes(tr('已核验的 PD 运行')))}
  await verify()
  assert.ok(text(ui.render()).includes('decode · right · GPU 2, 4'))
  assert.equal(field('GPU 总数上限').props.placeholder,'4')
  assert.deepEqual(nodes(field('加入同一模型的服务')).filter(n=>n.type==='option').map(n=>n.props.value),['','existing'])
  let own
  if(language==='zh'){
   set(field('在线服务名称'),'pd-active');set(field('GPU 总数上限'),'3')
   assert.equal(button('绑定已验收部署').props.disabled,true);set(field('GPU 总数上限'),'6')
   await button('绑定已验收部署').props.onClick()
   own=tree().find(n=>n.type?.name==='ServiceControlPanel'&&!n.props.attachOnly)
   assert.equal(own.props.service.service_id,'pd-active')
  }else{
   const release=async()=>{
    set(field('加入同一模型的服务'),'existing')
    const props=tree().find(n=>n.type?.name==='ServiceControlPanel'&&n.props.attachOnly).props
    const panel=fixture(()=>{throw Error('unexpected control read')},'ServiceControlPanel',props,language),controls=()=>nodes(panel.render())
    set(field('目标部署任务',controls()),task.id)
    assert.equal(button('登记弹性备用副本',controls()),undefined)
    assert.equal(button('确认排空并退役',controls()),undefined)
    set(field('每组最少样本',controls()),'11');set(field('灰度首 token P95 上限（毫秒，可留空）',controls()),'125')
    await button('开始灰度发布',controls()).props.onClick()
   }
   await release();assert.equal(field('在线服务名称'),undefined);assert.ok(text(ui.render()).includes('lost response'))
   await verify();await release()
   const attempts=ui.calls.filter(c=>c.op==='serving-release')
   assert.equal(attempts.length,2);assert.equal(attempts[0].payload.request_id,attempts[1].payload.request_id)
   own=tree().find(n=>n.type?.name==='ServiceControlPanel'&&!n.props.attachOnly)
   assert.equal(own.props.service.release.state,'active')
  }
  assert.equal(field('在线服务名称'),undefined)
  const panel=fixture(()=>{},'ServiceControlPanel',own.props,language),controls=()=>nodes(panel.render())
  assert.ok(controls().some(n=>n.type?.name==='ServingObservation'))
  assert.ok(controls().some(n=>n.type?.name==='OnlineRequest'))
  await button('确认排空并退役',controls()).props.onClick()
  task.status='stopped'
  const after=tree().find(n=>n.type?.name==='ServiceControlPanel')
  assert.equal(after.props.service.lifecycle,'retiring');assert.equal(button('核对当前 PD 接流资格'),undefined)
  assert.equal(field('加入同一模型的服务'),undefined)
  assert.ok(text(fixture(()=>{},'ServiceControlPanel',after.props,language).render()).includes(tr('正在排空本服务')))
 }
})

test('the global PD service can verify and pin a matching ordinary deployment; private panels conceal the directory',async()=>{
 for(const language of ['zh','en']){
  const {task,target,group}=onlinePDCase(),tr=k=>language==='en'?english[k]:k
  const service={...group,members:[{...target,backend:'pd_site_v1',role:'baseline',phase:'ready'}]}
  const row={task_id:'f'.repeat(32),title:'Standard replica',candidate_id:'c1',test_id:'2'.repeat(32),deadline:target.deadline}
  const base={service_id:service.service_id,revision:service.revision,model_digest:service.model_digest}
  const pin='1'.repeat(64),calls=[];let wrong=true
  const handler=(method,args)=>{
   calls.push({method,args});assert.ok(!args.session_id)
   if(method==='serving-list')return {ok:true,value:{services:[service]}}
   assert.equal(args.service_id,service.service_id);assert.equal(args.expected_revision,service.revision)
   if(method==='serving-candidates')return {ok:true,value:{...base,candidates:[row]}}
   if(method==='serving-target')return {ok:true,value:{...base,...row,model_digest:wrong?'0'.repeat(64):base.model_digest,launch_id:'3'.repeat(32),sha256:pin}}
   assert.equal(method,'serving-release');assert.equal(args.candidate_task_id,row.task_id)
   assert.deepEqual({...args.expected_candidate},{task_id:row.task_id,sha256:pin});return {ok:true,value:{}}
  }
  const owner=fixture(handler,'DistributedOnlineOperations',{task},language)
  nodes(owner.render())[0].props.onToggle({currentTarget:{open:true}});await settle()
  const props=nodes(owner.render()).find(n=>n.type?.name==='ServiceControlPanel').props
  const privatePanel=fixture(handler,'ServiceControlPanel',{...props,sessionId:'private'},language)
  assert.ok(!nodes(privatePanel.render()).some(n=>n.type?.name==='OrdinaryCandidatePicker'))
  const control=fixture(handler,'ServiceControlPanel',props,language)
  const tree=()=>nodes(control.render()),button=(list,k)=>list.find(n=>n.type==='button'&&text(n)===tr(k))
  const picker=fixture(handler,'OrdinaryCandidatePicker',tree().find(n=>n.type?.name==='OrdinaryCandidatePicker').props,language)
  const choices=()=>nodes(picker.render())
  assert.deepEqual(calls.map(c=>c.method),['serving-list'])
  await button(choices(),'查找同模型的普通部署').props.onClick()
  choices().find(n=>n.type==='select').props.onChange({target:{value:row.task_id}})
  await button(choices(),'核对所选部署的当前实例').props.onClick()
  assert.ok(text(picker.render()).includes(tr('回执与当前操作不符')));assert.equal(button(tree(),'开始灰度发布'),undefined)
  wrong=false;await button(choices(),'核对所选部署的当前实例').props.onClick()
  assert.equal(button(tree(),'登记弹性备用副本'),undefined);assert.equal(button(tree(),'开始灰度发布').props.disabled,false)
  await button(tree(),'开始灰度发布').props.onClick()
  assert.deepEqual(calls.map(c=>c.method),['serving-list','serving-candidates','serving-target','serving-target','serving-release','serving-list'])
 }
})

test('PD online controls reject stale or mismatched receipts and never promote an archived or unapproved run',async()=>{
 const {task,target,group}=onlinePDCase()
 const cases=[{...target,run_id:'f'.repeat(32)},{...target,deadline:task.deadline+1},{...target,max_output_tokens:25},
  {...target,max_concurrency:6},{...target,model_digest:'f'.repeat(64)},{...target,allocated_nodes:[target.allocated_nodes[0]]},
  {...target,allocated_nodes:[target.allocated_nodes[0],{...target.allocated_nodes[1],gpu_ids:[0,1]}]}]
 let resolve
 const ui=fixture(op=>op==='serving-list'?{ok:true,value:{services:[group]}}:new Promise(done=>{resolve=done}),'DistributedOnlineOperations',{task},'en')
 const button=k=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===english[k])
 const bind=()=>button('绑定已验收部署'),verify=()=>button('核对当前 PD 接流资格')
 nodes(ui.render())[0].props.onToggle({currentTarget:{open:true}});await settle()
 for(const invalid of cases){
  const operation=verify().props.onClick();await settle()
  resolve({ok:true,value:invalid});await operation
  assert.equal(bind(),undefined);assert.ok(text(ui.render()).includes(english['当前 PD 运行的接流资格已失效。']))
 }
 const waiting=verify().props.onClick();await settle();task.status='stopped';ui.render()
 resolve({ok:true,value:target});await waiting;assert.equal(bind(),undefined);assert.equal(verify(),undefined)
 for(const change of [{status:'failed'},{deadline:0},{plan:{...task.plan,pd_online_serving:false}},{review:{scope:{plan_digest:'other'}}}]){
  const context={...task,status:'running',...change}
  const history=fixture(op=>{assert.equal(op,'serving-list');return {ok:true,value:{services:[]}}},'DistributedOnlineOperations',{task:context},'en')
  nodes(history.render())[0].props.onToggle({currentTarget:{open:true}});await settle()
  assert.equal(nodes(history.render()).some(n=>n.type==='button'&&[english['绑定已验收部署'],english['核对当前 PD 接流资格']].includes(text(n))),false)
 }
 assert.ok(!ui.calls.some(c=>['serving-create','serving-release','serving-scale'].includes(c.op)))
})

test('expiry withdraws a verified PD binding and a previously rendered send button cannot submit after the deadline',async()=>{
 const {task,target,group}=onlinePDCase()
 let now=Date.now(),alarm,cleared=0
 const timing={Date:class extends Date{static now(){return now}},setTimeout:fn=>{alarm=fn;return 11},clearTimeout:id=>{assert.equal(id,11);cleared++}}
 const ui=fixture(op=>({ok:true,value:op==='serving-list'?{services:[]}:target}),'DistributedOnlineOperations',{task},'en',timing)
 const find=k=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===english[k])
 nodes(ui.render())[0].props.onToggle({currentTarget:{open:true}});await settle()
 await find('核对当前 PD 接流资格').props.onClick();assert.ok(find('绑定已验收部署'))
 const run={...group,members:[{...target,phase:'ready',role:'baseline'}]}
 const request=fixture(()=>{throw Error('expired dispatch')},'OnlineRequest',{service:run},'en',timing)
 nodes(request.render()).find(n=>n.type==='textarea').props.onChange({target:{value:'test'}})
 const send=()=>nodes(request.render()).find(n=>n.type==='button'&&text(n)===english['发送请求'])
 const submitted=send();assert.equal(submitted.props.disabled,false)
 now=target.deadline*1000;alarm()
 assert.equal(find('核对当前 PD 接流资格'),undefined);assert.equal(find('绑定已验收部署'),undefined)
 await submitted.props.onClick();assert.equal(request.calls.length,0);assert.equal(send().props.disabled,true)
 task.status='stopped';ui.render();assert.equal(cleared,1)
})

test('only opted-in managed PD runs expose the online entry and request receipts name both allocations',async()=>{
 const {task,target,group}=onlinePDCase()
 const tasks=[task,{...task,id:'1'.repeat(32),run_id:null},{...task,id:'2'.repeat(32),execution_backend:'other'},
  {...task,id:'3'.repeat(32),plan:{...task.plan,pd_online_serving:false}},{...task,id:'4'.repeat(32),status:'stopped',restored:true}]
 const workbench=fixture(op=>({ok:true,value:op==='distributed-catalog'?tasks:{servers:[],assets:{models:[],images:[]}}}),'DistributedWorkbench',{},'en')
 workbench.render();await settle()
 assert.deepEqual(nodes(workbench.render()).filter(n=>n.type?.name==='DistributedOnlineOperations').map(n=>n.props.task.id),[task.id,tasks[4].id])
 assert.ok(workbench.calls.every(call=>['distributed-catalog','resource-catalog'].includes(call.op)))
 for(const language of ['zh','en']){
  const request_id='original-request',service_id=group.service_id
  const tr=k=>language==='zh'?k:english[k],attempt_id='a'.repeat(32),scope={run_id:'b'.repeat(32),review_digest:'c'.repeat(64)}
  const receipt={request_id,service_id,status:'succeeded',attempt_id,deployment:{backend:'pd_site_v1',allocated_nodes:target.allocated_nodes,
    run_id:scope.run_id,digest:scope.review_digest}}
  const ui=fixture((op,args)=>{
   assert.equal(op,'serving-view');assert.equal(args.service_id,service_id);assert.equal(args.request_id,request_id)
   return {ok:true,value:{service_id,receipt}}
  },'ServingObservation',{service:group},language)
  const tree=()=>nodes(ui.render())
  tree().find(n=>n.type==='input').props.onChange({target:{value:request_id}})
  await tree().find(n=>n.type==='button').props.onClick()
  const list=tree().find(n=>n.type==='ul')
  assert.deepEqual(nodes(list).filter(n=>n.type==='li').map(text),['prefill · left · GPU 1, 3','decode · right · GPU 2, 4'])
  assert.ok(!text(ui.render()).includes('undefined'))
  assert.ok(text(ui.render()).includes(tr('此在线请求未记录逐 rank 传输原件。')))
  const rows=ids=>ids.map((gpu_id,rank)=>({rank,gpu_id,request_id:attempt_id,status:'committed'}))
  const collection={...scope,serving_request_id:request_id,service_id,request_id:attempt_id,
    prefill:{status:'collected',receipt:{diagnostic:{status:'observed',request_id:attempt_id,ranks:rows([1,3])}}},
    decode:{status:'collected',receipt:{route:{observed_marker:attempt_id},ranks:rows([2,4])}}}
  receipt.pd_transfer={attempt_id,run_id:scope.run_id,collection_sha256:'d'.repeat(64),collection,decision:{status:'verified',verified_ranks:2}}
  const lookup=async()=>{await tree().find(n=>n.type==='button').props.onClick();return text(ui.render())}
  assert.ok((await lookup()).includes(tr('逐 rank 传输已核验')))
  for(const alter of [c=>{c.serving_request_id='other'},c=>{c.prefill.receipt.diagnostic.request_id='other'},c=>{c.decode.receipt.ranks[1].gpu_id=3}]){
   const changed=structuredClone(collection);alter(changed);receipt.pd_transfer.collection=changed
   assert.ok((await lookup()).includes(tr('逐 rank 传输待核验')))
   assert.ok(!text(ui.render()).includes(tr('逐 rank 传输已核验')))
  }
  receipt.deployment.pd_online_protocol='pd-sse-v3'
  receipt.generation_protocol={version:'pd-sse-v3'}
  const both=structuredClone(collection),room='10000000000000000001'
  for(const role of ['prefill','decode'])both[role].capture_window={version:'pd-sse-v3',attempt:attempt_id,role,room,epoch:'c'.repeat(32),
    start:[0,1,1],end:[2,12,14],trace_sha256:'a'.repeat(64)}
  both.prefill.receipt.diagnostic.route={bootstrap_room:Number(room)}
  both.decode.receipt.route.bootstrap_room=Number(room)
  receipt.pd_transfer.collection=both
  assert.ok((await lookup()).includes(tr('逐 rank 传输已核验')))
  for(const amend of [w=>{w.room='10000000000000000002'},w=>{w.end[1]=513},w=>{w.attempt='b'.repeat(32)},w=>{delete w.epoch}]){
    receipt.pd_transfer.collection=structuredClone(both);amend(receipt.pd_transfer.collection.decode.capture_window)
    assert.ok((await lookup()).includes(tr('请求与站点记录的并发采集窗口不符')))
  }
  receipt.pd_transfer={decision:{status:'verified',verified_ranks:2},attempt_id,run_id:scope.run_id,collection_sha256:'d'.repeat(64)}
  assert.ok((await lookup()).includes(tr('Host 已核验的 rank 数')+' 2'))
  receipt.pd_transfer.attempt_id='e'.repeat(32)
  assert.ok((await lookup()).includes(tr('逐 rank 传输待核验')))
  receipt.pd_transfer={decision:{status:'unconfirmed',reason:'observation_missing'}}
  assert.ok((await lookup()).includes(tr('缺少本次请求的站点观察')))
 }
})

test('request receipts survive refresh and distinguish auxiliary buffers from full model acceptance',async()=>{
 for(const language of ['zh','en']){
   const label=key=>language==='en'?english[key]:key
   const task={id:'a'.repeat(32),run_id:'b'.repeat(32),acceptance_probe_id:'c'.repeat(32),
     plan:{title:'PD',served_model_name:'test-model'},review:{digest:'d'.repeat(64)},status:'failed',restored:true}
   const sample=task.site_collection={run_id:task.run_id,review_digest:task.review.digest,request_id:task.acceptance_probe_id,
     http:{request_id:task.acceptance_probe_id,path:'/v1/chat/completions',status:200,model:'test-model'},decode:{status:'collected'}}
   const ui=fixture(op=>({ok:true,value:op==='distributed-catalog'?[task]:{servers:[],assets:{models:[],images:[]}}}),'DistributedWorkbench',{},language)
   const button=name=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label(name))
   ui.render();await settle()
   assert.ok(text(ui.render()).includes('Decode · '+label('已保存站点回执')))
   assert.ok(text(ui.render()).includes('Prefill · '+label('等待观测')))
   assert.ok(text(ui.render()).includes(label('逐 rank 传输待核验')))
   sample.prefill={status:'collected'}
   sample.auxiliary_tcp={status:'matched',ranks:2,buffers:4,payload_bytes:16,samples_sha256:'1'.repeat(64)}
   await button('刷新任务状态').props.onClick()
   assert.ok(text(ui.render()).includes(label('辅助 TCP 缓冲区已逐项匹配')))
   button('下载本次采集回执').props.onClick()
   const exported=ui.downloads.at(-1)
   assert.equal(exported.filename,'pilot-pd-collection-'+task.run_id+'.json')
   assert.deepEqual(JSON.parse(await exported.blob.text()),sample)
   sample.auxiliary_tcp.status='unconfirmed'
   assert.ok(text(ui.render()).includes(label('辅助 TCP 缓冲区尚未确认')))
   sample.transfer_verification={status:'unconfirmed',reason:'rdma_request_evidence_missing',verified_ranks:0}
   assert.ok(text(ui.render()).includes(label('缺少此请求在两端的 RDMA 传输证据')))
   assert.ok(!text(ui.render()).includes(label('写入范围与接收内存匹配的 rank')))
   Object.assign(sample.transfer_verification,{application_content_ranks:2,sender_kv_target_ranks:[0,1],receiver_mr_ranks:[1],matched_receiver_mr_ranks:[1],
     missing_evidence:['loaded_native_elf','queue_vf_identity','remote_write_range','receiver_mr_generation','state_write_target','auxiliary_write_target']})
   for(const [name,ids] of [['已观察到 KV 写入目标的发送 rank','0, 1'],['已观察到内存注册的接收 rank','1'],['写入范围与接收内存匹配的 rank','1']])
     assert.ok(text(ui.render()).includes(label(name)+' '+ids))
   for(const name of ['模型进程实际加载的传输库','队列对与获批 VF 的绑定','发送端实际写入范围','Decode 接收内存的注册代次','附加状态的写入目标','辅助数据的写入目标'])
     assert.ok(text(ui.render()).includes(label(name)))
   sample.transfer_verification.sender_vf_ranks=[1]
   assert.ok(!text(ui.render()).includes(label('发送队列与所分 VF 匹配的 rank')))
   sample.transfer_verification.model_elf_roles=['prefill']
   assert.ok(text(ui.render()).includes(label('已核对模型进程传输库的角色')+' Prefill'))
   assert.ok(text(ui.render()).includes(label('发送队列与所分 VF 匹配的 rank')+' 1'))
   sample.transfer_verification.model_elf_roles=['prefill','decode']
   assert.ok(!text(ui.render()).includes(label('已核对模型进程传输库的角色')))
   sample.transfer_verification.missing_evidence=['queue_vf_identity']
   assert.ok(text(ui.render()).includes(label('已核对模型进程传输库的角色')+' Prefill / Decode'))
   Object.assign(sample.transfer_verification,{receiver_vf_ranks:[1],paired_queue_ranks:[1],missing_evidence:['managed_rdma_model_runtime','auxiliary_buffers']})
   assert.ok(text(ui.render()).includes(label('已核对双端队列和接收内存的 rank')+' 1'))
   sample.transfer_verification.missing_evidence=['unexpected-diagnostic-payload']
   sample.transfer_verification.matched_receiver_mr_ranks=[0]
   assert.ok(text(ui.render()).includes(label('其他待核查证据'))&&!text(ui.render()).includes('unexpected-diagnostic-payload'))
   assert.ok(!text(ui.render()).includes(label('写入范围与接收内存匹配的 rank')))
   sample.transfer_verification.sender_kv_target_ranks=[0,0];sample.transfer_verification.receiver_mr_ranks=[2]
   for(const name of ['已观察到 KV 写入目标的发送 rank','已观察到内存注册的接收 rank'])assert.ok(!text(ui.render()).includes(label(name)))
   sample.transfer_verification={status:'unconfirmed',reason:'rdma_target_mismatch',role:'decode',rank:1}
   assert.ok(text(ui.render()).replace(/\s+/g,' ').includes(label('RDMA 实际写入范围与 Decode 注册的 KV 目标不符')+' · Decode · Rank 1'))
   sample.transfer_verification={status:'unconfirmed',reason:'receive_incomplete',role:'decode',rank:0,verified_ranks:0}
   await button('刷新任务状态').props.onClick()
   assert.ok(text(ui.render()).replace(/\s+/g,' ').includes(label('未确认全部数据写入接收端')+' · Decode · Rank 0 · '+label('已核验的 rank 数')+' 0'))
   sample.transfer_verification.reason='content_mismatch'
   assert.ok(text(ui.render()).includes(label('KV 与附加状态的联合内容摘要不一致')))
   sample.transfer_verification.reason='destination_mismatch'
   assert.ok(text(ui.render()).includes(label('发送目标页或状态槽与 Decode 实际分配不符')))
   sample.transfer_verification={status:'verified',verified_ranks:2}
   assert.ok(text(ui.render()).includes(label('逐 rank 传输已核验')))
   assert.ok(!text(ui.render()).includes(label('Decode 前缀复用尚无有效测量')))
   task.plan.pd_decode_radix_cache=true
   assert.ok(text(ui.render()).includes(label('Decode 前缀复用尚无有效测量')))
   sample.transfer_verification={status:'unconfirmed',reason:'prefix_mismatch',role:'decode',rank:1,verified_ranks:1}
   assert.ok(text(ui.render()).includes(label('缓存前缀与本次请求的授权或收发记录不符')))
   sample.transfer_verification={status:'verified',verified_ranks:2,reused_tokens:16,reused_pages_per_rank:2,transferred_pages_per_rank:[2,2]}
   assert.ok(text(ui.render()).includes(label('Decode 复用前缀 token 数')+' 16'))
   assert.ok(text(ui.render()).includes(label('每个 rank 复用页数')+' 2'))
   assert.ok(text(ui.render()).includes(label('各 rank 实际传输页数')+' 2 / 2'))
   assert.ok(!text(ui.render()).includes(label('本次模型请求已通过验收')))
   sample.request_id='e'.repeat(32)
   assert.ok(text(ui.render()).includes(label('请求采集记录与本次运行不一致，请刷新后核查。')))
   assert.equal(button('下载本次采集回执'),undefined)
   assert.ok(ui.calls.every(c=>['distributed-catalog','resource-catalog'].includes(c.op)))
 }
})

test('formal request acceptance, per-rank transfers and node restoration remain separate on reload',async()=>{
 for(const language of ['zh','en']){
   const label=key=>language==='en'?english[key]:key
   const taskId='1'.repeat(32),run={run_id:'2'.repeat(32),request_verified:false,restored_roles:{prefill:true,decode:false}}
   const data={task_id:taskId,mode:'sglang_pd',title:'PD',integrity:true,nodes:[],formal_run:run}
   const ui=fixture((op,payload)=>{
     assert.equal(op,'distributed-inspect');assert.equal(payload.task_id,taskId)
     return {ok:true,value:data}
   },'DistributedPreparation',{taskId},language)
   const reload=()=>nodes(ui.render()).find(n=>n.type==='button'&&text(n)===label('重新读取')).props.onClick()
   const verdict=()=>text(nodes(ui.render()).find(n=>n.props['aria-label']===label('正式请求验收')))
   ui.render();await settle()
   assert.ok(verdict().includes(label('本次模型请求待验收'))&&verdict().includes(run.run_id))
   assert.ok(verdict().includes(label('逐 rank 传输待核验')))
   assert.ok(verdict().includes('Prefill '+label('已确认'))&&verdict().includes('Decode '+label('未确认')))
   Object.assign(run,{request_verified:true,request_id:'3'.repeat(32),evidence_sha256:'b'.repeat(64),
     transfer_verification:{status:'unconfirmed',reason:'rdma_target_mismatch',role:'decode',rank:1}})
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('本次模型请求待验收')))
   assert.ok(verdict().replace(/\s+/g,' ').includes(label('RDMA 实际写入范围与 Decode 注册的 KV 目标不符')+' · Decode · Rank 1'))
   data.pd_dp_protocol='attention_dp2_gateway_v1'
   data.pd_transport='ssh_tcp'
   const groups={status:'verified',pd_dp_protocol:data.pd_dp_protocol,transport:'ssh_tcp',prefill_ranks:1,verified_ranks:1,
     prefill_group:1,decode_group:0,kv_bytes:4096,aux_buffers:1}
   run.transfer_verification=groups
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('本次模型请求已通过验收'))&&verdict().includes('Prefill DP 1 → Decode DP 0 · KV 4096 B'))
   for(const invalid of [{decode_group:2},{pd_dp_protocol:undefined},{transport:'rdma'}]){
     run.transfer_verification={...groups,...invalid}
     reload();ui.render();await settle()
     assert.ok(verdict().includes(label('本次模型请求待验收')))
   }
   delete data.pd_dp_protocol;delete data.pd_transport
   run.transfer_verification={status:'unconfirmed',reason:'unequal_head_slices_unconfirmed',prefill_slice_calls:[{rank:0,calls:2}],decode_committed_ranks:[0,1]}
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('进入头切片发送函数的 Prefill rank / 次数')+' 0 / 2'))
   assert.ok(verdict().includes(label('本请求已提交的 Decode rank')+' 0, 1')&&verdict().includes(label('本次模型请求待验收')))
   const edge={prefill_rank:0,decode_rank:1,head_start:4,head_end:8,completed_bytes:128,destination_matched:true,content_matched:true}
   Object.assign(run.transfer_verification,{completed_slices:[edge],missing_evidence:['auxiliary_target_writes']})
   reload();ui.render();await settle()
   assert.ok(verdict().includes('P0 → D1 [4, 8) 128 B')&&verdict().includes(label('接收内容已匹配'))&&verdict().includes(label('仍缺逐目标辅助缓冲区写入证据')))
   run.transfer_verification.missing_evidence=['replica_content_mismatch']
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('同一 KV 头的副本内容或张量布局不一致'))&&verdict().includes(label('本次模型请求待验收')))
   edge.completed_bytes=-1
   reload();ui.render();await settle()
   assert.ok(!verdict().includes(label('已完成的切片传输')))
   const matched=label('已核对张量布局和辅助缓冲区的 Decode rank 数')
   for(const [p,d] of [[1,2],[2,4],[2,6],[4,8]]){
     const ranks=Array.from({length:d},(_,i)=>i)
     run.transfer_verification={status:'verified',prefill_ranks:p,verified_ranks:d,target_layout_matched_ranks:ranks,auxiliary_matched_ranks:ranks,
       completed_slices:ranks.map(id=>({...edge,prefill_rank:Math.floor(id/(d/p)),decode_rank:id,head_start:id*2,head_end:(id+1)*2,completed_bytes:128}))}
     reload();ui.render();await settle()
     assert.ok(verdict().includes('P'+(p-1)+' → D'+(d-1))&&verdict().includes(matched+' '+d))
     run.transfer_verification.completed_slices[1].head_end+=2
     reload();ui.render();await settle()
     assert.ok(verdict().includes(label('逐 rank 传输待核验'))&&!verdict().includes(matched))
   }
   const ranks=[0,1,2,3]
   run.transfer_verification={status:'verified',prefill_ranks:2,verified_ranks:4,decode_head_replicas:2,
     target_layout_matched_ranks:ranks,auxiliary_matched_ranks:ranks,completed_slices:ranks.map(id=>{
       const head=Math.floor(id/2)
       return {...edge,prefill_rank:head,decode_rank:id,head_start:head,head_end:head+1,completed_bytes:64}
     })}
   reload();ui.render();await settle()
   assert.ok(verdict().includes('P0 → D1 [0, 1)')&&verdict().includes('P1 → D3 [1, 2)')&&verdict().includes(matched+' 4'))
   for(const replicas of [undefined,0,3,4]){
     run.transfer_verification.decode_head_replicas=replicas
     reload();ui.render();await settle()
     assert.ok(verdict().includes(label('逐 rank 传输待核验'))&&!verdict().includes(matched))
   }
   const targets=Array.from({length:8},(_,i)=>i)
   const replicated={status:'verified',prefill_ranks:4,verified_ranks:8,prefill_head_replicas:2,decode_head_replicas:4,
     target_layout_matched_ranks:targets,auxiliary_matched_ranks:targets,completed_slices:targets.map(id=>({...edge,prefill_rank:Math.floor(id/2),
       decode_rank:id,head_start:Math.floor(id/4),head_end:Math.floor(id/4)+1,completed_bytes:64})).reverse()}
   run.transfer_verification=replicated
   reload();ui.render();await settle()
   const copies=label('每个 KV 头的 Prefill / Decode 副本数')
   assert.ok(verdict().includes('P1 → D2 [0, 1)')&&verdict().includes('P3 → D7 [1, 2)')&&verdict().includes(copies+' 2 / 4')&&verdict().includes(matched+' 8'))
   run.transfer_verification={...replicated,page_size:4,input_tokens:5,padding_slots:3}
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('有效输入 token 数')+' 5')&&verdict().includes(label('末页填充槽数')+' 3'))
   for(const defect of [{page_size:2,input_tokens:5,padding_slots:2},{page_size:4,padding_slots:3},
     {prefill_head_replicas:undefined},{prefill_head_replicas:1},{prefill_head_replicas:4},{decode_head_replicas:undefined},
     {decode_head_replicas:2},{auxiliary_matched_ranks:targets.slice(1)},{target_layout_matched_ranks:targets.toReversed()},
     {completed_slices:replicated.completed_slices.map(e=>e.decode_rank===2?{...e,prefill_rank:0}:e)},
     {completed_slices:replicated.completed_slices.map(e=>e.decode_rank===3?{...e,decode_rank:2}:e)},
     {completed_slices:[...replicated.completed_slices,{...replicated.completed_slices[0],prefill_rank:2}]}]){
     run.transfer_verification={...replicated,...defect}
     reload();ui.render();await settle()
     assert.ok(verdict().includes(label('本次模型请求待验收'))&&!verdict().includes(matched)&&!verdict().includes(copies))
   }
   data.pd_aux_protocol='source_rank_v1'
   data.pd_transport='ssh_tcp'
   const merged={status:'verified',pd_aux_protocol:data.pd_aux_protocol,prefill_ranks:4,verified_ranks:2,
     auxiliary_matched_ranks:[0,1],target_layout_matched_ranks:[0,1],auxiliary_source_ranks_by_target:[[0,1],[2,3]],
     completed_slices:ranks.map(source=>({...edge,prefill_rank:source,decode_rank:Math.floor(source/2),head_start:source*2,head_end:(source+1)*2,completed_bytes:128})).reverse()}
   run.transfer_verification=merged
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('本次模型请求已通过验收'))&&verdict().includes('P0 + P1 → D0 / P2 + P3 → D1'))
   for(const defect of [{pd_aux_protocol:undefined},{auxiliary_source_ranks_by_target:[[0,1],[2,2]]},{completed_slices:merged.completed_slices.slice(1)},
     {completed_slices:merged.completed_slices.map(e=>e.prefill_rank===2?{...e,decode_rank:0}:e)},
     {completed_slices:merged.completed_slices.map(e=>e.prefill_rank===1?{...e,head_start:0}:e)}]){
     run.transfer_verification={...merged,...defect}
     reload();ui.render();await settle()
     assert.ok(verdict().includes(label('本次模型请求待验收'))&&!verdict().includes('P0 + P1'))
   }
   delete data.pd_aux_protocol
   run.transfer_verification=merged
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('本次模型请求待验收')))
   delete data.pd_transport
   run.request_verified=false
   run.transfer_verification={status:'verified',verified_ranks:2}
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('逐 rank 传输已核验'))&&verdict().includes(label('本次模型请求待验收')))
   assert.ok(!verdict().includes(label('本次请求未命中 Decode 前缀缓存')))
   data.pd_decode_radix_cache=true
   Object.assign(run.transfer_verification,{reused_tokens:0,reused_pages_per_rank:0,transferred_pages_per_rank:[3,3]})
   run.restored_roles.decode=true
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('本次请求未命中 Decode 前缀缓存')))
   assert.ok(verdict().includes(label('各 rank 实际传输页数')+' 3 / 3'))
   assert.ok(verdict().includes('Decode '+label('已确认')))
   run.transfer_verification.transferred_pages_per_rank=[3]
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('Decode 前缀复用尚无有效测量')))
   assert.ok(!verdict().includes(label('本次请求未命中 Decode 前缀缓存')))
   Object.assign(run,{request_verified:true,request_id:'3'.repeat(32),evidence_sha256:'b'.repeat(64)})
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('本次模型请求已通过验收'))&&verdict().includes(run.request_id))
   assert.ok(!text(ui.render()).includes(label('正式跨机推理待验收')))
   run.evidence_sha256=null
   reload();ui.render();await settle()
   assert.ok(!verdict().includes(label('本次模型请求已通过验收')))
   data.pd_transport='rdma';data.pd_decode_radix_cache=false;run.evidence_sha256='a'.repeat(64)
   const rdma={status:'verified',transport:'rdma',verified_ranks:2,paired_queue_ranks:[0,1],sender_work_requests:16,sender_kv_bytes:8192}
   run.transfer_verification=rdma
   reload();ui.render();await settle()
   for(const [key,fact] of [['已核对双端队列和接收内存的 rank','0, 1'],['RDMA 已完成写请求数','16'],['RDMA 已写入 KV 字节数','8192 B']])
     assert.ok(verdict().includes(label(key)+' '+fact))
   assert.ok(verdict().includes(label('本次模型请求已通过验收')))
   run.transfer_verification={...rdma,matched_state_ranks:[0,1],sender_state_bytes:2048}
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('已核对的 Mamba 状态写入')+' 2048 B · Rank 0, 1'))
   for(const corrupt of [{paired_queue_ranks:[1,1]},{sender_work_requests:1},{sender_kv_bytes:0},{transport:undefined},
                         {matched_state_ranks:[1,1],sender_state_bytes:2048},{sender_state_bytes:2048},
                         {matched_state_ranks:[0,1],sender_state_bytes:2048,sender_work_requests:2}]){
     run.transfer_verification={...rdma,...corrupt}
     reload();ui.render();await settle()
     assert.ok(verdict().includes(label('本次模型请求待验收'))&&verdict().includes(label('逐 rank 传输待核验')))
     assert.ok(!verdict().includes(label('RDMA 已完成写请求数')))
   }
   run.transfer_verification=rdma;data.pd_transport='ssh_tcp'
   reload();ui.render();await settle()
   assert.ok(verdict().includes(label('本次模型请求待验收')))
 }
})

test('site errors and TP layout diagnostics localize their protocol fields and preserve user text',async()=>{
 const cases=[
   ['Decode 设备前缀缓存需要逐卡核验为纯 K/V 的模型','Decode device prefix caching requires verified K/V-only model state on every GPU.'],
   ['PD 站点 readiness 超时，须按原运行核查','PD site operation readiness timed out. Check the original run.'],
   ['PD 站点 collect 未取得可信回执，须按原运行核查','PD site operation collect returned no trusted receipt. Check the original run.'],
   ['PD 站点 close_observation 超时，须按原运行核查','PD site operation close_observation timed out. Check the original run.'],
   ['PD 站点 probe 回执已过期','The receipt for PD site operation probe has expired.'],
   ['PD prefill router 冷启动失败','Cold start failed for the PD prefill router.'],
   ['input_tokens: 数值超出允许范围 (≥ 16)','input_tokens: Number outside the allowed range (≥ 16)'],
   ['node-a: Qwen3ForCausalLM 的 7 个查询头无法均分给 3 个 Attention TP rank','node-a: Qwen3ForCausalLM cannot evenly split 7 query heads across 3 attention TP ranks.'],
   ['Qwen2ForCausalLM 的 2 个 KV 头无法在 3 个 Attention TP rank 间均分或复制','Qwen2ForCausalLM cannot evenly split or replicate 2 KV heads across 3 attention TP ranks.'],
   ['Qwen3NextForCausalLM 的 linear_num_key_heads=4 无法均分给 3 个 Attention TP rank','Qwen3NextForCausalLM cannot evenly split linear_num_key_heads=4 across 3 attention TP ranks.'],
   ['node-a: 独立观察到的现场与原运行基线不一致','node-a: The independent observation does not match the original pre-run baseline.'],
   ['用户说 PD 站点 probe 回执已过期','用户说 PD 站点 probe 回执已过期'],
 ]
 const rows=cases.map(([error],i)=>({id:String(i),status:'failed',restored:true,error,plan:{title:'用户项目 '+i}}))
 for(const language of ['en','zh']){
   const ui=fixture(op=>({ok:true,value:op==='distributed-catalog'?rows:{servers:[],assets:{images:[],models:[]}}}),'DistributedWorkbench',{},language)
   ui.render();await settle()
   const tree=ui.render()
   assert.deepEqual(nodes(tree).filter(n=>n.props.className==='infra-error').map(text),cases.map(pair=>pair[language==='en'?1:0]))
   for(const row of rows)assert.ok(text(tree).includes(row.plan.title))
 }
})

test('distributed preflight localizes maintained blockers and keeps user text unchanged',async()=>{
 const servers=[{id:'node-a',label:'Node A'},{id:'node-b',label:'Node B'}]
 const assets={models:servers.map((s,i)=>({id:'model-'+i,label:'Model '+i,server_id:s.id})),images:servers.map((s,i)=>({id:'image-'+i,label:'Image '+i,server_id:s.id}))}
 const blocker='模型额外状态的独立逐设备核验与可信采集尚未接入'
 const limitation='只检查已登记的观测、权限与资产；不证明实际KV传输或Ray集群可用。'
 const ui=fixture(op=>({ok:true,value:op==='resource-catalog'?{servers,assets}:op==='distributed-catalog'?[]:op==='distributed-preflight'?{ready_for_review:false,plan:{title:'用户自定义'},issues:['用户自定义问题','node-a: GPU 7 的静态显存预算不足；估算需要约 100 MiB，预算约 80 MiB','node-b: PD镜像缺少Python模块：tokenizers, transformers','node-a: 所选模型类导入尚未核验通过：einops'],execution_blockers:[blocker],limitations:[limitation]}:{}}),'DistributedWorkbench',{},'en')
 for(let i=0;i<3;i++){ui.render();await settle()}
 const main=()=>ui.render()
 const model=nodes(main()).find(n=>n.type==='label'&&text(n).startsWith(english['统一服务模型名']))
 nodes(main()).find(n=>n.type==='label'&&text(n).startsWith(english['PD 传输方式'])).children[1].props.onChange({target:{value:'rdma'}})
 nodes(model).find(n=>n.type==='input').props.onChange({target:{value:'example'}})
 const change=(index,label,value)=>{const fields=nodes(main()).filter(n=>n.type==='fieldset');const field=nodes(fields[index]).find(n=>n.type==='label'&&text(n).startsWith(english[label]));nodes(field).find(n=>['input','select'].includes(n.type)).props.onChange({target:{value}})}
 for(const [index,ip,gpu] of [[0,'10.0.0.1','1'],[1,'10.0.0.2','2']]){
  change(index,'节点专用 IPv4',ip);change(index,'GPU 编号（逗号分隔）',gpu);change(index,'RDMA 设备名','mlx5_0');change(index,'已核验模型','model-'+index);change(index,'已核验镜像','image-'+index)
 }
 nodes(main()).find(n=>n.type==='button'&&text(n)===english['静态预检']).props.onClick();await settle()
 const output=text(main());assert.ok(output.includes(english[blocker]));assert.ok(output.includes(english[limitation]))
 assert.match(output,/用户自定义/);assert.match(output,/用户自定义问题/)
 assert.ok(output.includes('node-a: GPU 7 has insufficient static memory budget: estimated 100 MiB required, 80 MiB available.'))
 assert.ok(output.includes('node-b: Python modules missing from the PD image: tokenizers, transformers'))
 assert.ok(output.includes('node-a: The selected model class import has not passed: einops'))
})
