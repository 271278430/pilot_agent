import test from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
const nodes=t=>Array.isArray(t)?t.flatMap(nodes):!t||typeof t!=='object'?[]:[t,...t.children.flatMap(nodes)]
const text=t=>Array.isArray(t)?t.map(text).join(' '):typeof t==='string'||typeof t==='number'?String(t):t&&typeof t==='object'?t.children.map(text).join(' '):''
function fixture(handler,page='pilot-model',native,locale){
 const values=[],effects=[],calls=[],slots=new Map(),specs=new Map();let cursor=0,plugin
 const React={Fragment:'fragment',createElement:(type,props,...children)=>({type,props:props??{},children}),
  useState:initial=>{const i=cursor++;if(!(i in values))values[i]=initial;return [values[i],v=>{values[i]=typeof v==='function'?v(values[i]):v}]},
  useRef:initial=>{const i=cursor++;return values[i]??={current:initial}},
  useEffect:(fn,deps)=>{const i=cursor++;if(!values[i]){values[i]=deps??[];effects.push(fn)}},
  useSyncExternalStore:(_subscribe,snapshot)=>snapshot()}
 const document={body:{},createElement:()=>({remove(){}}),head:{append(){}},addEventListener(){},removeEventListener(){}}
 vm.runInNewContext(readFileSync(new URL('../harness/runtime/plugins/host-settings/client.js',import.meta.url),'utf8'),{
  window:{innerWidth:1000,innerHeight:800,__pilotEnglish:JSON.parse(readFileSync(new URL('../harness/runtime/plugins/brand/en.json',import.meta.url),'utf8')),__ModuleLoader__:{load:v=>{plugin=v}}},document})
 const slotApi={inject:(_n,fn)=>fn(),register:(s,c)=>{slots.set(s.id,c);specs.set(s.id,s)}}
 const ctx={effect:fn=>fn(),slots:slotApi,locale,connection:{rpc:{call:async(path,op,payload)=>{calls.push({path,op,payload});return handler(op,payload)}}}}
 if(native)ctx.inject=(_names,fn)=>fn({slots:slotApi,modelDirectories:{directoryFor:()=>native},sessions:{subagentAddress:()=>undefined}})
 plugin.factory(name=>name==='react'?React:{createPortal:value=>value}).apply(ctx)
 const wrapper=page==='pilot-conversation-model'?null:slots.get(page)()
 const render=()=>{cursor=0;const tree=wrapper?wrapper.type(wrapper.props):slots.get(page)({locked:false,...specs.get(page).inject('session-a')});for(const effect of effects.splice(0))effect();return tree}
 return {render,calls,slots,specs}
}
const model=(extra={})=>({config_id:'apps',display_name:'Alpha',model_id:'alpha',base_url:'https://api.example/v1',context_window:32768,max_output_tokens:4096,auth_required:true,key_configured:true,enabled:true,vision:false,reasoning:'auto',provider:'apps',...extra})
const group=(extra={})=>({id:'apps',display_name:'Example',base_url:'https://api.example/v1',protocol:'openai-completions',enabled:true,auth_required:true,key_configured:true,model_ids:['apps'],...extra})
const view=(m=model(),g=group())=>({revision:0,applied_revision:0,pending:false,host_project:'/srv/pilot',desired:{workspace_root:'/srv/workspaces',resource_root:'/srv/resources',model:m,models:[m],providers:[g],default_model_id:'apps'},applied:{workspace_root:'/srv/workspaces',resource_root:'/srv/resources',model:m,models:[m],providers:[g],default_model_id:'apps'}})
const settle=async()=>{for(let i=0;i<20;i++)await Promise.resolve()}
const buttons=(t,name)=>nodes(t).filter(n=>n.type==='button'&&text(n)===name)
const aria=(t,label)=>nodes(t).find(n=>n.props?.['aria-label']===label)
const field=(t,label)=>{const node=nodes(t).find(n=>n.type==='label'&&text(n.children[0])===label);return nodes(node).find(n=>['input','textarea','select'].includes(n.type))}
test('model settings render provider navigation, protocol selector and model rows',async()=>{
 const f=fixture(()=>({ok:true,value:view()}));f.render();await settle();let t=f.render()
 assert.match(text(t),/模型设置/);assert.match(text(t),/模型列表/);assert.equal(field(t,'Base URL').props.value,'https://api.example/v1')
 assert.equal(field(t,'API 格式').props.value,'openai-completions');assert.equal(field(t,'API Key').props.type,'password');assert.equal(field(t,'API Key').props.value,'')
 assert(aria(t,'测试 Alpha'));assert(aria(t,'编辑 Alpha'));assert(aria(t,'启用 Alpha'));assert.equal(buttons(t,'+ 添加供应商')[0].props.disabled,false)
 assert.doesNotMatch(text(t),/工作区主目录|主控本机资源目录/)
})
test('first provider saves its selected API protocol and discovery replaces the placeholder',async()=>{
 const initial=model({display_name:'待配置模型',model_id:'pilot-unconfigured',base_url:'http://127.0.0.1:1/v1',setup_required:true,auth_required:false,key_configured:false})
 const empty=group({display_name:'待配置模型',base_url:initial.base_url,auth_required:false,key_configured:false})
 let value=view(initial,empty),providerSave,modelSave
 const f=fixture((op,p)=>{
  if(op==='save'&&p.section==='provider'){providerSave=p;const g=group({display_name:p.provider.display_name,base_url:p.provider.base_url,protocol:p.provider.protocol});const m={...initial,base_url:g.base_url,auth_required:true};value={...value,revision:1,pending:true,desired:{...value.desired,model:m,models:[m],providers:[g]}};return {ok:true,value}}
  if(op==='discover-models')return {ok:true,value:{passed:true,models:[{id:'glm-5.3-flash'}],message:'已读取'}}
  if(op==='save'&&p.section==='model'){modelSave=p;return {ok:true,value}}
  return {ok:true,value}
 })
 f.render();await settle();let t=f.render();field(t,'供应商名称').props.onChange({target:{value:'Messages'}});t=f.render();field(t,'Base URL').props.onChange({target:{value:'https://api.example/anthropic'}});t=f.render();field(t,'API 格式').props.onChange({target:{value:'anthropic-messages'}});t=f.render();field(t,'API Key').props.onChange({target:{value:'fixture-key-value'}});t=f.render()
 await buttons(t,'保存连接')[0].props.onClick();assert.equal(providerSave.provider.protocol,'anthropic-messages');assert.equal(providerSave.provider.api_key,'fixture-key-value')
 t=f.render();await buttons(t,'读取模型列表')[0].props.onClick();t=f.render();await buttons(t,'glm-5.3-flash')[0].props.onClick();t=f.render()
 assert.equal(field(t,'模型 ID').props.value,'glm-5.3-flash');await buttons(t,'保存模型')[0].props.onClick()
 assert.equal(modelSave.add_new,false);assert.equal(modelSave.model.config_id,'apps');assert.equal(modelSave.model.reasoning,'auto')
})
test('a model row tests, edits and toggles the selected model through the shared coordinator',async()=>{
 const other=model({config_id:'b'.repeat(32),display_name:'Vision',model_id:'vision',vision:true,provider:'pilot_model_'+ 'b'.repeat(32)})
 const g=group({model_ids:['apps',other.config_id]}),v=view();v.desired.models.push(other);v.desired.providers=[g]
 const f=fixture(op=>op==='test-model'?{ok:true,value:{passed:true,message:'测试成功',latency_ms:10}}:{ok:true,value:v})
 f.render();await settle();let t=f.render();await aria(t,'测试 Vision').props.onClick();t=f.render();assert.match(text(t),/连接通过/);assert.equal(f.calls.at(-1).payload.model.model_id,'vision')
 await aria(t,'编辑 Vision').props.onClick();t=f.render();assert.equal(field(t,'模型 ID').props.value,'vision');assert.equal(field(t,'上下文窗口（token）').props.value,32768)
 await buttons(t,'关闭')[0].props.onClick();t=f.render();aria(t,'启用 Vision').children[0].props.onChange({target:{checked:false}});await settle()
 const save=f.calls.find(c=>c.op==='save');assert.equal(save.payload.model.config_id,other.config_id);assert.equal(save.payload.model.enabled,false)
})
test('failed probes remain visible and do not save or synchronize settings',async()=>{
 const f=fixture(op=>op==='test-model'?{ok:true,value:{passed:false,http_status:403,provider_code:'1220',message:'此 Key 无权访问当前 API',latency_ms:10}}:{ok:true,value:view()})
 f.render();await settle();let t=f.render();await aria(t,'测试 Alpha').props.onClick();t=f.render();assert.match(text(t),/连接未通过/);assert.match(text(t),/无权访问/)
 assert.match(text(t),/HTTP 403/);assert.match(text(t),/1220/)
 assert.equal(f.calls.filter(c=>c.op==='save'||c.op==='sync').length,0)
 await aria(t,'编辑 Alpha').props.onClick();t=f.render();assert.doesNotMatch(text(t),/连接未通过/)
})
test('a successful HTTP response with no answer is reported from the row and editor',async()=>{
 const reply={passed:false,http_status:200,error_category:'empty-answer',message:'接口已响应，但未返回可显示的回答。'}
 const f=fixture(op=>({ok:true,value:op==='test-model'?reply:view()}))
 f.render();await settle();let tree=f.render()
 await aria(tree,'测试 Alpha').props.onClick()
 for(const surface of ['row','editor']){
  tree=f.render()
  if(surface==='editor'){
   await aria(tree,'编辑 Alpha').props.onClick();tree=f.render()
   await buttons(tree,'测试连接')[0].props.onClick();tree=f.render()
  }
  assert.match(text(tree),/未返回可显示的回答。 · HTTP 200/)
  assert.doesNotMatch(text(tree),/连接通过|连接未通过/)
 }
})
test('new model capacity warns when the native compaction policy needs restart',async()=>{
 const f=fixture(()=>({ok:true,value:{...view(),compaction_restart_required:true}}));f.render();await settle();assert.match(text(f.render()),/重启 Pilot.*上下文压缩预算/)
})
test('fresh setup exposes an empty provider and only permits adding a model after saving it',async()=>{
 const initial=model({display_name:'待配置模型',model_id:'pilot-unconfigured',base_url:'http://127.0.0.1:1/v1',setup_required:true,auth_required:false,key_configured:false})
 const empty=group({display_name:'待配置模型',base_url:initial.base_url,auth_required:false,key_configured:false})
 const f=fixture(()=>({ok:true,value:view(initial,empty)}));f.render();await settle();const t=f.render()
 assert.equal(field(t,'Base URL').props.value,'');assert.equal(field(t,'API Key').props.value,'')
 assert.match(text(t),/保存供应商连接并添加模型后，再同步配置/)
 assert.equal(buttons(t,'+ 添加模型')[0].props.disabled,true);assert.equal(buttons(t,'同步配置')[0].props.disabled,true)
 const en=fixture(()=>({ok:true,value:view(initial,empty)}),'pilot-model',undefined,{getSnapshot:()=>({active:'en'}),subscribe:()=>()=>{}})
 en.render();await settle();assert.match(text(en.render()),/Model setup required/);assert.doesNotMatch(text(en.render()),/待配置模型/)
})
test('a late refresh cannot overwrite a newer provider save',async()=>{
 let reads=0,resolveRefresh,current=view()
 const f=fixture((op,p)=>{
  if(op==='view'&&++reads===2)return new Promise(resolve=>{resolveRefresh=()=>resolve({ok:true,value:view()})})
  if(op==='save'&&p.section==='provider'){const g={...group(),base_url:p.provider.base_url};const m={...model(),base_url:g.base_url};current={...view(m,g),revision:1,pending:true};return {ok:true,value:current}}
  return {ok:true,value:current}
 })
 f.render();await settle();let t=f.render();const refresh=buttons(t,'刷新')[0].props.onClick()
 field(t,'Base URL').props.onChange({target:{value:'https://new.example/v1'}});t=f.render();await buttons(t,'保存连接')[0].props.onClick()
 resolveRefresh();await refresh;t=f.render();assert.equal(field(t,'Base URL').props.value,'https://new.example/v1')
})
test('workspace and resources stay separate from model configuration',async()=>{
 const f=fixture(()=>({ok:true,value:view()}),'pilot-workspace');assert.deepEqual([...f.slots.keys()],['pilot-workspace','pilot-model','pilot-resources']);f.render();await settle();let t=f.render()
 assert.equal(field(t,'当前生效的完整路径').props.value,'/srv/workspaces');assert.doesNotMatch(text(t),/API 格式|模型列表|主控本机资源目录/)
 const r=fixture(()=>({ok:true,value:view()}),'pilot-resources');r.render();await settle();t=r.render();assert.match(text(t),/主控本机资源目录/);assert.doesNotMatch(text(t),/模型列表|工作区主目录/)
})
test('a draft returning to the default resource path must be saved before applying',async()=>{
 const saved=view()
 saved.pending=true
 const f=fixture(()=>({ok:true,value:saved}),'pilot-resources')
 f.render();await settle()
 let page=f.render()
 assert.equal(buttons(page,'同步配置')[0].props.disabled,false)
 field(page,'设置新的资源主目录').props.onChange({target:{value:saved.host_project+'/resources'}})
 page=f.render()
 assert.equal(buttons(page,'同步配置')[0].props.disabled,true)
 await buttons(page,'保存路径')[0].props.onClick()
 assert.equal(f.calls.at(-1).payload.resource_root,saved.host_project+'/resources')
})
test('language changes update navigation and model settings without changing provider data',async()=>{
 let active='zh';const locale={getSnapshot:()=>({active}),subscribe:()=>()=>{}}
 const f=fixture(()=>({ok:true,value:view(model(),group({display_name:'模型设置'}))}),'pilot-model',undefined,locale)
 f.render();await settle();let t=f.render()
 assert.equal(f.specs.get('pilot-model').label(),'模型设置')
 assert.match(text(t),/模型列表/)
 active='en';t=f.render()
 assert.equal(f.specs.get('pilot-model').label(),'Model settings')
 assert.match(text(t),/Models/)
 assert.equal(field(t,'API format').props.value,'openai-completions')
 assert.match(text(t),/模型设置/) // User-defined provider name remains verbatim.
 active='ja';t=f.render()
 assert.equal(f.specs.get('pilot-model').label(),'Model settings')
 assert.match(text(t),/Models/)
 active='zh';t=f.render()
 assert.equal(f.specs.get('pilot-model').label(),'模型设置')
 assert.match(text(t),/模型列表/)
})
test('conversation picker groups models and selects only the current session route and effort',async()=>{
 const second=model({config_id:'b'.repeat(32),display_name:'Vision',model_id:'vision',vision:true,provider:'pilot_model_'+ 'b'.repeat(32)})
 const settings=view();settings.applied.models.push(second);settings.applied.providers=[group({model_ids:['apps',second.config_id]})]
 const snapshot={current:{provider:'apps',model:'alpha'},groups:[{id:'apps',models:[{id:'alpha'}]},{id:second.provider,models:[{id:'vision',reasoning:{defaultEffort:'low',efforts:[{id:'low',name:'低'},{id:'high',name:'高'}]}}]}],pending:null,status:'ready'}
 const selections=[],native={store:{subscribe:()=>()=>{},getSnapshot:()=>snapshot},load:async()=>snapshot,select:async selection=>{selections.push(selection);snapshot.current=selection;return {ok:true}}}
 const f=fixture(()=>({ok:true,value:settings}),'pilot-conversation-model',native);let t=f.render(),trigger=aria(t,'选择模型');trigger.props.ref.current={contains:()=>false,getBoundingClientRect:()=>({right:500,top:600})}
 await trigger.props.onClick();t=f.render();assert.match(text(t),/Example/);assert.match(text(t),/Vision/)
 await aria(t,'选择 Vision').props.onClick();t=f.render();assert.equal(selections[0].provider,second.provider);assert.equal(selections[0].model,'vision')
 aria(t,'思考强度').props.onChange({target:{value:'1'}});await settle();assert.equal(selections.at(-1).reasoningEffort,'high');assert.match(text(f.render()),/思考强度 高/);assert.equal(f.calls.filter(c=>c.op==='save').length,0)
})

test('an editor validation error stays inside the dialog and updates when the language changes',async()=>{
 let active='en'
 const locale={getSnapshot:()=>({active}),subscribe:()=>()=>{}}
 const f=fixture(op=>op==='save'?{ok:false,error:{message:'请填写有效的模型ID'}}:{ok:true,value:view()},'pilot-model',undefined,locale)
 f.render();await settle()
 let t=f.render();await aria(t,'Edit Alpha').props.onClick();t=f.render()
 await buttons(t,'Save model')[0].props.onClick()
 const dialog=()=>nodes(f.render()).find(n=>n.props.role==='dialog')
 assert.match(text(dialog()),/Enter a valid model ID/)
 active='zh';assert.match(text(dialog()),/请填写有效的模型ID/)
})

test('a failed catalog read disables cached choices; a retry wins over late initial settings',async()=>{
 const snapshot={current:{provider:'apps',model:'alpha'},groups:[{id:'apps',models:[{id:'alpha'}]}],pending:null,status:'ready'}
 const selected=[],native={store:{subscribe:()=>()=>{},getSnapshot:()=>snapshot},load:async()=>snapshot,select:s=>{selected.push(s);return {ok:true}}}
 let reads=0,late
 const f=fixture(()=>{reads++;if(reads===1)return new Promise(resolve=>{late=resolve})
  if(reads===2)throw new Error('offline')
  return {ok:true,value:view()}
 },'pilot-conversation-model',native)
 let t=f.render();await aria(t,'选择模型').props.onClick();t=f.render()
 assert.equal(aria(t,'选择 Alpha'),undefined)
 assert.match(text(t),/模型列表读取失败/)
 await buttons(t,'重新读取')[0].props.onClick()
 late({ok:true,value:view(model({display_name:'Old'}))});await settle();t=f.render()
 assert.equal(aria(t,'选择 Old'),undefined)
 await aria(t,'选择 Alpha').props.onClick()
 assert.equal(selected.length,1)
})
