import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'

const nodes=t=>Array.isArray(t)?t.flatMap(nodes):!t||typeof t!=='object'?[]:[t,...t.children.flatMap(nodes)]
const text=t=>Array.isArray(t)?t.map(text).join(' '):typeof t==='string'?t:t&&typeof t==='object'?t.children.map(text).join(' '):''
const settle=async()=>{for(let i=0;i<30;i++)await Promise.resolve()}

test('software form registers the native RMSNorm candidate without starting a job',async()=>{
 const values=[],effects=[],calls=[];let cursor=0,plugin,Form
 const React={createElement:(type,props,...children)=>({type,props:props??{},children}),
  useState:initial=>{const i=cursor++;if(!(i in values))values[i]=initial;return [values[i],v=>{values[i]=typeof v==='function'?v(values[i]):v}]},
  useRef:initial=>{const i=cursor++;return values[i]??={current:initial}},
  useEffect:(fn,deps)=>{const i=cursor++;if(!values[i]||deps.some((v,j)=>v!==values[i][j])){values[i]=deps;effects.push(fn)}},
  useSyncExternalStore:(_s,read)=>read()}
 const code=readFileSync(new URL('../harness/runtime/plugins/infra-domain/client.js',import.meta.url),'utf8')
  .replace('function BuildWorkbench(','window.capture(SoftwareRecipeForm);function BuildWorkbench(')
 vm.runInNewContext(code,{window:{__ModuleLoader__:{load:p=>{plugin=p}},capture:value=>{Form=value}},
  document:{addEventListener(){},removeEventListener(){},createElement:()=>({remove(){},click(){}}),head:{append(){}}},crypto:globalThis.crypto,
  setInterval:()=>1,clearInterval(){},setTimeout:fn=>fn(),atob:globalThis.atob,Uint8Array,Date,Blob,URL})
 plugin.factory(()=>React).apply({effect:fn=>fn(),slots:{inject:(_s,fn)=>fn(),register(){}},sidebarRightTabs:{register(){}},
  uiConversation:{events:{register(){}}},connection:{rpc:{call:async(_p,op,payload)=>{
   calls.push({op,payload})
   const value=op==='resource-catalog'?{servers:[{id:'node',label:'Node'}]}:
    op==='asset-catalog'?{assets:[]}:op==='asset-docker-inventory'?{images:[{Id:'sha256:'+'a'.repeat(64),RepoTags:['fixed']}]}:{}
   return {ok:true,value}
  }}}})
 const render=()=>{cursor=0;const tree=Form({onSaved:async()=>{}});for(const fn of effects.splice(0))fn();return tree}
 for(let i=0;i<4;i++){render();await settle()}
 let tree=render()
 assert.ok(nodes(tree).some(n=>n.type==='option'&&n.props.value==='rmsnorm_torch'))
 assert.ok(nodes(tree).some(n=>n.type==='option'&&n.props.value==='rmsnorm_musa'))
 for(const [label,value] of [['配方ID','rms-test'],['配方名称','RMS test'],['独立验证模板','rmsnorm_torch']]){
  const field=nodes(tree).find(n=>n.type==='label'&&text(n).startsWith(label))
  nodes(field).find(n=>n.type==='input'||n.type==='select').props.onChange({target:{value}})
 }
 tree=render();nodes(tree).find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()
 assert.equal(calls.find(c=>c.op==='workbench-save-profile').payload.recipe.template,'rmsnorm_torch')
 const select=nodes(render()).find(n=>n.type==='label'&&text(n).startsWith('独立验证模板'))
 nodes(select).find(n=>n.type==='select').props.onChange({target:{value:'rmsnorm_musa'}})
 nodes(render()).find(n=>n.type==='form').props.onSubmit({preventDefault(){}});await settle()
 assert.equal(calls.filter(c=>c.op==='workbench-save-profile').at(-1).payload.recipe.template,'rmsnorm_musa')
 assert.ok(!calls.some(c=>c.op==='workbench-run'||c.op==='workbench-prepare'))
})
