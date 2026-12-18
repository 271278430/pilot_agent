window.__ModuleLoader__.load({id:'@pilot/host-settings',factory:require=>{
    // Only explicitly marked product copy is translated; values from users and services stay untouched.
    let locale
    const T = text => locale && !/^zh(?:-|$)/i.test(locale.getSnapshot().active) ? (window.__pilotEnglish?.[text] ?? text) : text
    const useLocale = () => { if (locale) React.useSyncExternalStore(listener => locale.subscribe(listener), () => locale.getSnapshot().active, () => 'zh') }

 const React=require('react'),ReactDOM=require('react-dom'),h=React.createElement,inject = ['slots','connection', 'locale']
 const emptyUrl='http://127.0.0.1:1/v1'
 const modelDraft=m=>({config_id:m.config_id??'apps',display_name:m.setup_required?'':m.display_name??m.model_id,model_id:m.setup_required?'':m.model_id,base_url:m.setup_required?'':m.base_url,context_window:m.context_window??32768,max_output_tokens:m.max_output_tokens??4096,auth_required:m.auth_required,enabled:m.enabled??true,vision:m.vision??false,reasoning:m.reasoning??'auto',api_key:'',confirm_saved_key:false})
 const providerDraft=p=>({id:p.id??'',display_name:p.base_url===emptyUrl?'':p.display_name,base_url:p.base_url===emptyUrl?'':p.base_url,protocol:p.protocol??'openai-completions',enabled:p.enabled??true,auth_required:p.base_url===emptyUrl?true:p.auth_required,api_key:'',confirm_saved_key:false})
 const groupsOf=s=>s.providers??(s.models??[s.model]).map(m=>({id:m.config_id??'apps',display_name:m.display_name??m.model_id,base_url:m.base_url,protocol:'openai-completions',enabled:true,auth_required:m.auth_required,key_configured:m.key_configured,model_ids:[m.config_id??'apps']}))
 const differs=(current,baseline)=>current&&(!baseline||Object.keys(baseline).some(k=>k==='api_key'?!!current.api_key:k==='confirm_saved_key'?false:current[k]!==baseline[k]))
 const capacity=n=>n>=1000000?Math.round(n/100000)/10+'M':n>=1000?Math.round(n/1000)+'K':String(n)
 const providerName=p=>p.base_url===emptyUrl?T('待配置模型'):p.display_name
 const effortLabel=(level,fallback)=>({off:T('关闭'),minimal:T('最低'),low:T('低'),medium:T('中'),high:T('高'),xhigh:T('最高'),max:T('最高'),ultra:T('最高')})[level]??fallback??level??T('默认')
 function probeResult(probe){
  const prefix=probe.error_category==='empty-answer'?'':probe.passed?T('连接通过：'):T('连接未通过：')
  const status=probe.http_status?' · HTTP '+probe.http_status:''
  const code=probe.provider_code?T(' · 平台码 ')+probe.provider_code:''
  return h('p',{role:probe.passed?'status':'alert',className:probe.passed?'pilot-model-note':'pilot-model-error'},prefix+T(probe.message)+status+code)
 }
 function apply(ctx){locale = ctx.locale;
  const rpc=async(op,payload={})=>{const r=await ctx.connection.rpc.call('/pilot-host-settings-api',op,payload);if(!r.ok)throw new Error(r.error.message);return r.value}
  function ModelPage(){useLocale();
   const [data,setData]=React.useState(null),[provider,setProvider]=React.useState(null),[model,setModel]=React.useState(null),[editing,setEditing]=React.useState(false),[editingName,setEditingName]=React.useState(false),[keyVisible,setKeyVisible]=React.useState(false),[menu,setMenu]=React.useState(false),[busy,setBusy]=React.useState(false),[error,setError]=React.useState(''),[note,setNote]=React.useState(''),[probe,setProbe]=React.useState(null),[discovered,setDiscovered]=React.useState([])
   const alive=React.useRef(true),flight=React.useRef(false),epoch=React.useRef(0),dialog=React.useRef(null)
   function closeEditor(){if(!flight.current){setEditing(false);setModel(null);setProbe(null);setError('')}}
   React.useEffect(()=>{
    if(!editing||!dialog.current)return
    const previous=document.activeElement,element=dialog.current
    const controls=()=>Array.from(element.querySelectorAll('button:not(:disabled),input:not(:disabled),select:not(:disabled)'))
    element.querySelector('input:not(:disabled)')?.focus()
    function keydown(event){
     if(event.key==='Escape'){event.preventDefault();event.stopPropagation();closeEditor();return}
     if(event.key!=='Tab')return
     const items=controls(),first=items[0],last=items.at(-1)
     if(!first){event.preventDefault();element.focus();return}
     if(event.shiftKey&&document.activeElement===first){event.preventDefault();last.focus()}
     else if(!event.shiftKey&&document.activeElement===last){event.preventDefault();first.focus()}
    }
    element.addEventListener('keydown',keydown)
    return()=>{element.removeEventListener('keydown',keydown);if(previous?.isConnected)previous.focus()}
   },[editing])
   function resetEditor(value){const groups=groupsOf(value.desired),selected=groups.find(p=>p.model_ids.includes(value.desired.default_model_id??'apps'))??groups[0];setProvider(selected?providerDraft(selected):null);setKeyVisible(false);setModel(null);setEditing(false);setEditingName(false);setMenu(false);setProbe(null);setDiscovered([])}
   async function refresh(reset=false){const ticket=++epoch.current;try{const value=await rpc('view');if(alive.current&&ticket===epoch.current){setData(value);if(reset||!provider)resetEditor(value);setError('');if(reset)setNote('已重新读取配置')}}catch(e){if(alive.current&&ticket===epoch.current)setError(e.message)}}
   React.useEffect(()=>{alive.current=true;refresh();return()=>{alive.current=false;epoch.current++}},[])
   async function act(op,payload={},section){if(flight.current)return;flight.current=true;epoch.current++;setBusy(true);setError('');setNote('');try{
    const result=await rpc(op,{...payload,expected_revision:data.revision});if(!alive.current)return
    if(op==='test-model'){setProbe(result);return}
    if(op==='discover-models'){setDiscovered(result.models??[]);if(result.passed)setNote(result.message);else setError(result.message);return}
    setData(result);setNote(op==='sync'?'配置已同步':'已保存，点击“同步配置”后应用')
    if(section==='provider'){
     const saved=groupsOf(result.desired).find(p=>p.id===provider.id)??groupsOf(result.desired).at(-1)
     setProvider(providerDraft(saved));setKeyVisible(false);setEditingName(false);setMenu(false);setProbe(null);setDiscovered([])
     if(editing&&model)setModel({...model,base_url:saved.base_url,auth_required:saved.auth_required})
    }else if(section==='model'){setEditing(false);setModel(null);setProbe(null)}
    else if(section==='remove-provider')resetEditor(result)
    else if(section==='row-model')setProbe(null)
   }catch(e){if(alive.current)setError(e.message)}finally{flight.current=false;if(alive.current)setBusy(false)}}
   const button=(label,fn,disabled=false,className='')=>h('button',{type:'button',onClick:fn,disabled:busy||disabled,className},label)
   if(!data)return h('section',{className:'pilot-model-page'},h('h2',null,T('模型设置')),error?h('p',{role:'alert'},T(error)):h('p',null,T('正在读取设置…')),button(T('重新读取'),refresh))
   const models=data.desired.models??[data.desired.model],groups=groupsOf(data.desired),savedProvider=groups.find(p=>p.id===provider?.id),savedModel=models.find(m=>m.config_id===model?.config_id)
   const defaultId=data.desired.default_model_id??'apps',defaultModel=models.find(m=>(m.config_id??'apps')===defaultId),defaultProvider=groups.find(p=>p.model_ids.includes(defaultId))
   const placeholder=models.find(m=>m.setup_required&&savedProvider?.model_ids.includes(m.config_id??'apps'))
   const changedProvider=!!differs(provider,savedProvider&&providerDraft(savedProvider)),changedModel=editing&&!!differs(model,savedModel&&modelDraft(savedModel))
   const ready=!!savedProvider&&savedProvider.base_url!==emptyUrl&&(!savedProvider.auth_required||savedProvider.key_configured)
   const canSync=!changedProvider&&!changedModel&&data.pending&&defaultModel&&!defaultModel.setup_required&&defaultProvider?.enabled!==false&&(!defaultProvider?.auth_required||defaultProvider.key_configured)
   function selectProvider(group){setProvider(providerDraft(group));setKeyVisible(false);setModel(null);setEditing(false);setEditingName(false);setMenu(false);setProbe(null);setDiscovered([]);setError('')}
   function addProvider(){
    if(defaultModel?.setup_required&&groups.length===1){selectProvider(groups[0]);setEditingName(true);return}
    setProvider({id:'',display_name:'',base_url:'',protocol:'openai-completions',enabled:true,auth_required:true,api_key:'',confirm_saved_key:false});setKeyVisible(false);setModel(null);setEditing(false);setEditingName(true);setMenu(false);setProbe(null);setDiscovered([])
   }
   function openModel(id=''){setModel({...modelDraft(placeholder??data.desired.model),config_id:placeholder?.config_id??'',display_name:id,model_id:id,base_url:provider.base_url,context_window:32768,max_output_tokens:4096,auth_required:provider.auth_required,enabled:true,vision:false,reasoning:'auto'});setEditing(true);setProbe(null)}
   function editModel(m){setModel(modelDraft(m));setEditing(true);setProbe(null)}
   const providerField=(label,name,type='text')=>h('label',null,h('span',null,label),h('input',{type,value:provider[name],disabled:busy,autoComplete:'off',spellCheck:false,onChange:e=>{setProvider({...provider,[name]:e.target.value,confirm_saved_key:false});setProbe(null);setDiscovered([])}}))
   const modelField=(label,name,type='text')=>h('label',null,h('span',null,label),h('input',{type,value:model[name],disabled:busy,autoComplete:'off',spellCheck:false,onChange:e=>{setModel({...model,[name]:type==='number'?Number(e.target.value):e.target.value});setProbe(null)}}))
   const modelPayload=m=>({provider_id:provider.id,model:{...m,...!m.config_id?{config_id:undefined}:{}},add_new:!m.config_id})
   const providerPayload=p=>({section:'provider',provider:{...p,...!p.id?{id:undefined}:{}},add_new:!savedProvider})
   const groupModels=(savedProvider?.model_ids??[]).map(id=>models.find(m=>(m.config_id??'apps')===id)).filter(m=>m&&!m.setup_required)
   return h('section',{className:'pilot-model-page','data-pilot-host-settings':'model'},
    h('header',{className:'pilot-model-heading'},h('div',null,h('h2',null,T('模型设置')),h('p',null,T('管理模型供应商，配置后可在对话时选择使用。'))),
     h('div',{className:'pilot-model-heading-actions'},button(T('刷新'),()=>refresh(true),busy,'pilot-icon-button'),button(T('+ 添加供应商'),addProvider,changedProvider||changedModel||groups.length>=16,'pilot-primary'))),
    error&&!editing&&h('p',{role:'alert',className:'pilot-model-error'},T(error)),note&&h('p',{role:'status',className:'pilot-model-note'},T(note)),data.live_error&&h('p',{role:'alert',className:'pilot-model-error'},T(data.live_error)),
    data.live_model&&!data.live_model.setup_required&&h('p',{className:'pilot-model-hint'},T('当前生效的默认模型'),' · ',data.live_model.model_id),
    data.compaction_restart_required&&h('p',{role:'status',className:'pilot-model-note'},T('新增模型或调整容量后，请在任务空闲时重启 Pilot，更新上下文压缩预算。')),
    h('div',{className:'pilot-model-workbench'},
     h('nav',{'aria-label':T('供应商列表'),className:'pilot-model-nav'},h('p',null,T('自定义供应商')),
      ...groups.map(p=>h('button',{type:'button',key:p.id,'aria-pressed':p.id===provider?.id,disabled:busy||changedProvider||changedModel,onClick:()=>selectProvider(p)},h('span',{className:'pilot-provider-icon','aria-hidden':true},'◈'),h('span',{className:'pilot-provider-name'},providerName(p)),h('span',{className:'pilot-provider-dot '+(p.enabled===false?'is-off':p.base_url===emptyUrl||p.auth_required&&!p.key_configured?'is-pending':'is-ready'),'aria-label':p.enabled===false?T('已停用'):p.base_url===emptyUrl||p.auth_required&&!p.key_configured?T('待配置'):T('已配置')})))),
     provider&&h('div',{className:'pilot-model-provider'},
      h('div',{className:'pilot-provider-head'},h('div',{className:'pilot-provider-title'},h('span',{className:'pilot-provider-icon','aria-hidden':true},'◈'),h('strong',null,provider.display_name||T('新供应商'))),
       h('div',{className:'pilot-provider-controls'},h('label',{className:'pilot-switch','aria-label':T('启用供应商')},h('input',{type:'checkbox',role:'switch',checked:provider.enabled,disabled:busy||!savedProvider||changedProvider||changedModel||savedProvider.model_ids.includes(defaultId),onChange:e=>act('save',providerPayload({...provider,enabled:e.target.checked}),'provider')}),h('span',null)),
        h('button',{type:'button',className:'pilot-more','aria-label':T('供应商操作'),'aria-expanded':menu,disabled:busy||!savedProvider||changedProvider||changedModel,onClick:()=>setMenu(!menu)},'⋯'))),
      menu&&h('div',{className:'pilot-provider-menu'},button(T('重命名供应商'),()=>{setEditingName(true);setMenu(false)}),button(T('删除供应商'),()=>act('save',{section:'remove-provider',provider_id:provider.id},'remove-provider'),!savedProvider||savedProvider.model_ids.includes(defaultId))),
      (editingName||!provider.display_name)&&providerField(T('供应商名称'),'display_name'),providerField('Base URL','base_url'),
      h('label',null,h('span',null,T('API 格式')),h('select',{value:provider.protocol,disabled:busy,onChange:e=>{setProvider({...provider,protocol:e.target.value,confirm_saved_key:false});setProbe(null);setDiscovered([])}},h('option',{value:'openai-completions'},'OpenAI Chat Completions (/chat/completions)'),h('option',{value:'anthropic-messages'},'Anthropic Messages (/v1/messages)'))),
      h('label',null,h('span',null,'API Key'),h('div',{className:'pilot-key-row'},h('input',{type:keyVisible?'text':'password',value:provider.api_key,disabled:busy||!provider.auth_required,autoComplete:'off',placeholder:savedProvider?.key_configured?T('已保存，留空保留'):T('输入 API Key'),onChange:e=>{setProvider({...provider,api_key:e.target.value});setProbe(null)}}),button(keyVisible?T('隐藏'):T('显示'),()=>setKeyVisible(!keyVisible),!provider.auth_required))),
      h('label',{className:'pilot-check'},h('input',{type:'checkbox',checked:provider.auth_required,disabled:busy,onChange:e=>setProvider({...provider,auth_required:e.target.checked,confirm_saved_key:false})}),T('需要 API Key')),
      provider.auth_required&&!provider.api_key&&savedProvider?.key_configured&&provider.base_url!==savedProvider.base_url&&h('label',{className:'pilot-check'},h('input',{type:'checkbox',checked:provider.confirm_saved_key,disabled:busy,onChange:e=>setProvider({...provider,confirm_saved_key:e.target.checked})}),T('确认使用已保存 Key 访问新地址')),
      h('div',{className:'pilot-provider-actions'},button(T('保存连接'),()=>act('save',providerPayload(provider),'provider'),false,'pilot-primary'),button(T('读取模型列表'),()=>act('discover-models',{provider_id:provider.id}),!ready||changedProvider||changedModel),button(T('同步配置'),()=>act('sync'),!canSync)),
      h('p',{className:'pilot-model-hint'},defaultModel?.setup_required?T('保存供应商连接并添加模型后，再同步配置。'):data.pending?T('有已保存配置等待同步；同步需要会话和任务空闲。'):T('设置已同步，新会话使用默认模型。')),
      discovered.length>0&&h('div',{className:'pilot-discovered'},h('span',null,T('发现的模型：')),...discovered.map(row=>button(row.id,()=>openModel(row.id),changedProvider||changedModel||models.length>=16&&!placeholder))),
      h('div',{className:'pilot-model-list-heading'},h('span',null,T('模型列表')),button(T('+ 添加模型'),()=>openModel(),!ready||changedProvider||changedModel||models.length>=16&&!placeholder)),
      h('div',{className:'pilot-model-list'},groupModels.length?groupModels.map(m=>h('div',{className:'pilot-model-row',key:m.config_id},
       h('div',{className:'pilot-model-row-name'},h('strong',null,m.display_name??m.model_id),h('span',{className:'pilot-model-badge'},capacity(m.context_window)),m.vision&&h('span',{className:'pilot-model-badge'},T('视觉')),m.config_id===defaultId&&h('span',{className:'pilot-model-badge'},T('默认'))),
       h('div',{className:'pilot-model-row-actions'},h('button',{type:'button','aria-label':T('测试 ')+m.display_name,disabled:busy||!ready||changedProvider||changedModel,onClick:()=>act('test-model',modelPayload(modelDraft(m)))},'↗'),h('button',{type:'button','aria-label':T('编辑 ')+m.display_name,disabled:busy||changedProvider||changedModel,onClick:()=>editModel(m)},'✎'),h('label',{className:'pilot-switch','aria-label':T('启用 ')+m.display_name},h('input',{type:'checkbox',role:'switch',checked:m.enabled,disabled:busy||changedProvider||changedModel||m.config_id===defaultId,onChange:e=>act('save',{section:'model',...modelPayload({...modelDraft(m),enabled:e.target.checked})},'row-model')}),h('span',null))))):h('p',{className:'pilot-empty-models'},T('尚未添加模型。保存连接后可添加或读取模型列表。'))),
      probe&&!editing&&probeResult(probe),
      editing&&model&&h('div',{className:'pilot-dialog-backdrop'},h('section',{ref:dialog,tabIndex:-1,className:'pilot-model-dialog',role:'dialog','aria-modal':'true','aria-label':savedModel?.setup_required||!savedModel?T('添加模型'):T('编辑模型')},
       h('div',{className:'pilot-dialog-head'},h('h3',null,savedModel?.setup_required||!savedModel?T('添加模型'):T('编辑模型')),button(T('关闭'),closeEditor)),
       modelField(T('显示名称'),'display_name'),modelField(T('模型 ID'),'model_id'),
       h('div',{className:'pilot-model-grid'},modelField(T('上下文窗口（token）'),'context_window','number'),modelField(T('最大输出（token）'),'max_output_tokens','number')),
       h('label',null,h('span',null,T('推理方式')),h('select',{value:model.reasoning,disabled:busy,onChange:e=>{setModel({...model,reasoning:e.target.value});setProbe(null)}},h('option',{value:'auto'},T('自动')),h('option',{value:'off'},T('普通模型')),h('option',{value:'low'},T('推理模型')))),
       h('label',{className:'pilot-check'},h('input',{type:'checkbox',checked:model.vision,disabled:busy,onChange:e=>setModel({...model,vision:e.target.checked})}),T('支持图片输入')),
       h('label',{className:'pilot-check'},h('input',{type:'checkbox',checked:model.enabled,disabled:busy||model.config_id===defaultId,onChange:e=>setModel({...model,enabled:e.target.checked})}),T('启用模型')),
       h('p',{className:'pilot-model-hint'},T('模型 ID 原样发送给服务商；图片和容量请按模型文档确认。')),
       error&&h('p',{role:'alert',className:'pilot-model-error'},T(error)),
       probe&&probeResult(probe),
       h('div',{className:'pilot-dialog-actions'},button(T('测试连接'),()=>act('test-model',modelPayload(model)),!ready||changedProvider),button(T('测试图片'),()=>act('test-model',{...modelPayload(model),test_image:true}),!ready||changedProvider||!model.vision),button(T('保存模型'),()=>act('save',{section:'model',...modelPayload(model)},'model'),!ready||changedProvider,'pilot-primary'),
        button(T('设为默认'),()=>act('save',{section:'default-model',config_id:model.config_id}),changedModel||!savedModel||!model.enabled||model.config_id===defaultId),button(T('删除模型'),()=>act('save',{section:'remove-model',config_id:model.config_id},'model'),changedModel||!savedModel||model.config_id===defaultId)))))))
  }
  function DirectoryPage({page}){useLocale();
   const [data,setData]=React.useState(null),[draft,setDraft]=React.useState(null),[busy,setBusy]=React.useState(false),[error,setError]=React.useState(''),[note,setNote]=React.useState('')
   const alive=React.useRef(true),flight=React.useRef(false),epoch=React.useRef(0),resources=page==='resources',title=resources?T('资源目录'):T('工作区')
   const key=resources?'resource_root':'workspace_root'
   const configuredPath=(value,section)=>value[section][key]??(resources?value.host_project+'/resources':'')
   function reset(value){setDraft({[key]:configuredPath(value,'desired'),create_missing:false})}
   async function refresh(){const ticket=++epoch.current;try{const value=await rpc('view');if(alive.current&&ticket===epoch.current){setData(value);reset(value);setError('')}}catch(e){if(alive.current&&ticket===epoch.current)setError(e.message)}}
   React.useEffect(()=>{alive.current=true;refresh();return()=>{alive.current=false;epoch.current++}},[])
   async function act(op,payload={}){if(flight.current)return;flight.current=true;epoch.current++;setBusy(true);setError('');setNote('');try{const value=await rpc(op,{...payload,expected_revision:data.revision});if(!alive.current)return;if(op.startsWith('check-'))setNote(value.exists?'目录存在，可读写':'父目录可访问；保存时将创建此目录');else{setData(value);reset(value);setNote(op==='sync'?'配置已同步':'已保存，点击“同步配置”后应用')}}catch(e){if(alive.current)setError(e.message)}finally{flight.current=false;if(alive.current)setBusy(false)}}
   const button=(label,fn,disabled=false,primary=false)=>h('button',{type:'button',onClick:fn,disabled:busy||disabled,className:primary?'pilot-primary':''},label)
   if(!data)return h('section',{className:'pilot-directory-page'},h('h2',null,title),error?h('p',{role:'alert'},T(error)):h('p',null,T('正在读取设置…')),button(T('重新读取'),refresh))
   const current=configuredPath(data,'applied'),changed=draft?.[key]!==configuredPath(data,'desired')
   const def=data.desired.model,groups=groupsOf(data.desired),defaultGroup=groups.find(g=>g.model_ids.includes(data.desired.default_model_id??'apps')),ready=!!def&&!def.setup_required&&defaultGroup?.enabled!==false&&(!defaultGroup?.auth_required||defaultGroup.key_configured)
   return h('section',{className:'pilot-directory-page','data-pilot-host-settings':page},h('h2',null,title),error&&h('p',{role:'alert'},T(error)),note&&h('p',{role:'status'},T(note)),h('p',{className:'pilot-model-hint'},T('配置版本 ')+data.revision+' · '+(data.pending?T('有待同步配置'):T('已同步'))),button(T('重新读取配置'),refresh),
    h('section',{className:'pilot-directory-card'},h('h3',null,resources?T('主控本机资源目录'):T('工作区主目录')),h('p',null,resources?T('服务器上的权重和运行目录在“服务器与权限”中单独配置。'):T('已有工作区和会话保持原位置。')),
     h('label',null,h('span',null,resources?T('当前生效的资源主目录'):T('当前生效的完整路径')),h('textarea',{value:current,readOnly:true,rows:2})),
     h('label',null,h('span',null,resources?T('设置新的资源主目录'):T('设置新的主目录')),h('input',{value:draft?.[key]??'',disabled:busy,onChange:e=>setDraft({...draft,[key]:e.target.value})})),
     h('label',{className:'pilot-check'},h('input',{type:'checkbox',checked:draft?.create_missing??false,disabled:busy,onChange:e=>setDraft({...draft,create_missing:e.target.checked})}),T('目录不存在时创建（父目录须已存在）')),
     h('div',{className:'pilot-provider-actions'},button(T('检查目录'),()=>act(resources?'check-resource-directory':'check-directory',draft)),button(T('保存路径'),()=>act('save',{section:page,...draft}),false,true),button(T('同步配置'),()=>act('sync'),changed||!data.pending||!ready)),
     h('p',{className:'pilot-model-hint'},resources?T('已有资产与节点执行器不迁移。'):T('只改变新建与浏览目录的默认位置。'))))
  }
  function ConversationModelPicker({directory,load,select,available,locked}){useLocale();
   const state=React.useSyncExternalStore(fn=>directory.subscribe(fn),()=>directory.getSnapshot()),[open,setOpen]=React.useState(false),[view,setView]=React.useState(null),[groupId,setGroupId]=React.useState(''),[providersOpen,setProvidersOpen]=React.useState(false),[error,setError]=React.useState(''),[position,setPosition]=React.useState({}),anchor=React.useRef(null),panel=React.useRef(null)
   const epoch=React.useRef(0),[catalogStatus,setCatalogStatus]=React.useState('idle')
   const models=view?.applied.models??[],groups=view?groupsOf(view.applied).filter(g=>g.enabled!==false):[],current=models.find(m=>m.provider===state.current?.provider&&m.model_id===state.current?.model)
   const currentGroup=groups.find(g=>g.model_ids.includes(current?.config_id)),selectedGroup=groups.find(g=>g.id===groupId)??currentGroup??groups[0]
   const nativeModel=state.groups.flatMap(g=>g.models.map(m=>({group:g.id,...m}))).find(m=>m.group===state.current?.provider&&m.id===state.current?.model)
   const levels=nativeModel?.reasoning?.efforts??[],effective=state.current?.reasoningEffort??nativeModel?.reasoning?.defaultEffort
   React.useEffect(()=>{
    const ticket=++epoch.current
    setOpen(false);setView(null)
    if(available)rpc('view').then(value=>{if(epoch.current===ticket)setView(value)}).catch(()=>{})
    return()=>{epoch.current++}
   },[directory,available])
   function dismiss(focus){epoch.current++;setOpen(false);if(focus)anchor.current?.focus?.()}
   React.useEffect(()=>{
    if(!open)return
    panel.current?.focus()
    const close=e=>{if(!anchor.current?.contains(e.target)&&!panel.current?.contains(e.target))dismiss(false)}
    const key=e=>{if(e.key==='Escape'){e.preventDefault();dismiss(true)}}
    document.addEventListener('mousedown',close);document.addEventListener('keydown',key)
    return()=>{document.removeEventListener('mousedown',close);document.removeEventListener('keydown',key)}
   },[open])
   async function show(){
    if(locked||!available)return
    const ticket=++epoch.current,rect=anchor.current?.getBoundingClientRect()
    if(rect){
     const above=rect.top-20,below=window.innerHeight-(rect.bottom??rect.top)-20,onTop=above>=below
     setPosition({left:Math.max(12,Math.min(rect.right-340,window.innerWidth-352)),
      ...(onTop?{bottom:window.innerHeight-rect.top+8}:{top:rect.bottom+8}),maxHeight:Math.min(520,Math.max(40,onTop?above:below))})
    }
    setOpen(true);setProvidersOpen(false);setError('')
    setCatalogStatus('loading')
    try{
     const [settings]=await Promise.all([rpc('view'),load()])
     if(ticket!==epoch.current)return
     setView(settings);setCatalogStatus('ready')
     const choice=directory.getSnapshot().current,m=settings.applied.models.find(x=>x.provider===choice?.provider&&x.model_id===choice?.model)
     setGroupId(groupsOf(settings.applied).find(g=>g.model_ids.includes(m?.config_id))?.id??'')
    }catch{if(ticket===epoch.current){setCatalogStatus('failed');setError('模型列表读取失败，请重试')}}
   }
   async function choose(selection){
    if(catalogStatus!=='ready'||locked||!available||state.pending)return
    const ticket=epoch.current
    try{const result=await select(selection);if(result&&!result.ok)throw new Error(result.error?.message??'选择失败');if(ticket===epoch.current)setError('')}
    catch(e){if(ticket===epoch.current)setError(e.message||'模型选择失败')}
   }
   const rows=(selectedGroup?.model_ids??[]).map(id=>models.find(m=>m.config_id===id)).filter(m=>m?.enabled&&!m.setup_required&&state.groups.some(g=>g.id===m.provider&&g.models.some(n=>n.id===m.model_id)))
   const popup=open&&ReactDOM.createPortal(h('div',{ref:panel,tabIndex:-1,className:'pilot-picker-panel',style:position,role:'dialog','aria-busy':catalogStatus==='loading','aria-label':T('选择模型')},
    catalogStatus==='loading'&&h('p',{role:'status'},T('正在读取模型…')),
    catalogStatus==='ready'&&h('button',{type:'button',className:'pilot-picker-provider','aria-expanded':providersOpen,onClick:()=>setProvidersOpen(!providersOpen)},h('strong',null,selectedGroup?providerName(selectedGroup):T('选择供应商')),h('span',null,providersOpen?'⌃':'›')),
    providersOpen&&h('div',{className:'pilot-picker-groups'},...groups.map(g=>h('button',{type:'button',key:g.id,onClick:()=>{setGroupId(g.id);setProvidersOpen(false)}},providerName(g),g.id===selectedGroup?.id?' ✓':''))),
    catalogStatus==='ready'&&h('div',{className:'pilot-picker-section'},h('span',null,T('模型')),...rows.map(m=>h('button',{type:'button',key:m.config_id,'aria-pressed':current?.config_id===m.config_id,'aria-label':T('选择 ')+m.display_name,disabled:!!state.pending||locked,onClick:()=>choose({provider:m.provider,model:m.model_id})},h('strong',null,m.display_name),m.vision&&h('small',null,T('视觉')),current?.config_id===m.config_id&&h('span',{className:'pilot-picker-check'},'✓'))),!rows.length&&h('p',null,state.status==='loading'?T('正在读取模型…'):T('暂无可用模型，请先在模型设置中同步。'))),
    catalogStatus==='ready'&&current&&currentGroup?.id===selectedGroup?.id&&levels.length>0&&h('div',{className:'pilot-picker-effort'},h('div',null,h('span',null,T('思考强度')),h('strong',null,effortLabel(effective,levels.find(x=>x.id===effective)?.name))),h('input',{type:'range',min:0,max:levels.length-1,step:1,value:Math.max(0,levels.findIndex(x=>x.id===effective)),'aria-label':T('思考强度'),disabled:!!state.pending||locked,onChange:e=>choose({provider:state.current.provider,model:state.current.model,reasoningEffort:levels[Number(e.target.value)].id})})),
    error&&h('p',{role:'alert',className:'pilot-model-error'},T(error)),
    catalogStatus==='failed'&&h('button',{type:'button',onClick:show},T('重新读取'))),document.body)
   return h(React.Fragment,null,h('button',{type:'button',ref:anchor,className:'pilot-picker-trigger',disabled:locked||!available,'aria-haspopup':'dialog','aria-expanded':open,'aria-label':T('选择模型'),onClick:()=>open?dismiss(false):show()},current?.setup_required?T('选择模型'):current?.display_name??(state.current?.model==='pilot-unconfigured'?T('选择模型'):state.current?.model??T('选择模型')),' ⌄'),popup)
  }
  if(ctx.inject)ctx.inject(['slots','modelDirectories','sessions'],scope=>{
   scope.slots.inject('conversation.input.model',()=>scope.slots.register({name:'conversation.input.model',id:'pilot-conversation-model',priority:-100,inject:sessionId=>{
    const directory=scope.modelDirectories.directoryFor(sessionId),available=scope.sessions.subagentAddress(sessionId)===undefined
    return {directory:directory.store,available,load:()=>available?directory.load():Promise.resolve(),select:selection=>available?directory.select(selection):Promise.resolve()}
   }},ConversationModelPicker))
  })
  for(const [id,label,order,page] of [['pilot-workspace','工作区',35,'workspace'],['pilot-model','模型设置',36,'model'],['pilot-resources','资源目录',37,'resources']])
   ctx.effect(()=>ctx.slots.inject('settings.section',()=>ctx.slots.register({name:'settings.section',id,label:()=>T(label),order},()=>h(page==='model'?ModelPage:DirectoryPage,{page}))))
  ctx.effect(()=>{const style=document.createElement('style');style.textContent=`
   .pilot-model-page,.pilot-directory-page{width:100%;max-width:1200px;color:var(--dsw-alias-text-l1,inherit);font:14px/1.5 var(--dsw-font-family,inherit)}
   .pilot-model-page h2,.pilot-directory-page h2{font-size:26px;margin:0}.pilot-model-page button,.pilot-directory-page button{font:inherit;color:inherit;border:1px solid var(--dsw-alias-border-l3,#ddd);background:var(--dsw-alias-bg-l2,#f7f8f8);border-radius:8px;padding:7px 11px;cursor:pointer}.pilot-model-page button:disabled,.pilot-directory-page button:disabled{opacity:.42;cursor:default}.pilot-model-page .pilot-primary,.pilot-directory-page .pilot-primary{background:var(--dsw-alias-text-l1,#222);color:var(--dsw-alias-bg-l1,#fff);border-color:transparent}
   .pilot-model-heading,.pilot-provider-head,.pilot-model-list-heading,.pilot-dialog-head{display:flex;align-items:center;justify-content:space-between;gap:12px}.pilot-model-heading{align-items:flex-end;margin-bottom:18px}.pilot-model-heading p{color:var(--dsw-alias-text-l2,#777);margin:10px 0 0}.pilot-model-heading-actions,.pilot-provider-actions,.pilot-dialog-actions{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.pilot-model-heading-actions{flex:none}
   .pilot-model-workbench{display:grid;grid-template-columns:minmax(180px,27%) minmax(0,1fr);min-height:520px;border:1px solid var(--dsw-alias-border-l3,#ddd);border-radius:14px;overflow:hidden;background:var(--dsw-alias-bg-l2,#f7f8f8)}
   .pilot-model-nav{padding:18px 12px;border-right:1px solid var(--dsw-alias-border-l3,#ddd)}.pilot-model-nav p{font-size:12px;color:var(--dsw-alias-text-l2,#777);margin:0 8px 10px}.pilot-model-nav button{display:flex;align-items:center;gap:10px;width:100%;min-height:42px;margin:2px 0;text-align:left;border:1px solid transparent;background:transparent}.pilot-model-nav button[aria-pressed=true]{border-color:var(--dsw-alias-border-l3,#ccc);background:var(--dsw-alias-bg-l1,#fff)}.pilot-provider-name{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;flex:1}.pilot-provider-icon{font-size:19px;line-height:1}.pilot-provider-dot{width:9px;height:9px;flex:none;border-radius:50%;background:#999}.pilot-provider-dot.is-ready{background:#39b975}.pilot-provider-dot.is-pending{background:#ef913b}
   .pilot-model-provider{padding:20px 28px;min-width:0}.pilot-provider-head{margin-bottom:14px}.pilot-provider-title,.pilot-provider-controls{display:flex;align-items:center;gap:11px}.pilot-provider-title strong{font-size:19px;overflow-wrap:anywhere}.pilot-provider-controls .pilot-more{border:0;background:transparent;font-size:21px;padding:0 7px}.pilot-provider-menu{display:flex;gap:8px;justify-content:flex-end;margin-bottom:12px}
   .pilot-model-provider>label:not(.pilot-check),.pilot-model-dialog>label:not(.pilot-check),.pilot-model-grid label,.pilot-directory-card>label:not(.pilot-check){display:flex;flex-direction:column;gap:5px;margin:10px 0;color:var(--dsw-alias-text-l2,#777)}.pilot-model-page input:not([type=checkbox]),.pilot-model-page select,.pilot-directory-page input:not([type=checkbox]),.pilot-directory-page textarea{width:100%;box-sizing:border-box;padding:8px 12px;border-radius:9px;border:1px solid var(--dsw-alias-border-l3,#ccc);color:var(--dsw-alias-text-l1,inherit);background:transparent;font:inherit;outline-color:#469b79}.pilot-key-row{display:flex;align-items:center;gap:6px}.pilot-key-row input{flex:1}.pilot-key-row button{flex:none}.pilot-check{display:flex;align-items:center;gap:7px;margin:10px 0}.pilot-model-hint{font-size:12px;color:var(--dsw-alias-text-l2,#777)}.pilot-provider-actions{margin:10px 0 5px}
   .pilot-switch{display:inline-flex;align-items:center;cursor:pointer}.pilot-switch input{position:absolute;opacity:0;width:1px;height:1px}.pilot-switch span{width:37px;height:21px;border-radius:20px;background:#777;position:relative;transition:background .15s}.pilot-switch span:after{content:'';position:absolute;top:3px;left:3px;width:15px;height:15px;background:white;border-radius:50%;transition:transform .15s}.pilot-switch input:checked+span{background:#32a86c}.pilot-switch input:checked+span:after{transform:translateX(16px)}.pilot-switch input:focus-visible+span{outline:2px solid #509dc1;outline-offset:2px}.pilot-switch input:disabled+span{opacity:.45;cursor:not-allowed}
   .pilot-model-list-heading{margin:16px 0 8px;color:var(--dsw-alias-text-l2,#777)}.pilot-model-list{border:1px solid var(--dsw-alias-border-l3,#ddd);border-radius:9px;overflow:hidden}.pilot-model-row{display:flex;justify-content:space-between;align-items:center;gap:12px;padding:12px 14px;border-bottom:1px solid var(--dsw-alias-border-l3,#ddd)}.pilot-model-row:last-child{border-bottom:0}.pilot-model-row-name,.pilot-model-row-actions{display:flex;align-items:center;gap:8px;min-width:0;flex-wrap:wrap}.pilot-model-row-name strong{overflow-wrap:anywhere}.pilot-model-row-actions{flex:none}.pilot-model-row-actions button{border:0;background:transparent;padding:2px 5px;font-size:18px}.pilot-model-badge{font-size:11px;padding:2px 6px;border:1px solid var(--dsw-alias-border-l3,#ccc);border-radius:7px;color:var(--dsw-alias-text-l2,#777)}.pilot-empty-models{padding:16px;margin:0;color:var(--dsw-alias-text-l2,#777)}.pilot-discovered{display:flex;flex-wrap:wrap;gap:6px;margin:12px 0}.pilot-model-note,.pilot-model-error{font-size:13px;overflow-wrap:anywhere}.pilot-model-error{color:#c74848}
   .pilot-dialog-backdrop{position:fixed;z-index:1000;inset:0;display:flex;align-items:center;justify-content:center;padding:24px;background:#0008}.pilot-model-dialog{width:min(580px,100%);max-height:90vh;overflow:auto;box-sizing:border-box;padding:22px;border-radius:14px;background:var(--dsw-alias-bg-l1,#fff);color:var(--dsw-alias-text-l1,#222);box-shadow:0 14px 60px #0005}.pilot-dialog-head h3{margin:0;font-size:19px}.pilot-model-grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}.pilot-dialog-actions{margin-top:20px}
   .pilot-directory-page{max-width:850px}.pilot-directory-card{margin-top:20px;padding:20px;border:1px solid var(--dsw-alias-border-l3,#ddd);border-radius:12px}.pilot-directory-card h3{margin:0}.pilot-directory-card textarea{resize:none}
   .pilot-picker-trigger{border:0;border-radius:8px;background:var(--dsw-alias-bg-l2,#f3f4f3);color:inherit;padding:6px 10px;cursor:pointer}.pilot-picker-panel{position:fixed;z-index:3000;width:min(340px,calc(100vw - 24px));max-height:min(70vh,520px);overflow:auto;box-sizing:border-box;background:var(--dsw-alias-bg-l1,#fff);color:var(--dsw-alias-text-l1,#222);border:1px solid var(--dsw-alias-border-l3,#ccc);border-radius:12px;box-shadow:0 10px 40px #0004;font:14px/1.5 var(--dsw-font-family,inherit)}.pilot-picker-panel button{display:flex;align-items:center;gap:8px;width:100%;padding:11px 16px;border:0;background:transparent;color:inherit;text-align:left;cursor:pointer}.pilot-picker-panel button:hover{background:var(--dsw-alias-bg-l2,#eee)}.pilot-picker-panel button:disabled{opacity:.5;cursor:default}.pilot-picker-provider{justify-content:space-between;border-bottom:1px solid var(--dsw-alias-border-l3,#ddd)!important}.pilot-picker-provider strong{font-size:16px}.pilot-picker-groups{padding:4px 0;border-bottom:1px solid var(--dsw-alias-border-l3,#ddd)}.pilot-picker-section{padding:12px 0}.pilot-picker-section>span,.pilot-picker-effort span{display:block;padding:0 16px;color:var(--dsw-alias-text-l2,#777);font-size:12px}.pilot-picker-section small{border:1px solid var(--dsw-alias-border-l3,#ddd);border-radius:8px;padding:1px 5px}.pilot-picker-check{margin-left:auto}.pilot-picker-section p,.pilot-picker-panel>p{padding:0 16px}.pilot-picker-effort{padding:12px 16px 16px;border-top:1px solid var(--dsw-alias-border-l3,#ddd)}.pilot-picker-effort div{display:flex;align-items:center;gap:10px}.pilot-picker-effort span{padding:0}.pilot-picker-effort input{width:100%;accent-color:#2dab78;margin:14px 0 0}
   @media(max-width:700px){.pilot-model-heading{align-items:flex-start;flex-direction:column}.pilot-model-workbench{grid-template-columns:1fr}.pilot-model-nav{border-right:0;border-bottom:1px solid var(--dsw-alias-border-l3,#ddd)}.pilot-model-provider{padding:18px}.pilot-model-row{align-items:flex-start}.pilot-model-grid{grid-template-columns:1fr}}
  `;document.head.append(style);return()=>style.remove()})
 }
 return {inject,apply}
}})
