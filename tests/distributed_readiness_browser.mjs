/** Compare a real isolated Host's plan inspection to its desktop and mobile workbench. */
import assert from 'node:assert/strict'
import {readFileSync,writeFileSync} from 'node:fs'
import {join} from 'node:path'
import {createRequire} from 'node:module'

const input=JSON.parse(readFileSync(0,'utf8'))
const {chromium}=createRequire(import.meta.url)(process.env.PILOT_TEST_PLAYWRIGHT)
const started=performance.now(),steps=[]
function step(action){
 steps.push({action,elapsedMs:Math.round(performance.now()-started)})
 // A subprocess timeout can terminate Node before it reports the blocked locator.
 // Persist only fixed action names and durations in the isolated test directory.
 writeFileSync(join(input.artifacts,'steps.json'),JSON.stringify(steps))
}
step('Launch Chromium')
const browser=await chromium.launch({headless:true,executablePath:process.env.PILOT_TEST_CHROME})
let page
const clientErrors=[],consoleErrors=[],mainNavigations=[]
try{
 page=await browser.newPage({locale:'en-US',viewport:{width:1280,height:850}})
 page.setDefaultTimeout(15000)
 page.on('framenavigated',frame=>{
  if(frame===page.mainFrame()&&mainNavigations.length<20)mainNavigations.push(Math.round(performance.now()-started))
 })
 page.on('pageerror',error=>clientErrors.push(error.name+': '+error.message))
 page.on('console',message=>{if(message.type()==='error')consoleErrors.push(message.text().slice(0,800))})
 step('Open isolated Pilot')
 try{await page.goto(input.url)}catch(error){throw new Error('Opening the isolated entry failed ('+error.name+')')}
 const label=key=>page.evaluate(key=>window.__pilotEnglish[key],key)
 step('Open settings and select General')
 await page.waitForFunction(()=>Boolean(window.__pilotEnglish?.['使用说明']))
 await page.getByRole('button',{name:/^(Settings|设置)$/}).click()
 const settings=page.locator('[data-shortcut-modal="settings"]')
 const modelTab=settings.getByRole('button',{name:/^(Model settings|模型设置)$/})
 // Confirm the Pilot slots are mounted, then navigate back from a different
 // settings section. The language control belongs specifically to General.
 await modelTab.click()
 await settings.locator('[data-pilot-host-settings="model"]').waitFor()
 await settings.getByRole('button',{name:/^(General|通用设置)$/}).click()
 const language=settings.locator('button[aria-haspopup="menu"]').filter({hasText:/^(中文|English)$/})
 await language.waitFor()
 async function switchLanguage(name,modelLabel){
  step('Select language / '+name)
  await language.click()
  // The native menu is portaled outside Settings. Select the option by role,
  // then wait for the native preference row and the Pilot tab independently.
  await page.getByRole('menuitem',{name,exact:true}).click()
  const selected=language.and(settings.getByRole('button',{name,exact:true,expanded:false}))
  await selected.waitFor()
  assert.equal((await selected.innerText()).trim(),name)
  await settings.getByRole('button',{name:modelLabel,exact:true}).waitFor()
  await page.locator(name==='中文'?'html[lang="zh-CN"]':'html[lang="en"]').waitFor({state:'attached'})
 }
 if((await language.innerText())!=='English')await switchLanguage('English','Model settings')
 await switchLanguage('中文','模型设置')
 await switchLanguage('English','Model settings')
 for(const [key,selector] of [['使用说明','[data-pilot-guide]'],['运行诊断','[data-pilot-diagnostics]'],['项目架构','[data-pilot-architecture]']]){
  step('Settings / '+key)
  await page.getByRole('button',{name:await label(key),exact:true}).click()
  const section=page.locator(selector)
  await section.waitFor()
  if(key==='使用说明'){
   const features=section.locator('details.pilot-guide-feature:not([data-pilot-environment-flow])')
   await features.first().waitFor()
   const count=await features.count()
   const search=section.getByRole('searchbox')
   await search.fill('no-matching-pilot-feature-fixture')
   await section.getByText(await label('没有匹配的功能，请换一个关键词。'),{exact:true}).waitFor()
   assert.equal(await features.count(),0)
   await search.fill('')
   await features.first().locator('summary').click()
   assert.equal(await features.first().evaluate(element=>element.open),true)
   assert.equal(await features.count(),count)
  }else if(key==='运行诊断'){
   await section.getByRole('button',{name:await label('刷新诊断')}).click()
   await section.getByRole('rowheader',{name:await label('领域读取排队')}).waitFor()
   assert.equal(await section.locator('tbody tr').count(),5)
  }else{
   const menu=section.getByRole('combobox',{name:await label('切换架构图')})
   const child=await menu.locator('optgroup option').first().getAttribute('value')
   await menu.selectOption(child)
   const diagram=section.locator('.pilot-diagram-svg')
   await diagram.locator('svg').waitFor()
   assert.equal(await diagram.getAttribute('data-diagram-id'),child)
   await section.getByRole('button',{name:await label('全屏看图')}).click()
   const dialog=section.getByRole('dialog')
   await dialog.waitFor()
   await dialog.getByRole('button',{name:await label('放大架构图')}).click()
   await dialog.getByRole('button',{name:await label('查看全图')}).click()
   for(const format of ['SVG','PNG']){
    step('Export architecture / '+format)
    const [file]=await Promise.all([page.waitForEvent('download'),dialog.getByRole('button',{name:await label('保存'+format)}).click()])
    assert.equal(file.suggestedFilename(),'Pilot-'+child+'.'+format.toLowerCase())
    const bytes=readFileSync(await file.path())
    if(format==='PNG')assert.deepEqual([...bytes.subarray(0,8)],[137,80,78,71,13,10,26,10])
    else assert.match(bytes.toString('utf8'),/<svg\b/)
   }
   await dialog.getByRole('button',{name:await label('关闭全屏')}).click()
   await dialog.waitFor({state:'hidden'})
  }
 }
 for(const [name,section] of [['Workspace','workspace'],['Model settings','model'],[await label('资源目录'),'resources']]){
  step('Settings / '+section)
  await page.getByRole('button',{name,exact:true}).click()
  await page.locator('[data-pilot-host-settings="'+section+'"]').waitFor()
 }
 step('Tool tabs')
 await page.getByRole('button',{name:await label('工具系统'),exact:true}).click()
 const toolTabs=page.getByRole('navigation',{name:await label('工具分类')})
 for(const name of [await label('本地工具'),await label('MCP 服务'),'Skills',await label('执行隔离')]){
  const tab=toolTabs.getByRole('button',{name,exact:true});await tab.click()
  assert.equal(await tab.getAttribute('aria-pressed'),'true')
 }
 await page.getByRole('button',{name:'Close',exact:true}).click()
 step('History tabs')
 await page.getByRole('button',{name:'History',exact:true}).click()
 const history=page.locator('[data-pilot-history]')
 await history.getByRole('tab',{name:await label('历史应用')}).click()
 assert.equal(await history.getByRole('tab',{selected:true}).innerText(),await label('历史应用'))
 await page.keyboard.press('ArrowLeft')
 assert.equal(await history.getByRole('tab',{selected:true}).innerText(),await label('历史评测'))
 await page.getByRole('button',{name:'Inference tasks'}).click()
 const workbench=page.getByRole('navigation',{name:await label('推理工作台')})
 for(const [tab,heading] of [['任务',null],['服务器与权限','服务器资源与权限'],['模型与镜像','模型、镜像与兼容栈'],
    ['软件与算子','软件与算子工作区'],['多节点链路','跨机 PD / Ray 方案']]){
  step('Workbench / '+tab)
  const button=workbench.getByRole('button',{name:await label(tab),exact:true});await button.click()
  assert.equal(await button.getAttribute('aria-pressed'),'true')
  assert.equal(await workbench.getByRole('button',{pressed:true}).count(),1)
  if(heading)await page.getByRole('heading',{name:await label(heading),exact:true}).waitFor()
  if(tab==='服务器与权限'){
   step('Edit and cancel an SSH draft')
   await page.getByRole('button',{name:await label('添加服务器'),exact:true}).click()
   const target=page.getByRole('group',{name:await label('目标服务器'),exact:true})
   const host=target.getByLabel(await label('主机 / IP'),{exact:true})
   await host.pressSequentially('fixture.invalid')
   assert.equal(await host.inputValue(),'fixture.invalid')
   await page.getByRole('combobox',{name:new RegExp('^'+await label('访问方式'))}).selectOption('ssh_chain')
   await page.getByRole('button',{name:await label('添加跳板'),exact:true}).click()
   await page.getByRole('button',{name:await label('移除此跳板'),exact:true}).click()
   assert.equal(await host.inputValue(),'fixture.invalid')
   await page.getByRole('button',{name:await label('取消编辑'),exact:true}).click()
   await target.waitFor({state:'detached'})
  }
  if(tab==='模型与镜像'){
   step('Register and retire a temporary model')
   const card=page.getByRole('heading',{name:input.experimentLabel,exact:true}).locator('xpath=ancestor::section[1]')
   await card.getByRole('button',{name:await label('登记为实验'),exact:true}).click()
   const retire=card.getByRole('button',{name:await label('退役实验登记'),exact:true})
   await retire.click()
   const confirmation=card.getByRole('group',{name:await label('退役实验登记'),exact:true})
   await confirmation.getByRole('button',{name:await label('取消'),exact:true}).click()
   await confirmation.waitFor({state:'detached'})
   await retire.click()
   await confirmation.getByRole('button',{name:await label('确认退役'),exact:true}).click()
   await card.getByText(await label('实验登记已退役'),{exact:false}).waitFor()
  }
  if(tab==='软件与算子'){
   step('Review the SwiGLU packed input shape')
   const summary=page.getByText(await label('登记软件验证配方'),{exact:true})
   await summary.click()
   const recipe=summary.locator('xpath=ancestor::details[1]')
   await recipe.getByRole('combobox',{name:await label('独立验证模板')}).selectOption('swiglu_bf16_cuda')
   const width=recipe.getByLabel(await label('拼接后 gate 与 up 的总宽度'),{exact:true})
   await width.fill('2050')
   assert.equal(await width.evaluate(input=>input.validity.stepMismatch),true)
   assert.equal(await recipe.getByRole('button',{name:await label('保存软件配方')}).isDisabled(),true)
   await width.fill('2048')
   assert.equal(await width.evaluate(input=>input.checkValidity()),true)
   await summary.click()
  }
 }
 step('Inspect online comparison availability')
 const onlineComparison=page.getByRole('group',{name:await label('在线服务时延对照'),exact:true})
 await onlineComparison.locator('summary').click()
 await onlineComparison.getByText(await label('尚无业务时延对照记录。'),{exact:true}).waitFor()
 await onlineComparison.getByText(await label('至少需要两种拓扑使用同一模型。每个服务须有一个就绪的基线副本，跨机服务的租约须有效。'),{exact:true}).waitFor()
 assert.equal(await onlineComparison.getByRole('button').count(),1)
 await onlineComparison.getByRole('button',{name:await label('刷新服务与对照记录'),exact:true}).click()
 await onlineComparison.getByRole('button',{name:await label('刷新服务与对照记录'),disabled:false}).waitFor()
 assert.equal(await onlineComparison.getByRole('alert').count(),0)
 await onlineComparison.locator('summary').click()
 step('Compare deployment options for one registered node')
 const topology=page.getByRole('group',{name:await label('新建拓扑草稿'),exact:true})
 assert.equal(await topology.evaluate(el=>el.open),false)
 await topology.locator('summary').press('Enter')
 await topology.getByRole('button',{name:await label('保存拓扑草稿'),exact:true}).waitFor()
 const mode=topology.getByRole('combobox',{name:await label('部署类型')})
 await mode.selectOption('vllm_ray')
 const raySite=topology.getByLabel(await label('使用站点隔离网络运行双节点 CUDA TP2'),{exact:true})
 await raySite.check()
 const serving=topology.getByLabel(await label('验收通过后允许在线请求'),{exact:true})
 await serving.check()
 const tokenLimit=topology.getByLabel(await label('每次请求输出 token 上限'),{exact:true})
 await tokenLimit.fill('48');assert.equal(await tokenLimit.inputValue(),'48')
 await raySite.uncheck()
 await tokenLimit.waitFor({state:'detached'})
 await mode.selectOption('sglang_pd')
 await topology.locator('summary').press('Enter')
 const adviceSummary=page.getByText(await label('按模型与资源比较部署方案'),{exact:true})
 await adviceSummary.click()
 const form=adviceSummary.locator('xpath=ancestor::details[1]')
 const options=form.getByRole('group',{name:await label('节点、负载与传输'),exact:true})
 const optionsSummary=options.locator('summary').first()
 const model=form.getByLabel(await label('已登记模型资产 ID'),{exact:true})
 const compare=form.getByRole('button',{name:await label('比较当前条件'),exact:true})
 assert.equal(await options.evaluate(el=>el.open),false)
 assert(await model.isVisible()&&await compare.isVisible()&&await compare.isDisabled())
 assert.deepEqual(await model.evaluate(el=>Array.from(el.list.options,opt=>opt.value)),[input.hybridAsset,input.modelAsset].sort())
 await model.fill(input.modelAsset)
 assert(await compare.isEnabled())
 await optionsSummary.press('Enter')
 const candidates=form.getByRole('group',{name:await label('候选节点')})
 const checkboxes=candidates.getByRole('checkbox')
 await checkboxes.nth(1).waitFor()
 assert.equal(await checkboxes.count(),2)
 assert.equal(await candidates.getByRole('checkbox',{checked:true}).count(),0)
 await form.getByLabel(await label('部署目标'),{exact:true}).selectOption('throughput')
 await form.getByLabel(await label('目标上下文（可选）'),{exact:true}).fill('2048')
 await form.getByLabel(await label('目标并发（可选）'),{exact:true}).fill('3')
 const targetInput=form.getByLabel(await label('每请求输入 token（可选）'),{exact:true})
 const targetOutput=form.getByLabel(await label('每请求输出上限（可选）'),{exact:true})
 await targetInput.fill('2048');await targetOutput.fill('128')
 assert(await compare.isDisabled())
 assert.equal(await form.getByRole('alert').innerText(),await label('输入与输出之和超过目标上下文，请调整负载或上下文。'))
 await targetInput.fill('1536')
 const ttft=form.getByLabel(await label('首 token 延迟目标（毫秒，可选）'),{exact:true})
 await ttft.fill('-1');assert(await compare.isDisabled())
 assert.equal(await ttft.getAttribute('aria-invalid'),'true')
 await optionsSummary.press('Enter')
 assert(await ttft.isHidden())
 assert.equal(await form.getByRole('alert').innerText(),await label('首 token 延迟目标须大于 0 且不超过 600000 毫秒。'))
 await optionsSummary.press('Enter')
 await ttft.fill('125.5')
 await checkboxes.first().check()
 assert.equal(await candidates.getByRole('checkbox',{checked:true}).count(),1)
 const evidence=form.getByRole('region',{name:await label('部署建议'),exact:true})
 assert.equal(await evidence.count(),0)
 await optionsSummary.press('Enter')
 assert((await optionsSummary.innerText()).includes(await label('候选节点')+' 1'))
 assert((await optionsSummary.innerText()).includes('TTFT ≤ 125.5 ms'))
 async function checkMissingEvidence(objective){
  await compare.click()
  await evidence.getByText(await label('现有证据不足以选择部署方案。'),{exact:true}).waitFor()
  await evidence.getByText(await label('核验本地资产'),{exact:true}).waitFor()
  const knowledge=evidence.getByRole('group',{name:await label('部署知识与实测经验')})
  assert.equal(await knowledge.evaluate(el=>el.open),false)
  await evidence.getByText(await label('下一项优化实验'),{exact:false}).waitFor()
  assert.equal(await evidence.getByRole('group',{name:await label('混合注意力模型容量')}).count(),0)
  await knowledge.locator('summary').first().press('Enter')
  await knowledge.getByText(await label('当前条件下暂无可复用的实测记录。'),{exact:true}).waitFor()
  await knowledge.getByText(await label('核对当前节点的设备、驱动、模型和镜像，运行最小导入验证。'),{exact:true}).waitFor()
  await knowledge.getByText(await label('通用验证流程'),{exact:true}).click()
  await knowledge.getByText(await label('核验资源与环境，固定模型和负载测量基线。根据观测一次只调整一个因素，复测质量和性能，归档结果并核对现场恢复。'),{exact:true}).waitFor()
  assert(await knowledge.evaluate(panel=>panel.clientWidth>0&&panel.scrollWidth<=panel.clientWidth+1&&
   panel.getBoundingClientRect().right<=innerWidth+1),'Deployment knowledge exceeds the visible panel')
  const summary=await evidence.innerText()
  for(const expected of [await label(objective),'2048 tokens',await label('目标并发')+' 3',
    await label('每请求输入 token')+' 1536',await label('每请求输出上限')+' 128',
    await label('首 token 延迟目标（毫秒）')+' 125.5'])assert.ok(summary.includes(expected),expected)
  assert.equal(await form.getByRole('button',{name:await label('下载资源申请草案')}).count(),0)
  assert.equal(await form.getByRole('alert').count(),0)
 }
 await checkMissingEvidence('提高吞吐')
 step('Compare an explicit pair and the whole fleet')
 await optionsSummary.press('Enter')
 await checkboxes.nth(1).check()
 assert.equal(await candidates.getByRole('checkbox',{checked:true}).count(),2)
 await evidence.waitFor({state:'detached'})
 await form.getByLabel(await label('部署目标'),{exact:true}).selectOption('latency')
 await checkMissingEvidence('降低延迟')
 await form.getByRole('button',{name:await label('比较全部节点'),exact:true}).click()
 assert.equal(await candidates.getByRole('checkbox',{checked:true}).count(),0)
 await candidates.getByText(await label('当前比较全部已登记节点'),{exact:true}).waitFor()
 await page.setViewportSize({width:390,height:844})
 await checkMissingEvidence('降低延迟')
 step('Inspect a verified hybrid checkpoint at the target concurrency')
 await model.fill(input.hybridAsset)
 await compare.click()
 const capacity=evidence.getByRole('group',{name:await label('混合注意力模型容量')})
 assert.equal(await capacity.evaluate(el=>el.open),false)
 await capacity.locator('summary').first().press('Enter')
 await capacity.getByText((await label('权重分片文件总大小'))+' · 7 B',{exact:true}).waitFor()
 await capacity.getByText('1024 B/token × 2048 tokens × 3 = 6291456 B (6.00 MiB)',{exact:false}).waitFor()
 await capacity.getByText(await label('以上 KV 按所有并发请求占满上下文估算。线性状态池和运行时显存峰值须在目标设备上测量。'),{exact:true}).waitFor()
 assert.equal(await capacity.getByRole('button').count(),0)
 assert(await capacity.evaluate(panel=>panel.scrollWidth<=panel.clientWidth+1))
 await page.setViewportSize({width:1280,height:850})
 await adviceSummary.click()
 step('Inspect distributed plan')
 const draft=page.getByText(input.inspection.title+' · Awaiting review',{exact:true})
 await draft.locator('..').getByRole('button',{name:await label('重新预检')}).click()
 await page.getByRole('heading',{name:await label('静态条件待处理')}).waitFor()
 const siteReview=page.getByRole('heading',{name:await label('双机站点审阅')}).locator('..')
 for(const node of input.inspection.nodes){
  const role=node.role==='prefill'?'Prefill':'Decode'
  const row=siteReview.getByText(role+' · '+node.server_id,{exact:true}).locator('..')
  await row.getByText(await label('请登记该节点的 PD 控制与独立观察服务身份。'),{exact:true}).waitFor()
  await row.getByText(await label('控制端准入')+' · '+await label('尚未检查'),{exact:true}).waitFor()
 }
 assert.equal(await page.getByRole('button',{name:await label('批准并启动此方案')}).count(),0)
 await draft.locator('..').getByRole('button',{name:'Inspect plan readiness'}).click()
 const panel=page.getByRole('region',{name:'Plan readiness'})
 await panel.getByText(input.inspection.title,{exact:true}).waitFor()
 const savedReview=panel.locator('details').filter({has:page.locator('summary').filter({hasText:await label('上次双机站点审阅')})})
 await savedReview.locator('summary').click()
 assert.equal(await savedReview.getByText(await label('请登记该节点的 PD 控制与独立观察服务身份。'),{exact:true}).count(),2)
 assert.ok(await savedReview.locator('time').getAttribute('datetime'))
 const executorBlocker=input.inspection.formal_execution_blocker
 assert.equal(typeof executorBlocker,'string')
 await panel.getByText(await label(executorBlocker),{exact:true}).waitFor()

 const measurements=[]
 for(const {width,height} of [{width:1280,height:850},{width:390,height:844}]){
  step('Compare readiness at '+width+'px')
  await page.setViewportSize({width,height})
  const refresh=panel.getByRole('button',{name:'Reload'})
  const previousTitle=await panel.getByText(input.inspection.title,{exact:true}).elementHandle()
  await refresh.click()
  await previousTitle.waitForElementState('hidden')
  await previousTitle.dispose()
  const loaded=panel.and(page.locator('[aria-busy="false"]'))
  await loaded.getByText(input.inspection.title,{exact:true}).waitFor()
  assert.equal(await panel.count(),1,'Reloading a saved plan must keep a single detail panel')
  const nodes=loaded.locator('section').filter({has:page.getByRole('heading',{level:4})})
  await nodes.nth(input.inspection.nodes.length-1).waitFor()
  assert.equal(await nodes.count(),input.inspection.nodes.length)
  for(const [index,node] of input.inspection.nodes.entries()){
   const section=nodes.nth(index),receipts=section.locator('dl>div')
   assert.equal(await section.getByRole('heading').innerText(),node.role+' · '+node.server_id+' · GPU '+node.gpu_ids.join(', '))
   if(node.authority?.registered){
    const site=section.getByRole('button',{name:'Check PD site services',exact:true})
    await site.click()
    // This isolated registry uses a local fixture. No remote probe should run.
    await section.getByText('This connection type does not support site checks · Register the control and observer service UIDs',{exact:true}).waitFor()
    assert.equal(await section.locator('time').count(),1)
   }
   assert.equal(await receipts.count(),node.preparation.length)
   for(const [i,row] of node.preparation.entries()){
    const cell=receipts.nth(i),label=await cell.locator('dt').innerText(),detail=await cell.locator('dd').innerText()
    assert(label.trim()&&detail.trim())
    assert(!/[\u3400-\u9fff]/.test(label+detail),'Untranslated preparation check: '+row.check)
    assert.equal(await cell.locator('dd strong').innerText(),{passed:'Verified',blocked:'Action required',unknown:'Awaiting verification'}[row.status])
    if(row.check==='authority'&&node.authority.registered){
     const details=await cell.locator('dd code').innerText()
     for(const id of node.authority.missing_gpu_ids)assert(details.includes(String(id)))
     for(const role of node.authority.missing_port_roles)assert(details.includes(role))
    }
    const geometry=await cell.evaluate(el=>{
     const [a,b]=Array.from(el.children,child=>child.getBoundingClientRect())
     return {left:a.left,right:b.right,gap:b.left-a.right,overflow:Array.from(el.children).some(c=>c.scrollWidth>c.clientWidth+1)}
    })
    assert(geometry.gap>=0&&!geometry.overflow&&geometry.left>=0&&geometry.right<=width+1,
     JSON.stringify({width,check:row.check,geometry}))
   }
   const heading=section.getByRole('heading')
   await heading.evaluate(el=>el.scrollIntoView({block:'start'}))
   await heading.waitFor({state:'visible'})
   const visibility=await heading.evaluate(el=>{
    const r=el.getBoundingClientRect()
    return el.contains(document.elementFromPoint(r.left+4,r.top+r.height/2))
   })
   assert(visibility,'Role heading was scrolled behind another element')
   await page.screenshot({path:join(input.artifacts,'readiness-'+width+'-'+node.role+'.png')})
   if(width<600){
    assert(await panel.evaluate(el=>{
     const pane=el.closest('.infra-pane'),header=pane.querySelector('header')
     return header.getBoundingClientRect().bottom<=pane.getBoundingClientRect().top+1
    }),'Mobile header should scroll with content')
   }
   const history=node.historical_image_probe,details=section.locator('details.infra-probe-history')
   if(!history){assert.equal(await details.count(),0);continue}
   await details.getByText('Last single-GPU image check',{exact:true}).click()
   const evidence=await details.innerText()
   assert(evidence.includes('GPU')&&evidence.includes(String(history.probe_gpu_id)))
   for(const row of history.preparation){
    const line=await details.locator('p').filter({hasText:row.check==='server_cli'?'Server command':'Router command'}).innerText()
    assert(line.includes(row.status==='passed'?'Verified':'Action required'))
    assert(line.includes(String(row.requested_flag_count)))
    for(const flag of row.missing_flags??[])assert(line.includes(flag))
   }
   assert.equal(await receipts.nth(0).locator('dd strong').innerText(),'Action required')
   assert.equal(await receipts.nth(1).locator('dd strong').innerText(),'Action required')
   await details.evaluate(el=>el.scrollIntoView({block:'center'}))
   await page.screenshot({path:join(input.artifacts,'readiness-'+width+'-history.png')})
   await details.locator('summary').click()
  }
  const scroll=await page.locator('.infra-scroll').first().evaluate(el=>({client:el.clientWidth,scroll:el.scrollWidth}))
  assert(scroll.client>0&&scroll.scroll<=scroll.client+1,JSON.stringify({width,scroll}))
  const rows=input.inspection.nodes.map(n=>({role:n.role,count:n.preparation.length}))
  measurements.push({width,height,rows,scroll})
 }
 step('Read the saved RDMA site check')
 await panel.getByRole('button',{name:await label('查看最近的 RDMA 站点核验'),exact:true}).click()
 const noRecord=panel.getByText(await label('尚无站点核验记录'),{exact:true})
 await noRecord.nth(1).waitFor()
 assert.equal(await noRecord.count(),2)
 assert.equal(await panel.getByRole('button',{name:await label('批准并启动此方案')}).count(),0)
 for(const {title,run} of input.formalExamples){
  step('Reopen the original PD run / '+run.transfer_verification.status)
  const entry=page.getByText(new RegExp('^'+title+' · ')).locator('..')
  await entry.getByRole('button',{name:await label('查看方案准备状态'),exact:true}).click()
  const verdict=panel.getByRole('region',{name:await label('正式请求验收'),exact:true})
  const result=await label(run.request_verified?'本次模型请求已通过验收':'本次模型请求待验收')
  const transfer=await label(run.request_verified?'逐 rank 传输已核验':'发送目标页或状态槽与 Decode 实际分配不符')
  for(const width of [390,1280]){
   await page.setViewportSize({width,height:844})
   await panel.getByText(title,{exact:true}).waitFor()
   await panel.getByRole('button',{name:'Reload',exact:true}).click()
   await verdict.getByText(result,{exact:false}).waitFor()
   assert.equal(await verdict.locator('code').innerText(),run.request_id??run.run_id)
   await verdict.getByText(transfer,{exact:false}).waitFor()
   const restored=await label('已确认')
   await verdict.getByText('Prefill '+restored+' · Decode '+restored,{exact:false}).waitFor()
   assert(await verdict.evaluate(el=>el.scrollWidth<=el.clientWidth+1))
  }
  const receipts=entry.getByRole('group',{name:await label('运行与恢复回执'),exact:true})
  await receipts.locator('summary').first().click()
  const [file]=await Promise.all([page.waitForEvent('download'),
    receipts.getByRole('button',{name:await label('下载本次采集回执'),exact:true}).click()])
  const original=JSON.parse(readFileSync(await file.path(),'utf8'))
  assert.equal(original.run_id,run.run_id)
  assert.deepEqual(original.transfer_verification,run.transfer_verification)
  if(run.request_verified)assert.equal(original.request_id,run.request_id)
 }
 writeFileSync(join(input.artifacts,'layout.json'),JSON.stringify(measurements,null,2))
 assert.deepEqual(clientErrors,[])
 step('Completed')
}catch(error){
 console.error('Browser check failed at '+steps.at(-1).action)
 if(page&&!page.isClosed()){
  const state=await page.evaluate(()=>{
   const pane=document.querySelector('.infra-pane .infra-scroll')
   return {visible:(pane?.innerText||document.body.innerText).slice(0,3000),workbenchPresent:Boolean(pane),
    navigationType:performance.getEntriesByType('navigation')[0]?.type}
  }).catch(()=>({visible:'Page unavailable'}))
  writeFileSync(join(input.artifacts,'workbench-failure.json'),JSON.stringify({clientErrors,consoleErrors,mainNavigations,...state}))
 }
 throw error
}finally{await browser.close()}
