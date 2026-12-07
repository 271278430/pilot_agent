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
try{
 const page=await browser.newPage({locale:'en-US',viewport:{width:1280,height:850}})
 page.setDefaultTimeout(15000)
 const clientErrors=[]
 page.on('pageerror',error=>clientErrors.push(error.name+': '+error.message))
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
 }
 step('Inspect distributed plan')
 const draft=page.getByText(input.inspection.title+' · Awaiting review',{exact:true})
 await draft.locator('..').getByRole('button',{name:'Inspect plan readiness'}).click()
 const panel=page.getByRole('region',{name:'Plan readiness'})
 await panel.getByText(input.inspection.title,{exact:true}).waitFor()
 const executorBlocker=input.inspection.formal_execution_blocker
 assert.equal(typeof executorBlocker,'string')
 await panel.getByText(await label(executorBlocker),{exact:true}).waitFor()

 const measurements=[]
 for(const {width,height} of [{width:1280,height:850},{width:390,height:844}]){
  step('Compare readiness at '+width+'px')
  await page.setViewportSize({width,height})
  const refresh=panel.getByRole('button',{name:'Reload'})
  await refresh.click()
  await panel.getByText(input.inspection.title,{exact:true}).waitFor()
  const nodes=panel.locator('section').filter({has:page.getByRole('heading',{level:4})})
  await nodes.nth(input.inspection.nodes.length-1).waitFor()
  assert.equal(await nodes.count(),input.inspection.nodes.length)
  for(const [index,node] of input.inspection.nodes.entries()){
   const section=nodes.nth(index),receipts=section.locator('dl>div')
   assert.equal(await section.getByRole('heading').innerText(),node.role+' · '+node.server_id+' · GPU '+node.gpu_ids.join(', '))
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
 writeFileSync(join(input.artifacts,'layout.json'),JSON.stringify(measurements,null,2))
 assert.deepEqual(clientErrors,[])
 step('Completed')
}catch(error){
 console.error('Browser check failed at '+steps.at(-1).action)
 throw error
}finally{await browser.close()}
