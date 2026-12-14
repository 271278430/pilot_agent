import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {readFileSync} from 'node:fs'
import {createRequire} from 'node:module'

const {url,measurement,decision,businessQuality}=JSON.parse(readFileSync(0,'utf8'))
const {chromium}=createRequire(import.meta.url)(process.env.PILOT_TEST_PLAYWRIGHT)
const browser=await chromium.launch({headless:true,executablePath:process.env.PILOT_TEST_CHROME})
let page
const errors=[]
const navigations=[]
try{
 page=await browser.newPage({viewport:{width:1280,height:850}})
 page.on('pageerror',e=>errors.push(e.message))
 page.on('framenavigated',frame=>{if(frame===page.mainFrame())navigations.push(new URL(frame.url()).pathname)})
 page.setDefaultTimeout(30000)
 await page.goto(url)
 await page.getByRole('button',{name:/^(Inference tasks|推理任务)$/}).click()
 const label=async key=>page.evaluate(key=>document.documentElement.lang.startsWith('en')?window.__pilotEnglish[key]:key,key)
 const button=async key=>page.getByRole('button',{name:await label(key),exact:true})
 const main=page.locator('.infra-workspace main')

 async function compare(){
  await (await button('多节点链路')).click()
  await page.getByText(await label('按模型与资源比较部署方案'),{exact:true}).click()
  await page.getByLabel(await label('已登记模型资产 ID'),{exact:true}).fill('model-0')
  await (await button('比较当前条件')).click()
  const advice=page.getByRole('region',{name:await label('部署建议'),exact:true})
  await advice.waitFor()
  return advice
 }
 async function calibrationPlan(advice){
  const panel=advice.getByRole('group',{name:await label('容量校准计划'),exact:true})
  if(!await panel.evaluate(el=>el.open))await panel.locator('summary').first().click()
  return panel
 }
 async function approve(section,trial){
  await section.getByRole('button',{name:await label(trial?'提交部署试跑申请':'提交校准申请'),exact:true}).click()
  await section.getByRole('button',{name:await label(trial?'查看这份部署试跑申请':'查看这份校准申请'),exact:true}).click()
  const focused=page.locator('section[tabindex="-1"]').filter({hasText:'model-0'})
  await focused.waitFor()
  assert.equal(await focused.evaluate(el=>el===document.activeElement),true)
  assert.match(await focused.innerText(),/node-0 · GPU 0/)
  assert.match(await focused.innerText(),/model-0.*image-0/)
  if(trial)await focused.getByText(measurement.job,{exact:true}).waitFor()
  const digest=(await focused.locator('p.infra-meta').first().innerText()).match(/[0-9a-f]{64}/)[0]
  await focused.getByRole('button',{name:await label('批准此方案一次')}).click()
  await page.locator('p.infra-meta').filter({hasText:digest}).locator('..').getByRole('button',{name:await label('生成待启动任务')}).click()
 }
 async function selectLanguage(name){
  await page.setViewportSize({width:1280,height:850})
  await page.getByRole('button',{name:/^(Settings|设置)$/}).click()
  const settings=page.locator('[data-shortcut-modal="settings"]')
  await settings.getByRole('button',{name:/^(General|通用设置)$/}).click()
  const chooser=settings.locator('button[aria-haspopup="menu"]').filter({hasText:/^(中文|English)$/})
  if((await chooser.innerText()).trim()!==name){
   await chooser.click()
   await page.getByRole('menuitem',{name,exact:true}).click()
  }
  await page.locator(name==='中文'?'html[lang="zh-CN"]':'html[lang="en"]').waitFor({state:'attached'})
  await page.keyboard.press('Escape')
  await settings.waitFor({state:'hidden'})
  await page.setViewportSize({width:390,height:844})
 }
 async function verifyMeasurement(section){
  await section.getByText(measurement.job,{exact:true}).waitFor()
  await section.getByText((await label('已核验的 TP 设备'))+' · Rank 0 → GPU 0',{exact:true}).waitFor()
  const heading=section.getByText(await label('阶段内采到的最大已用显存'),{exact:true})
  const ranges=heading.locator('..')
  if(!await ranges.evaluate(el=>el.open))await heading.click()
  await ranges.getByText('GPU 0 '+measurement.loaded+' MiB',{exact:false}).waitFor()
  await ranges.getByText('GPU 0 '+measurement.generated+' MiB',{exact:false}).waitFor()
  const pool=section.getByText(await label('各 rank 的状态池分配'),{exact:true}).locator('..')
  if(!await pool.evaluate(el=>el.open))await pool.locator('summary').click()
  assert.match(await pool.innerText(),/127795200 B/)
  const body=await section.innerText()
  for(const key of ['分阶段显存峰值','采样窗口','有效样本','最长采样空档'])assert.ok(body.includes(await label(key)),key)
  assert.equal(await section.evaluate(el=>el.scrollWidth<=el.clientWidth+1),true)
 }
 await page.setViewportSize({width:390,height:844})
 if(businessQuality){
  await (await button('手动填写方案')).click()
  await selectLanguage('English')
  const editor=page.locator('form.infra-editor')
  const title='Browser quality acceptance',prompt='订单状态只返回编码',answer=' 交付成功\nOK '
  const hash=createHash('sha256').update(answer,'utf8').digest('hex')
  const innerButton=async (area,key)=>area.getByRole('button',{name:await label(key),exact:true})
  const openSamples=async()=>{
    const summary=editor.locator('summary').filter({hasText:await label('质量验收样本')})
    if(!await summary.locator('..').evaluate(el=>el.open))await summary.click()
  }
  await editor.getByLabel(await label('任务名称'),{exact:true}).fill(title)
  await editor.getByLabel(await label('业务目标'),{exact:true}).fill('Verify the approved quality cases')
  await openSamples()
  const question=editor.getByLabel(await label('业务问题'),{exact:true})
  const reference=editor.getByLabel(await label('期望的完整回复'),{exact:true})
  const add=await innerButton(editor,'添加验收样本'), save=await innerButton(editor,'保存方案')
  await question.fill(prompt)
  await reference.fill('   ')
  assert.ok(await add.isDisabled()&&await save.isDisabled())
  await reference.fill(answer)
  await add.click()
  await editor.getByText(prompt,{exact:true}).waitFor()
  assert.equal(await reference.inputValue(),'')
  await question.fill(prompt)
  await reference.fill(answer)
  await editor.getByRole('alert').filter({hasText:await label('该问题已在样本集中。')}).waitFor()
  assert.ok(await add.isDisabled()&&await save.isDisabled())
  await question.fill('')
  await reference.fill('')
  await save.click()
  const readPlan=async()=>{
    await main.getByRole('heading',{name:title,exact:true}).waitFor()
    const details=main.getByText(await label('完整方案参数与授权'),{exact:true}).locator('..')
    if(!await details.evaluate(el=>el.open))await details.locator('summary').click()
    return JSON.parse(await details.locator('pre').innerText())
  }
  const expected=[{prompt,expected_sha256:hash}]
  assert.deepEqual((await readPlan()).workload.quality_cases,expected)
  await page.reload()
  await page.getByRole('button',{name:'Open sidebar',exact:true}).click()
  await page.getByRole('button',{name:/^(Inference tasks|推理任务)$/}).click()
  await selectLanguage('中文')
  assert.deepEqual((await readPlan()).workload.quality_cases,expected)
  await (await innerButton(main,'编辑方案')).click()
  await openSamples()
  await editor.getByText(prompt,{exact:true}).waitFor()
  assert.equal(await editor.getByLabel('期望的完整回复',{exact:true}).inputValue(),'')
  await (await innerButton(editor,'移除样本')).click()
  await editor.locator('summary').filter({hasText:'默认四题'}).waitFor()
  await (await innerButton(editor,'保存方案')).click()
  assert.equal(Object.hasOwn((await readPlan()).workload,'quality_cases'),false)
  console.log(JSON.stringify({scenario:'browser_business_quality',browser:browser.version(),languages:['en','zh-CN'],
    attempted_duplicate_blocked:true,blank_reference_blocked:true,reloaded_answer_sha256:hash,removed_to_default:true}))
 }else if(decision){
  await selectLanguage('English')
  const advice=await compare()
  const panel=advice.getByRole('region',{name:await label('同负载布局比较'),exact:true})
  await panel.getByText(await label('本批实测优选'),{exact:false}).waitFor()
  await panel.locator('summary').click()
  for(const job of decision.jobs)await panel.getByText(job,{exact:true}).waitFor()
  assert.equal(await panel.getByText((await label('客户端在途请求峰值'))+' 1',{exact:true}).count(),decision.jobs.length)
  await panel.getByRole('button',{name:await label('保存比较结论')}).click()
  await panel.getByText(await label('比较结论已保存。'),{exact:true}).waitFor()
  await selectLanguage('中文')
  const archive=page.getByText(await label('已保存的部署比较'),{exact:true}).locator('..')
  await archive.locator('summary').first().click()
  await archive.getByRole('button',{name:/model-0/}).click()
  await archive.getByText(await label('验收原件已核对'),{exact:false}).waitFor()
  const stored=archive.getByRole('region',{name:await label('同负载布局比较'),exact:true})
  await stored.getByText(await label('本批实测优选'),{exact:false}).waitFor()
  await stored.locator('summary').click()
  for(const job of decision.jobs)await stored.getByText(job,{exact:true}).waitFor()
  assert.ok(await stored.evaluate(el=>el.scrollWidth<=el.clientWidth+1))
  await archive.getByRole('button',{name:await label('供此任务对话引用')}).click()
  await archive.getByRole('button',{name:await label('撤销对话引用')}).click()
  await archive.getByRole('button',{name:await label('供此任务对话引用')}).waitFor()
  await stored.getByRole('button',{name:await label('查看验收任务')}).first().click()
  await main.getByRole('heading',{name:await label('校准后的推理试跑'),exact:true}).waitFor()
 }else if(measurement){
  for(const language of ['English','中文']){
   await selectLanguage(language)
   await verifyMeasurement(main)
  }
  const advice=await compare(),panel=await calibrationPlan(advice)
  const heading=panel.getByText(await label('匹配本次负载的校准回执'),{exact:true})
  await heading.click()
  await verifyMeasurement(heading.locator('..'))
  const trial=advice.getByRole('heading',{name:(await label('单卡推理'))+' · sglang',exact:true}).locator('..')
  await trial.getByText(measurement.job,{exact:true}).waitFor()
  await approve(trial,true)
  await main.getByRole('heading',{name:await label('校准后的推理试跑'),exact:true}).waitFor()
  await main.getByRole('button',{name:await label('开始任务'),exact:true}).waitFor()
 }else{
  const panel=await calibrationPlan(await compare())
  const target=panel.getByRole('heading',{name:'node-0 · GPU 0',exact:true}).locator('..')
  await approve(target,false)
  await main.getByText(await label('容量校准'),{exact:true}).waitFor()
  await main.getByRole('button',{name:await label('开始单次校准')}).waitFor()
  assert.equal(await main.getByRole('button',{name:await label('验收当前服务')}).count(),0)
  assert.equal(await main.evaluate(el=>el.scrollWidth<=el.clientWidth+1),true)
 }
 assert.deepEqual(errors,[])
}catch(error){
 console.error({errors,navigations},await page?.locator('body').innerText({timeout:2000}).then(text=>text.slice(-3800)).catch(()=>''))
 throw error
}finally{await browser.close()}
