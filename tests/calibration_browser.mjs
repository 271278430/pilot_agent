import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {createRequire} from 'node:module'

const {url,measuredJob}=JSON.parse(readFileSync(0,'utf8'))
const {chromium}=createRequire(import.meta.url)(process.env.PILOT_TEST_PLAYWRIGHT)
const browser=await chromium.launch({headless:true,executablePath:process.env.PILOT_TEST_CHROME})
try{
 const page=await browser.newPage({viewport:{width:1280,height:850}})
 const errors=[]
 page.on('pageerror',e=>errors.push(e.message))
 page.setDefaultTimeout(15000)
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
  const panel=page.getByRole('group',{name:await label('容量校准计划'),exact:true})
  await panel.locator('summary').first().click()
  return panel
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
  await section.getByText(measuredJob,{exact:true}).waitFor()
  await section.getByText(/Rank 0 → GPU 0/).waitFor()
  const heading=section.getByText(await label('阶段内采到的最大已用显存'),{exact:true})
  const ranges=heading.locator('..')
  if(!await ranges.evaluate(el=>el.open))await heading.click()
  await ranges.getByText('GPU 0 2300 MiB',{exact:false}).waitFor()
  await ranges.getByText('GPU 0 2400 MiB',{exact:false}).waitFor()
  await ranges.getByText(await label('无有效样本'),{exact:false}).waitFor()
  const body=await section.innerText()
  for(const key of ['分阶段显存峰值','阶段内显存采样不完整','采样窗口','有效样本','采样失败','最长采样空档'])assert.ok(body.includes(await label(key)),key)
  assert.equal(await section.evaluate(el=>el.scrollWidth<=el.clientWidth+1),true)
 }
 await page.setViewportSize({width:390,height:844})
 if(measuredJob){
  for(const language of ['English','中文']){
   await selectLanguage(language)
   await verifyMeasurement(main)
  }
  const panel=await compare()
  const heading=panel.getByText(await label('匹配本次负载的校准回执'),{exact:true})
  await heading.click()
  await verifyMeasurement(heading.locator('..'))
 }else{
  const panel=await compare()
  assert.equal(await panel.getByRole('button').count(),1)
  await (await button('提交校准申请')).click()
  await (await button('查看这份校准申请')).click()
  const focused=page.locator('section[tabindex="-1"]').filter({has:await button('批准此方案一次')})
  await focused.waitFor()
  assert.equal(await focused.evaluate(el=>el===document.activeElement),true)
  assert.match(await focused.innerText(),/node-0 · GPU 0/)
  assert.match(await focused.innerText(),/model-0.*image-0/)
  await focused.getByRole('button',{name:await label('批准此方案一次')}).click()
  await (await button('生成待启动任务')).click()
  await main.getByText(await label('容量校准'),{exact:true}).waitFor()
  await main.getByRole('button',{name:await label('开始单次校准')}).waitFor()
  assert.equal(await main.getByRole('button',{name:await label('验收当前服务')}).count(),0)
  assert.equal(await main.evaluate(el=>el.scrollWidth<=el.clientWidth+1),true)
 }
 assert.deepEqual(errors,[])
}finally{await browser.close()}
