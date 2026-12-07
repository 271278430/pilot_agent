/** Run against the isolated native Host created by test_model_settings_host.py. */
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {createRequire} from 'node:module'

const {chromium}=createRequire(import.meta.url)(process.env.PILOT_TEST_PLAYWRIGHT)
const options={headless:true}
if(process.env.PILOT_TEST_CHROME)options.executablePath=process.env.PILOT_TEST_CHROME
const browser=await chromium.launch(options)
try{
 const page=await browser.newPage({locale:'en-US',viewport:{width:1280,height:850}})
 page.setDefaultTimeout(12000)
 // On a cold start the settings controls can be used before the first
 // session list arrives. Deliver the real response after opening the page.
 const releaseList=Promise.withResolvers()
 await page.route('**/api/session/list',async route=>{
  await releaseList.promise
  await route.continue()
 },{times:1})
 const settings=page.getByRole('button',{name:/^(Settings|设置)$/})
 const editor=page.locator('[data-pilot-host-settings="model"]')
 const edit=editor.getByRole('button',{name:/^(Edit |编辑 )second-fixture$/})
 async function openSettings(){
  // The ephemeral signed entry URL stays on stdin and out of the test output.
  try { await page.goto(JSON.parse(readFileSync(0,'utf8')).url) }
  catch(error){ throw new Error('Isolated model settings page failed to open ('+error.name+')') }
  await settings.click()
  await page.getByRole('button',{name:/^(Model settings|模型设置)$/}).click()
  await edit.waitFor()
 }
 try {
  await Promise.all([page.waitForRequest('**/api/session/list'),openSettings()])
 } finally {
  releaseList.resolve()
 }
 // A real selected conversation means the session list has been applied and
 // the native workspace restoration has committed on this fresh browser.
 await page.locator('[data-conversation-session][data-conversation-region="chat"]').waitFor({state:'attached'})
 await edit.click()
 const dialog=editor.getByRole('dialog')
 const name=dialog.getByLabel(/^(Display name|显示名称)$/i)
 await name.fill('Browser route')
 await dialog.getByRole('button',{name:/^(Save model|保存模型)$/}).click()
 await dialog.waitFor({state:'hidden'})
 await editor.getByRole('button',{name:/^(Apply configuration|同步配置)$/}).click()
 await editor.getByRole('status').filter({hasText:/Configuration applied|Configuration synchronized|配置已同步/i}).first().waitFor()
 await editor.getByRole('button',{name:/^(Edit |编辑 )Browser route$/}).click()
 await dialog.waitFor()
 assert(await name.evaluate(el=>document.activeElement===el))
 await page.keyboard.press('Escape')
 await dialog.waitFor({state:'hidden'})
 assert(await editor.isVisible())
 await page.getByRole('button',{name:/^(Close|关闭)$/}).click()
 const trigger=page.locator('.pilot-picker-trigger')
 if(!await trigger.count()){
  await page.getByRole('button',{name:/^(Choose workspace|选择工作区)$/}).click()
  await page.getByText('model-browser-fixture',{exact:true}).last().click()
 }
 await trigger.click()
 const picker=page.locator('.pilot-picker-panel')
 const row=picker.getByRole('button',{name:/^(Select |选择 )Browser route$/})
 await row.click()
 await page.waitForFunction(()=>document.querySelector('.pilot-picker-trigger')?.textContent.includes('Browser route'))
 await page.keyboard.press('Escape')
 assert.equal(await trigger.getAttribute('aria-expanded'),'false')
 const input=page.locator('[contenteditable="true"]:visible,textarea:visible').last()
 await input.fill('你能部署Qwen吗')
 await input.press('Enter')
 await page.getByText('原生消息协议已接收',{exact:true}).last().waitFor()
 console.log('Browser verified model editing, apply, dialog focus, session selection and streamed reply.')
}finally{
 await browser.close()
}
