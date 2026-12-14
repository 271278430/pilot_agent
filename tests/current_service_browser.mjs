import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {createRequire} from 'node:module'

const input=JSON.parse(readFileSync(0,'utf8'))
const {chromium}=createRequire(import.meta.url)(process.env.PILOT_TEST_PLAYWRIGHT)
const browser=await chromium.launch({headless:true,executablePath:process.env.PILOT_TEST_CHROME})
try{
  const page=await browser.newPage()
  page.setDefaultTimeout(20000)
  const errors=[]
  page.on('pageerror',e=>errors.push(e.message))
  if(input.recordedJob)await page.addInitScript(()=>{
    let latest=null,opened=0
    const Original=window.WebSocket
    window.WebSocket=class extends Original{
      constructor(...args){
        super(...args)
        this.addEventListener('open',()=>{latest=this;opened++})
      }
    }
    window.pilotReconnectProbe={
      opened:()=>opened,
      disconnect:()=>{if(latest?.readyState!==Original.OPEN)throw new Error('No active Host connection');latest.close(4000,'test reconnect');return opened},
    }
  })
  await page.goto(input.url)
  await page.getByRole('button',{name:/^(Inference tasks|推理任务)$/}).click()
  const main=page.locator('.infra-workspace main')
  await main.getByRole('heading',{name:input.title,exact:true}).waitFor()
  if(input.recordedJob){
    const receipt=main.getByRole('heading',{name:/^(已记录的独立验收|Recorded service acceptance)$/}).locator('..')
    await receipt.getByText(input.recordedJob,{exact:true}).waitFor()
    assert.equal(await receipt.locator('time').count(),1)
    const controls=main.locator('details').filter({has:page.locator('summary').filter({hasText:/^(在线服务与优化实验|Online serving and optimization experiments)$/})}).first()
    await controls.locator('summary').first().click()
    await controls.getByText(/^(诊断与占卡时间|Diagnostics and GPU allocation time)$/).or(controls.getByRole('alert')).first().waitFor({timeout:75000})
    assert.deepEqual(await controls.getByRole('alert').allTextContents(),[])
    await receipt.getByRole('button',{name:/^(核验当前实例|Verify running instance)$/}).click()
    await receipt.getByRole('alert').filter({hasText:/当前实例身份未核验通过|The running instance could not be verified/}).waitFor()
    assert.equal(await receipt.locator('time').count(),1)
  }else{
    const test=main.getByRole('button',{name:/^(验收当前服务|Test current service)$/})
    await test.click()
    await test.waitFor({state:'detached',timeout:75000})
  }
  await main.getByRole('heading',{name:input.title,exact:true}).waitFor()
  if(input.recordedJob){
    await page.getByRole('button',{name:/^(手动填写方案|Manually fill in the plan)$/}).click()
    async function chooseLanguage(language){
      await page.getByRole('button',{name:/^(Settings|设置)$/}).click()
      const settings=page.locator('[data-shortcut-modal="settings"]')
      await settings.getByRole('button',{name:/^(General|通用设置)$/}).click()
      const chooser=settings.locator('button[aria-haspopup="menu"]').filter({hasText:/^(中文|English)$/})
      if((await chooser.innerText()).trim()!==language){
        await chooser.click()
        await page.getByRole('menuitem',{name:language,exact:true}).click()
      }
      await page.keyboard.press('Escape')
      await settings.waitFor({state:'hidden'})
      await page.locator(language==='中文'?'html[lang="zh-CN"]':'html[lang="en"]').waitFor({state:'attached'})
    }
    for(const [language,label] of [['English','JIT compile jobs (1–4, optional)'],['中文','JIT 编译并发（1–4，可留空）']]){
      await chooseLanguage(language)
      const editor=page.locator('form.infra-editor'),field=page.getByLabel(label,{exact:true})
      const section=editor.locator('details').filter({has:field})
      if(!await section.evaluate(element=>element.open))await section.locator('summary').click()
      const pageSize=editor.getByLabel(language==='中文'?'SGLang KV 缓存页大小':'SGLang KV cache page size',{exact:true})
      await pageSize.waitFor()
      assert.deepEqual(await pageSize.locator('option').allTextContents(),[language==='中文'?'沿用镜像默认值':'Use the image default','1 token'])
      for(const value of ['1','']){
        await pageSize.selectOption(value)
        assert.equal(await pageSize.inputValue(),value)
      }
      for(const [value,valid] of [['1',true],['4',true],['5',false],['',true]]){
        await field.fill(value)
        assert.equal(await field.inputValue(),value)
        assert.equal(await field.evaluate(element=>element.checkValidity()),valid)
      }
    }
    const draft=page.getByLabel('JIT 编译并发（1–4，可留空）',{exact:true})
    await draft.fill('2')
    await page.waitForFunction(()=>window.pilotReconnectProbe.opened()>0)
    const generation=await page.evaluate(()=>window.pilotReconnectProbe.disconnect())
    await page.waitForFunction(previous=>window.pilotReconnectProbe.opened()>previous,generation)
    assert.equal(await draft.inputValue(),'2')
    await page.getByRole('button',{name:'历史记录',exact:true}).click()
    const history=page.locator('[data-pilot-history]')
    await history.locator('summary').filter({hasText:'评测协议与问题集'}).waitFor()
    assert.deepEqual(await history.getByRole('alert').allTextContents(),[])
    assert.equal(await page.locator('form.infra-editor').count(),0)
  }
  assert.deepEqual(errors,[])
}finally{await browser.close()}
