/** Reopen and continue an existing conversation after a real Host restart. */
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {createRequire} from 'node:module'

const input = JSON.parse(readFileSync(0, 'utf8'))
const {chromium} = createRequire(import.meta.url)(process.env.PILOT_TEST_PLAYWRIGHT)
const browser = await chromium.launch({headless: true, executablePath: process.env.PILOT_TEST_CHROME})
try {
  const page = await browser.newPage({locale: 'en-US', viewport: {width: 1280, height: 850}})
  const errors = []
  page.on('pageerror', error => errors.push(error.name))
  page.setDefaultTimeout(20000)
  // Keep the signed entry URL out of diagnostics.
  try { await page.goto(input.url) } catch (error) { throw new Error('Isolated history entry failed (' + error.name + ')') }
  const workspace = page.locator('[data-row-key="workspace:' + input.workspaceId + '"]')
  await workspace.waitFor()
  const row = page.locator('[data-row-key="session:' + input.sessionId + '"]')
  // Opening the Web initially selects its blank session and expands that
  // workspace asynchronously. Open the group after that selection settles.
  await page.locator('[data-conversation-session][data-conversation-region="chat"]').waitFor()
  if (await workspace.getAttribute('aria-expanded') === 'false') await workspace.getByText('chat-history-fixture', {exact:true}).click()
  try {
    await row.waitFor()
  } catch {
    const keys = await page.locator('[data-row-key]').evaluateAll(rows => rows.map(row => row.getAttribute('data-row-key')))
    throw new Error('Fixture session is missing from the sidebar (' + await workspace.getAttribute('aria-expanded') + ', ' + JSON.stringify(keys) + ')')
  }
  await row.click()
  const chat = page.locator('[data-conversation-session="' + input.sessionId + '"][data-conversation-region="chat"]')
  const userMessage = chat.getByText(input.greeting, {exact: true})
  const assistantMessage = chat.getByText(input.answer, {exact: true})
  await userMessage.waitFor()
  await assistantMessage.waitFor()
  assert.equal(await row.getAttribute('aria-selected'), 'true')
  assert.equal(await userMessage.count(), 1)
  assert.equal(await assistantMessage.count(), 1)
  const composer = chat.locator('[contenteditable="true"]:visible, textarea:visible').last()
  await composer.fill('谢谢')
  await composer.press('Enter')
  await chat.getByText('不客气。', {exact: true}).waitFor()
  assert.equal(await userMessage.isVisible(), true)
  assert.equal(await assistantMessage.isVisible(), true)
  assert.equal(await chat.getByRole('alert').count(), 0)
  assert.doesNotMatch(await page.locator('body').innerText(), /stored log is corrupt|corrupt stored log|raw log:|session\/restore-failed/i)
  assert.deepEqual(errors, [])
} finally {
  await browser.close()
}
