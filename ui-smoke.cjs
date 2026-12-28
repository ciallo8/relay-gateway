// Run with Playwright and local Chrome installed, from the repository root.
const { chromium } = require('playwright')
const { spawn } = require('node:child_process')
const assert = require('node:assert/strict')
const base = 'http://127.0.0.1:18767'
const env = { ...process.env, RELAY_CONFIG:'', REDIS_URL:'', DATABASE_URL:'sqlite+aiosqlite://',
  GATEWAY_KEYS:'demo-key', ADMIN_KEY:'demo-admin', RPM:'120', DAILY_LIMIT:'1000' }
async function check(){
  const server = spawn(process.platform==='win32'?'.venv/Scripts/python.exe':'python',
    ['-m','uvicorn','gateway:build','--factory','--port','18767'],{env, windowsHide:true})
  let browser
  try {
    await new Promise((resolve,reject)=>{
      const timer=setTimeout(()=>reject(Error('startup timeout')),20000)
      server.on('exit',()=>{clearTimeout(timer);reject(Error('server stopped'))})
      server.stderr.on('data',d=>{if(d.toString().includes('Uvicorn running')){
        clearTimeout(timer);resolve()
      }})
    })
    browser=await chromium.launch({channel:'chrome',headless:true})
    const page=await browser.newPage({viewport:{width:1280,height:920}})
    page.setDefaultTimeout(6000)
    for(let i=0;i<12;i++){
      const r=await page.request.post(base+'/v1/chat/completions',{
        headers:{authorization:'Bearer demo-key'},
        data:{model:'chat',messages:[{role:'user',content:'demo'}]}})
      assert.equal(r.status(),200)
    }
    await page.goto(base+'/admin')
    await page.fill('#secret','wrong')
    await page.click('button')
    await page.waitForSelector('#status:has-text("管理员密钥无效")')
    await page.fill('#secret','demo-admin')
    await page.click('button')
    await page.waitForSelector('#logs tr')
    assert.equal(await page.locator('#logs tr').count(),12)
    await page.screenshot({path:'dashboard.png'})
    await page.selectOption('#filter','issues')
    assert.equal(await page.locator('#logs tr').count(),0)
    await page.setViewportSize({width:390,height:850})
    assert(await page.evaluate(()=>document.documentElement.scrollWidth<=390))
    console.log('UI smoke passed')
  } finally {if(browser)await browser.close(); server.kill()}
}
check().catch(e=>{console.error(e);process.exitCode=1})
