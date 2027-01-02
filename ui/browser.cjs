const fs = require('node:fs')
const {spawn} = require('node:child_process')
const assert = require('node:assert/strict')
const {setTimeout: wait} = require('node:timers/promises')
const url = 'http://127.0.0.1:' + (process.argv[2] || '8028') + '/'
process.chdir(__dirname)
fs.mkdirSync('evidence',{recursive:true})
fs.mkdirSync('runs',{recursive:true})
const capture = fs.mkdtempSync('runs/browser-'+process.argv[3]+'-')
const chrome = spawn(process.env.CHROME_PATH || process.env.ProgramFiles+'/Google/Chrome/Application/chrome.exe', [
  '--headless=new','--remote-debugging-pipe','--no-first-run','--disable-background-networking',
  '--user-data-dir=' + fs.mkdtempSync(process.cwd()+'/evidence/profile-')
], {stdio:['ignore','ignore','ignore','pipe','pipe']})
const pending = new Map()
const errors = []
let sessionId, sequence = 0, buffer = ''
function send(method, params = {}) {
  return new Promise((resolve,reject) => {
    const id = ++sequence
    pending.set(id, {resolve,reject})
    chrome.stdio[3].write(JSON.stringify({id,method,params,sessionId}) + '\0')
  })
}
chrome.stdio[4].on('data', chunk => {
  buffer += chunk
  let end
  while ((end = buffer.indexOf('\0')) >= 0) {
    const {id, result, error, method, params} = JSON.parse(buffer.slice(0,end))
    buffer = buffer.slice(end+1)
    if (id) {
      const call = pending.get(id)
      pending.delete(id)
      if (!call) continue
      if (error) call.reject(error)
      else call.resolve(result)
    } else if (method === 'Runtime.exceptionThrown' ||
      method === 'Runtime.consoleAPICalled' && params.type === 'error' ||
      method === 'Network.loadingFailed' && !params.canceled ||
      method === 'Network.responseReceived' && params.response.status >= 400) {
      errors.push([method,params])
    }
  }
})
async function evaluate(expression) {
  const response = await send('Runtime.evaluate',{expression,awaitPromise:true,returnByValue:true,userGesture:true})
  if (response.exceptionDetails) throw Error(response.exceptionDetails.exception.description)
  return response.result.value
}
async function click(selector) {
  await evaluate('document.querySelector('+JSON.stringify(selector)+').click()')
  await wait(70)
}
const go = route => click('a[href="#'+route+'"]')
const choose = seat => click('[data-seat="'+seat+'"]')
const mode = id => click('[data-mode="'+id+'"]')
const has = text => evaluate('document.body.innerText.includes('+JSON.stringify(text)+')')
const readRef = () => evaluate('document.querySelector(".reference strong").innerText')
let label
async function shot(name) {
  await evaluate('Promise.all(Array.from(document.images, image => image.decode()))')
  await evaluate('document.fonts.ready')
  assert(await evaluate('Array.from(document.fonts).some(f => f.family === "Inter" && f.status === "loaded")'))
  await wait(180)
  const {cssContentSize: {width,height}} = await send('Page.getLayoutMetrics')
  assert.equal(await evaluate('document.documentElement.scrollWidth-document.documentElement.clientWidth'),0,'Overflow '+label+name)
  const {data} = await send('Page.captureScreenshot',{captureBeyondViewport:true, clip:{x:0,y:0,width,height,scale:1}})
  fs.writeFileSync(capture+'/'+label+'-'+name+'.png',Buffer.from(data,'base64'))
  console.log(label,name,width,height)
}
async function resize(width,height) {
  label = width+'x'+height
  await send('Emulation.setDeviceMetricsOverride',{width,height,deviceScaleFactor:1,mobile:width===390})
  await send('Emulation.setTouchEmulationEnabled',{enabled:width===390})
  await send('Page.navigate',{url:url+'#home'})
  await until('main h1')
  assert(await has('Nelum Pokuna Theatre, Colombo'))
  await shot('home')
}
async function book(seat) {
  await go('home')
  await go('seats')
  await choose(seat)
  await click('#review')
  await click('#confirm')
}
async function run() {
  console.log((await send('Browser.getVersion')).product)
  const {targetId} = await send('Target.createTarget',{url:'about:blank'})
  sessionId = (await send('Target.attachToTarget',{targetId,flatten:true})).sessionId
  for (const domain of ['Page','Runtime','Network']) await send(domain+'.enable')
  await send('Emulation.setScrollbarsHidden',{hidden:true})

  await resize(1440,900)
  await go('details')
  await until('#refresh')
  await shot('details')
  await go('seats')
  await until('.seat:enabled')
  const seat = await evaluate('document.querySelector(".seat:enabled").dataset.seat')
  await choose(seat)
  await shot('seats')
  await click('#review')
  await click('#confirm')
  await until('.success')
  const ref = await readRef()
  console.log('Browser confirmed', seat, ref)
  await until('.outcome > small:last-child')
  await shot('success')
  await send('Page.reload')
  await until('#ref')
  await search(ref)
  await shot('reload')
  await go('overview')
  await until('.topology')
  await shot('overview')
  await go('nodes')
  await until('tbody')
  await shot('nodes')
  await go('activity')
  await until('.log')
  assert(await has(ref))
  await shot('activity')
  await go('tools')
  if (process.argv[4] === 'normal') {
    await until('.monitor .panel')
    assert(await has('Laboratory actions are disabled'))
  } else {
    await until('.scenarios')
    assert(await has('Current lab readback'))
    assert(await has('ui/operator_lab.py --lab '+process.argv[3]))
  }
  await shot('tools')
  sessionId = undefined
  const browser = await send('Target.createBrowserContext')
  const tab = await send('Target.createTarget',{url:'about:blank',browserContextId:browser.browserContextId})
  sessionId = (await send('Target.attachToTarget',{targetId:tab.targetId,flatten:true})).sessionId
  for (const domain of ['Page','Runtime','Network']) await send(domain+'.enable')
  await resize(390,844)
  await go('find')
  await search(ref)
  assert(!await evaluate('document.querySelector(".outcome .event-line") !== null'))
  await shot('independent-lookup')
  await go('home')
  await go('seats')
  await until('.seat')
  assert(await evaluate('document.querySelector("[data-seat='+seat+']").disabled'))
  await shot('seats')
  const testPayload = await evaluate('({request_id:"Mixed-"+crypto.randomUUID(),client_id:crypto.randomUUID(),event_id:"event-1",seat_id:document.querySelector(".seat:enabled").dataset.seat})')
  const scope = await evaluate('fetch("/ui/session").then(r=>r.json()).then(s=>s.id)')
  const entry = {payload:testPayload,status:'unknown',time:Date.now()}
  await evaluate('localStorage.setItem("eventra.live.'+scope+'.request.'+testPayload.request_id+'",'+JSON.stringify(JSON.stringify(entry))+')')
  await send('Page.reload')
  await until('.seat')
  await go('find')
  await click('.recent')
  await until('#retry')
  assert.equal(await readRef(),testPayload.request_id)
  await shot('pending-fixture')
  const other = {...testPayload,client_id:crypto.randomUUID()}
  const submit = 'fetch("/ui/bookings",{method:"POST",headers:{"Content-Type":"application/json","X-Eventra-Deployment":'+JSON.stringify(scope)+'},body:JSON.stringify('+JSON.stringify(other)+')}).then(r=>r.json())'
  assert.equal((await evaluate(submit)).outcome,'CONFIRMED')
  await click('.recent')
  await until('#retry')
  assert(await has('Reference lookup · CONFIRMED'))
  assert(!await evaluate('!!document.querySelector(".success")'))
  await click('#retry')
  await until('.reuse')
  await shot('reuse')
  assert.equal(await readRef(),testPayload.request_id)
  const operation = await evaluate('fetch("/ui/activity").then(r=>r.json()).then(rows=>rows.find(r=>r.operation==="book"&&r.record_type==="operation_result"))')
  assert.equal(operation.request_id,testPayload.request_id)
  console.log('Pending fixture, missing then confirmed reference, original payload retry returned ID_REUSE',testPayload.request_id)
  await go('overview')
  await until('.topology')
  await shot('overview')
  await go('nodes')
  await until('tbody')
  await shot('nodes')
  assert.deepEqual(errors,[])
  console.log('PASS real HTTP, independent lookup, disabled seat, no browser errors or overflow')
}
async function search(ref) {
  await evaluate('document.querySelector("#ref").value='+JSON.stringify(ref))
  await click('#lookup button')
  await until('.success')
  assert.equal(await readRef(),ref)
}
async function until(selector) {
  for (let n=0;n<150;n++) {
    if (await evaluate('!!document.querySelector('+JSON.stringify(selector)+')')) return
    await wait(100)
  }
  throw Error(selector+' missing '+await evaluate('document.body.innerText.slice(0,300)'))
}
const watchdog = setTimeout(()=>{console.error('Timeout');chrome.kill();},180000)
run().catch(error=>{console.error(error,errors);process.exitCode=1}).finally(()=>{
  clearTimeout(watchdog)

  chrome.stdio[3].write(JSON.stringify({id:++sequence,method:'Browser.close'})+'\0')
})
