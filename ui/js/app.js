import {customer,navigation} from './customer.js'
import {dashboard,sidebar,sections} from './dashboard.js'
import {get,inventory,save,recent,createRequest,decision} from './api.js'

const main = document.querySelector('main')
const message = document.querySelector('#message')
const view = {seat:'',ref:'',route:'home'}
let version = 0
let pending = false
let history = []
let timer
const requests = new Map()

function render() {
  history = view.route === 'find' ? recent() : []
  main.innerHTML = customer(view, history)
  const input = document.querySelector('#ref')
  if (input) input.value = view.ref
  for (const button of main.querySelectorAll('#confirm,#retry')) button.disabled = pending
  message.textContent = main.querySelector('h1')?.textContent || ''
}

function notice(text, refresh=false) {
  main.innerHTML = `<div class="wrap customer"><section class="panel narrow" role="status">
    <p>${text}</p>${refresh ? '<button id="refresh" class="button primary">Refresh</button>' : ''}
    </section></div>`
}

async function poll(id) {
  if (id !== version) return
  const route = view.route
  const path = {activity:'activity', tools:'demo'}[route] || 'status'
  try {
    if (!requests.has(path)) {
      requests.set(path, get(path).finally(()=>requests.delete(path)))
    }
    const data = await requests.get(path)
    if (id === version) main.innerHTML = dashboard(route,data)
  } catch {
    if (id === version) notice('Live observations unavailable. Retrying…')
  } finally {
    if (id === version) {
      timer = setTimeout(()=>poll(id),2500)
    }
  }
}

async function navigate() {
  const hash = location.hash.slice(1)
  if (hash === 'content') return main.focus()
  if (hash === 'summary' && view.route === 'seats') return document.querySelector('#summary')?.focus()
  const id = ++version
  clearTimeout(timer)
  const technical = Object.hasOwn(sections,hash)
  let route = technical || ['details','seats','review','result','find'].includes(hash) ? hash : 'home'
  if (route === 'review' && !view.seat) route = 'seats'
  if (route === 'result' && (!view.status || view.route === 'find' && !view.record)) route = 'find'
  view.route = route
  document.body.classList.toggle('technical',technical)
  document.querySelector('header').innerHTML = technical ? sidebar(route) : navigation(route)
  document.querySelector('footer').textContent = technical ? 'Live node and client observations' :
    'Live booking · Concert details and price are presentation data'
  document.title = 'Eventra · ' + route
  window.scrollTo(0,0)
  main.focus({preventScroll:true})
  notice('Loading…')
  if (technical) return poll(id)
  if (route === 'find') view.status = null
  if (route === 'details' || route === 'seats') {
    try {
      const seats = await inventory()
      if (id !== version) return
      view.seats = seats
      if (!seats.some(s => s.available && s.seat_id === view.seat)) view.seat = ''
    } catch {
      if (id === version) notice('Live availability is currently unavailable.',true)
      return
    }
  }
  render()
  if (route === 'result' && ['success','conflict'].includes(view.status)) {
    const data = await get('seats').catch(() => null)
    if (id !== version) return
    const count = document.createElement('small')
    count.textContent = data?.category === 'DEFINITIVE' && data.outcome === 'OK'
      ? data.response.seats.filter(s => s.available).length + ' seats currently available'
      : 'Updated availability unavailable'
    main.querySelector('.outcome').append(count)
  }
}

async function book(button) {
  if (pending) return
  let record
  try {
    record = button.id === 'retry' ? view.record : createRequest(view.seat)
    if (!record || !record.payload) return
  } catch {
    notice('Unable to save the request on this device. Enable browser storage before submitting.',true)
    return
  }
  if (button.id === "confirm") view.seat = ""
  pending = true
  const id = ++version
  button.disabled = true
  button.textContent = 'Checking booking…'
  const result = await get('bookings',record.payload).catch(()=>({category:'OUTCOME_UNKNOWN'}))
  const status = decision(result,true)
  view.referenceOutcome = result.category === 'DEPLOYMENT_CHANGED' ? 'Deployment changed. Reload the page.' : ''
  record.status = status
  try { save(record) } catch { message.textContent = 'Use Find Booking to check this reference.' }
  pending = false
  if (version !== id) {
    for (const b of main.querySelectorAll('#confirm,#retry')) b.disabled = false
    return
  }
  Object.assign(view,{record,status,seat:'',ref:record.payload.request_id,replayed:result.response?.replayed})
  if (location.hash === '#result') navigate()
  else location.hash = 'result'
}

async function lookup(ref) {
  const id = ++version
  notice('Looking up the exact reference…')
  const result = await get('lookup?request_id='+encodeURIComponent(ref)).catch(()=>({category:'UNAVAILABLE'}))
  if (id !== version) return
  const record = recent().find(r=>r.payload.request_id === ref)
  let status = decision(result,false)
  view.referenceOutcome = ''
  if (record?.status === 'unknown' || record?.status === 'reuse') {
    view.referenceOutcome = 'Reference lookup · ' + (result.outcome || result.category)
    status = record.status
  }
  Object.assign(view,{record,ref,status,replayed:false})
  render()
  document.querySelector('.outcome').scrollIntoView({block:'nearest'})
}

main.addEventListener('submit',e=>{
  e.preventDefault()
  lookup(document.querySelector('#ref').value)
})
main.addEventListener('click',async e=>{
  const button = e.target.closest('button')
  if (!button || button.disabled) return
  if (button.dataset.seat) {
    main.querySelector('.seat[aria-pressed="true"]')?.setAttribute('aria-pressed','false')
    button.setAttribute('aria-pressed','true')
    view.seat = button.dataset.seat
    document.querySelector('#selected').textContent = view.seat
    document.querySelector('#review').disabled = false
    message.textContent = view.seat + ' selected'
  }
  if (button.id === 'review') location.hash = 'review'
  if (button.id === 'refresh') navigate()
  if (button.id === 'confirm' || button.id === 'retry') book(button)
  if (button.dataset.index !== undefined) lookup(history[button.dataset.index].payload.request_id)
  if (button.id === 'copy') {
    try {
      await navigator.clipboard.writeText(view.ref)
      button.textContent = 'Copied'
    } catch { button.textContent = 'Select the reference above to copy' }
  }
})
window.addEventListener('hashchange',navigate)
navigate()
