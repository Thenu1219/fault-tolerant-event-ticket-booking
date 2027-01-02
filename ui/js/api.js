const session = await fetch('/ui/session').then(r => r.json()).catch(() => null)
if (!session?.id) {
  document.querySelector('main').textContent = 'Deployment unavailable. Reload to reconnect.'
  throw new Error('Missing deployment identity')
}
const scope = 'eventra.live.' + session.id + '.'
const prefix = scope + 'request.'

export async function get(path, payload) {
  const response = await fetch('/ui/' + path, {
    signal: AbortSignal.timeout(path === 'status' ? 3500 : 13000),
    ...(payload && {method: 'POST', headers: {'Content-Type':'application/json','X-Eventra-Deployment':session.id}, body: JSON.stringify(payload)})
  })
  if (response.status === 409) return {category:'DEPLOYMENT_CHANGED'}
  if (response.status === 422) return {category:'INVALID_REQUEST'}
  if (!response.ok) throw Error('Gateway unavailable')
  return response.json()
}

export async function inventory() {
  const events = await get('events')
  if (events.category !== 'DEFINITIVE') throw Error('Event service unavailable')
  if (!events.response.events.some(e => e.event_id === 'event-1')) throw Error('Event unavailable')
  const result = await get('seats')
  if (result.category !== 'DEFINITIVE' || result.outcome !== 'OK') throw Error('Seats unavailable')
  return result.response.seats.sort((a,b) => a.seat_id.localeCompare(b.seat_id, 'en', {numeric:true}))
}

export function recent() {
  return Object.keys(localStorage).filter(k => k.startsWith(prefix))
    .map(k => JSON.parse(localStorage.getItem(k))).sort((a,b) => b.time - a.time)
}

export function save(record) {
  localStorage.setItem(prefix + record.payload.request_id, JSON.stringify(record))
}

export function createRequest(seat) {
  const client = localStorage.getItem(scope + 'client') || crypto.randomUUID()
  localStorage.setItem(scope + 'client', client)
  const payload = {request_id:crypto.randomUUID(), client_id:client, event_id:'event-1', seat_id:seat}
  const record = {payload, time:Date.now(), status:'unknown'}
  save(record)
  return record
}

export function decision(result, booking) {
  if (result.category === 'INVALID_REQUEST') return 'invalid'
  if (result.category !== 'DEFINITIVE') return booking ? 'unknown' : 'unavailable'
  const states = {CONFIRMED:'success', SEAT_ALREADY_BOOKED:'conflict', ID_REUSE:'reuse',
    EVENT_NOT_FOUND:'invalid', SEAT_NOT_FOUND:'invalid', REQUEST_NOT_FOUND:'missing'}
  if (Object.hasOwn(states, result.outcome)) return states[result.outcome]
  return booking ? 'unknown' : 'unavailable'
}
