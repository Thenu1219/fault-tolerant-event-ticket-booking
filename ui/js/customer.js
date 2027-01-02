import { event } from './config.js'
import { icon, logo, link, rows, escapeText } from './components.js'

const heroPhoto = `<img class="photo" src="assets/naada-2027-home-hero.webp" width="1991" height="790" alt="${event.alt}">`
const eventPhoto = `<img class="photo" src="assets/naada-2027-event-details.webp" width="1672" height="941" alt="NAADA 2027 concert artwork showing a singer and musicians under golden lights">`
const eventLine = `<div class="event-line">${eventPhoto}<h3>${event.name}</h3></div>`
const details = [
  ['Date', event.date], ['Start time', event.time], ['Venue', event.venue]
]
const facts = `<div class="facts">${icon('calendar')} ${event.date}
  <span>${icon('clock')} ${event.time}</span>
  <span>${icon('pin')} ${event.venue}</span></div>`

export function navigation(route) {
  return `<nav class="bar wrap" aria-label="Customer portal">
    ${logo}
    <div class="links">
      <a href="#home" ${route === 'home' ? 'aria-current="page"' : ''}>Home</a>
      <a href="#find" ${route === 'find' ? 'aria-current="page"' : ''}>Find Booking</a>
    </div>
    <a class="dashboard-link" href="#overview">${icon('grid')} Dashboard</a>
  </nav>`
}

function home() {
  return `<div class="intro">
    <h1>Find your <em>next event.</em></h1>
    <p>A simpler way to discover and book live events.</p>
  </div>
  <section class="hero">
    ${heroPhoto}
    <div class="hero-copy">
      <div class="eyebrow">Indoor musical concert</div>
      <h2>${event.name}</h2>
      ${facts}
      <p>${event.description}</p>
      <div class="actions">
        ${link('seats', 'Book Tickets', 'primary', 'ticket')}
        ${link('details', 'Event Details', 'secondary')}
      </div>
    </div>
  </section>`
}

function eventDetails(state) {
  return `<a class="back" href="#home">${icon('back')} Home</a>
    <div class="columns">
      <article>${eventPhoto}
        <div class="eyebrow">Indoor musical concert</div>
        <h1>${event.name}</h1>
        <p>${event.description} The concert takes place in the main auditorium at Nelum Pokuna.</p>
        <h2>Venue</h2>
        <p>${icon('pin')} ${event.venue}</p>
      </article>
      <aside class="panel">
        <h2>Booking information</h2>
        ${rows([...details, ['Available seats', state.filter(s => s.available).length], ['Ticket price', event.price]])}
        ${link('seats', 'Select Seat')}
        <button class="button plain" id="refresh">Refresh seats</button>
        <small>Live availability · Display price only</small>
      </aside>
    </div>`
}

function progress(step) {
  return `<ol class="progress" aria-label="Booking progress">${['Select seat', 'Review', 'Result']
    .map((label, i) => `<li ${i === step ? 'aria-current="step"' : ''}>
      <b>${i < step ? icon('check') : i + 1}</b>${label}</li>`).join('')}</ol>`
}

function seatMap(state, selected) {
  const buttons = state.map(item => {
    const seat = escapeText(item.seat_id)
    const booked = !item.available
    return `<button class="seat" data-seat="${seat}" aria-label="${seat}${booked ? ', booked' : ''}"
      aria-pressed="${seat === selected}" ${booked ? 'disabled' : ''}>${seat}</button>`
  }).join('')
  return `${progress(0)}
    <div class="columns">
      <section class="panel map">
        <h1>Select your seat</h1>
        <div class="legend">
          <span>Available</span><span>Selected</span><span>Booked</span>
        </div>
        <div class="stage">Stage</div>
        <div class="seats" role="group" aria-label="Theatre seating">${buttons}</div>
        <a class="jump" href="#summary">Booking summary ${icon("arrow")}</a>
      </section>
      <aside class="panel summary" id="summary" tabindex="-1">
        <h2>Booking summary</h2>
        ${eventLine}
        ${rows([...details, ['Seat', `<strong id="selected">${escapeText(selected) || 'Choose a seat'}</strong>`], ['Ticket price', event.price]])}
        <button class="button primary" id="review" ${selected ? '' : 'disabled'}>Review Booking ${icon('arrow')}</button>
        <button class="button plain" id="refresh">Refresh seats</button>
        <small>Selection alone does not reserve a seat.</small>
      </aside>
    </div>`
}

function review(seat) {
  return `${progress(1)}
    <section class="panel narrow">
      <h1>Review booking</h1>
      <div class="event-line">${eventPhoto}<h2>${event.name}</h2></div>
      ${rows([...details, ['Selected seat', escapeText(seat)], ['Ticket price', event.price]])}
      <button class="button primary" id="confirm">Confirm Booking ${icon('check')}</button>
      ${link('seats', 'Change Seat', 'plain', 'back')}
    </section>`
}

const outcomes = {
  success: ['Booking confirmed','The backend confirmed this request.'],
  conflict: ['Seat already booked','Choose another seat to continue.'],
  unknown: ['Confirmation pending','The outcome is uncertain. Only an identical retry can verify this submission.'],
  missing: ['Booking not found','No stored decision was returned for this exact reference.'],
  unavailable: ['Service unavailable','Try this lookup again later.'],
  reuse: ['Reference already used','This ID belongs to another payload. Its lookup cannot verify this submission.'],
  invalid: ['Invalid request','Check the reference or return to seat selection.']
}

function result(view) {
  const {status, ref, record, replayed} = view
  const [title, description] = outcomes[status]
  const local = record && record.status !== 'reuse' && record.status !== 'invalid'
  const retry = record?.status === 'unknown'
  return `<section class="panel narrow outcome ${status}">
    <div class="symbol">${icon(status === 'success' ? 'check' : 'warning')}</div>
    <h1>${title}</h1><p>${description} ${replayed ? 'Previously stored result returned.' : ''}</p>
    ${view.referenceOutcome ? `<p>${escapeText(view.referenceOutcome)}</p>` : ''}
    ${local ? `<small>Request details saved on this device</small>${eventLine}
      ${rows([...details,['Seat',escapeText(record.payload.seat_id)],['Display price',event.price]])}` : ''}
    <div class="reference">Request reference <strong>${escapeText(ref)}</strong></div>
    <button class="button plain" id="copy">Copy Reference ${icon('copy')}</button>
    ${retry ? '<small>Original booking still unresolved</small><button class="button primary" id="retry">Retry same request</button>' : ''}
    ${status === 'conflict' || status === 'invalid' ? link('seats','Select another seat') : ''}
    ${view.route === 'find' ? '' : link('find','Find Booking',retry ? 'plain' : 'primary')}
    ${status === 'success' ? link('seats','Start another booking','plain') : ''}
  </section>`
}

export function customer(view, history = []) {
  const {route, seats, seat} = view
  let body
  if (route === 'home') body = home()
  if (route === 'details') body = eventDetails(seats)
  if (route === 'seats') body = seatMap(seats,seat)
  if (route === 'review') body = review(seat)
  if (route === 'result') body = progress(2) + result(view)
  if (route === 'find') body = `<div class="columns lookup">
    <section class="panel"><h1>Find booking</h1>
    <form id="lookup"><label for="ref">Booking request reference</label>
    <input id="ref" required autocomplete="off" spellcheck="false">
    <button class="button primary">Find Booking ${icon('arrow')}</button></form>
    <h2>Recent requests</h2><small>Saved on this device · Select to check live status</small>
    ${history.map((r,i) => `<button class="recent" data-index="${i}">
      <b>${escapeText(r.payload.seat_id)} · ${outcomes[r.status][0]}</b>
      <span>${escapeText(r.payload.request_id)}</span></button>`).join('') || '<p>No recent requests.</p>'}
    </section>${view.status ? result(view) : ''}</div>`
  return `<div class="wrap customer">${body}</div>`
}
