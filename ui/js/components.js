const paths = {
  calendar: 'M4 5h16v16H4z M8 3v4m8-4v4M4 10h16',
  clock: 'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0 M12 6v6l4 2',
  pin: 'M20 10c0 5-8 12-8 12S4 15 4 10a8 8 0 1 1 16 0 M15 10a3 3 0 1 1-6 0 3 3 0 1 1 6 0',
  arrow: 'M4 12h16m-7-7 7 7-7 7',
  back: 'M20 12H4m7-7-7 7 7 7',
  ticket: 'M2 6h20v4a2 2 0 0 0 0 4v4H2v-4a2 2 0 0 0 0-4z M15 6v2m0 3v2m0 3v2',
  grid: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  check: 'M4 12l5 5L20 6',
  nodes: 'M3 4h18v6H3z M3 14h18v6H3z M7 7h1m-1 10h1',
  pulse: 'M2 12h5l3-8 4 16 3-8h5',
  tools: 'M4 6h5m4 0h7M4 17h10m4 0h2 M9 4h4v4H9z M14 15h4v4h-4z',
  copy: 'M8 8h13v13H8z M16 5V3H3v13h2',
  warning: 'M12 3 2 21h20z M12 9v5m0 3v.1'
}

export function icon(name) {
  return `<svg aria-hidden="true" viewBox="0 0 24 24"><path d="${paths[name]}"/></svg>`
}

export const logo = '<a class="logo" href="#home"><img src="assets/ticket.svg" alt="">Eventra</a>'

export function link(route, label, style = 'primary', symbol = 'arrow') {
  return `<a class="button ${style}" href="#${route}">${label} ${icon(symbol)}</a>`
}

export function rows(entries) {
  return `<dl>${entries.map(([key, value]) =>
    `<div><dt>${key}</dt><dd>${value}</dd></div>`).join('')}</dl>`
}

export function escapeText(value) {
  const span = document.createElement('span')
  span.textContent = value
  return span.innerHTML.replaceAll('"', '&quot;').replaceAll("'", '&#39;')
}
