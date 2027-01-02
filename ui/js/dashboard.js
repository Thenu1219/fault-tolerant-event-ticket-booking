import { escapeText as safe } from './components.js'
import { logo, icon } from './components.js'

export const sections = {
  overview: ['Overview', 'grid'],
  nodes: ['Node Status', 'nodes'],
  activity: ['Activity', 'pulse'],
  tools: ['Demo Tools', 'tools']
}
export function sidebar(route) {
  return `${logo}<nav aria-label="Dashboard">
    ${Object.entries(sections).map(([id,[label, symbol]]) =>
      `<a href="#${id}" ${route === id ? 'aria-current="page"' : ''}>${icon(symbol)}${label}</a>`).join('')}
    <a href="#home">${icon('back')}Return to Customer Portal</a>
  </nav>`
}

function overview(nodes) {
  const fresh = nodes.filter(n => n.observed)
  const leaders = fresh.filter(n => n.role === 'LEADER')
  const leader = leaders.length === 1 && fresh.every(n =>
    n.term === leaders[0].term && n.leader_id === leaders[0].node_id) ? leaders[0] : null
  const metrics = [
    ['Cluster size',nodes.length],['Observed leader',leader?.node_id ?? 'Uncertain'],
    ['Raft term',leader?.term ?? '—'],['Required majority',Math.floor(nodes.length/2)+1],
    ['Reachable nodes',fresh.length+' / '+nodes.length],['Commit index',leader?.commit_index ?? '—']
  ]
  return `<div class="condition">${fresh.length === nodes.length ? 'All nodes reporting' : 'Incomplete observations'}</div>
    <dl class="metrics">${metrics.map(([label,value])=>`<div><dt>${label}</dt><dd>${safe(value)}</dd></div>`).join('')}</dl>
    <section class="panel"><h2>Node topology</h2>
    <div class="topology">${nodes.map(n=>`<div class="${!n.observed ? 'Unreachable' : n.role === 'LEADER' ? 'Leader' : 'Healthy'}">
      ${icon('nodes')}<strong>${safe(n.node_id)}</strong><span>${safe(n.role || '—')}</span>
      <small>${n.observed ? 'Reachable' : 'Unreachable'}</small></div>`).join('')}</div>
    <p>HTTP reachability and reported leadership alone cannot establish quorum or commit authority.</p></section>`
}

function table(nodes) {
  const labels = ['Node','Role','Status','Term','Leader','Commit','Applied','Log','Lamport','Skew','Observed']
  return `<section class="panel"><table><thead><tr>${labels.map(l=>`<th>${l}</th>`).join('')}</tr></thead>
    <tbody>${nodes.map(n => {
      const values = [n.node_id,n.role,n.observed ? 'Fresh' : 'Unreachable',n.term,n.leader_id,
        n.commit_index,n.last_applied,n.last_log_index,n.lamport,null,
        n.observed ? new Date(n.observed).toLocaleTimeString() : null]
      return `<tr class="${n.observed ? 'Healthy' : 'Unreachable'}">${values.map((v,i)=>
        `<td data-label="${labels[i]}">${safe(v ?? '—')}</td>`).join('')}</tr>`
    }).join('')}</tbody></table><p>Unavailable values appear as dashes. Clock skew is unavailable in node status.</p></section>`
}

function log(records) {
  return `<p>Local BookingClient observations in reverse arrival order. Global ordering is unknown.</p>
    <ol class="log">${records.map(r=>`<li>
    <time>${safe((r.completed_at_utc || r.started_at_utc).slice(11,19))} UTC</time>
    <span>${safe(r.contacted_node || 'Client')}</span><b>#${safe(r.attempt_number ?? r.attempt_count ?? '—')}</b>
    <div>${safe(r.operation)} · ${safe(r.outcome || r.error || r.category || r.record_type)}
    <small>${safe(r.request_id || r.operation_id)}</small></div></li>`).join('') || '<li>No client activity yet.</li>'}</ol>`
}

function tools(data) {
  if (!data.lab) return '<section class="panel"><h2>Customer mode</h2><p>Laboratory actions are disabled.</p></section>'
  const actions = {
    race: 'Concurrent booking and identical replay',
    partition: 'Peer partition over real TCP',
    skew: 'Application clock and causal ordering',
    crash: 'Active leader crash and replica recovery',
    restore: 'Verify healing and clock reset'
  }
  return `<p>Run one command at a time from the repository root in PowerShell. The crash trial uses its own fresh cluster. Reports show the last recorded observations.</p>
    <section class="panel"><h2>Current lab readback</h2>
    ${data.nodes.map(n=>`<p>${safe(n.node)} · ${n.offset === null ? 'Clock unavailable' : safe(n.offset)+' ms'} · capture ${safe(n.capture ?? 'unavailable')} · ${safe(n.policy ? JSON.stringify(n.policy) : 'Policy unavailable')}</p>`).join('')}</section>
    <div class="scenarios">${Object.entries(actions).map(([action,title])=>{
      const item = data.report[action]
      return `<article class="panel"><h2>${title}</h2>
        <p><code>&amp; ./.venv/Scripts/python.exe -B ui/operator_lab.py --lab ${data.size} ${action}</code></p>
        <p><strong>${safe(item?.state || 'No evidence')}</strong></p>
        ${(item?.observations || []).map(line=>`<p>${safe(line)}</p>`).join('')}
        ${item ? `<p><small>${safe(item.utc)}<br>ui/runs/${safe(item.file)}</small></p>` : ''}
      </article>`
    }).join('')}</div>`
}

export function dashboard(route,data) {
  const pages = {overview, nodes:table, activity:log, tools}
  return `<div class="monitor"><div class="eyebrow">Eventra · Live</div>
    <h1>${sections[route][0]}</h1>${pages[route](data)}</div>`
}
