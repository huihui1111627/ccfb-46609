// Dashboard logic. Prefers SSE; falls back to 1s polling if EventSource
// cannot connect (strict proxies, file previews...).
const $ = (id) => document.getElementById(id);
const MIB = 1024 * 1024;

function fmtMib(b) {
  if (!b) return '0';
  return (b / MIB).toFixed(1) + 'MiB';
}
function fmtCPU(m) { return m + 'm'; }
function fmtDur(ns) {
  // Durations arrive as Go time.Duration nanoseconds.
  if (!ns || ns <= 0) return '—';
  const ms = ns / 1e6;
  if (ms < 1000) return ms.toFixed(0) + 'ms';
  const s = ms / 1000;
  if (s < 60) return s.toFixed(1) + 's';
  const m = Math.floor(s / 60);
  return m + 'm' + Math.round(s % 60) + 's';
}
function esc(s) {
  return String(s ?? '').replace(/[&<>"]/g, (c) =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
}
function deltaCell(v, suffix) {
  if (v === 0) return `<span class="delta-zero">±0 ${suffix}</span>`;
  return `<span class="delta-neg">${v} ${suffix}</span>`;
}
function tag(status) { return `<span class="tag ${esc(status)}">${esc(status)}</span>`; }

function renderLedger(snap) {
  const l = snap.ledger;
  const cpuPct = Math.min(100, ((l.allocated.cpuMilli + l.reservedInflight.cpuMilli) / l.capacity.cpuMilli) * 100);
  const memPct = Math.min(100, ((l.allocated.memBytes + l.reservedInflight.memBytes) / l.capacity.memBytes) * 100);
  const cls = (p) => p > 90 ? 'bad' : p > 70 ? 'warn' : '';
  $('ledger').innerHTML = `
    <div class="kv">
      <b>CPU 总量</b><span class="num">${fmtCPU(l.capacity.cpuMilli)}</span>
      <b>已生效分配</b><span class="num">${fmtCPU(l.allocated.cpuMilli)}</span>
      <b>在途预留(规则5)</b><span class="num">${fmtCPU(l.reservedInflight.cpuMilli)}</span>
      <b>可调度剩余</b><span class="num">${fmtCPU(l.free.cpuMilli)}</span>
      <b>CPU 水位</b><span class="bar"><i class="${cls(cpuPct)}" style="width:${cpuPct.toFixed(1)}%"></i></span>
      <b>内存总量</b><span class="num">${fmtMib(l.capacity.memBytes)}</span>
      <b>已生效分配</b><span class="num">${fmtMib(l.allocated.memBytes)}</span>
      <b>在途预留(规则5)</b><span class="num">${fmtMib(l.reservedInflight.memBytes)}</span>
      <b>可调度剩余</b><span class="num">${fmtMib(l.free.memBytes)}</span>
      <b>内存水位</b><span class="bar"><i class="${cls(memPct)}" style="width:${memPct.toFixed(1)}%"></i></span>
    </div>`;
}

function renderStats(snap) {
  const s = snap.stats;
  const cells = [
    ['提交请求', s.submitted], ['已生效', s.effective],
    ['暂时不足', s.temporary], ['不可能', s.impossible],
    ['拒绝(QoS等)', s.rejected], ['失败重试耗尽', s.failed],
    ['被新请求取代', s.superseded], ['组件重启', s.restarts],
    ['注入失败次数', s.injectedFailures],
    ['最大等待', fmtDur(s.maxWait)],
    ['累计等待', fmtDur(s.totalWait)],
    ['最大生效耗时', fmtDur(s.maxApply)],
  ];
  $('stats').innerHTML = cells.map(([k, v]) =>
    `<div class="stat"><div class="v">${esc(v)}</div><div class="k">${esc(k)}</div></div>`).join('');
}

function renderContainers(snap) {
  const tb = $('ctr-table').querySelector('tbody');
  tb.innerHTML = snap.containers.map((c) => {
    const d = c.roundingDelta;
    const inflight = c.inflight && c.inflightTarget
      ? `<span class="inflight-dot">● 调整中 →</span>
         <div class="reqdetail">CPU ${c.inflightTarget.request.cpuMilli}m / ${c.inflightTarget.limit.cpuMilli}m,
          内存 ${fmtMib(c.inflightTarget.request.memBytes)} / ${fmtMib(c.inflightTarget.limit.memBytes)}</div>`
      : '—';
    return `<tr>
      <td><b>${esc(c.name)}</b><div class="reqdetail">${esc(c.id)}</div></td>
      <td>${tag(c.status)}</td>
      <td><span class="tag ${esc(c.qos)}">${esc(c.qos)}</span></td>
      <td>${c.hotMemory ? '✔ 允许热调' : '✘ 变更需重启'}</td>
      <td class="num">${c.declared.request.cpuMilli}</td>
      <td class="num">${c.effective.request.cpuMilli}</td>
      <td class="num">${deltaCell(d.cpuRequestMilliDelta, 'm')}</td>
      <td class="num">${c.declared.limit.cpuMilli}</td>
      <td class="num">${c.effective.limit.cpuMilli}</td>
      <td class="num">${deltaCell(d.cpuLimitMilliDelta, 'm')}</td>
      <td class="num">${fmtMib(c.declared.request.memBytes)}</td>
      <td class="num">${fmtMib(c.effective.request.memBytes)}</td>
      <td class="num">${fmtMib(c.declared.limit.memBytes)}</td>
      <td class="num">${fmtMib(c.effective.limit.memBytes)}</td>
      <td>${c.restartCount} 次<div class="reqdetail">累计断网 ${fmtDur(c.cumulativeDowntime)}</div></td>
      <td>${inflight}</td>
    </tr>`;
  }).join('');

  // Keep the manual-request picker in sync, preserving selection.
  const sel = $('m-ctr');
  const prev = sel.value;
  sel.innerHTML = snap.containers.map((c) =>
    `<option value="${esc(c.id)}">${esc(c.name)} (${esc(c.id)})</option>`).join('');
  if (prev) sel.value = prev;
}

function specText(s) {
  return `CPU ${s.request.cpuMilli}m/${s.limit.cpuMilli}m · 内存 ${fmtMib(s.request.memBytes)}/${fmtMib(s.limit.memBytes)}`;
}

function renderRequests(snap) {
  const tb = $('req-table').querySelector('tbody');
  const rows = [...snap.requests].reverse();
  tb.innerHTML = rows.map((r) => {
    let note = '';
    if (r.status === 'Effective') {
      note = `生效: ${specText(r.effectiveSpec)}`;
    } else if (r.shortfall) {
      note = esc(r.shortfall.reason || r.reason);
    } else {
      note = esc(r.reason || '');
    }
    if (r.lastError) note += `<div class="reqdetail">最近错误: ${esc(r.lastError)}</div>`;
    return `<tr>
      <td><code>${esc(r.id)}</code></td>
      <td>${esc(r.containerId)}</td>
      <td>${tag(r.status)}</td>
      <td class="num">${r.attempts}/${3}</td>
      <td class="num">${fmtDur(r.waitDuration)}</td>
      <td class="num">${fmtDur(r.applyDuration)}</td>
      <td>${r.restarted ? '重启 ' + fmtDur(r.restartDowntime) : '—'}</td>
      <td class="wrap"><div>期望: ${specText(r.desiredSpec)}</div><div class="reqdetail">${note}</div></td>
    </tr>`;
  }).join('');

  const imp = snap.requests.filter((r) => r.status === 'Impossible');
  $('impossible-table').querySelector('tbody').innerHTML = imp.length ? imp.map((r) =>
    `<tr><td><code>${esc(r.id)}</code></td><td>${esc(r.containerId)}</td>
     <td class="wrap">${esc((r.shortfall && r.shortfall.reason) || r.reason)}</td></tr>`).join('')
    : '<tr><td colspan="3" style="color:var(--dim)">无</td></tr>';

  const tmp = snap.requests.filter((r) => r.status === 'Temporary' || r.status === 'Queued' || r.status === 'Applying');
  $('temp-table').querySelector('tbody').innerHTML = tmp.length ? tmp.map((r) =>
    `<tr><td><code>${esc(r.id)}</code></td><td>${esc(r.containerId)}</td>
      <td class="wrap">${esc((r.shortfall && r.shortfall.reason) || '等待调度')}</td>
      <td class="num">${tag(r.status)}</td></tr>`).join('')
    : '<tr><td colspan="4" style="color:var(--dim)">无</td></tr>';
}

function renderTimeline(snap) {
  const rows = [...snap.timeline].reverse();
  $('timeline').innerHTML = rows.map((e) => {
    const t = new Date(e.at);
    const hh = String(t.getHours()).padStart(2, '0');
    const mm = String(t.getMinutes()).padStart(2, '0');
    const ss = String(t.getSeconds()).padStart(2, '0');
    const ops = e.ops && e.ops.length
      ? `<ul class="ops">${e.ops.map((o) =>
          `<li><code>${esc(o.kind)}</code> @ ${esc(o.path)} = ${esc(o.value)}</li>`).join('')}</ul>`
      : '';
    return `<div class="tl-row">
      <span>${hh}:${mm}:${ss}</span>
      <span><code>${esc(e.requestId || '')}</code></span>
      <span>${esc(e.container)}</span>
      <span class="kind ${esc(e.kind)}">${esc(e.kind)}</span>
      <span>${esc(e.detail)}${ops}</span>
    </div>`;
  }).join('');
}

function renderRules(snap) {
  const r = snap.rules;
  const rows = [
    ['cpu.weight 换算', r.weightFormula],
    ['cpu.max 配额换算', r.quotaFormula],
    ['CFS 周期', r.cfsPeriodUs + 'µs'],
    ['配额取整粒度', r.quotaGranularityUs + 'µs（向下取整）'],
    ['内存页大小', r.memPageSize + ' 字节（memory.high/max 向下取整到整页）'],
    ['weight 范围', `[${r.weightMin}, ${r.weightMax}]`],
    ['两层写入顺序', '调大：先父层 slice 后容器；调小：先容器后父层；任一刻子层不得超过父层'],
    ['在途记账(规则5)', '调整中容器按 max(调大前, 调大后) 占用，未真正释放的资源不能再分配'],
    ['QoS(规则6)', 'Guaranteed: 请求=上限；Burstable: 不等且有声明；调整后等级变化即拒绝'],
  ];
  $('rules').innerHTML = rows.map(([k, v]) => `<b>${esc(k)}</b><span>${esc(v)}</span>`).join('');
}

let lastSnapshot = null;
function render(snap) {
  lastSnapshot = snap;
  $('clock').textContent = snap.at;
  $('paused-banner').classList.toggle('on', snap.paused);
  $('btn-pause').textContent = snap.paused ? '恢复模拟' : '暂停模拟';
  renderLedger(snap);
  renderStats(snap);
  renderContainers(snap);
  renderRequests(snap);
  renderTimeline(snap);
  renderRules(snap);
}

async function api(path, opts) {
  const res = await fetch(path, opts);
  if (!res.ok) throw new Error(path + ' -> ' + res.status);
  return res;
}
$('btn-pause').onclick = async () => {
  const p = !lastSnapshot?.paused;
  await api(p ? '/api/pause' : '/api/resume', { method: 'POST' });
};
$('btn-step').onclick = () => api('/api/step', { method: 'POST' }).catch(() => {});
$('btn-fail').onclick = () => api('/api/inject-failure', { method: 'POST' }).catch(() => {});
$('btn-restart').onclick = () => api('/api/agent-restart', { method: 'POST' }).catch(() => {});
$('btn-submit').onclick = async () => {
  const id = $('m-ctr').value;
  const body = {
    containerId: id,
    cpuReqMilli: Number($('m-cpereq').value),
    cpuLimitMilli: Number($('m-cpelim').value),
    memReqMiB: Number($('m-memreq').value),
    memLimitMiB: Number($('m-memlim').value),
  };
  try {
    const res = await fetch('/api/request', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    $('m-msg').textContent = res.ok ? `已提交 ${data.id}` : ('被拒绝: ' + (data.error || res.status));
    $('m-msg').style.color = res.ok ? 'var(--ok)' : 'var(--bad)';
  } catch (e) {
    $('m-msg').textContent = '提交失败: ' + e.message;
  }
};

// SSE with polling fallback.
function connect() {
  let pollTimer = null;
  try {
    const es = new EventSource('/api/events');
    es.onmessage = (ev) => render(JSON.parse(ev.data));
    es.onerror = () => {
      es.close();
      if (!pollTimer) pollTimer = setInterval(async () => {
        render(await (await fetch('/api/snapshot')).json());
      }, 1000);
    };
  } catch {
    pollTimer = setInterval(async () => {
      render(await (await fetch('/api/snapshot')).json());
    }, 1000);
  }
}
connect();
