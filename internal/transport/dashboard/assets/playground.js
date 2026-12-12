'use strict';

const player = {
  status: null, samples: [], selected: null, loading: null, busy: false,
  connected: false, nodes: new Map(), events: new Map(), chart: null
};
const canvas = $('playground-chart');
const cursor = $('playground-cursor');
const formatCount = new Intl.NumberFormat().format;
const formatWallTime = new Intl.DateTimeFormat(undefined, {timeStyle: 'medium'}).format;
const valueOf = value => value === null || value === undefined ? '—' : formatCount(value);
const elapsed = ms => {
  const seconds = ms / 1000;
  if (seconds < 60) return seconds.toFixed(1) + 's';
  return Math.floor(seconds / 60) + 'm ' + (seconds % 60).toFixed(1) + 's';
};

function renderPlaygroundNodes() {
  const {leader, replicas, fault, active} = player.status;
  for (const id of replicas) {
    if (!player.nodes.has(id)) {
      const card = el('article', undefined, 'playground-node');
      const heading = el('div', undefined, 'playground-node-title');
      const label = el('span');
      const name = el('strong');
      heading.append(name, label);
      const observation = el('p', undefined, 'caption');
      const actions = el('div', undefined, 'button-row');
      const brokerButton = el('button');
      brokerButton.type = 'button';
      brokerButton.addEventListener('click', () => changePlayground(
        player.status.fault?.kind === 'broker' && player.status.fault.target === id ? 'restart' : 'stop', id
      ));
      actions.append(brokerButton);
      const linkButton = el('button');
      linkButton.type = 'button';
      linkButton.addEventListener('click', () => changePlayground(
        player.status.fault?.kind === 'link' && player.status.fault.target === id ? 'heal' : 'cut', id
      ));
      actions.append(linkButton);
      card.append(heading, observation, actions);
      $('playground-nodes').append(card);
      player.nodes.set(id, {card, name, label, observation, brokerButton, linkButton});
    }
    const node = player.nodes.get(id);
    const stopped = fault?.kind === 'broker' && fault.target === id;
    const cut = fault?.kind === 'link' && fault.target === id;
    const unavailable = player.busy || !player.connected;
    const observed = state.cluster?.brokers.find(b => b.id === id);
    const partition = observed?.partitions?.find(p => p.topic === player.status.topic.topic);
    node.card.classList.toggle('offline', stopped);
    node.card.classList.toggle('isolated', cut);
    node.name.textContent = 'Broker ' + id + (id === leader ? ' · Leader' : ' · Follower');
    node.label.textContent = stopped ? 'Offline' : cut ? 'Link cut' : observed?.error ? 'Awaiting observation' : 'Online';
    node.observation.textContent = partition
      ? 'Log end ' + partition.leo + ' · ' + (observed.error || stopped ? 'last seen ' : 'at ') +
        formatWallTime(new Date(observed.lastSuccess))
      : 'Log end —';
    node.brokerButton.textContent = stopped ? 'Restart broker' : 'Stop broker';
    node.brokerButton.setAttribute('aria-label', (stopped ? 'Restart broker ' : 'Stop broker ') + id);
    node.brokerButton.disabled = unavailable || Boolean(fault && !stopped);
    node.linkButton.hidden = id === leader && !cut;
    node.linkButton.textContent = cut ? 'Heal link' : 'Cut link';
    node.linkButton.setAttribute('aria-label', (cut ? 'Heal link to broker ' : 'Cut link to broker ') + id);
    node.linkButton.disabled = unavailable || !active || Boolean(fault && !cut);
  }
}

function renderPlaygroundControls() {
  const {active, producing, fault, sendError, consumeError} = player.status;
  $('playground-traffic').textContent = producing ? 'Pause producer' : active ? 'Resume producer' : 'Start traffic';
  $('playground-traffic').disabled = player.busy || !player.connected;
  $('playground-fault').textContent = fault
    ? (fault.kind === 'link' ? 'Link cut to Broker ' : 'Broker stopped · ') + fault.target
    : 'No active fault';
  $('playground-operations').textContent = [
    sendError && 'Latest send failed. ' + sendError,
    consumeError && 'Latest poll failed. ' + consumeError
  ].filter(Boolean).join(' ');
  renderPlaygroundNodes();
}

function renderEvents() {
  const list = $('playground-events');
  const events = player.samples.filter(s => s.event);
  const ids = new Set(events.map(s => s.sequence));
  for (const [id, item] of player.events) {
    if (!ids.has(id)) {
      item.remove();
      player.events.delete(id);
    }
  }
  for (const sample of events) {
    if (!player.events.has(sample.sequence)) {
      const item = el('li');
      const button = el('button', elapsed(sample.elapsedMs) + ' · ' + sample.event);
      button.type = 'button';
      button.addEventListener('click', () => selectSample(sample.sequence));
      item.append(button);
      list.append(item);
      player.events.set(sample.sequence, item);
    }
    player.events.get(sample.sequence).firstChild.setAttribute('aria-pressed', String(player.selected === sample.sequence));
  }
}

function renderPlaygroundTimeline() {
  const latest = player.samples.at(-1);
  if (!latest) return;
  let selected = player.samples.find(s => s.sequence === player.selected);
  if (!selected && player.selected !== null) {
    selected = player.samples[0];
    player.selected = selected.sequence;
  }
  selected ??= latest;
  cursor.min = player.samples[0].sequence;
  cursor.max = latest.sequence;
  cursor.value = selected.sequence;
  cursor.disabled = player.samples.length < 2;
  cursor.setAttribute('aria-valuetext', elapsed(selected.elapsedMs) + ' · ' + (
    selected.waiting === null || selected.ready === null
      ? 'One or more backlogs unavailable'
      : selected.waiting + ' waiting for commit, ' + selected.ready + ' ready to consume'
  ));
  $('playground-live').disabled = player.selected === null;
  $('playground-moment').textContent = (player.selected === null ? 'Live' : 'Selected') + ' · ' + elapsed(selected.elapsedMs);

  for (const key of ['produced', 'logged', 'committed', 'consumed']) {
    $('stage-' + key).textContent = valueOf(selected[key]);
  }
  $('stage-outcomes').textContent = formatCount(selected.acknowledged) + ' acknowledged · ' +
    formatCount(selected.rejected) + ' rejected · ' + formatCount(selected.unknown) + ' unknown';
  const lastSeen = selected.logged === null ? 'Awaiting leader measurement' :
    'Broker ' + selected.observedLeader + ' · last seen ' + formatWallTime(new Date(selected.leaderSeen));
  $('stage-logged-note').textContent = selected.leaderAvailable ? 'Leader log' : lastSeen;
  $('stage-committed-note').textContent = selected.leaderAvailable ? 'Visible to the consumer' : lastSeen;
  $('backlog-waiting').textContent = valueOf(selected.waiting);
  $('backlog-ready').textContent = valueOf(selected.ready);
  renderEvents();
  drawBacklog(selected);
}

function drawBacklog(selected) {
  const ctx = canvas.getContext('2d');
  if (!ctx) return;
  const width = canvas.clientWidth, height = canvas.clientHeight;
  if (width < 60 || height < 60) return;
  const pixelRatio = window.devicePixelRatio || 1;
  if (canvas.width !== Math.round(width * pixelRatio) || canvas.height !== Math.round(height * pixelRatio)) {
    canvas.width = Math.round(width * pixelRatio);
    canvas.height = Math.round(height * pixelRatio);
  }
  ctx.setTransform(pixelRatio, 0, 0, pixelRatio, 0, 0);
  ctx.clearRect(0, 0, width, height);

  const samples = player.samples;
  const first = samples[0].elapsedMs;
  const end = Math.max(first + 1000, samples.at(-1).elapsedMs);
  const top = 15, bottom = height - 34, left = 49, right = width - 16;
  const timeToX = time => left + (time - first) / (end - first) * (right - left);
  const peak = samples.reduce((max, s) => Math.max(max, s.waiting ?? 0, s.ready ?? 0), 0);
  const step = Math.max(1, Math.ceil(peak / 4));
  const countToY = n => bottom - n / (step * 4) * (bottom - top);
  const colors = getComputedStyle($('playground'));
  const color = name => colors.getPropertyValue(name).trim();
  player.chart = {left, right, first, end};

  ctx.fillStyle = color('--muted');
  ctx.font = '11px monospace';
  ctx.textAlign = 'right';
  ctx.textBaseline = 'middle';
  ctx.strokeStyle = color('--line');
  for (let i = 0; i <= 4; i++) {
    const y = countToY(i * step);
    ctx.beginPath();
    ctx.moveTo(left, y);
    ctx.lineTo(right, y);
    ctx.stroke();
    ctx.fillText(formatCount(i * step), left - 7, y);
  }
  ctx.textBaseline = 'top';
  const ticks = width < 420 ? 3 : 5;
  for (let i = 0; i < ticks; i++) {
    const time = first + i * (end - first) / (ticks - 1);
    ctx.textAlign = i === 0 ? 'left' : i === ticks - 1 ? 'right' : 'center';
    ctx.fillText(elapsed(time), timeToX(time), bottom + 10);
  }

  // A selected fault includes both its start marker and its active interval.
  ctx.save();
  ctx.beginPath();
  ctx.rect(left, top, right - left, bottom - top + 1);
  ctx.clip();
  let faultStart = null;
  for (const s of samples) {
    if (s.fault && faultStart === null) faultStart = s.elapsedMs;
    if (!s.fault && faultStart !== null) {
      shadeFault(faultStart, s.elapsedMs);
      faultStart = null;
    }
    if (s.event) {
      ctx.fillStyle = color('--muted');
      ctx.fillRect(timeToX(s.elapsedMs) - 0.5, top, 1, 6);
    }
  }
  if (faultStart !== null) shadeFault(faultStart, samples.at(-1).elapsedMs);

  function shadeFault(start, stop) {
    ctx.fillStyle = color('--amber-soft');
    ctx.fillRect(timeToX(start), top, timeToX(stop) - timeToX(start), bottom - top);
    ctx.strokeStyle = color('--commit');
    ctx.setLineDash([3, 4]);
    for (const x of [timeToX(start), timeToX(stop)]) {
      ctx.beginPath();
      ctx.moveTo(x, top);
      ctx.lineTo(x, bottom);
      ctx.stroke();
    }
    ctx.setLineDash([]);
  }

  function drawSeries(field, stroke, dash) {
    ctx.strokeStyle = stroke;
    ctx.fillStyle = stroke;
    ctx.lineWidth = 2.5;
    ctx.setLineDash(dash);
    ctx.beginPath();
    let previous = null;
    for (const s of samples) {
      if (s[field] === null) {
        previous = null;
        continue;
      }
      const x = timeToX(s.elapsedMs), y = countToY(s[field]);
      if (previous !== null) {
        ctx.lineTo(x, previous);
        ctx.lineTo(x, y);
      } else {
        ctx.moveTo(x, y);
      }
      previous = y;
    }
    ctx.stroke();
    ctx.setLineDash([]);
    if (selected[field] !== null) {
      ctx.beginPath();
      ctx.arc(timeToX(selected.elapsedMs), countToY(selected[field]), 3, 0, 2 * Math.PI);
      ctx.fill();
    }
  }

  const x = timeToX(selected.elapsedMs);
  ctx.fillStyle = color('--muted');
  ctx.fillRect(x - 0.5, top, 1, bottom - top);
  drawSeries('waiting', color('--commit'), []);
  drawSeries('ready', color('--consume'), [5, 4]);
  ctx.restore();
}

function selectSample(sequence) {
  player.selected = sequence;
  renderPlaygroundTimeline();
}

async function loadPlayground(initial) {
  if (player.loading) return player.loading;
  player.loading = (async () => {
    const latest = player.samples.at(-1)?.sequence ?? 0;
    const query = new URLSearchParams({after: latest, run: player.status?.id ?? ''});
    const status = initial ?? await api('playground?' + query);
    if (player.status && status.id !== player.status.id) {
      player.samples = [];
      player.selected = null;
      player.events.clear();
      $('playground-events').replaceChildren();
    }
    player.status = status;
    player.connected = true;
    player.samples = player.samples.filter(s => s.sequence >= status.firstSequence).concat(status.samples);
    renderPlaygroundControls();
    renderPlaygroundTimeline();
  })();
  try {
    await player.loading;
  } finally {
    player.loading = null;
  }
}

async function changePlayground(action, target = 0) {
  if (player.busy || !player.connected) return;
  player.busy = true;
  renderPlaygroundControls();
  message('playground-message', '');
  try {
    await api('playground', {action, target});
  } catch (err) {
    message('playground-message', err.message, 'error');
  } finally {
    try {
      if (player.loading) await player.loading.catch(() => {});
      await loadPlayground();
    } catch (err) {
      player.connected = false;
      message('playground-message', 'Unable to refresh the player. ' + err.message, 'error');
    }
    player.busy = false;
    renderPlaygroundControls();
  }
}

async function watchPlayground() {
  try {
    const reconnecting = !player.connected;
    await loadPlayground();
    if (reconnecting) message('playground-message', '');
  } catch (err) {
    player.connected = false;
    renderPlaygroundControls();
    message('playground-message', 'Live measurements unavailable. ' + err.message, 'error');
  } finally {
    setTimeout(watchPlayground, 500);
  }
}

async function bootDashboard() {
  let initial;
  try {
    initial = await api('playground');
  } catch (err) {
    if (err.status === 404) {
      newSession();
      refresh();
    } else {
      $('session-status').textContent = 'Waiting for dashboard… ' + err.message;
      setTimeout(bootDashboard, 1000);
    }
    return;
  }

  document.documentElement.classList.add('is-playground');
  $('cluster-mode').textContent = 'DEDICATED LOCAL CLUSTER';
  $('playground-nav').hidden = false;
  $('page-title').textContent = 'mini-kafka playground';
  $('page-intro').textContent = 'Apply a fault during live traffic and follow the backlog through recovery.';
  $('playground-partition').textContent = initial.topic.topic + ' / Partition ' + initial.topic.partition;
  $('playground').hidden = false;
  $('playground-traffic').addEventListener('click', () => changePlayground(player.status.producing ? 'pause' : 'start'));
  $('playground-live').addEventListener('click', () => selectSample(null));
  cursor.addEventListener('input', () => selectSample(Number(cursor.value)));
  canvas.addEventListener('click', e => {
    if (!player.chart) return;
    const {first, end, left, right} = player.chart;
    const fraction = Math.max(0, Math.min(1, (e.offsetX - left) / (right - left)));
    const time = first + fraction * (end - first);
    const closest = player.samples.reduce((a, b) => Math.abs(b.elapsedMs - time) <= Math.abs(a.elapsedMs - time) ? b : a);
    selectSample(closest.sequence);
  });
  new ResizeObserver(renderPlaygroundTimeline).observe(canvas);
  await loadPlayground(initial);
  refresh();
  setTimeout(watchPlayground, 500);
}

bootDashboard();
