'use strict';

const $ = id => document.getElementById(id);
const nodes = new Map();
const eventRows = new Map();
const clock = new Intl.DateTimeFormat(undefined, {hour: '2-digit', minute: '2-digit', second: '2-digit'});
const number = new Intl.NumberFormat();
const count = value => value == null ? '—' : number.format(value);
const brokerName = id => 'Broker ' + id;
let status, selectedFollower, selectedEvent, busy = false, connected = false, revision = 0;

function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text) node.textContent = text;
  return node;
}

function chip(node, label, tone = '') {
  node.textContent = label;
  node.dataset.tone = tone;
}

function showMessage(message) {
  const node = $('replication-message');
  node.hidden = !message;
  node.textContent = message;
}

function renderBrokers() {
  const {placement, brokers, fault} = status;
  if (!brokers.some(b => b.id === selectedFollower && b.id !== placement.leader)) {
    selectedFollower = brokers.find(b => b.id !== placement.leader)?.id;
  }
  for (const broker of brokers) {
    const id = broker.id;
    if (!nodes.has(id)) {
      const card = element('article', 'replication-broker');
      const top = element('div', 'replication-card-top');
      const role = element('span', 'replication-chip');
      top.append(element('h3', '', brokerName(id)), role);
      const health = element('p', 'caption');
      const actions = element('div', 'replication-card-actions');
      const inspect = element('button', '', 'Inspect follower');
      inspect.type = 'button';
      inspect.setAttribute('aria-label', 'Inspect follower ' + id);
      inspect.setAttribute('aria-controls', 'replication-follower-title');
      inspect.addEventListener('click', () => {
        selectedFollower = id;
        renderBrokers();
        renderFollower();
      });
      const control = element('button');
      control.type = 'button';
      control.addEventListener('click', () => {
        const stopped = status.fault?.kind === 'broker' && status.fault.target === id;
        change(stopped ? 'restart' : 'stop', id);
      });
      actions.append(inspect, control);
      card.append(top, health, actions);
      $('replication-brokers').append(card);
      nodes.set(id, {card, role, health, inspect, control});
    }

    const {card, role, health, inspect, control} = nodes.get(id);
    const leader = id === placement.leader;
    const stopped = fault?.kind === 'broker' && fault.target === id;
    card.dataset.selected = String(id === selectedFollower);
    card.dataset.leader = String(leader);
    chip(role, leader ? 'Leader' : 'Follower', leader ? 'leader' : '');
    const local = !broker.running ? 'Stopped' : broker.error ? 'No broker observation' : 'Running';
    health.textContent = local + ' · Controller: ' + (broker.online ? 'online' : 'offline');
    if (!connected) health.textContent += ' · stale';
    inspect.hidden = leader;
    inspect.setAttribute('aria-pressed', String(id === selectedFollower));
    control.textContent = stopped ? 'Restart' : 'Stop';
    control.setAttribute('aria-label', control.textContent + ' broker ' + id);
    control.classList.toggle('replication-stop', !stopped);
    control.disabled = busy || !connected || Boolean(fault && !stopped);
  }
}

function renderController() {
  const {placement, controllerAt, brokers} = status;
  chip($('controller-reachability'), connected ? 'Reachable' : 'Observation stale', connected ? 'up' : 'down');
  $('replication-leader').textContent = brokerName(placement.leader);
  $('replication-epoch').textContent = placement.leaderEpoch;
  $('replication-availability').textContent = placement.unavailable ? 'Unavailable' : 'Available';
  $('replication-context').textContent = placement.topic + ' / partition ' + placement.partition;
  $('controller-reachability').setAttribute('aria-label', 'Controller ' + (
    connected ? 'reachable' : 'observation stale'
  ) + ', observed ' + clock.format(new Date(controllerAt)));
  $('replication-heartbeats').replaceChildren(...brokers.map(b => {
    const item = element('li', 'replication-chip');
    chip(item, brokerName(b.id) + ' · ' + (b.online ? 'Online' : 'Offline'), b.online ? 'up' : 'down');
    return item;
  }));
}

function renderFollower() {
  const follower = status.brokers.find(b => b.id === selectedFollower);
  $('follower-inspected').textContent = follower ? brokerName(follower.id) : 'Select a follower';
  $('replication-leo').textContent = count(follower?.log?.logEndOffset);
  $('replication-lag').textContent = count(connected ? follower?.lag : null);
  $('replication-isr').textContent = !connected || follower?.inSync == null ? '—' : follower.inSync ? 'Yes' : 'No';
  const seen = follower?.log ? clock.format(new Date(follower.observedAt)) : '';
  const unavailable = !connected || follower?.error;
  $('replication-observation').textContent = seen
    ? (unavailable ? 'Log last seen at ' : 'Log observed at ') + seen + '. Lag compares fresh log ends in the same epoch.'
    : 'Waiting for a local log observation.';
}

function eventText(event) {
  const broker = brokerName(event.broker);
  switch (event.kind) {
    case 'stopped':
      return [broker + ' stopped', 'Broker stop applied in epoch ' + event.epoch + '.'];
    case 'offline':
      return ['Controller marked ' + broker + ' offline', 'The broker’s heartbeat deadline passed.'];
    case 'elected':
      return ['Leader elected · ' + broker, event.previousLeader === event.broker
        ? broker + ' resumed leadership in epoch ' + event.epoch + '.'
        : brokerName(event.previousLeader) + ' → ' + broker + ' · epoch ' + event.epoch];
    case 'restarted':
      return [broker + ' restarted', 'The broker registered a new session.'];
    default:
      return [broker, 'Epoch ' + event.epoch];
  }
}

function renderEvents() {
  const events = status.events;
  $('replication-empty').hidden = events.length > 0;
  const current = new Set(events.map(event => event.sequence));
  for (const [id, row] of eventRows) {
    if (!current.has(id)) {
      row.item.remove();
      eventRows.delete(id);
    }
  }
  if (!current.has(selectedEvent)) selectedEvent = null;
  const focus = selectedEvent ?? events.at(-1)?.sequence;
  for (const event of events) {
    if (!eventRows.has(event.sequence)) {
      const item = element('li');
      item.dataset.kind = event.kind;
      const time = element('time', '', clock.format(new Date(event.at)));
      time.dateTime = event.at;
      const [name, description] = eventText(event);
      const button = element('button', '', name);
      button.type = 'button';
      button.addEventListener('click', () => {
        selectedEvent = selectedEvent === event.sequence ? null : event.sequence;
        renderEvents();
      });
      const detail = element('small', '', description);
      item.append(time, button, detail);
      $('replication-events').prepend(item);
      eventRows.set(event.sequence, {item, button, detail});
    }
    const row = eventRows.get(event.sequence);
    row.button.setAttribute('aria-pressed', String(focus === event.sequence));
    row.detail.hidden = focus !== event.sequence;
  }
}

function render() {
  if (!status) return;
  const {active, producing, fault, placement, brokers} = status;
  const traffic = $('replication-traffic');
  traffic.textContent = producing ? 'Pause producer' : active ? 'Resume producer' : 'Start traffic';
  traffic.disabled = busy || !connected;
  const stoppedLeader = fault?.kind === 'broker' && fault.target === placement.leader;
  const leader = brokers.find(b => b.id === placement.leader);
  $('replication-fault').textContent = stoppedLeader
    ? leader?.online ? 'Awaiting heartbeat timeout' : 'Awaiting election'
    : fault ? (fault.kind === 'broker' ? 'Stopped: ' : 'Link cut: ') + brokerName(fault.target) : 'No active fault';
  chip($('replication-feed'), connected ? 'Live' : 'Stale', connected ? 'up' : 'down');
  renderBrokers();
  renderController();
  renderFollower();
  renderEvents();
}

async function refresh() {
  const request = ++revision;
  try {
    const next = await api('replication');
    if (request !== revision) return;
    if (!connected) showMessage('');
    status = next;
    connected = true;
  } catch (error) {
    if (request !== revision) return;
    connected = false;
    showMessage('Live observations unavailable. ' + error.message);
  }
  render();
}

async function change(action, target = 0) {
  if (busy || !connected) return;
  busy = true;
  ++revision;
  showMessage('');
  render();
  try {
    await api('playground', {action, target});
  } catch (error) {
    showMessage(error.message);
  } finally {
    await refresh();
    busy = false;
    render();
  }
}

async function poll() {
  if (!busy) await refresh();
  setTimeout(poll, 400);
}

$('replication-traffic').addEventListener('click', () => change(status.producing ? 'pause' : 'start'));
poll();
