import {request, explain} from './wire.js';
import {renderStore, renderEvents, renderPromotes, rows, sideName} from './panels.js';

const locate = id => document.getElementById(id);
const settings = locate('settings');
const lookup = locate('lookup');
let state, configRevision;
let editing = false, updating = false, polling = false;

function updateSettings() {
  if (editing || configRevision === state.revision) return;
  configRevision = state.revision;
  settings.elements.enabled.checked = Boolean(state.enabled);
  settings.elements.quota.value = state.quota;
  settings.elements.gap_ms.value = state.gap_ms;
}

async function refresh() {
  if (polling) return;
  polling = true;
  try {
    const data = await request('/span/watch');
    state = data.routing;
    locate('connection').textContent = '状态已更新';
    for (const side of ['east', 'west']) renderStore(locate(side), side, data.stores[side], state.active === side);
    locate('bridge-arrow').textContent = state.active === 'east' ? '⟶' : '⟵';
    locate('mirror').textContent = state.enabled ? '镜写已开启' : '镜写已暂停';
    locate('exchange').textContent = data.exchange.unavailable ? '消息流不可达' : `消息流在途 ${data.exchange.pending}`;
    locate('epoch').textContent = `纪元 ${state.epoch} · 配置版本 ${state.revision}`;
    locate('move').textContent = `移交至${sideName(state.active === 'east' ? 'west' : 'east')}`;
    locate('move').disabled = updating;
    settings.querySelector('button').disabled = updating;
    updateSettings();
    renderEvents(locate('events'), data.events);
    renderPromotes(locate('promotes'), data.promotes || []);
  } catch (error) {
    locate('connection').textContent = '状态暂不可用';
    locate('move').disabled = true;
    settings.querySelector('button').disabled = true;
  } finally { polling = false; }
}

async function control(path, body, success) {
  if (updating) return;
  updating = true;
  locate('move').disabled = true;
  settings.querySelector('button').disabled = true;
  try {
    await request(path, body);
    editing = false;
    locate('notice').textContent = success;
  } catch (error) {
    if (error.message === 'stale_settings') editing = false;
    locate('notice').textContent = explain(error);
  } finally {
    updating = false;
    await refresh();
  }
}

locate('refresh').onclick = refresh;
locate('move').onclick = async () => {
  if (updating) return;
  updating = true;
  locate('move').disabled = true;
  settings.querySelector('button').disabled = true;
  const requestId = 'desk-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 10);
  locate('notice').textContent = `接替请求 ${requestId} 正在等候合适窗口…`;
  try {
    const result = await request('/span/promote', {epoch: state.epoch, wait_ms: 4000, request_id: requestId});
    editing = false;
    locate('notice').textContent = result.replayed ? `接替请求 ${requestId} 此前已接任。` : '读写权已移交。';
  } catch (error) {
    locate('notice').textContent = explain(error);
  } finally {
    updating = false;
    await refresh();
  }
};
settings.oninput = () => { editing = true; };
settings.onsubmit = event => {
  event.preventDefault();
  control('/span/reload', {revision: configRevision, enabled: settings.elements.enabled.checked,
    quota: Number(settings.elements.quota.value), gap_ms: Number(settings.elements.gap_ms.value)}, '已在线更新镜写参数。');
};
lookup.onsubmit = async event => {
  event.preventDefault();
  const name = lookup.elements.namedItem('name').value;
  const shard = lookup.elements.namedItem('shard').value;
  try {
    const data = await request(`/span/position/${encodeURIComponent(name)}/${shard}?limit=16`);
    locate('position').textContent = `${sideName(data.served_by)} · 位置 ${data.position.offset_value} · 修订 ${data.position.revision}`;
    rows(locate('history'), data.history.map(r => [r.revision, r.offset_value, r.request_id]), '此分区尚无确认。');
  } catch (error) { locate('position').textContent = explain(error); }
};
refresh();
setInterval(refresh, 1700);
