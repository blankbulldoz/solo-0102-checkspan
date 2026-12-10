import {request, explain} from './wire.js';
import {renderStore, renderEvents, rows, renderRewinds, sideName} from './panels.js';

const locate = id => document.getElementById(id);
const settings = locate('settings');
const lookup = locate('lookup');
const rewind = locate('rewind');
let state, configRevision;
let editing = false, updating = false, polling = false, seen = null;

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
    rewind.querySelector('button').disabled = updating || !seen;
    if (seen) locate('seen').textContent = `值班员所见：位置 ${seen.offset_value} · 修订 ${seen.revision}`;
    updateSettings();
    renderEvents(locate('events'), data.events);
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
  rewind.querySelector('button').disabled = true;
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
locate('move').onclick = () => control('/span/promote', {epoch: state.epoch}, '读写权已移交。');
settings.oninput = () => { editing = true; };
settings.onsubmit = event => {
  event.preventDefault();
  control('/span/reload', {revision: configRevision, enabled: settings.elements.enabled.checked,
    quota: Number(settings.elements.quota.value), gap_ms: Number(settings.elements.gap_ms.value)}, '已在线更新镜写参数。');
};
async function lookupSubmit() {
  const name = lookup.elements.namedItem('name').value;
  const shard = lookup.elements.namedItem('shard').value;
  try {
    const data = await request(`/span/position/${encodeURIComponent(name)}/${shard}?limit=16`);
    locate('position').textContent = `${sideName(data.served_by)} · 位置 ${data.position.offset_value} · 修订 ${data.position.revision}`;
    rows(locate('history'), data.history.map(r => [r.revision, r.offset_value, r.request_id]), '此分区尚无确认。');
    seen = {name, shard, ...data.position, epoch: data.served_epoch};
    locate('seen').textContent = `值班员所见：位置 ${data.position.offset_value} · 修订 ${data.position.revision}`;
    rewind.querySelector('button').disabled = updating;
    renderRewinds(locate('rewinds'), data.rollbacks);
  } catch (error) {
    seen = null;
    locate('position').textContent = explain(error);
    locate('seen').textContent = '先查询分区，再按所见位置回拨。';
    rewind.querySelector('button').disabled = true;
  }
}
lookup.onsubmit = event => {
  event.preventDefault();
  lookupSubmit();
};
rewind.onsubmit = async event => {
  event.preventDefault();
  if (!seen) return;
  const body = {request_id: rewind.elements.namedItem('request_id').value, subscription: seen.name,
    shard: Number(seen.shard), seen_revision: seen.revision, seen_offset: seen.offset_value,
    offset: Number(rewind.elements.namedItem('offset').value), epoch: seen.epoch};
  try {
    const data = await request('/span/rewind', body);
    const saved = data.rollback;
    locate('rewind-result').textContent = `已回拨：原位置 ${saved.from_offset}（修订 ${saved.from_revision}） 到位置 ${saved.to_offset}（修订 ${saved.to_revision}）${data.duplicate ? '，重复提交' : ''}。`;
    rewind.elements.namedItem('request_id').value = '';
    rewind.elements.namedItem('offset').value = '';
  } catch (error) {
    locate('rewind-result').textContent = explain(error);
  }
  await lookupSubmit();
};
refresh();
setInterval(refresh, 1700);
