export const sideName = side => side === 'east' ? '东库' : '西库';
const element = (tag, text) => Object.assign(document.createElement(tag), {textContent: text});

export function rows(section, values, emptyText) {
  section.replaceChildren();
  if (!values.length) {
    const cell = element('td', emptyText);
    cell.colSpan = section.closest('table').querySelectorAll('th').length;
    const line = document.createElement('tr');
    line.append(cell);
    section.append(line);
    return;
  }
  for (const fields of values) {
    const line = document.createElement('tr');
    line.append(...fields.map(value => element('td', value)));
    section.append(line);
  }
}

export function renderStore(section, tag, state, active) {
  section.classList.toggle('active', active);
  const heading = element('h2', sideName(tag));
  heading.append(Object.assign(element('span', active ? '当前权威' : '候选副本'), {className:'role'}));
  const stats = Object.assign(document.createElement('dl'), {className:'tallies'});
  for (const [key, label] of [['receipts', '确认'], ['queued', '待镜写'], ['positions', '分区']]) {
    const stat = document.createElement('div');
    stat.append(element('dt', label), element('dd', state[key] ?? '—'));
    stats.append(stat);
  }
  section.replaceChildren(heading, stats);
  if (state.unavailable) section.append(element('small', '暂时无法采样'));
}

const eventKinds = {promote: '移交读写权', reload: '热重载', promote_expired: '接替到期', promote_superseded: '接替被取代'};
const promoteStates = {waiting: '正在等候', promoted: '已接任', expired: '已到期', superseded: '已被取代'};

export function renderEvents(section, events) {
  rows(section, events.map(event => [new Date(event.effective_us / 1000).toLocaleTimeString('zh-CN'),
    eventKinds[event.kind] || event.kind, sideName(event.details.active), event.details.epoch, event.details.revision]),
  '还未发生切流或热重载。');
}

export function renderPromotes(section, promotes) {
  rows(section, promotes.map(item => [item.request_id, promoteStates[item.status] || item.status,
    item.epoch, item.wait_ms]), '还没有接替请求。');
}
