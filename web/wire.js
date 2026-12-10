export async function request(path, payload) {
  const options = payload ? {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)} : {};
  const response = await fetch(path, {...options, signal: AbortSignal.timeout(4500)});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'unexpected');
  return data;
}

const errors = {
  stale_epoch: '权威库已变更，请更新后重试。', stale_settings: '镜写参数已被更新，请刷新设置。',
  mirror_behind: '候选库还有待镜写确认，已保留当前权威库。',
  inflight_busy: '已有请求仍在确认，请稍后重试。', invalid_integer: '数值超出允许范围。',
  store_unavailable: '暂时无法连接存储。', invalid_subscription: '请检查订阅名。',
  position_changed: '分区位置已变化，请重新查询后再回拨。', offset_not_backward: '回拨目标必须低于当前位置。',
  rollback_identity_conflict: '该回拨请求号已用于另一次回拨。', unknown_rollback: '没有这条回拨记录。',
};
export const explain = error => errors[error.message] || '请求未完成，请刷新状态后重试。';
