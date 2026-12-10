export async function request(path, payload) {
  const options = payload ? {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)} : {};
  const response = await fetch(path, {...options, signal: AbortSignal.timeout(6000)});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'unexpected');
  return data;
}

const errors = {
  stale_epoch: '权威库已变更，请更新后重试。', stale_settings: '镜写参数已被更新，请刷新设置。',
  mirror_behind: '候选库还有待镜写确认，已保留当前权威库。',
  inflight_busy: '已有请求仍在确认，请稍后重试。', invalid_integer: '数值超出允许范围。',
  store_unavailable: '暂时无法连接存储。', invalid_subscription: '请检查订阅名。',
  promote_expired: '等待期限内未能接替，请求已到期，可重新发起。',
  promote_superseded: '已有其他接替先生效，本次请求未再生效。',
  promote_inflight: '相同请求仍在等候，请稍后在接替请求列表查看。',
  missing_request_id: '等待式接替需要唯一请求号。',
};
export const explain = error => errors[error.message] || '请求未完成，请刷新状态后重试。';
