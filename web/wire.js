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
  unknown_group_receipt: '查无此组回执，可能整组未提交成功。',
  request_identity_conflict: '同一请求身份提交了不同正文，已拒绝。',
  revision_conflict: '组内某分区的预期修订已失效，整组未前进。',
  offset_not_forward: '组内某分区目标位置未超过当前位置，整组未前进。',
  invalid_group_size: '每组必须包含 2 到 8 个分区。',
  duplicate_group_shard: '同一组内分区号不能重复。',
};
export const explain = error => errors[error.message] || '请求未完成，请刷新状态后重试。';
