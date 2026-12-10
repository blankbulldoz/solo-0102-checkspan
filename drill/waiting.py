"""等待式接替演练：一轮欠账在一秒左右开始恢复，一轮整段期限未恢复。

八路持续确认不停。两轮接替请求都带 4 秒等待期限与唯一请求号：
第一轮两个值班客户端同时发起，恢复后恰有一个接任，落选者得到明确结果；
第二轮期限届满未恢复，请求到期且纪元保持，恢复后重发也不得生效。
"""
import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from time import monotonic, sleep, time_ns
from uuid import uuid4

from .client import Client
from .control import reload_policy, wait_mirror, wait_until
from .observations import invariants, require
from .workload import Load

EXPIRY_ALLOWANCE_S = 0.25


def micros():
    return time_ns() // 1000


def p95(samples):
    ordered = sorted(samples)
    return ordered[ceil(len(ordered) * .95) - 1] if ordered else None


def promote(client, body):
    code, data, clock = client.call('/span/promote', body)
    return {'code': code, 'body': data, **clock}


def queued(client, side):
    return client.ok('/span/watch')['stores'][side].get('queued') or 0


def exercise(lanes, period, wait_ms):
    control = Client(timeout=8)
    run = 'wait-' + uuid4().hex[:10]
    load = Load(Client, run, lanes, period)
    marks = {'round_a': None, 'round_b': None, 'done': None}
    try:
        sleep(.4)
        # 第一轮：32 条欠账，镜写在接替请求发出 1 秒左右恢复
        marks['round_a'] = micros()
        reload_policy(control, False)
        side = control.ok('/span/watch')['routing']['active']
        wait_until(lambda: queued(control, side) >= 32)
        backlog_a = queued(control, side)
        epoch = control.ok('/span/watch')['routing']['epoch']
        desks = [Client(timeout=8), Client(timeout=8)]
        bodies = [{'epoch': epoch, 'wait_ms': wait_ms, 'request_id': f'{run}:lead-{tag}'}
                  for tag in ('a', 'b')]
        begin = monotonic()
        with ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(promote, desks[index], body) for index, body in enumerate(bodies)]
            sleep(1.0)
            reload_policy(control, True)
            answers = [future.result() for future in futures]
        waited_a = monotonic() - begin
        for desk in desks:
            desk.close()
        won = [answer for answer in answers if answer['code'] == 200]
        lost = [answer for answer in answers if answer['code'] == 409]
        require(len(won) == 1 and len(lost) == 1, f'同时接替应恰有一个生效: {answers}')
        won, lost = won[0], lost[0]
        require(won['body'].get('status') == 'promoted' and won['body']['epoch'] == epoch + 1,
                f'接任结果异常: {won}')
        require(lost['body'].get('error') == 'promote_superseded',
                f'落选请求应得到明确结果: {lost}')
        require(waited_a < wait_ms / 1000, f'恢复轮不应等到期限: {waited_a}')
        winner_id, loser_id = won['body']['request_id'], lost['body']['request_id']
        # 成功后重发：返回原结果，不得再次生效
        replay = promote(control, next(body for body in bodies if body['request_id'] == winner_id))
        require(replay['code'] == 200 and replay['body'].get('replayed') and
                replay['body']['epoch'] == epoch + 1 and
                replay['body']['effective_us'] == won['body']['effective_us'],
                f'重发应返回原结果且不再生效: {replay}')
        replay_lost = promote(control, next(body for body in bodies if body['request_id'] == loser_id))
        require(replay_lost['code'] == 409 and replay_lost['body'].get('error') == 'promote_superseded'
                and replay_lost['body'].get('replayed'), f'落选重发应返回原结果: {replay_lost}')
        # 控制记录：只有一次移交，落选有明确记载
        journal = control.ok('/span/watch')
        require(journal['routing']['epoch'] == epoch + 1, '纪元应只前进一次')
        events_a = [event for event in journal['events'] if event['effective_us'] >= marks['round_a']]
        require(sum(event['kind'] == 'promote' for event in events_a) == 1,
                f'控制记录应只有一次移交: {events_a}')
        require(sum(event['kind'] == 'promote_superseded' for event in events_a) == 1,
                f'控制记录应记载被取代的请求: {events_a}')
        views_a = {request_id: control.ok('/span/promote/' + request_id)
                   for request_id in (winner_id, loser_id)}
        require(views_a[winner_id]['status'] == 'promoted' and views_a[loser_id]['status'] == 'superseded',
                f'请求状态查询异常: {views_a}')
        # 第二轮：整段等待期限都没有恢复
        marks['round_b'] = micros()
        reload_policy(control, False)
        side = control.ok('/span/watch')['routing']['active']
        wait_until(lambda: queued(control, side) >= 32)
        backlog_b = queued(control, side)
        epoch = control.ok('/span/watch')['routing']['epoch']
        body_b = {'epoch': epoch, 'wait_ms': wait_ms, 'request_id': f'{run}:lead-c'}
        begin = monotonic()
        answer_b = promote(control, body_b)
        waited_b = monotonic() - begin
        require(answer_b['code'] == 409 and answer_b['body'].get('error') == 'promote_expired',
                f'期限届满应到期: {answer_b}')
        require(wait_ms / 1000 <= waited_b <= wait_ms / 1000 + EXPIRY_ALLOWANCE_S,
                f'到期判定应在期限后 250ms 内可查询: {waited_b}')
        require(control.ok('/span/watch')['routing']['epoch'] == epoch, '到期请求不得推进纪元')
        view_b = control.ok('/span/promote/' + body_b['request_id'])
        require(view_b['status'] == 'expired', f'期限后状态应为已到期: {view_b}')
        require(-50_000 <= view_b['resolved_us'] - view_b['deadline_us'] <= EXPIRY_ALLOWANCE_S * 1e6,
                f'到期落账超过期限后 250ms: {view_b}')
        # 恢复镜写后，过期请求重发也不得生效
        reload_policy(control, True)
        wait_mirror(control)
        replay_b = promote(control, body_b)
        require(replay_b['code'] == 409 and replay_b['body'].get('error') == 'promote_expired'
                and replay_b['body'].get('replayed'), f'恢复后过期请求不得生效: {replay_b}')
        require(control.ok('/span/watch')['routing']['epoch'] == epoch, '过期重发不得推进纪元')
        marks['done'] = micros()
    finally:
        records = load.finish()
    try:
        require(records and all(row['status'] == 200 for row in records), '首发确认不应失败')
        rounds = {}
        for name, low, high in (('recovery', marks['round_a'], marks['round_b']),
                                ('stalled', marks['round_b'], marks['done'])):
            samples = [row['ms'] for row in records if low <= row['start_us'] < high]
            require(samples, f'{name} 轮没有确认样本')
            rounds[name] = {'samples': len(samples), 'p95_ms': p95(samples)}
            require(rounds[name]['p95_ms'] <= 150, f'{name} 轮首发 P95 超过 150ms: {rounds[name]}')
        wait_mirror(control)
        stores = [control.ok('/span/inventory/' + side) for side in ('east', 'west')]
        summary = invariants(records, stores)
        step = max(1, len(records) // 24)
        reads = [control.ok('/span/receipt/' + row['sent']['request_id']) for row in records[::step]]
        require(all(stored == row['received']['receipt']
                    for stored, row in zip(reads, records[::step])), '已确认回执在随后读取中缺失或变化')
        for shard in sorted({row['sent']['shard'] for row in records}):
            position = control.ok(f'/span/position/{run}/{shard}')
            confirmed = sum(row['sent']['shard'] == shard for row in records)
            require(position['position']['revision'] == confirmed,
                    f'分区 {shard} 修订 {position["position"]["revision"]} 与确认数 {confirmed} 不符')
        journal = control.ok('/span/watch')
        return {'subscription': run, 'wait_ms': wait_ms,
                'backlog': {'recovery': backlog_a, 'stalled': backlog_b},
                'rounds': rounds,
                'simultaneous': {'winner': winner_id, 'loser': loser_id, 'waited_s': round(waited_a, 3),
                                 'answers': answers, 'replay': replay, 'views': views_a},
                'expired': {'request_id': body_b['request_id'], 'waited_s': round(waited_b, 3),
                            'view': view_b, 'replay': replay_b},
                'summary': summary,
                'events': [event for event in journal['events'] if event['effective_us'] >= marks['round_a']]}
    finally:
        control.close()


def main():
    parser = argparse.ArgumentParser(description='等待式接替演练')
    parser.add_argument('--lanes', type=int, default=8, choices=range(2, 17), metavar='2..16')
    parser.add_argument('--period-ms', type=int, default=42, choices=range(25, 201), metavar='25..200')
    parser.add_argument('--wait-ms', type=int, default=4000, choices=range(500, 10001), metavar='500..10000')
    args = parser.parse_args()
    print(json.dumps(exercise(args.lanes, args.period_ms / 1000, args.wait_ms), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
