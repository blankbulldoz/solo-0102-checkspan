"""一体化流水线：重置 -> 八路演练(含切流/回切/注入) -> 60 秒窗口内回查+重发+出表。

计时口径：以八路客户端第一份运行记录的 start_us 为起点，交接表落盘为终点，
要求覆盖清单全部身份（>=24）且总窗口 <= 60 秒。
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rehearse  # noqa: E402
import report  # noqa: E402
import sweep as sweep_mod  # noqa: E402


def main():
    outdir, subscription, injected, records = rehearse.main()
    outdir = Path(outdir)
    first_record_us = min(r['start_us'] for r in records)

    window_start = time.time_ns() // 1000
    sweep_result = sweep_mod.sweep(outdir)
    resend = sweep_mod.resend_verification(outdir, sweep_result)
    text = report.main(outdir)
    window_end = time.time_ns() // 1000

    total_seconds = (window_end - first_record_us) / 1_000_000
    summary = {
        'subscription': subscription,
        'first_running_record_us': first_record_us,
        'handoff_table_written_us': window_end,
        'total_window_seconds': round(total_seconds, 4),
        'post_scenario_window_seconds': round((window_end - window_start) / 1_000_000, 4),
        'sweep_elapsed_seconds': sweep_result['timing']['sweep_elapsed_seconds'],
        'identities_covered': sweep_result['timing']['identities_covered'],
        'resend_candidates': resend['candidate_count'],
        'resend_all_duplicate_no_new_effect': resend['all_duplicate_no_new_effect'],
        'within_60s_budget': total_seconds <= 60,
        'meets_min_24_identities': sweep_result['timing']['identities_covered'] >= 24,
        'handoff_md': str(outdir / 'HANDOFF.md'),
    }
    (outdir / '09_window_summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if not (summary['within_60s_budget'] and summary['meets_min_24_identities']
            and summary['resend_all_duplicate_no_new_effect']):
        sys.exit('HANDOFF BUDGET CHECK FAILED')


if __name__ == '__main__':
    main()
