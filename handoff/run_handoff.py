"""端到端交接：对指定运行目录执行定时回查、重发核验并生成交接表（单一计时窗口）。"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import report  # noqa: E402
import sweep as sweep_mod  # noqa: E402


def main(outdir):
    outdir = Path(outdir)
    # 计时起点严格取“第一份运行记录”的时间戳
    traffic = json.loads((outdir / '04_traffic_records.json').read_text())
    first_record_us = min(r['start_us'] for r in traffic['records'])
    window_start = time.time_ns() // 1000

    result = sweep_mod.sweep(outdir)
    resend = sweep_mod.resend_verification(outdir, result)
    text = report.main(outdir)

    window_end = time.time_ns() // 1000
    summary = {
        'first_running_record_us': first_record_us,
        'handoff_window_start_us': window_start,
        'handoff_window_end_us': window_end,
        'handoff_window_elapsed_seconds': round((window_end - window_start) / 1_000_000, 4),
        'first_record_to_table_end_seconds': round((window_end - first_record_us) / 1_000_000, 4),
        'identities_covered': result['timing']['identities_covered'],
        'sweep_elapsed_seconds': result['timing']['sweep_elapsed_seconds'],
        'within_60s_budget': (window_end - first_record_us) <= 60_000_000,
        'resend_all_duplicate_no_new_effect': resend['all_duplicate_no_new_effect'],
    }
    (outdir / '09_window_summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print('HANDOFF bytes:', len(text))


if __name__ == '__main__':
    main(sys.argv[1])
