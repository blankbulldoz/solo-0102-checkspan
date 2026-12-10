import argparse
import json

from .rehearsal import exercise


def main():
    parser = argparse.ArgumentParser(description='在线切流演练')
    parser.add_argument('--lanes', type=int, default=8, choices=range(2, 17), metavar='2..16')
    parser.add_argument('--period-ms', type=int, default=42, choices=range(25, 201), metavar='25..200')
    parser.add_argument('--evidence', action='store_true', help='输出逐请求时序和双边账项')
    args = parser.parse_args()
    result = exercise(args.lanes, args.period_ms / 1000)
    if not args.evidence:
        result = {key: result[key] for key in
                  ('subscription', 'summary', 'windows', 'group_report', 'promotions')}
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
