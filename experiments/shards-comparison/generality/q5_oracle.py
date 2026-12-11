#!/usr/bin/env python3
"""Independent relational sliding-window oracle for deterministic Q5 count variant."""
import argparse
import json
from collections import Counter
from oracle import verify


def expected(rate, seconds, auctions, window_seconds, slide_seconds, high_rate=None, step_seconds=None):
    high_rate = rate if high_rate is None else high_rate
    step_seconds = seconds if step_seconds is None else step_seconds
    counts = Counter()
    width, slide = window_seconds * 1000, slide_seconds * 1000
    for offset in range(rate * step_seconds + high_rate * (seconds-step_seconds)):
        timestamp = (offset * 1000 // rate if offset < rate * step_seconds else
                     step_seconds * 1000 + (offset-rate*step_seconds) * 1000 // high_rate)
        latest = timestamp // slide * slide
        for start in range(latest, timestamp - width, -slide):
            counts[start, start + width, offset % auctions] += 1
    return (f'{start}\t{end}\t{key}\t{count}'
            for (start, end, key), count in sorted(counts.items()))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    for name in ['rate', 'seconds', 'auctions', 'window-seconds', 'slide-seconds']:
        parser.add_argument('--' + name, type=int, required=True)
    parser.add_argument('--high-rate', type=int)
    parser.add_argument('--step-seconds', type=int)
    parser.add_argument('--output', required=True)
    a = parser.parse_args()
    if (min(a.rate, a.seconds, a.auctions, a.window_seconds, a.slide_seconds) <= 0
            or a.window_seconds % a.slide_seconds or (a.high_rate is not None and a.high_rate <= 0)
            or (a.step_seconds is not None and not 0 < a.step_seconds <= a.seconds)):
        parser.error('Positive parameters and window divisible by slide required')
    result = verify(a.output, expected(a.rate, a.seconds, a.auctions,
                                       a.window_seconds, a.slide_seconds, a.high_rate, a.step_seconds), columns=4)
    print(json.dumps(result))
    raise SystemExit(0 if result['passed'] else 1)
