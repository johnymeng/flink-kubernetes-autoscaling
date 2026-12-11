#!/usr/bin/env python3
"""Analyze declared calibration stages without joining counters across attempts."""
import argparse
import json
import math
from pathlib import Path


def metric(subtask, suffix):
    values = [m.get('value') for m in subtask.get('metrics', []) if m.get('id') == suffix]
    if not values:
        values = [m.get('value') for m in subtask.get('metrics', []) if m.get('id', '').endswith('.' + suffix)]
    if len(values) != 1:
        return None
    try:
        result = float(values[0])
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def observation(sample):
    sources = [(vid, v) for vid, v in sample.get('vertices', {}).items() if 'Custom Source:' in v['name']]
    joins = [(vid, v) for vid, v in sample.get('vertices', {}).items() if 'TumblingEventTimeWindows' in v['name']]
    if len(sources) != 2 or len(joins) != 1:
        return None
    source_values = {}
    for vid, vertex in sources:
        subs = vertex.get('subtasks', [])
        if len(subs) != 2 or {s['subtask'] for s in subs} != {0, 1}:
            return None
        for sub in subs:
            values = {key: metric(sub, key) for key in ('q8Offered', 'q8NextOffset', 'q8Backlog')}
            if any(value is None for value in values.values()):
                return None
            source_values[(vid, sub['subtask'])] = {**values, 'attempt': sub.get('attempt')}
    vid, join = joins[0]
    join_values = {}
    for sub in join.get('subtasks', []):
        value = metric(sub, 'numRecordsIn')
        if value is None or sub.get('status') != 'RUNNING':
            return None
        join_values[(vid, sub['subtask'])] = {'attempt': sub.get('attempt'), 'numRecordsIn': value}
    p = join.get('details', {}).get('parallelism')
    if not p or len(join_values) != p:
        return None
    return {'timestamp': sample['timestamp_epoch'], 'sources': source_values, 'join': join_values,
        'parallelism': p, 'checkpoints': sample.get('checkpoints', {}),
        'profiles': {key: req.get('appliedResourceProfile') for key, req in sample.get('requirements', {}).items()}}


def roster(point):
    return {key: value['attempt'] for group in ('sources', 'join') for key, value in point[group].items()}


def total(point, key):
    return sum(value[key] for value in point['sources'].values())


def analyze(directory, protocol):
    run = json.loads((directory / 'protocol.json').read_text())
    outcome = json.loads((directory / 'result.json').read_text()) if (directory / 'result.json').exists() else {}
    release = run['release_epoch_ms'] / 1000
    samples = [json.loads(line) for line in (directory / 'samples.jsonl').read_text().splitlines() if line.strip()]
    points = [point for sample in samples if (point := observation(sample)) is not None]
    points.sort(key=lambda point: point['timestamp'])
    plan = run['plan']
    declared_plan = protocol.get('plan_per_source')
    if declared_plan and plan != declared_plan:
        raise ValueError('Run plan differs from declared calibration protocol')
    warmup = protocol['warmup_seconds_per_stage']
    stages = []
    elapsed = 0
    output_exact = outcome.get('output', {}).get('passed') is True
    for index, stage in enumerate(plan.split(','), 1):
        seconds, person, auction = map(int, stage.split(':'))
        start, end = release + elapsed + warmup, release + elapsed + seconds
        elapsed += seconds
        measured = [point for point in points if start <= point['timestamp'] <= end]
        result = {'stage': index, 'total_offered_rate': 2 * (person + auction),
            'declared_interval_epoch': [start, end], 'usable_samples': len(measured),
            'status': 'insufficient_evidence', 'sustainable': False, 'output_exact_after_drain': output_exact}
        if len(measured) >= 2:
            first, last = measured[0], measured[-1]
            duration = last['timestamp'] - first['timestamp']
            changes = sum(roster(a) != roster(b) for a, b in zip(measured, measured[1:]))
            profiles_changed = any(point['profiles'] != first['profiles'] for point in measured[1:])
            missing_profiles = any(not point['profiles'] or any(v is None for v in point['profiles'].values()) for point in measured)
            checkpoint_ids = sorted({cp['id'] for point in measured
                if (cp := point['checkpoints'].get('latest', {}).get('completed'))
                and start * 1000 <= cp.get('trigger_timestamp', 0) <= end * 1000})
            qualified = duration >= 0.9 * (end - start) and not changes and not profiles_changed and not missing_profiles
            arrived = total(last, 'q8Offered') - total(first, 'q8Offered')
            logical_consumed = total(last, 'q8NextOffset') - total(first, 'q8NextOffset')
            backlog_change = total(last, 'q8Backlog') - total(first, 'q8Backlog')
            join_processed = None
            if not changes and set(first['join']) == set(last['join']):
                deltas = [last['join'][key]['numRecordsIn'] - first['join'][key]['numRecordsIn'] for key in first['join']]
                if all(delta >= 0 for delta in deltas):
                    join_processed = sum(deltas)
            qualified = qualified and arrived >= 0 and logical_consumed >= 0 and join_processed is not None
            max_sampling_gap = max(b['timestamp'] - a['timestamp'] for a, b in zip(measured, measured[1:]))
            boundary_band = 2 * (person + auction) * max_sampling_gap
            near_boundary = qualified and join_processed < arrived and arrived - join_processed <= boundary_band and abs(backlog_change) <= boundary_band
            sustainable = qualified and join_processed >= arrived and backlog_change <= 0 and bool(checkpoint_ids) and output_exact
            provisional = qualified and join_processed >= arrived and backlog_change <= 0 and bool(checkpoint_ids)
            result.update({'observed_interval_epoch': [first['timestamp'], last['timestamp']],
                'observed_seconds': duration, 'coverage_fraction': duration / (end - start),
                'parallelism': first['parallelism'], 'attempt_roster_changes': changes,
                'profiles_changed': profiles_changed, 'missing_profiles': missing_profiles,
                'completed_measurement_checkpoint_ids': checkpoint_ids,
                'arrival_delta': arrived, 'logical_source_offset_delta': logical_consumed,
                'source_backlog_start': total(first, 'q8Backlog'), 'source_backlog_end': total(last, 'q8Backlog'),
                'source_backlog_change': backlog_change,
                'join_processed_delta_same_attempts': join_processed,
                'join_processed_rate': join_processed / duration if join_processed is not None and duration else None,
                'arrival_inferred_seconds': arrived / (2 * (person + auction)) if person + auction else None,
                'join_processed_rate_arrival_clock': join_processed * 2 * (person + auction) / arrived if join_processed is not None and arrived > 0 else None,
                'qualified_measurement': qualified, 'sustainable': sustainable,
                'max_sampling_gap_seconds': max_sampling_gap,
                'near_boundary_service_deficit': near_boundary,
                'diagnostic_boundary_band_records': boundary_band,
                'measurement_uncertainty': 'MetricFetcher may reuse ~10-second-old snapshots despite ~3-second polls; per-task dumps and REST endpoints are asynchronous. Source offered delta divided by constant stage rate provides a second elapsed-time estimate. One collector-gap worth of arrivals is only a diagnostic band, not a freshness/error bound. Positive logical source backlog growth remains observed queue growth; strict sustainability is unchanged.',
                'provisional_service_criterion_without_output': provisional,
                'status': 'sustainable' if sustainable else ('output_unqualified' if provisional else ('not_sustainable_in_observed_window' if qualified and backlog_change > 0 and join_processed < arrived else ('near_boundary_service_deficit' if near_boundary else ('saturated_or_unstable' if qualified else 'insufficient_evidence'))))})
        stages.append(result)
    return {'run_id': run['run_id'], 'parallelism': run['parallelism'], 'plan': plan,
        'output_exact_after_drain': output_exact, 'run_passed': outcome.get('passed', False),
        'sample_errors': sum('error' in sample for sample in samples),
        'stages': stages,
        'limits': ['Join throughput uses deltas only within one unchanged source/join attempt roster.',
            'Source offsets are logical position snapshots; replayed positions are never summed across attempts.',
            'Backlog gauges omit in-flight network/operator buffers; join inputs provide additional processing evidence.',
            'Achieved offered-limited throughput is a capacity lower bound, not a capacity ceiling.',
            'No CPU-credit or storage parity claim follows from this file alone.']}


def compare(left, right):
    p1, p2 = (left, right) if left['parallelism'] == 1 else (right, left)
    if p1['parallelism'] != 1 or p2['parallelism'] != 2 or p1['plan'] != p2['plan']:
        raise ValueError('Comparison requires matched P1/P2 plan')
    lows = [stage['total_offered_rate'] for stage in p1['stages'] if stage['sustainable']]
    p2_lower_bound = max([stage['join_processed_rate'] for stage in p2['stages'] if stage['sustainable']] or [0])
    highs = [stage['total_offered_rate'] for stage in p1['stages']
        if stage.get('qualified_measurement') and not stage['sustainable'] and p1['output_exact_after_drain']
        and stage.get('join_processed_rate', float('inf')) < stage['total_offered_rate']
        and stage.get('source_backlog_change', 0) > stage.get('diagnostic_boundary_band_records', 0)
        and stage['total_offered_rate'] - stage.get('join_processed_rate', 0) > stage.get('diagnostic_boundary_band_records', 0) / stage.get('observed_seconds', 1)
        and stage['total_offered_rate'] <= 0.8 * p2_lower_bound
        and any(s['sustainable'] and s['total_offered_rate'] == stage['total_offered_rate'] for s in p2['stages'])]
    return {'qualified_low_candidates': lows, 'qualified_high_candidates': highs,
        'p2_achieved_capacity_lower_bound': p2_lower_bound,
        'useful_gap_demonstrated': any(low < high for low in lows for high in highs),
        'conclusion': 'Use only qualified low/high candidates; absence of a useful gap blocks a policy scaling comparison on this configuration.'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_directory', type=Path)
    parser.add_argument('--protocol', type=Path, required=True)
    parser.add_argument('--compare', type=Path, help='Other P1/P2 analysis JSON')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    result = analyze(args.run_directory, json.loads(args.protocol.read_text()))
    if args.compare:
        result['paired_comparison'] = compare(result, json.loads(args.compare.read_text()))
    encoded = json.dumps(result, indent=2)
    if args.output:
        args.output.write_text(encoded)
    print(encoded)
