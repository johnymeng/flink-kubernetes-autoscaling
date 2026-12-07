"""Checkpoint-conditioned refinement for an offline throughput forecast."""

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from math import exp, floor, isfinite, log1p
from statistics import median
from typing import Mapping, Sequence


@dataclass(frozen=True)
class Pressure:
    pending_bytes: int
    l0_files: int
    stall_micros: int


@dataclass(frozen=True)
class CounterFrame:
    sampled_at: float
    available_at: float
    records: int
    allocation: object
    pressure: Pressure | None = None


@dataclass(frozen=True)
class Checkpoint:
    triggered_at: float
    acknowledged_at: float | None
    completed: bool
    duration_seconds: float | None


@dataclass(frozen=True)
class CheckpointSnapshot:
    available_at: float
    events: Sequence[Checkpoint]


@dataclass(frozen=True)
class CheckpointProgress:
    available_at: float
    # Per vertex, the number of acknowledgements seen and the verified roster size.
    counts: Mapping[str, tuple[int, int]]


@dataclass(frozen=True)
class CheckpointWork:
    triggered_at: float
    available_at: float
    sync_seconds: float
    alignment_seconds: float
    async_seconds: float
    state_bytes: int


def _severity_weight(before: Pressure, current: Pressure) -> float:
    distance = abs(log1p(before.pending_bytes / 1e9) - log1p(current.pending_bytes / 1e9))
    distance += abs(before.l0_files - current.l0_files) / 20
    distance += abs(log1p(before.stall_micros / 1e6) - log1p(current.stall_micros / 1e6))
    return exp(-4 * distance)


def _weighted_median(values):
    ordered = sorted(values)
    halfway = sum(weight for _, weight in ordered) / 2
    cumulative = 0.0
    for rate, weight in ordered:
        cumulative += weight
        if cumulative >= halfway:
            return rate
    return ordered[-1][0]


def _progress_at(samples, cutoff):
    current = max(
        (observation for observation in samples if 0 <= cutoff - observation.available_at <= 2),
        key=lambda observation: observation.available_at,
        default=None,
    )
    return current.counts if current is not None else {}


def _work_distance(previous, current):
    return sum(abs(log1p(a) - log1p(b)) for a, b in zip(
        (previous.sync_seconds, previous.alignment_seconds, previous.async_seconds,
         previous.state_bytes / 1e9),
        (current.sync_seconds, current.alignment_seconds, current.async_seconds,
         current.state_bytes / 1e9),
    ))


def next_periodic_trigger(triggers: Sequence[float], interval: float) -> float:
    """Recover the periodic timer from recent on-time starts when they agree."""
    latest = triggers[-1]
    jitter = min(.1, interval / 20)
    for index in range(len(triggers) - 1, 0, -1):
        candidate = triggers[index]
        if latest - candidate > 2.5 * interval:
            break
        # A close pair one period apart is evidence for the timer phase. A
        # queued start can lie between timer ticks without resetting that phase.
        if any(abs(candidate - earlier - interval) <= jitter
               for earlier in triggers[:index]):
            periods = floor((latest - candidate + jitter) / interval) + 1
            return candidate + periods * interval
    return latest + interval


def refine_checkpoint_forecast(
    baseline_records_s: float,
    frames: Mapping[int, CounterFrame],
    snapshots: Mapping[int, CheckpointSnapshot],
    *,
    tick: int,
    issued_at: float,
    checkpoint_interval_seconds: float = 20,
    dispatch_delay_seconds: float = 0.5,
    horizon_seconds: float = 15,
    task_progress: Mapping[float, Sequence[CheckpointProgress]] | None = None,
    task_work: Sequence[CheckpointWork] = (),
    fixed_rate_clock: bool = False,
) -> float:
    """
    Blend the baseline with rates seen at the same phase of earlier checkpoints.

    Only data acquired by issuance from the current allocation can contribute. A
    candidate without an observed phase reference returns the baseline. The window
    begins one second after the forecast issue time, as in the archived Q8 replay.
    """
    if (not isfinite(baseline_records_s) or baseline_records_s < 0
            or not isfinite(issued_at) or not isfinite(horizon_seconds) or horizon_seconds <= 0
            or not isfinite(checkpoint_interval_seconds) or checkpoint_interval_seconds <= 0
            or not isfinite(dispatch_delay_seconds) or dispatch_delay_seconds < 0):
        raise ValueError("Invalid throughput estimate or checkpoint timing")
    current = frames.get(tick)
    if current is None or not current.sampled_at <= current.available_at <= issued_at:
        return baseline_records_s
    snapshot = next((
        snapshots[t] for t in range(tick, tick - 3, -1)
        if t in snapshots and snapshots[t].available_at <= issued_at
    ), None)
    if snapshot is None:
        return baseline_records_s
    events = sorted(
        (event for event in snapshot.events if event.triggered_at <= snapshot.available_at),
        key=lambda event: event.triggered_at,
    )
    if len(events) < 2:
        return baseline_records_s

    history = []
    for previous_tick in range(tick, tick - 220, -1):
        frame = frames.get(previous_tick)
        if frame is None or not frame.sampled_at <= frame.available_at <= issued_at:
            continue
        if frame.records < 0 or frame.allocation != current.allocation or (
                history and (frame.sampled_at >= history[-1].sampled_at
                             or frame.records > history[-1].records)):
            break
        history.append(frame)
    history.reverse()
    if len(history) < 2:
        return baseline_records_s
    times = [frame.sampled_at for frame in history]
    pressure_frames = sorted(
        (frame for frame in history if frame.pressure is not None),
        key=lambda frame: frame.available_at,
    )
    pressure_times = [frame.available_at for frame in pressure_frames]
    cycle_weights = {}
    for event in events:
        i = bisect_right(pressure_times, event.triggered_at) - 1
        if i >= 0 and event.triggered_at - pressure_times[i] <= 4 and current.pressure is not None:
            cycle_weights[event.triggered_at] = _severity_weight(
                pressure_frames[i].pressure, current.pressure
            )

    def counter_at(timestamp):
        i = bisect_left(times, timestamp)
        if i < len(times) and times[i] == timestamp:
            return history[i].records
        if i == 0 or i == len(times) or times[i] - times[i - 1] > 3:
            return None
        fraction = (timestamp - times[i - 1]) / (times[i] - times[i - 1])
        return history[i - 1].records + fraction * (history[i].records - history[i - 1].records)

    durations = [
        event.duration_seconds for event in events
        if event.completed and event.acknowledged_at is not None
        and event.acknowledged_at <= issued_at
        and event.duration_seconds is not None and event.duration_seconds > 0
    ]
    typical_duration = median(durations[-5:]) if durations else 0.0
    last = events[-1]
    if task_progress and not last.completed:
        active_progress = _progress_at(task_progress.get(last.triggered_at, ()), issued_at)
        checkpoint_age = issued_at - last.triggered_at
        for event in events[:-1]:
            donor_progress = _progress_at(
                task_progress.get(event.triggered_at, ()),
                event.triggered_at + checkpoint_age,
            )
            comparable = [abs(active_count / active_total - donor_count / donor_total)
                          for vertex, (active_count, active_total) in active_progress.items()
                          if vertex in donor_progress
                          for donor_count, donor_total in [donor_progress[vertex]]
                          if active_total == donor_total and 0 <= active_count <= active_total
                          and 0 <= donor_count <= donor_total and active_total > 0]
            if comparable:
                previous_weight = cycle_weights.get(event.triggered_at, 0.1)
                cycle_weights[event.triggered_at] = previous_weight * exp(
                    -4 * sum(comparable) / len(comparable)
                )
    completed_work = sorted(
        (work for work in task_work if times[0] <= work.triggered_at <= work.available_at <= issued_at),
        key=lambda work: work.triggered_at,
    )
    if completed_work:
        latest_work = completed_work[-1]
        for event in events[:-1]:
            previous = next((work for work in reversed(completed_work)
                             if work.available_at <= event.triggered_at), None)
            if previous is not None:
                previous_weight = cycle_weights.get(event.triggered_at, 0.1)
                cycle_weights[event.triggered_at] = previous_weight * exp(
                    -2 * _work_distance(previous, latest_work)
                )
    ready = last.acknowledged_at
    if not last.completed or ready is None or ready > issued_at:
        ready = max(issued_at, last.triggered_at + typical_duration)
    nominal = last.triggered_at + checkpoint_interval_seconds
    if fixed_rate_clock:
        same_allocation = [event.triggered_at for event in events if event.triggered_at >= times[0]]
        if same_allocation:
            nominal = next_periodic_trigger(same_allocation, checkpoint_interval_seconds)
    next_trigger = max(nominal, ready + dispatch_delay_seconds)
    start = issued_at + 1
    stop = start + horizon_seconds
    schedule = [last.triggered_at]
    while next_trigger < stop:
        schedule.append(next_trigger)
        next_trigger += max(checkpoint_interval_seconds, typical_duration + dispatch_delay_seconds)

    donor_cycles = [
        (a.triggered_at, b.triggered_at) for a, b in zip(events, events[1:])
        if a.triggered_at >= times[0] and b.triggered_at <= times[-1]
    ][-5:]
    if not donor_cycles:
        return baseline_records_s
    boundaries = [start, *(t for t in schedule if start < t < stop), stop]
    predicted_records = 0.0
    for left, right in zip(boundaries, boundaries[1:]):
        trigger = schedule[bisect_right(schedule, left) - 1]
        candidates = []
        for donor, donor_stop in donor_cycles:
            a, b = donor + left - trigger, donor + right - trigger
            if b > donor_stop + 0.5:
                continue
            before, after = counter_at(a), counter_at(b)
            if before is not None and after is not None and after >= before:
                candidates.append(((after - before) / (right - left),
                                   cycle_weights.get(donor, 0.1)))
        if not candidates:
            return baseline_records_s
        predicted_records += _weighted_median(candidates) * (right - left)
    return 0.5 * (baseline_records_s + predicted_records / horizon_seconds)
