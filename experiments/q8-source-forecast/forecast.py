"""Causal forecast of join input from the recorded Q8 source counters."""

from dataclasses import dataclass
from math import fsum, isfinite
from statistics import mean, median
from typing import Mapping, Sequence


@dataclass(frozen=True)
class SourceCounter:
    sampled_at: float
    records_out: int
    backlog_records: int | None = None
    backlog_sampled_at: float | None = None


@dataclass(frozen=True)
class SourceFrame:
    available_at: float
    # Include the job, task attempts, placement, and applied profiles of the entire flow.
    allocation: object
    sources: Mapping[str, SourceCounter]


@dataclass(frozen=True)
class ThroughputForecast:
    per_source_records_s: Mapping[str, float]
    history_seconds: int

    @property
    def join_records_s(self) -> float:
        return fsum(self.per_source_records_s.values())


def _source_estimate(
    history: Sequence[SourceCounter], horizon: int, checkpoint_period: int
) -> float:
    def rate(start: int, end: int) -> float:
        a, b = history[-start - 1], history[-end - 1]
        return (b.records_out - a.records_out) / (b.sampled_at - a.sampled_at)

    available = len(history) - 1
    sustained = rate(min(60, available), 0)
    same_phase = [
        rate(i * checkpoint_period - 1, i * checkpoint_period - horizon - 1)
        for i in range(1, 5)
        if i * checkpoint_period - 1 <= available
        and i * checkpoint_period >= horizon + 1
    ]
    phase = (sustained + median(same_phase)) / 2 if same_phase else sustained

    # A median of past horizon-length rates limits the effect of individual catch-up bursts.
    windows = [
        rate(offset + horizon, offset)
        for offset in range(min(120, available) - horizon + 1)
    ]
    trend = sustained
    if len(windows) > 1:
        center = (len(windows) - 1) / 2
        average = mean(windows)
        slope = fsum((center - i) * (value - average) for i, value in enumerate(windows)) / fsum(
            (i - center) ** 2 for i in range(len(windows))
        )
        trend = max(0.0, median(windows) + 0.5 * slope * (center + horizon))
    return (phase + trend) / 2


def forecast_sources(
    frames: Mapping[int, SourceFrame],
    *,
    tick: int,
    issued_at: float,
    offered_rates: Mapping[str, float],
    horizon_seconds: int = 15,
    checkpoint_period_seconds: int = 20,
    baseline_join_records_s: float | None = None,
) -> ThroughputForecast | None:
    """
    Forecast a future window starting one second after issuance from a one-second sample grid.

    The optional calibrated join baseline contributes half the estimate in proportion to the
    local source forecasts. A recent backlog measurement and the offered rate bound each
    generator's output. Return None on insufficient history.
    """
    if (
        not offered_rates
        or horizon_seconds <= 0
        or checkpoint_period_seconds <= 0
        or not isfinite(issued_at)
        or any(rate < 0 or not isfinite(rate) for rate in offered_rates.values())
        or (
            baseline_join_records_s is not None
            and (baseline_join_records_s < 0 or not isfinite(baseline_join_records_s))
        )
    ):
        raise ValueError("Invalid forecast timing, offered rates, or baseline")

    current = frames.get(tick)
    if (
        current is None
        or not isfinite(current.available_at)
        or current.available_at > issued_at
        or issued_at - current.available_at > 1
        or not offered_rates.keys() <= current.sources.keys()
        or any(
            not isfinite(current.sources[name].sampled_at)
            or current.sources[name].sampled_at > current.available_at
            or current.sources[name].records_out < 0
            for name in offered_rates
        )
    ):
        return None

    qualified = [current]
    for previous_tick in range(tick - 1, tick - 121, -1):
        newer = qualified[-1]
        older = frames.get(previous_tick)
        if (
            older is None
            or older.allocation != current.allocation
            or not isfinite(older.available_at)
            or older.available_at > newer.available_at
            or not offered_rates.keys() <= older.sources.keys()
            or any(
                not isfinite(older.sources[name].sampled_at)
                or not older.sources[name].sampled_at < newer.sources[name].sampled_at
                or older.sources[name].sampled_at > older.available_at
                or not 0 <= older.sources[name].records_out <= newer.sources[name].records_out
                for name in offered_rates
            )
        ):
            break
        qualified.append(older)

    history_seconds = len(qualified) - 1
    if history_seconds < min(10, horizon_seconds):
        return None
    estimates = {
        name: _source_estimate(
            [frame.sources[name] for frame in reversed(qualified)],
            horizon_seconds,
            checkpoint_period_seconds,
        )
        for name in offered_rates
    }
    local_total = fsum(estimates.values())
    if baseline_join_records_s is not None and local_total > 0:
        blend = (1 + baseline_join_records_s / local_total) / 2
        estimates = {name: rate * blend for name, rate in estimates.items()}
    for name, offered in offered_rates.items():
        sample = current.sources[name]
        backlog_at = sample.sampled_at if sample.backlog_sampled_at is None else sample.backlog_sampled_at
        if (sample.backlog_records is not None and sample.backlog_records >= 0
                and 0 <= issued_at - backlog_at <= 2):
            # Include records released after the backlog observation and before the forecast starts.
            release_lead = issued_at + 1 - backlog_at
            available = offered + (sample.backlog_records + offered * release_lead) / horizon_seconds
            estimates[name] = min(estimates[name], available)
    return ThroughputForecast(estimates, history_seconds)
