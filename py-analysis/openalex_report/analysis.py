from itertools import groupby
from math import fsum
from pathlib import Path
from typing import NamedTuple

from .cache import ANALYSIS_PUBLICATION_INCREMENT, State, WriterSession
from .emergence import MIN_ORGANIZATION_WEIGHT, current_candidates, historical_cutoffs
from .kleinberg import burst_states, validate_parameters
from .periods import PeriodGrid, Point, last_completed_quarter, period_grid, share_over, year_and_quarter


SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
BURST_BOUNDS = [
    ("category_type", "String"), ("category_id", "UInt32"), ("burst_id", "UInt32"),
    ("start_year", "UInt16"), ("start_quarter", "UInt8"),
    ("end_year", "UInt16"), ("end_quarter", "UInt8"),
]


class Burst(NamedTuple):
    kind: str
    category_id: int
    burst_id: int
    start: int
    end: int
    peak: int
    peak_share: float
    peak_weight: float
    pre_burst_share: float

    @property
    def key(self) -> tuple[str, int, int]:
        return self.kind, self.category_id, self.burst_id

    @property
    def bounds(self) -> tuple:
        return (*self.key, *year_and_quarter(self.start), *year_and_quarter(self.end))


class AnalysisSummary(NamedTuple):
    series_count: int
    burst_count: int


def find_bursts(grid: PeriodGrid, s: float, gamma: float) -> tuple[list[tuple], list[Burst]]:
    validate_parameters(s, gamma)
    series = []
    bursts = []
    total_cs = fsum(grid.cs.values())
    if not total_cs:
        return series, bursts

    for kind, category_id in sorted(grid.categories):
        if fsum(grid.categories[kind, category_id].values()) < 30:
            continue
        observed = [point for point in grid.points((kind, category_id)) if point.cs]
        observations = [(point.cs, min(point.weight, point.cs)) for point in observed]
        background = fsum(successes for _, successes in observations) / total_cs
        series.append((kind, category_id, background))
        states = burst_states(observations, background, s, gamma)

        burst_id = 0
        for elevated, group in groupby(zip(states, observed), key=lambda item: item[0] > 0):
            if not elevated:
                continue
            interval = [point for _, point in group]
            burst_id += 1
            start, end = interval[0].period, interval[-1].period
            peak = max(interval, key=lambda point: point.weight / point.cs)
            before = [Point(period, grid.cs.get(period, 0), grid.categories[kind, category_id].get(period, 0.0))
                      for period in range(start - 4, start)]
            bursts.append(Burst(kind, category_id, burst_id, start, end, peak.period,
                                peak.weight / peak.cs, peak.weight, share_over(before)))
    return series, bursts


def weighted_median(groups: list[tuple[float, float]]) -> tuple[float, float]:
    total = fsum(weight for _, weight in groups)
    if total <= 0:
        return 0.0, 0.0
    cumulative = 0.0
    for value, weight in sorted(groups):
        cumulative += weight
        if cumulative >= total / 2:
            return value, total
    raise ValueError("Не удалось вычислить взвешенную медиану FWCI")


def read_sql(name: str) -> str:
    return (SQL_DIR / (name + ".sql")).read_text(encoding="utf-8")


def organization_windows(execute, grid: PeriodGrid, cutoffs: list[int]) -> list[tuple]:
    windows = sorted((item.topic_id, end) for end in cutoffs for item in (current_candidates(grid, end) or []))
    if not windows:
        return []
    bounds = sorted({end for _, end in windows})
    return execute(read_sql("weighted_works") + read_sql("emergence_organizations"), {
        "topic_ids": tuple(sorted({topic_id for topic_id, _ in windows})), "cutoffs": bounds,
        "windows": tuple(windows), "first": bounds[0] - 7, "last": bounds[-1],
        "min_weight": MIN_ORGANIZATION_WEIGHT,
    })


def rebuild_analysis(writer: WriterSession, state: State, *, s: float = 1.5, gamma: float = 1.0) -> AnalysisSummary:
    weighted_works = read_sql("weighted_works")
    writer.execute("INSERT INTO cache_period\n" + weighted_works + read_sql("period_topics"))
    writer.execute("INSERT INTO cache_period\n" + read_sql("period_subfields"))

    last_quarter = last_completed_quarter(state.snapshot_date)
    period_rows = writer.execute(
        "SELECT year, quarter, category_type, category_id, weight, share_percent "
        "FROM cache_period WHERE quarter > 0 AND toUInt32(year) * 4 + quarter - 1 <= %(last_quarter)s",
        {"last_quarter": last_quarter},
    )
    grid = period_grid(period_rows, quarterly_through=last_quarter)
    emergence_end = last_quarter - 1
    organizations = organization_windows(writer.execute, grid, [*historical_cutoffs(grid, emergence_end), emergence_end])
    if organizations:
        writer.execute("INSERT INTO cache_emergence_organizations VALUES",
                       [(state.revision + ANALYSIS_PUBLICATION_INCREMENT, *row) for row in organizations])
    candidates = current_candidates(grid, emergence_end)
    if candidates:
        writer.execute("INSERT INTO cache_geography\n" + weighted_works + read_sql("geography"),
                       {"last_quarter": emergence_end, "topic_ids": tuple(item.topic_id for item in candidates)})
    series, bursts = find_bursts(grid, s, gamma)
    summary = AnalysisSummary(len(series), len(bursts))
    if series:
        writer.execute("INSERT INTO cache_task3_series VALUES", series)
    if not bursts:
        return summary

    external = [{"name": "burst_bounds", "structure": BURST_BOUNDS, "data": [burst.bounds for burst in bursts]}]
    burst_works = weighted_works + read_sql("burst_works")
    params = {"fresh_from": last_quarter - 3}
    venues = {tuple(row[:3]): tuple(row[3:]) for row in writer.execute(
        burst_works + read_sql("burst_venues"), params, external_tables=external,
    )}
    fwci = {}
    for kind, category_id, burst_id, value, weight in writer.execute(
        burst_works + read_sql("burst_fwci"), params, external_tables=external,
    ):
        fwci.setdefault((kind, category_id, burst_id), []).append((value, weight))

    rows = []
    for burst in bursts:
        hhi, venue_weight, coverage, total_old = venues.get(burst.key, (0.0, 0.0, 0.0, 0.0))
        median, known_weight = weighted_median(fwci.get(burst.key, []))
        rows.append((*burst.bounds, *year_and_quarter(burst.peak), burst.peak_share, burst.peak_weight,
                     burst.pre_burst_share, hhi, venue_weight, coverage, median, known_weight, total_old))
    writer.execute("INSERT INTO cache_task3_bursts VALUES", rows)
    return summary
