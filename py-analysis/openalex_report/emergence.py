from math import fsum
from typing import NamedTuple

from .periods import PeriodGrid, Point, quarter_number, share_over, year_and_quarter


MAX_PRIOR_SHARE = 0.0025
MIN_RECENT_WEIGHT = 500
MIN_GROWING_QUARTERS = 3


class Candidate(NamedTuple):
    topic_id: int
    prior_share: float
    recent_share: float
    recent_weight: float
    growing_quarters: int

    @property
    def increase(self) -> float:
        return self.recent_share - self.prior_share


def assess_window(grid: PeriodGrid, topics: dict[int, dict[int, float]], end: int) -> list[Candidate]:
    observations = [(period, grid.cs[period]) for period in range(end - 7, end + 1)]
    eligible = []
    for topic_id, weights in topics.items():
        points = [Point(period, cs, weights.get(period, 0.0)) for period, cs in observations]
        prior, recent = points[:4], points[4:]
        recent_weight = fsum(point.weight for point in recent)
        if recent_weight < MIN_RECENT_WEIGHT:
            continue
        prior_share = share_over(prior)
        recent_share = share_over(recent)
        if prior_share > MAX_PRIOR_SHARE or recent_share <= prior_share:
            continue
        growing = sum(after.share > before.share for before, after in zip(prior, recent))
        eligible.append(Candidate(topic_id, prior_share, recent_share, recent_weight, growing))
    return sorted(eligible, key=lambda item: (-item.increase, item.topic_id))


def candidate_data(item: Candidate) -> dict:
    return {"id": item.topic_id, "priorShare": item.prior_share, "recentShare": item.recent_share,
            "recentWeight": item.recent_weight, "growingQuarters": item.growing_quarters}


def validate_year(grid: PeriodGrid, topics: dict[int, dict[int, float]], year: int) -> dict:
    end = quarter_number(year, 4)
    ranked = assess_window(grid, topics, end)
    selected = [item for item in ranked if item.growing_quarters >= MIN_GROWING_QUARTERS]
    results = {}
    for item in ranked:
        weights = topics[item.topic_id]
        following = [Point(period, grid.cs[period], weights.get(period, 0.0)) for period in range(end + 1, end + 9)]
        first, second = share_over(following[:4]), share_over(following[4:])
        results[item.topic_id] = {**candidate_data(item), "firstYearShare": first, "secondYearShare": second,
                                  "sustained": min(first, second) > item.prior_share}
    return {"year": year, "candidates": [results[item.topic_id] for item in selected],
            "baselineSuccesses": sum(results[item.topic_id]["sustained"] for item in ranked[:len(selected)])}


def current_candidates(grid: PeriodGrid, end: int) -> list[Candidate] | None:
    if not all(grid.cs.get(period, 0) > 0 for period in range(end - 7, end + 1)):
        return None
    topics = {topic_id: weights for (kind, topic_id), weights in grid.categories.items() if kind == "topic"}
    return [item for item in assess_window(grid, topics, end) if item.growing_quarters >= MIN_GROWING_QUARTERS]


def emergence_data(grid: PeriodGrid, preliminary_quarter: int) -> dict:
    topics = {topic_id: weights for (kind, topic_id), weights in grid.categories.items() if kind == "topic"}
    end = preliminary_quarter - 1

    def covered(first: int, last: int) -> bool:
        return last <= end and all(grid.cs.get(period, 0) > 0 for period in range(first, last + 1))

    candidates = current_candidates(grid, end)
    current = None if candidates is None else {"end": end, "candidates": [candidate_data(item) for item in candidates]}

    years = []
    if grid.periods:
        first_year = year_and_quarter(grid.periods.start)[0] + 1
        last_year = year_and_quarter(end)[0] - 2
        for year in range(first_year, last_year + 1):
            cutoff = quarter_number(year, 4)
            if covered(cutoff - 7, cutoff + 8):
                years.append(validate_year(grid, topics, year))
    return {"maxPriorShare": MAX_PRIOR_SHARE, "minRecentWeight": MIN_RECENT_WEIGHT,
            "minGrowingQuarters": MIN_GROWING_QUARTERS, "current": current, "years": years}
