from dataclasses import dataclass
from itertools import groupby
from math import fsum
from typing import NamedTuple

from .periods import PeriodGrid, Point, quarter_number, share_over, year_and_quarter


MAX_PRIOR_SHARE = 0.0025
MIN_RECENT_WEIGHT = 500
MIN_GROWING_QUARTERS = 3
MIN_ORGANIZATION_WEIGHT = 5
MIN_ORGANIZATION_COVERAGE = 0.70
MAX_COVERAGE_GAP = 0.10
VALIDATION_TOP = 10


class OrganizationWeights(NamedTuple):
    prior_count: int
    recent_count: int
    prior_weight: float
    recent_weight: float


@dataclass(frozen=True)
class OrganizationSignal:
    prior_count: int
    recent_count: int
    prior_coverage: float
    recent_coverage: float

    @property
    def comparable(self) -> bool:
        return (min(self.prior_coverage, self.recent_coverage) >= MIN_ORGANIZATION_COVERAGE
                and abs(self.prior_coverage - self.recent_coverage) <= MAX_COVERAGE_GAP + 1e-12)

    @property
    def grows(self) -> bool:
        return self.comparable and self.recent_count > self.prior_count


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


def following_shares(grid: PeriodGrid, weights: dict[int, float], end: int) -> tuple[float, float]:
    following = [Point(period, grid.cs[period], weights.get(period, 0.0)) for period in range(end + 1, end + 9)]
    return share_over(following[:4]), share_over(following[4:])


def current_candidates(grid: PeriodGrid, end: int) -> list[Candidate] | None:
    if not all(grid.cs.get(period, 0) > 0 for period in range(end - 7, end + 1)):
        return None
    topics = {topic_id: weights for (kind, topic_id), weights in grid.categories.items() if kind == "topic"}
    return [item for item in assess_window(grid, topics, end) if item.growing_quarters >= MIN_GROWING_QUARTERS]


def historical_cutoffs(grid: PeriodGrid, end: int, from_year: int | None = None) -> list[int]:
    if not grid.periods:
        return []
    first_year = year_and_quarter(grid.periods.start)[0] + 1
    last_year = year_and_quarter(end)[0] - 2
    cutoffs = (quarter_number(year, 4) for year in range(max(first_year, from_year or first_year), last_year + 1))
    return [cutoff for cutoff in cutoffs if cutoff + 8 <= end
            and all(grid.cs.get(period, 0) > 0 for period in range(cutoff - 7, cutoff + 9))]


def window_weight(weights: dict[int, float], end: int, quarters: int) -> float:
    return fsum(weights.get(period, 0) for period in range(end - quarters + 1, end + 1))


def past_peak(grid: PeriodGrid, weights: dict[int, float], end: int) -> float | None:
    shares = []
    for past_end in range(grid.periods.start + 3, end - 7):
        periods = range(past_end - 3, past_end + 1)
        weight = window_weight(weights, past_end, 4)
        if weight >= MIN_RECENT_WEIGHT and all(grid.cs.get(period, 0) > 0 for period in periods):
            shares.append(weight / fsum(grid.cs[period] for period in periods))
    return max(shares, default=None)


@dataclass(frozen=True)
class TopicSignals:
    candidate: Candidate
    freshness: float
    past_share: float | None
    organization: OrganizationSignal | None

    @property
    def returning(self) -> bool:
        return self.past_share is not None and self.past_share >= self.candidate.recent_share

    def data(self) -> dict:
        org = self.organization
        return {
            **candidate_data(self.candidate), "freshness": self.freshness, "pastShare": self.past_share,
            "organizations": None if org is None else {
                "priorCount": org.prior_count, "recentCount": org.recent_count,
                "priorCoverage": org.prior_coverage, "recentCoverage": org.recent_coverage, "comparable": org.comparable,
            },
        }


def _ranks(values: dict[int, float]) -> dict[int, int]:
    """Twice the average rank of each tie group. All signals rank the same topics."""
    ranks = {}
    offset = 0
    for _, tied in groupby(sorted(values, key=values.__getitem__), values.__getitem__):
        ids = list(tied)
        ranks.update(dict.fromkeys(ids, 2 * offset + len(ids) - 1))
        offset += len(ids)
    return ranks


def rank_topics(grid: PeriodGrid, candidates: list[Candidate], end: int,
                organizations: dict[tuple[int, int], OrganizationWeights]) -> tuple[list[TopicSignals], list[TopicSignals]]:
    new, returning = [], []
    for item in candidates:
        weights = grid.categories["topic", item.topic_id]
        freshness = window_weight(weights, end, 8) / fsum(value for period, value in weights.items() if period <= end)
        row = organizations.get((item.topic_id, end))
        organization = None
        if row is not None:
            prior_count, recent_count, prior_weight, recent_weight = row
            prior_total = window_weight(weights, end - 4, 4)
            organization = OrganizationSignal(
                prior_count, recent_count, min(1.0, prior_weight / prior_total) if prior_total else 0.0,
                min(1.0, recent_weight / item.recent_weight),
            )
        signals = TopicSignals(item, freshness, past_peak(grid, weights, end), organization)
        (returning if signals.returning else new).append(signals)
    return new, returning


def order_topics(topics: list[TopicSignals], *, include_organizations: bool) -> list[TopicSignals]:
    growth = _ranks({item.candidate.topic_id: item.candidate.increase for item in topics})
    fresh = _ranks({item.candidate.topic_id: item.freshness for item in topics})
    bonus = (_ranks({item.candidate.topic_id: bool(item.organization and item.organization.grows) for item in topics})
             if include_organizations else {})

    def score(item: TopicSignals) -> int:
        topic_id = item.candidate.topic_id
        return growth[topic_id] + fresh[topic_id] + bonus.get(topic_id, 0)

    return sorted(topics, key=score, reverse=True)


def emergence_data(grid: PeriodGrid, preliminary_quarter: int, organization_rows: list[tuple]) -> dict:
    organizations = {(topic_id, cutoff): OrganizationWeights(*values)
                     for topic_id, cutoff, *values in organization_rows}
    end = preliminary_quarter - 1
    current = None
    candidates = current_candidates(grid, end)
    if candidates is not None:
        new, returning = rank_topics(grid, candidates, end, organizations)

        def chart_data(topic: TopicSignals) -> dict:
            weights = grid.categories["topic", topic.candidate.topic_id]
            quarters = range(end - 7, end + 1)
            return {**topic.data(), "quarterWeights": [weights.get(period, 0.0) for period in quarters],
                    "quarterShares": [weights.get(period, 0.0) / grid.cs[period] for period in quarters]}

        current = {"end": end, "candidates": [chart_data(topic) for topic in order_topics(new, include_organizations=True)],
                   "returning": [chart_data(topic) for topic in returning]}

    years = []
    for cutoff in historical_cutoffs(grid, end):
        pool = current_candidates(grid, cutoff)
        new, _ = rank_topics(grid, pool, cutoff, organizations)
        selected = order_topics(new, include_organizations=True)[:VALIDATION_TOP]
        reference = order_topics(new, include_organizations=False)[:VALIDATION_TOP]

        def validation_row(topic: TopicSignals) -> dict:
            item = topic.candidate
            first, second = following_shares(grid, grid.categories["topic", item.topic_id], cutoff)
            return {**topic.data(), "firstYearShare": first, "secondYearShare": second,
                    "sustained": min(first, second) > item.prior_share}

        comparison = [validation_row(topic) for topic in reference]
        years.append({"year": year_and_quarter(cutoff)[0], "candidates": [validation_row(topic) for topic in selected],
                      "reference": comparison, "baselineSuccesses": sum(item["sustained"] for item in comparison)})
    return {"maxPriorShare": MAX_PRIOR_SHARE, "minRecentWeight": MIN_RECENT_WEIGHT,
            "minGrowingQuarters": MIN_GROWING_QUARTERS, "validationTop": VALIDATION_TOP,
            "minOrganizationWeight": MIN_ORGANIZATION_WEIGHT, "minOrganizationCoverage": MIN_ORGANIZATION_COVERAGE,
            "maxCoverageGap": MAX_COVERAGE_GAP, "current": current, "years": years}
