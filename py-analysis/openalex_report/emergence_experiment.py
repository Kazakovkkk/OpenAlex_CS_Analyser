"""Compare emergence signals on historical cuts without writing any tables."""

import argparse
import json
from collections.abc import Callable
from dataclasses import asdict
from datetime import date
from pathlib import Path

from .analysis import organization_windows, read_sql
from .cache import read_state
from .config import APP_CONFIG, read_settings
from .emergence import (
    Candidate, OrganizationWeights, current_candidates, following_shares, historical_cutoffs, order_topics, rank_topics,
)
from .periods import PeriodGrid, last_completed_quarter, period_grid, year_and_quarter
from .services import clickhouse_client


def evaluate_cut(grid: PeriodGrid, candidates: list[Candidate], end: int, top: int,
                 organizations: dict[tuple[int, int], OrganizationWeights], *, historical: bool) -> dict:
    new, returning = rank_topics(grid, candidates, end, organizations)
    current = [item.topic_id for item in candidates]
    k = min(top, len(new))
    lists = {
        "current": current[:k],
        "history": [item.candidate.topic_id for item in new[:k]],
        "history_freshness": [item.candidate.topic_id
                              for item in order_topics(new, include_organizations=False)[:k]],
        "history_freshness_organizations": [item.candidate.topic_id
                                            for item in order_topics(new, include_organizations=True)[:k]],
    }
    results = {name: {"topics": ids} for name, ids in lists.items()}
    if historical:
        confirmed = {item.topic_id for item in candidates
                     if min(following_shares(grid, grid.categories["topic", item.topic_id], end)) > item.prior_share}
        for result in results.values():
            result["confirmed"] = sum(topic_id in confirmed for topic_id in result["topics"])
    quarter = year_and_quarter(end)
    return {
        "cutoff": f"{quarter[0]}-Q{quarter[1]}", "eligible": len(current),
        "returning": [item.candidate.topic_id for item in returning], "k": k,
        "comparable_organizations": sum(bool(item.organization and item.organization.comparable) for item in new),
        "growing_organizations": sum(bool(item.organization and item.organization.grows) for item in new),
        "results": results,
        "candidates": [{
            "topic_id": item.candidate.topic_id, "prior_share": item.candidate.prior_share,
            "recent_share": item.candidate.recent_share, "freshness": item.freshness, "returning": item.returning,
            "organizations": asdict(item.organization) if item.organization else None,
            "organization_comparable": bool(item.organization and item.organization.comparable),
        } for item in sorted(new + returning, key=lambda item: (-item.candidate.increase, item.candidate.topic_id))]
        if not historical else [],
    }


def compare(execute: Callable, snapshot: date, from_year: int, top: int) -> dict:
    limit = last_completed_quarter(snapshot) - 1
    grid = period_grid(execute(read_sql("weighted_works") + read_sql("period_topics")), quarterly_through=limit)
    cutoffs = historical_cutoffs(grid, limit, from_year)
    historical = {end: current_candidates(grid, end) for end in cutoffs}
    current = current_candidates(grid, limit)
    organizations = {(topic_id, end): OrganizationWeights(*values)
                     for topic_id, end, *values in organization_windows(execute, grid, [*cutoffs, limit])}

    return {
        "snapshot": snapshot.isoformat(), "max_k": top,
        "historical": [evaluate_cut(grid, candidates, end, top, organizations, historical=True)
                       for end, candidates in historical.items()],
        "current": None if current is None else evaluate_cut(grid, current, limit, top, organizations, historical=False),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=APP_CONFIG)
    parser.add_argument("--from-year", type=int, default=2018)
    parser.add_argument("--top", type=int, default=10)
    args = parser.parse_args()
    if args.top < 1:
        parser.error("--top must be positive")
    settings = read_settings(args.config)["clickhouse"]
    with clickhouse_client(settings, "writer") as client:
        state = read_state(client)
        if state is None or state.load_state != "idle" or state.data_version <= 0 or state.snapshot_date is None:
            parser.exit(1, "Требуется опубликованный снимок ClickHouse.\n")

        def execute(query, params=None):
            return client.execute(query, params, settings={"readonly": 1, "max_threads": 4})

        result = compare(execute, state.snapshot_date, args.from_year, args.top)
        if read_state(client) != state:
            parser.exit(1, "Состояние ClickHouse изменилось во время эксперимента.\n")
    print(json.dumps({**result, "data_version": state.data_version}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
