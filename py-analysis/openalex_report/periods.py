from dataclasses import dataclass
from datetime import date
from math import fsum
from typing import NamedTuple


def quarter_number(year: int, quarter: int) -> int:
    return year * 4 + quarter - 1


def year_and_quarter(period: int) -> tuple[int, int]:
    year, offset = divmod(period, 4)
    return year, offset + 1


def last_completed_quarter(snapshot: date) -> int:
    return quarter_number(snapshot.year, (snapshot.month - 1) // 3 + 1) - 1


class Point(NamedTuple):
    period: int
    cs: int
    weight: float

    @property
    def share(self) -> float | None:
        return self.weight / self.cs if self.cs else None


def share_over(points: list[Point]) -> float:
    total = sum(point.cs for point in points)
    return fsum(point.weight for point in points) / total if total else 0.0


@dataclass
class PeriodGrid:
    periods: range
    cs: dict[int, int]
    categories: dict[tuple[str, int], dict[int, float]]

    def points(self, category: tuple[str, int]) -> list[Point]:
        weights = self.cs if category == ("cs", 0) else self.categories.get(category, {})
        return [Point(period, self.cs.get(period, 0), weights.get(period, 0.0)) for period in self.periods]


def period_grid(rows: list[tuple], *, quarterly_through: int | None = None) -> PeriodGrid:
    cs = {}
    categories = {}
    for year, quarter, kind, category_id, weight, _share_percent in rows:
        if quarterly_through is None:
            if quarter:
                continue
            period = year
        else:
            period = quarter_number(year, quarter)
            if not quarter or period > quarterly_through:
                continue
        if kind == "cs":
            cs[period] = int(weight)
        else:
            categories.setdefault((kind, category_id), {})[period] = weight

    periods = range(0)
    if cs:
        end = max(cs) if quarterly_through is None else quarterly_through
        periods = range(min(cs), end + 1)
    return PeriodGrid(periods, cs, categories)
