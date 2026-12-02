import json
import os
from datetime import datetime
from math import fsum
from pathlib import Path
from string import Template
from tempfile import NamedTemporaryFile

from .config import COMPONENT_ROOT
from .cache import ReportCache
from .emergence import emergence_data
from .geography import report_geography
from .periods import last_completed_quarter, period_grid, quarter_number, share_over
from .report_time import local_time


ASSETS = Path(__file__).parent / "report_assets"
REPORT_DIR = COMPONENT_ROOT / "results"


def report_data(cache: ReportCache) -> dict:
    snapshot = cache.state.analysis_snapshot_date
    if snapshot is None:
        raise ValueError("У комплекта результатов отсутствует дата снимка")
    last_quarter = last_completed_quarter(snapshot)
    annual = period_grid(cache.periods)
    quarterly = period_grid(cache.periods, quarterly_through=last_quarter)
    topics = {topic_id: (name, subfield_id) for topic_id, name, subfield_id, _ in cache.topics}
    subfields = {subfield_id: name for _, _, subfield_id, name in cache.topics}

    def category(kind: str, category_id: int, weights: dict) -> dict:
        if kind == "topic":
            name, subfield = topics.get(category_id, (f"Тема {category_id}", None))
        else:
            name, subfield = subfields.get(category_id, f"Направление {category_id}"), None
        return {"id": category_id, "name": name, "subfield": subfield, "weights": weights}

    annual_categories = {"topic": [], "subfield": []}
    ranked = sorted(annual.categories.items(), key=lambda item: (-fsum(item[1].values()), item[0]))
    for (kind, category_id), weights in ranked:
        annual_categories[kind].append(category(kind, category_id, weights))

    growth = {"topic": [], "subfield": []}
    bursts = {}
    for row in cache.bursts:
        (kind, category_id, burst_id, start_year, start_quarter, end_year, end_quarter,
         peak_year, peak_quarter, peak_share, peak_weight, pre_share, hhi, venue_weight,
         venue_coverage, median, known_weight, old_weight) = row
        start, end = quarter_number(start_year, start_quarter), quarter_number(end_year, end_quarter)
        bursts.setdefault((kind, category_id), []).append({
            "id": burst_id, "start": start, "end": end, "peak": quarter_number(peak_year, peak_quarter),
            "peakShare": peak_share, "peakWeight": peak_weight, "preShare": pre_share,
            "hhi": hhi if venue_weight > 0 else None, "venueWeight": venue_weight,
            "venueCoverage": venue_coverage if old_weight > 0 else None,
            "fwci": median if known_weight > 0 else None,
            "fwciCoverage": known_weight / old_weight if old_weight > 0 else None,
            "fresh": start >= last_quarter - 3,
        })

    for kind, category_id, background in sorted(cache.series):
        key = kind, category_id
        intervals = sorted(bursts.get(key, ()), key=lambda item: item["start"])
        if intervals:
            points = quarterly.points(key)
            for interval in intervals:
                start = max(0, interval["start"] - quarterly.periods.start)
                end = interval["end"] - quarterly.periods.start
                interval["share"] = share_over(points[start:end + 1])
        growth[kind].append({
            **category(kind, category_id, quarterly.categories.get(key, {})),
            "background": background, "bursts": intervals,
        })

    return {
        "snapshot": snapshot.isoformat(), "snapshotLabel": snapshot.strftime("%d.%m.%Y"),
        "version": str(cache.state.analysis_data_version), "partialYear": snapshot.year,
        "preliminaryQuarter": last_quarter,
        "years": list(annual.periods), "annualCs": annual.cs, "annual": annual_categories,
        "quarters": list(quarterly.periods), "quarterlyCs": quarterly.cs, "growth": growth,
        "subfields": subfields,
        "emergence": {**emergence_data(quarterly, last_quarter, cache.emergence_organizations),
                      "topicNames": {topic_id: name for topic_id, (name, _) in topics.items()}},
        "geography": report_geography(cache.geography, last_quarter - 1),
    }


def write_report(cache: ReportCache, destination: Path | None = None, *, replace_existing: bool = False,
                 created_at: datetime | None = None) -> Path:
    data = json.dumps(report_data(cache), ensure_ascii=False, separators=(",", ":"), allow_nan=False, sort_keys=True)
    template = Template((ASSETS / "report.html").read_text(encoding="utf-8"))
    html = template.substitute(
        styles=(ASSETS / "report.css").read_text(encoding="utf-8"),
        script="\n".join((ASSETS / name).read_text(encoding="utf-8")
                         for name in ("chart.js", "report.js", "emergence.js", "validation.js", "geography.js")),
        data=data.replace("<", r"\u003c"),
    )
    if destination is None:
        timestamp = (created_at or local_time()).strftime("%Y-%m-%d_%H-%M-%S")
        destination = REPORT_DIR.resolve() / f"report-v{cache.state.analysis_data_version}-{timestamp}.html"
        replace_existing = True
    else:
        destination = destination.resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    temp_path = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=destination.parent, delete=False) as stream:
            temp_path = Path(stream.name)
            stream.write(html)
        if replace_existing:
            temp_path.replace(destination)
        elif os.name == "nt":
            temp_path.rename(destination)
        else:
            destination.hardlink_to(temp_path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    return destination
