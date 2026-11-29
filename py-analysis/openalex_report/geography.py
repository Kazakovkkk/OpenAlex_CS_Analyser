from collections import defaultdict
from math import fsum, isclose


THRESHOLD = 20


def analyze_geography(rows: list[tuple], through: int) -> dict:
    totals = {period: weight for period, kind, _, _, weight in rows if kind == "total"}
    loaded = {period: weight for period, kind, _, _, weight in rows if kind == "loaded"}
    if not totals or any(not isclose(weight, loaded.get(period, 0), rel_tol=1e-9)
                         for period, weight in totals.items()):
        return {"ready": False}

    start = min(totals)
    countries = defaultdict(dict)
    coverage = {"country": defaultdict(list), "institution": defaultdict(list)}
    institutions = []
    for period, kind, code, name, weight in rows:
        if kind in coverage:
            coverage[kind][period].append(weight)
        if kind == "country":
            countries[code][period] = weight
        if kind == "institution":
            institutions.append((period, code, name, weight))

    arrivals = []
    for code, weights in countries.items():
        first = next((period for period in sorted(weights) if start <= period < through and
                      min(weights[period], weights.get(period + 1, 0)) >= THRESHOLD), None)
        if first is not None:
            arrivals.append({"code": code, "period": first, "weight": weights[first],
                             "nextWeight": weights[first + 1], "status": "ongoing" if first == start else "confirmed"})
        elif weights.get(through, 0) >= THRESHOLD:
            arrivals.append({"code": code, "period": through, "weight": weights[through],
                             "nextWeight": None, "status": "pending"})
    arrivals.sort(key=lambda item: (item["period"], -item["weight"], item["code"]))
    first_arrival = next((item["period"] for item in arrivals if item["status"] != "pending"), None)
    early_weights = defaultdict(list)
    early_names = {}
    if first_arrival is not None:
        for period, code, name, weight in institutions:
            if first_arrival <= period <= first_arrival + 1:
                early_weights[code].append(weight)
                early_names[code] = max(early_names.get(code, ""), name)
    ranked = sorted(((code, fsum(weights)) for code, weights in early_weights.items()), key=lambda row: (-row[1], row[0]))
    return {
        "ready": True, "start": start, "through": through, "firstArrival": first_arrival, "arrivals": arrivals,
        "coverage": [{"period": period, "total": total,
                      "country": fsum(coverage["country"][period]) / total,
                      "institution": fsum(coverage["institution"][period]) / total}
                     for period, total in sorted(totals.items())],
        "institutions": [{"id": code, "name": early_names[code], "weight": weight} for code, weight in ranked[:10]],
    }


def report_geography(rows: list[tuple], through: int) -> dict:
    topics = defaultdict(list)
    for topic_id, *row in rows:
        topics[topic_id].append(tuple(row))
    return {"threshold": THRESHOLD, "topics": {topic_id: analyze_geography(quarters, through)
                                               for topic_id, quarters in topics.items()}}
