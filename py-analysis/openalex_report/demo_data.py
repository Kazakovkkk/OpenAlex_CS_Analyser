from datetime import date, datetime, timedelta
from math import sin, tau
from random import Random

from .periods import quarter_number, year_and_quarter


TOPICS = [
    (201, "Алгоритмы", 1703, "Теоретическая информатика"),
    (202, "Анализ графов", 1703, "Теоретическая информатика"),
    (203, "Компьютерные сети", 1705, "Вычислительные системы"),
    (204, "Распределённые системы", 1705, "Вычислительные системы"),
    (205, "Пограничные вычисления", 1705, "Вычислительные системы"),
    (206, "Базы данных", 1710, "Управление данными"),
    (207, "Информационный поиск", 1710, "Управление данными"),
    (208, "Машинное обучение", 1702, "Искусственный интеллект"),
    (209, "Обработка естественного языка", 1702, "Искусственный интеллект"),
    (210, "Кибербезопасность", 1706, "Безопасность и приватность"),
    (211, "Защита приватности", 1706, "Безопасность и приватность"),
    (212, "Численные методы", 1711, "Вычислительная математика"),
]

# Between anchors, weights vary linearly. Offsets are quarters after 2017 Q1.
TRAJECTORIES = {
    201: [(0, 14), (8, 15), (19, 14), (28, 15), (39, 14)],
    202: [(0, 6), (6, 6.5), (7, 10), (8, 17), (9, 22), (10, 17), (11, 10), (12, 7),
          (20, 7), (21, 10), (22, 16), (23, 19), (24, 23), (25, 18), (26, 13), (27, 8), (39, 9)],
    203: [(0, 14), (7, 15), (13, 13), (20, 11), (28, 10), (39, 9)],
    204: [(0, 9), (12, 10), (18, 13), (21, 16), (27, 17), (32, 14), (39, 12)],
    205: [(0, 2), (12, 2.5), (19, 3), (27, 4), (34, 4), (35, 5), (36, 10), (38, 16), (39, 17)],
    206: [(0, 14), (8, 13), (16, 11), (24, 10), (32, 9), (39, 10)],
    207: [(0, 7), (10, 8), (17, 7), (23, 6), (32, 7), (39, 8)],
    208: [(0, 9), (8, 10), (15, 12), (22, 14), (29, 18), (33, 17), (39, 16)],
    209: [(0, 3), (12, 3.5), (21, 5), (24, 7), (27, 14), (30, 16), (35, 13), (39, 11)],
    210: [(0, 9), (11, 10), (17, 11), (19, 16), (21, 12), (30, 10), (39, 11)],
    211: [(0, 3), (10, 4), (15, 6), (17, 11), (20, 9), (23, 5), (39, 5)],
    212: [(0, 8), (10, 9), (20, 8), (29, 7), (39, 8)],
}


def trajectory(quarter: int, anchors: list[tuple[int, float]]) -> float:
    for (left, low), (right, high) in zip(anchors, anchors[1:]):
        if quarter <= right:
            return low + (high - low) * (quarter - left) / (right - left)
    return anchors[-1][1]


def demo_works(snapshot: date, updated: datetime) -> list[tuple]:
    rng = Random(17043)
    works = []
    first = quarter_number(2017, 1)
    last = quarter_number(snapshot.year, (snapshot.month - 1) // 3 + 1)
    topic_ids = list(TRAJECTORIES)
    secondary_topics = {topic: [other for other in topic_ids if other != topic] for topic in topic_ids}
    for period in range(first, last + 1):
        year, quarter = year_and_quarter(period)
        index = period - first
        start = date(year, (quarter - 1) * 3 + 1, 1)
        next_year, next_quarter = year_and_quarter(period + 1)
        end = date(next_year, (next_quarter - 1) * 3 + 1, 1)
        days = (min(end, snapshot + timedelta(days=1)) - start).days
        seasonal = (0.91, 1.04, 0.97, 1.08)[quarter - 1]
        count = round((320 + 8 * index) * seasonal * days / (end - start).days)
        weights = [trajectory(index, TRAJECTORIES[topic]) * (1 + 0.035 * sin(tau * index / 4 + topic))
                   for topic in topic_ids]
        for primary in rng.choices(topic_ids, weights=weights, k=count):
            publication = start + timedelta(days=rng.randrange(days))
            full_date = publication.year * 10000 + publication.month * 100 + publication.day
            if rng.random() < 0.025:
                full_date = 0
            ids, scores = [primary], [1.0]
            if rng.random() < 0.22:
                ids, scores = [primary, rng.choice(secondary_topics[primary])], [4.0, 1.0]
            if rng.random() < 0.015:
                ids, scores = [], []

            early_graph_wave = primary == 202 and 7 <= index <= 11
            late_graph_wave = primary == 202 and 21 <= index <= 26
            source_id = rng.randint(1, 18) + (primary - 200) * 100
            source_type = rng.choice(("journal", "journal", "conference"))
            if early_graph_wave and rng.random() < 0.82:
                source_id, source_type = 201, "journal"
            source_sample = rng.random()
            if source_sample < 0.08:
                source_id, source_type = 0, ""
            elif source_sample < (0.65 if primary == 211 else 0.14):
                source_type = "repository"

            has_fwci = rng.random() < 0.86
            citation_mean = 0.55 if early_graph_wave else 1.35 if late_graph_wave else 0.97
            fwci = round(rng.uniform(0.45, 1.55) * citation_mean, 2) if has_fwci else 0.0
            if has_fwci and rng.random() < 0.035:
                fwci = 0.0
            work_type = rng.choice(("article", "article", "article", "conference-paper", "preprint"))
            works.append((8_000_000 + len(works), updated, work_type, 17, False, year, full_date,
                          primary, ids, scores, source_id, source_type, fwci, has_fwci))
    return works
