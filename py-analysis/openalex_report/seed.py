import argparse
import os
from datetime import date, datetime, timezone

from clickhouse_driver import Client
from clickhouse_driver.errors import Error

from . import demo_data
from .cache import read_state


SNAPSHOT = date(2026, 10, 14)
UPDATED = datetime(2026, 10, 14, tzinfo=timezone.utc)
REGRESSION_TOPICS = [
    (101, "Алгоритмы", 1703, "Теоретическая информатика"),
    (102, "Распределённые системы", 1708, "Вычислительные системы"),
    (103, "Обработка графов", 1703, "Теоретическая информатика"),
    (104, "Пограничные вычисления", 1708, "Вычислительные системы"),
    (105, "Методы оптимизации", 1706, "Приложения информатики"),
]


def regression_works() -> list[tuple]:
    works = []
    for year in (2020, 2021, 2023, 2024, 2025, 2026):
        for quarter in range(1, 5):
            if (year, quarter) == (2021, 3):
                continue
            month = 3 * quarter - 2
            publication_date = year * 10000 + month * 100 + 15
            old_burst = (year, quarter) in {(2021, 4), (2023, 1)}
            concentrated_burst = (year, quarter) == (2024, 2)
            fresh_burst = year == 2026 and quarter in (2, 3)
            for index in range(100 if (year, quarter) != (2026, 4) else 20):
                if index < 12:
                    topic = 101
                elif index < (58 if old_burst else 16):
                    topic = 102
                elif 60 <= index < (93 if concentrated_burst else 64):
                    topic = 103
                elif 20 <= index < (54 if fresh_burst else 24):
                    topic = 104
                else:
                    topic = 105
                source_id = 1 if concentrated_burst else 1 + index % 12
                source_type = "repository" if index % 11 == 0 else "journal"
                if index % 17 == 0:
                    source_id, source_type = 0, ""
                topic_ids, scores = [topic], [1.0]
                if index == 10:
                    topic_ids, scores = [topic, 105], [3.0, 1.0]
                elif index == 11:
                    topic_ids, scores = [], []
                elif index == 12:
                    topic_ids, scores = [topic, 101], [0.0, 0.0]

                works.append((
                    len(works) + 1, UPDATED, "article", 17, False, year, publication_date,
                    topic, topic_ids, scores, source_id, source_type,
                    (index % 7) / 2, index % 8 != 0,
                ))

    next_work_id = len(works) + 1
    works.extend([
        (next_work_id, UPDATED, "article", 17, False, 2024, 0,
         102, [], [], 2, "journal", 1.0, True),
        (1, UPDATED.replace(hour=1), "book", *works[0][3:]),
        (next_work_id + 1, UPDATED, "article", 17, True, 2024, 20240101,
         101, [101], [1.0], 2, "journal", 0.0, False),
    ])
    return works


def seed(client: Client, profile: str = "demo") -> None:
    state = read_state(client)
    if state is None:
        raise ValueError("В стенде отсутствует начальная строка состояния")
    if state.revision != 0 or state.data_version != 0 or state.load_state != "idle":
        raise ValueError("В стенде уже есть состояние загрузки. Данные оставлены как есть.")

    if profile == "demo":
        topics, works = demo_data.TOPICS, demo_data.demo_works(SNAPSHOT, UPDATED)
    elif profile == "regression":
        topics, works = REGRESSION_TOPICS, regression_works()
    else:
        raise ValueError(f"Неизвестный профиль синтетики: {profile}")

    existing_topics = {row[0] for row in client.execute("SELECT topic_id FROM dim_topics")}
    existing_works = {
        (work_id, updated_at.replace(tzinfo=timezone.utc))
        for work_id, updated_at in client.execute("SELECT work_id, source_updated_at FROM works")
    }
    if existing_topics - {topic[0] for topic in topics} or existing_works - {work[:2] for work in works}:
        raise ValueError("В исходных таблицах есть данные другого набора.")

    # A partially seeded database can safely be retried with the same profile.
    missing_topics = [topic for topic in topics if topic[0] not in existing_topics]
    if missing_topics:
        client.execute("INSERT INTO dim_topics VALUES", missing_topics)
    missing_works = [work for work in works if work[:2] not in existing_works]
    if missing_works:
        client.execute("INSERT INTO works (work_id, source_updated_at, type, primary_field_id, is_retracted, "
                       "publication_year, publication_date, primary_topic_id, topic_ids, topic_scores, "
                       "primary_source_id, primary_source_type, fwci, has_fwci) VALUES", missing_works)

    client.execute(
        "INSERT INTO pipeline_state "
        "(id, snapshot_date, data_updated_at, data_version, load_state, state_revision) VALUES",
        [(1, SNAPSHOT, UPDATED, 1, "idle", 1)],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Загрузить синтетику в локальный стенд Docker")
    parser.add_argument("--port", type=int, default=19000)
    parser.add_argument("--profile", choices=("demo", "regression"), default="demo")
    args = parser.parse_args()
    try:
        with Client(
            host="127.0.0.1", port=args.port, database="openalex", user="local_admin",
            password=os.environ.get("OPENALEX_LOCAL_ADMIN_PASSWORD", "openalex-local-admin"),
            connect_timeout=3, send_receive_timeout=10,
            settings={"async_insert": 0},
        ) as client:
            seed(client, args.profile)
    except (Error, OSError, ValueError) as exc:
        parser.exit(1, f"Не удалось загрузить синтетику: {exc}\n")
    print(f"Синтетический набор {args.profile} опубликован. Снимок {SNAPSHOT:%d.%m.%Y}, версия 1.")


if __name__ == "__main__":
    main()
