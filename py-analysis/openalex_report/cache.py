from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from time import sleep
from typing import NamedTuple

from clickhouse_driver import Client
from clickhouse_driver.errors import NetworkError, ServerException, SocketTimeoutError

from .services import clickhouse_client


SESSION_LIMIT = 700  # ClickHouse USER_SESSION_LIMIT_EXCEEDED
ANALYSIS_PUBLICATION_INCREMENT = 2  # Invalidation and publication each advance the revision.
CONNECTION_ERRORS = (NetworkError, SocketTimeoutError, EOFError, OSError)
CACHE_TABLES = ("cache_period", "cache_task3_series", "cache_task3_bursts", "cache_report_topics",
                "cache_geography", "cache_emergence_organizations")
GEOGRAPHY_SCHEMA_QUERIES = (
    "SELECT geography_loaded, country_codes, institution_ids, institution_names FROM works LIMIT 0",
    "SELECT * FROM cache_geography LIMIT 0",
    "SELECT * FROM cache_emergence_organizations LIMIT 0",
)

CS_TOPIC_ROWS = (
    "FROM dim_topics FINAL WHERE topic_id > 0 AND intDiv(subfield_id, 100) = 17"
)

STATE_COLUMNS = (
    "id, state_revision, snapshot_date, data_updated_at, data_version, load_state, "
    "loading_snapshot_date, loading_manifest_id, instance_id, job_id, analysis_data_version, "
    "analysis_snapshot_date, analysis_completed_at, load_phase"
)
STATE_SQL = f"SELECT {STATE_COLUMNS} FROM pipeline_state WHERE id = 1 ORDER BY state_revision DESC LIMIT 1"
STATE_INSERT = f"INSERT INTO pipeline_state ({STATE_COLUMNS}) VALUES"
ORGANIZATION_CACHE_SQL = """SELECT * FROM cache_emergence_organizations
WHERE build_revision = (
    SELECT min(state_revision) FROM pipeline_state
    WHERE id = 1 AND analysis_data_version = %(version)s
      AND analysis_completed_at = toDateTime64(%(completed)s, 6, 'UTC')
)"""


class State(NamedTuple):
    revision: int
    snapshot_date: date | None
    data_updated_at: datetime | None
    data_version: int
    load_state: str
    loading_snapshot_date: date | None = None
    loading_manifest_id: str = ""
    instance_id: str = ""
    job_id: str = ""
    analysis_data_version: int = 0
    analysis_snapshot_date: date | None = None
    analysis_completed_at: datetime | None = None
    load_phase: str = ""


@dataclass(frozen=True)
class ReportCache:
    state: State
    periods: list[tuple]
    series: list[tuple]
    bursts: list[tuple]
    topics: list[tuple]
    geography: list[tuple] = field(default_factory=list)
    emergence_organizations: list[tuple] = field(default_factory=list)


class StateChanged(Exception):
    pass


class ReportCancelled(Exception):
    pass


class LoadingInterrupted(Exception):
    pass


class RefreshAccessError(Exception):
    def __init__(self, code: int):
        super().__init__(code)
        self.code = code


class LoadingStatus(NamedTuple):
    message: str
    interrupted: bool = False


class WriterSession:
    def __init__(self, client: Client):
        self._client = client
        self._socket = client.connection.socket

    def execute(self, query: str, *args, **kwargs):
        connection = self._client.connection
        # The driver otherwise connects again if its previous query closed the socket.
        if self._socket is None or not connection.connected or connection.socket is not self._socket:
            raise NetworkError("Управляющее соединение ClickHouse потеряно")
        return self._client.execute(query, *args, **kwargs)


def read_state(client: Client) -> State | None:
    rows = client.execute(STATE_SQL)
    return State(*rows[0][1:]) if rows else None


def publish_state(writer: WriterSession, state: State) -> None:
    writer.execute(STATE_INSERT, [(1, *state)])


def read_cached_report(reader: Client, state: State) -> ReportCache | None:
    if state.load_state != "idle" or state.analysis_data_version == 0:
        return None
    periods, series, bursts, topics = [reader.execute(f"SELECT * FROM {table}") for table in CACHE_TABLES[:4]]
    try:
        geography = reader.execute("SELECT * FROM cache_geography")
    except ServerException as exc:
        if exc.code != 60:  # Old server schema can still provide the existing report sections.
            raise
        geography = []
    organizations = []
    if state.analysis_completed_at is not None:
        try:
            completed = state.analysis_completed_at
            if completed.tzinfo is not None:
                completed = completed.astimezone(timezone.utc)
            rows = reader.execute(ORGANIZATION_CACHE_SQL, {"version": state.analysis_data_version,
                                  "completed": completed.strftime("%Y-%m-%d %H:%M:%S.%f")})
            organizations = [row[1:] for row in rows]
        except ServerException as exc:
            if exc.code not in {60, 497}:  # Published packages can predate the organization cache and its grants.
                raise
    revision = reader.execute("SELECT max(state_revision) FROM pipeline_state WHERE id = 1")[0][0]
    if revision == state.revision:
        return ReportCache(state, periods, series, bursts, topics, geography, organizations)
    return None


def wait_for_idle(
    reader: Client,
    progress: Callable[[str], None],
    *,
    cancelled: Callable[[], bool] = lambda: False,
    poll_seconds: float = 1.0,
    loading_status: Callable[[State], LoadingStatus] | None = None,
) -> State | None:
    following_load = False
    while not cancelled():
        try:
            state = read_state(reader)
        except CONNECTION_ERRORS:
            if not following_load:
                raise
            progress("ClickHouse недоступен. Исход загрузки пока неизвестен…")
            sleep(poll_seconds)
            continue
        if state is None or state.load_state == "idle":
            return state
        if state.load_state != "loading":
            raise ValueError("ClickHouse вернул неизвестное состояние загрузки")
        following_load = True
        status = loading_status(state) if loading_status else LoadingStatus("Идёт загрузка данных. Ожидание публикации…")
        if status.interrupted:
            raise LoadingInterrupted
        progress(status.message)
        sleep(poll_seconds)
    raise ReportCancelled


def read_confirmed_cache(settings: dict, confirmed: State) -> ReportCache:
    with clickhouse_client(settings, "reader") as reader:
        if read_state(reader) != confirmed:
            raise StateChanged
        report = read_cached_report(reader, confirmed)
        if report is None:
            raise StateChanged
        return report


def refresh_analysis(
    settings: dict,
    progress: Callable[[str], None],
    rebuild: Callable[[WriterSession, State], None],
    *,
    confirmed: State | None = None,
    cancelled: Callable[[], bool] = lambda: False,
    poll_seconds: float = 1.0,
    loading_status: Callable[[State], LoadingStatus] | None = None,
    set_rebuilding: Callable[[bool], None] = lambda _: None,
) -> tuple[State | None, State | None]:
    with clickhouse_client(settings, "reader") as reader:
        while not cancelled():
            state = wait_for_idle(reader, progress, cancelled=cancelled, poll_seconds=poll_seconds,
                                  loading_status=loading_status)
            if confirmed is not None and state != confirmed:
                raise StateChanged
            if state is None or state.data_version == 0:
                return state, state
            if confirmed is None and state.analysis_data_version == state.data_version:
                return state, state
            busy = False
            publication_error = None
            rebuilding = False
            try:
                with clickhouse_client(settings, "writer") as client:
                    try:
                        current = read_state(client)
                    except ServerException as exc:
                        if exc.code != SESSION_LIMIT:
                            raise
                        busy = True
                    else:
                        if current != state:
                            continue
                        if state.snapshot_date is None:
                            raise ValueError("У опубликованной версии данных отсутствует дата снимка")
                        rebuilding = True
                        set_rebuilding(True)
                        if cancelled():
                            raise ReportCancelled
                        writer = WriterSession(client)
                        if not writer.execute("SELECT count() " + CS_TOPIC_ROWS)[0][0]:
                            raise ValueError("В справочнике ClickHouse нет тем Computer Science. "
                                             "Загрузите справочник тем и повторите обновление анализа.")
                        try:
                            for query in GEOGRAPHY_SCHEMA_QUERIES:
                                writer.execute(query)
                        except ServerException as exc:
                            if exc.code not in {47, 60, 497}:
                                raise
                            raise ValueError("Для пересчёта примените актуальную схему и права ClickHouse.") from exc
                        progress("Сброс готовности предыдущего комплекта…")
                        invalidated = state._replace(revision=state.revision + 1, analysis_data_version=0,
                                                     analysis_snapshot_date=None, analysis_completed_at=None)
                        publish_state(writer, invalidated)
                        progress("Очистка таблиц результатов…")
                        for table in CACHE_TABLES:
                            writer.execute(f"TRUNCATE TABLE {table} SYNC")
                        progress("Расчёт аналитических показателей…")
                        rebuild(writer, state)
                        progress("Сохранение справочника тем…")
                        writer.execute("INSERT INTO cache_report_topics "
                                       "SELECT topic_id, display_name, subfield_id, subfield_name " + CS_TOPIC_ROWS)
                        progress("Публикация комплекта…")
                        published = invalidated._replace(revision=state.revision + ANALYSIS_PUBLICATION_INCREMENT,
                                                        analysis_data_version=state.data_version,
                                                        analysis_snapshot_date=state.snapshot_date,
                                                        analysis_completed_at=datetime.now(timezone.utc))
                        try:
                            publish_state(writer, published)
                        except CONNECTION_ERRORS as exc:
                            publication_error = exc
                if busy:
                    progress("Другой клиент использует управляющее соединение. Ожидание…")
                    sleep(poll_seconds)
                    continue
                if publication_error is not None:
                    current = read_state(reader)
                    if (not current or current.revision < published.revision
                            or current.analysis_data_version != published.analysis_data_version
                            or current.analysis_snapshot_date != published.analysis_snapshot_date
                            or current.analysis_completed_at is None
                            or current.analysis_completed_at.replace(tzinfo=timezone.utc) != published.analysis_completed_at):
                        raise publication_error
                return state, published
            except ServerException as exc:
                if exc.code in {193, 497, 516}:
                    raise RefreshAccessError(exc.code) from exc
                raise
            finally:
                if rebuilding:
                    set_rebuilding(False)
    raise ReportCancelled
