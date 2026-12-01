import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timezone
from http.client import HTTPException
from time import sleep
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from clickhouse_driver.errors import Error

from .cache import LoadingStatus, State, read_state
from .services import clickhouse_client


INTERRUPTED = "Загрузка прервалась. Нажмите „Скачать/обновить данные“, чтобы продолжить"
WAITING = "Идёт загрузка данных. Ожидание публикации…"
LOST_CONTACT = "Потеряна связь с go-etl. Ожидание восстановления…"
UNKNOWN_DATABASE = "ClickHouse недоступен. Исход загрузки пока неизвестен…"
SESSION_BUSY = "Управляющая сессия ClickHouse занята. Ожидаем и проверяем снова…"
STOPPING = "Останавливаем загрузку…"
STOP_UNCONFIRMED = "Не удалось подтвердить запрос на остановку. Проверяем итоговый статус…"
STOPPED = "Загрузка остановлена. Чтобы продолжить с сохранённого места, нажмите „Скачать/обновить данные“"
DISK_FULL = (
    "Загрузка прервана: в ClickHouse закончилось место. Освободите место или увеличьте объём диска "
    "и нажмите «Скачать/обновить данные». Если это невозможно, выберите в меню запуска "
    "«Применить remote и запустить», чтобы получить отчёт из удалённой базы."
)
RESTART_EXPIRED = "Предложение начать заново устарело. Нажмите „Скачать/обновить данные“, чтобы проверить снова."
FAILURE_MESSAGES = {
    "snapshot_changed": "Снимок изменился. Проверьте предложение о перезапуске в статусе задачи.",
    "restart_offer_expired": RESTART_EXPIRED,
    "manifest_unavailable": "Манифест снимка пока недоступен. Повторите обычную загрузку позже.",
    "disk_full": DISK_FULL,
    "clickhouse_unavailable": "ClickHouse недоступен. Повторите загрузку после восстановления связи.",
    "session_busy": "Go уже выполняет другую операцию. Управляющая сессия ClickHouse занята. Повторите загрузку позже.",
    "auth_failed": "ClickHouse отклонил вход go-etl. Проверьте учётные данные.",
    "access_denied": "У go-etl недостаточно прав в ClickHouse.",
    "corpus_incomplete": "Загрузка корпуса осталась незавершённой.",
}
RETRY_PROGRESS = {"clickhouse_unavailable": UNKNOWN_DATABASE, "session_busy": SESSION_BUSY}
STATES = {"running": "выполняется", "completed": "завершена", "failed": "ошибка", "stopped": "остановлена"}
COUNTERS = {
    "scanned_records": "Просмотрено",
    "matched_records": "Подошло",
    "written_records": "Записано",
    "dedup_dropped": "Дубликаты",
    "rejected_records": "Некорректные",
    "bytes_read": "Прочитано байт",
    "http_requests": "HTTP-запросы",
}


class GoRequestError(Exception):
    def __init__(self, message: str, status: int | None = None, *, code: str = ""):
        super().__init__(message)
        self.status = status
        self.code = code

    @property
    def missing_job(self) -> bool:
        return self.status in {404, 410}


def failure_detail(code: str, message, token=None) -> str:
    # Go provides a display-safe explanation for an incomplete corpus.
    if code == "corpus_incomplete" and isinstance(message, str):
        if isinstance(token, str) and token:
            message = message.replace(token, "…")
        detail = "".join(char if char.isprintable() else " " for char in message).strip()
        if detail:
            return FAILURE_MESSAGES[code] + " Причина: " + detail[:500]
    return FAILURE_MESSAGES.get(code, "")


@dataclass(frozen=True)
class Job:
    job_id: str
    state: str
    instance_id: str
    payload: dict = field(repr=False)

    @property
    def identity(self) -> tuple[str, str]:
        return self.job_id, self.instance_id

    @property
    def error_code(self) -> str:
        code = self.payload.get("error_code")
        if code == "clickhouse_access_denied":
            return "access_denied"
        return code if isinstance(code, str) else ""

    def failure_message(self) -> str:
        detail = failure_detail(self.error_code, self.payload.get("error"), self.payload.get("restart_token"))
        return self.status_text() + "\n" + (detail or INTERRUPTED)

    def status_text(self) -> str:
        def value(*keys: str):
            for record in (self.payload, self.payload.get("progress"), self.payload.get("counters"),
                           self.payload.get("stats")):
                if not isinstance(record, dict):
                    continue
                for key in keys:
                    item = record.get(key)
                    if isinstance(item, (int, float, str)) and not isinstance(item, bool) and item != "":
                        return item
            return None

        def show(item) -> str:
            return "недоступно" if item is None else str(item)

        elapsed = value("elapsed_sec", "elapsed_seconds", "duration_seconds")
        if elapsed is None:
            start = parse_timestamp(value("started_at"))
            finish = parse_timestamp(value("finished_at", "completed_at"))
            if start and (finish or self.state == "running"):
                elapsed = max(0, int(((finish or datetime.now(timezone.utc)) - start).total_seconds()))
        speed = value("scan_rps", "records_per_second", "records_per_sec", "speed")
        scanned = value("scanned_records")
        if speed is None and isinstance(scanned, (int, float)) and isinstance(elapsed, (int, float)) and elapsed > 0:
            speed = scanned / elapsed
        if isinstance(elapsed, float):
            elapsed = round(elapsed, 1)
        if isinstance(speed, float):
            speed = round(speed, 2)
        details = [f"Задача {self.job_id}: {STATES[self.state]}",
                   f"С начала задачи, с: {show(elapsed)} · Средняя скорость чтения, записей/с: {show(speed)}"]
        details.append(" · ".join(f"{label}: {show(value(key))}" for key, label in COUNTERS.items()))
        return "\n".join(details)


@dataclass(frozen=True)
class RestartOffer:
    previous: date
    available: date
    host: str
    port: int
    database: str
    token: str = field(repr=False)

    @classmethod
    def from_job(cls, job: Job) -> "RestartOffer":
        try:
            payload = job.payload
            previous = date.fromisoformat(payload["previous_snapshot_date"])
            available = date.fromisoformat(payload["available_snapshot_date"])
            if (previous.isoformat(), available.isoformat()) != (
                payload["previous_snapshot_date"], payload["available_snapshot_date"]
            ):
                raise ValueError
            target = payload["target_database"]
            host, port, database = target["host"], target["port"], target["database"]
            token = payload["restart_token"]
            if any(not isinstance(value, str) or not value.strip() for value in (host, database, token)):
                raise ValueError
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError
        except (KeyError, TypeError, ValueError) as exc:
            raise GoRequestError("go-etl вернул неполное предложение начать загрузку заново") from exc
        return cls(previous, available, host, port, database, token)

    def description(self) -> str:
        host = f"[{self.host}]" if ":" in self.host and not self.host.startswith("[") else self.host
        return (f"Прежний снимок от {self.previous:%d.%m.%Y} недоступен.\n"
                f"Доступный снимок — {self.available:%d.%m.%Y}.\n"
                f"Целевая база — {host}:{self.port}, {self.database}.\n\n"
                "Go очистит works, dim_topics и etl_checkpoints в этой базе и начнёт загрузку заново.")


def parse_timestamp(value) -> datetime | None:
    if not isinstance(value, str):
        return None
    value = value[:-1] + "+00:00" if value.endswith("Z") else value
    value = re.sub(r"\.(\d+)(?=[+-]\d{2}:\d{2}$|$)", lambda part: "." + part[1][:6].ljust(6, "0"), value)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def instance_id(payload: dict) -> str:
    value = payload.get("instance_id")
    return value if isinstance(value, str) else ""


class GoClient:
    def __init__(self, settings: dict):
        self.base_url = settings["base_url"].rstrip("/")
        self.timeout = settings["timeout_seconds"]

    def request(self, path: str, body: dict | None = None, *, allow_conflict: bool = False,
                method: str | None = None) -> tuple[int, bytes]:
        if not self.base_url:
            raise GoRequestError("Укажите адрес go_etl.base_url для подключения к Go.")
        try:
            request = Request(
                self.base_url + path,
                data=json.dumps(body).encode() if body is not None else None,
                headers={"Content-Type": "application/json"} if body is not None else {},
                method=method or ("POST" if body is not None else "GET"),
            )
            with urlopen(request, timeout=self.timeout) as response:
                return response.status, response.read()
        except HTTPError as exc:
            with exc:
                try:
                    raw = exc.read()
                except (OSError, HTTPException) as read_error:
                    raise GoRequestError("Не удалось прочитать ответ go-etl", exc.code) from read_error
            if allow_conflict and exc.code == 409:
                return exc.code, raw
            raise self.http_failure(exc.code, raw) from exc
        except (OSError, HTTPException) as exc:
            raise GoRequestError("Не удалось подключиться к go-etl") from exc
        except ValueError as exc:
            raise GoRequestError("Некорректный адрес go-etl") from exc

    def start(self) -> Job:
        status, raw = self.request(
            "/api/v1/ingest/start", {"source": "s3", "shard_total": 1, "shard_index": 0}, allow_conflict=True,
        )
        if status not in {202, 409}:
            raise GoRequestError(f"go-etl вернул неожиданный HTTP-статус {status}", status)
        if status == 409:
            error = self.http_failure(status, raw)
            if error.code in FAILURE_MESSAGES:
                raise error
            try:
                job = self.parse_job(raw, default_state="running")
            except GoRequestError as exc:
                raise error from exc
            if job.state != "running":
                raise GoRequestError("go-etl вернул HTTP 409 без активной задачи", status)
            return job
        return self.parse_job(raw)

    def job(self, job_id: str) -> Job:
        _, raw = self.request("/api/v1/jobs/" + quote(job_id, safe=""))
        return self.parse_job(raw, job_id=job_id)

    def stop(self, job_id: str) -> bool:
        status, raw = self.request("/api/v1/jobs/" + quote(job_id, safe="") + "/stop", method="POST")
        stopped = self.response_object(raw).get("stopped")
        if status != 200 or type(stopped) is not bool:
            raise GoRequestError("go-etl не подтвердил принятие запроса на остановку", status)
        return stopped

    def restart(self, offer: RestartOffer) -> Job:
        status, raw = self.request("/api/v1/ingest/restart", {"restart_token": offer.token})
        if status != 202:
            raise GoRequestError(f"go-etl вернул HTTP {status} при перезапуске", status)
        job = self.parse_job(raw)
        if job.state != "running" or not job.instance_id:
            raise GoRequestError("go-etl вернул некорректный ответ на перезапуск")
        return job

    def health(self) -> str:
        _, raw = self.request("/health")
        try:
            payload = json.loads(raw)
        except ValueError:
            return ""  # Older Go services may answer with plain text.
        return instance_id(payload) if isinstance(payload, dict) else ""

    @staticmethod
    def response_object(raw: bytes) -> dict:
        try:
            payload = json.loads(raw)
        except ValueError as exc:
            raise GoRequestError("go-etl вернул некорректный ответ") from exc
        if not isinstance(payload, dict):
            raise GoRequestError("go-etl вернул некорректный ответ")
        return payload

    @staticmethod
    def http_failure(status: int, raw: bytes) -> GoRequestError:
        try:
            payload = GoClient.response_object(raw)
        except GoRequestError:
            payload = {}
        code = payload.get("code")
        if not isinstance(code, str) or not code:
            code = payload.get("error_code")  # Compatibility with older HTTP 409 responses.
        code = code if isinstance(code, str) else ""
        message = failure_detail(code, payload.get("message") or payload.get("error"), payload.get("restart_token"))
        return GoRequestError(message or f"go-etl не выполнил запрос (HTTP {status}).", status, code=code)

    @staticmethod
    def parse_job(raw: bytes, *, job_id: str = "", default_state: str = "") -> Job:
        try:
            payload = GoClient.response_object(raw)
            job = payload.get("job_id", job_id)
            state = payload.get("state", default_state)
            if not isinstance(job, str) or not job or (job_id and job != job_id) or state not in STATES:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise GoRequestError("go-etl вернул некорректный ответ") from exc
        return Job(job, state, instance_id(payload), payload)

    def loading_status(self, state: State) -> LoadingStatus:
        if not state.job_id:
            return LoadingStatus(WAITING)
        try:
            server_id = self.health()
        except GoRequestError:
            return LoadingStatus("Статус go-etl пока недоступен. Ожидание публикации…")
        if different_instances(state.instance_id, server_id):
            return LoadingStatus(INTERRUPTED, interrupted=True)
        try:
            job = self.job(state.job_id)
        except GoRequestError as exc:
            if exc.missing_job:
                return LoadingStatus(INTERRUPTED, interrupted=True)
            return LoadingStatus("Статус go-etl пока недоступен. Ожидание публикации…")
        if different_instances(state.instance_id, job.instance_id) or job.state in {"failed", "stopped"}:
            return LoadingStatus(INTERRUPTED, interrupted=True)
        return LoadingStatus(WAITING + "\n" + job.status_text())


def different_instances(previous: str, current: str) -> bool:
    return bool(previous and current and previous != current)


def read_ingest_state(settings: dict, timeout: float) -> State | None:
    options = {**settings, "query_timeout_seconds": timeout}
    with clickhouse_client(options, "reader") as reader:
        return read_state(reader)


METADATA_ERRORS = (Error, OSError, EOFError, ValueError)


def track_ingest(
    client: GoClient,
    metadata: Callable[[], State | None],
    progress: Callable[[str], None],
    cancelled: Callable[[], bool],
    poll_seconds: float,
    *,
    on_active: Callable[[Job | None], None] = lambda _: None,
    take_stop: Callable[[], tuple[str, str] | None] = lambda: None,
    confirm_restart: Callable[[RestartOffer], bool] = lambda _: False,
) -> str | None:
    try:
        before = metadata()
    except METADATA_ERRORS:
        baseline = None
    else:
        baseline = before.data_version if before else 0

    def pause() -> bool:
        if cancelled():
            return False
        sleep(poll_seconds)
        return not cancelled()

    def poll(previous: Job) -> Job | str | None:
        notice = LOST_CONTACT
        try:
            current = client.job(previous.job_id)
            current_id = current.instance_id
            if previous.instance_id and not current_id:
                current_id = client.health()
            if not previous.instance_id or previous.instance_id == current_id:
                return replace(current, instance_id=current_id)
        except GoRequestError as exc:
            if exc.code in {"auth_failed", "access_denied"}:
                return str(exc)
            notice = RETRY_PROGRESS.get(exc.code, notice)
        on_active(None)
        progress(notice)
        return recover_job(client, previous, baseline, metadata, progress, pause)

    def recheck_offer(previous: Job) -> Job | str | None:
        progress("Предложение перезапуска устарело. Проверяем актуальный статус…")
        current = poll(previous)
        if isinstance(current, Job) and current.error_code == "restart_offer_expired":
            return RESTART_EXPIRED
        return current

    if cancelled():
        return None
    try:
        job = client.start()
    except GoRequestError as exc:
        return str(exc)

    stopping: tuple[str, str] | None = None
    offer_source: Job | None = None
    submitted_tokens: set[str] = set()
    try:
        while not cancelled():
            if job.state == "running":
                if stopping != job.identity:
                    stopping = None
                stop_error = ""
                if take_stop() == job.identity and stopping is None:
                    on_active(None)
                    try:
                        if not job.instance_id or client.health() != job.instance_id:
                            raise GoRequestError("Не удалось подтвердить процесс Go, который запустил задачу.")
                        if client.stop(job.job_id):
                            stopping = job.identity
                        else:
                            stop_error = STOP_UNCONFIRMED + "\n"
                    except GoRequestError as exc:
                        stop_error = f"Не удалось подтвердить запрос на остановку. {exc}\n"
                on_active(job if stopping is None else None)
                progress((STOPPING + "\n" if stopping is not None else stop_error) + job.status_text())
                if not pause():
                    break
                following = poll(job)
            else:
                on_active(None)
                if job.state == "completed":
                    return job.status_text()
                if job.state == "stopped":
                    return job.status_text() + "\n" + STOPPED
                if job.error_code == "restart_offer_expired":
                    following = recheck_offer(offer_source or job)
                elif job.error_code == "snapshot_changed":
                    try:
                        offer = RestartOffer.from_job(job)
                    except GoRequestError as exc:
                        return str(exc)
                    if offer.token in submitted_tokens:
                        return RESTART_EXPIRED
                    progress("Для запуска нового снимка требуется подтверждение…")
                    if not confirm_restart(offer):
                        return "Перезапуск загрузки отменён."
                    if cancelled():
                        break
                    offer_source = job
                    submitted_tokens.add(offer.token)
                    try:
                        following = client.restart(offer)
                    except GoRequestError as exc:
                        if exc.code != "restart_offer_expired":
                            return f"Не удалось подтвердить перезапуск. {exc}"
                        following = recheck_offer(job)
                elif job.error_code in RETRY_PROGRESS:
                    progress(RETRY_PROGRESS[job.error_code])
                    following = recover_job(client, job, baseline, metadata, progress, pause, after_failure=True)
                else:
                    return job.failure_message()
            if not isinstance(following, Job):
                return following
            job = following
        return None
    finally:
        if not cancelled():
            on_active(None)


def recover_job(
    client: GoClient,
    previous: Job,
    baseline: int | None,
    metadata: Callable[[], State | None],
    progress: Callable[[str], None],
    pause: Callable[[], bool],
    *,
    after_failure: bool = False,
) -> Job | str | None:
    interrupted = previous.failure_message() if after_failure else INTERRUPTED
    while pause():
        server_id = ""
        if not after_failure:
            try:
                server_id = client.health()
            except GoRequestError:
                continue
            if not different_instances(previous.instance_id, server_id):
                try:
                    current = client.job(previous.job_id)
                except GoRequestError as exc:
                    if exc.code in {"auth_failed", "access_denied"}:
                        return str(exc)
                    if not exc.missing_job:
                        if exc.code in RETRY_PROGRESS:
                            progress(RETRY_PROGRESS[exc.code])
                        continue
                else:
                    current_id = current.instance_id or server_id
                    if not previous.instance_id or previous.instance_id == current_id:
                        return replace(current, instance_id=current_id)
                    server_id = current_id

        try:
            state = metadata()
        except METADATA_ERRORS:
            progress(UNKNOWN_DATABASE)
            continue
        if state is None or state.load_state == "idle":
            version = state.data_version if state else 0
            if after_failure and (baseline is None or version <= baseline):
                return interrupted
            if baseline is None:
                return f"Исход обновления неизвестен. Опубликованная версия: {version}."
            if version > baseline:
                return f"Обновление уже опубликовано. Версия данных: {version}."
            return ("Новая версия не опубликована. Исход предыдущей попытки неизвестен. "
                    "Нажмите „Скачать/обновить данные“, чтобы проверить снова.")
        if after_failure and state.job_id == previous.job_id and not different_instances(
            state.instance_id, previous.instance_id,
        ):
            return interrupted
        if state.load_state != "loading" or not state.job_id or different_instances(state.instance_id, server_id):
            return interrupted
        try:
            current = client.job(state.job_id)
            if state.instance_id and not (current.instance_id or server_id):
                server_id = client.health()
        except GoRequestError as exc:
            if exc.code in {"auth_failed", "access_denied"}:
                return str(exc)
            if exc.missing_job:
                return interrupted
            progress(RETRY_PROGRESS.get(exc.code, "Статус попытки загрузки пока недоступен…"))
            continue
        current_id = current.instance_id or server_id
        if state.instance_id and state.instance_id != current_id:
            return interrupted
        return replace(current, instance_id=current_id)
    return None
