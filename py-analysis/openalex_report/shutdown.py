from time import monotonic, sleep

from .cache import State
from .ingest import GoClient, GoRequestError, Job, STOPPING, STOP_UNCONFIRMED, different_instances


class ShutdownUnverified(Exception):
    pass


def local_job_status(client: GoClient, job: Job) -> Job:
    server = client.health()
    if different_instances(job.instance_id, server):
        raise ShutdownUnverified("Go перезапустился. Итоговый статус прежней записи недоступен.")
    current = client.job(job.job_id)
    if different_instances(job.instance_id, current.instance_id) or different_instances(server, current.instance_id):
        raise ShutdownUnverified("Идентификатор процесса Go изменился. Итоговый статус записи неизвестен.")
    if job.instance_id and not (server or current.instance_id):
        raise ShutdownUnverified("Go не вернул идентификатор процесса. Итоговый статус записи неизвестен.")
    return current


def active_for_shutdown(state: State | None, client: GoClient | None, tracked: Job | None) -> Job | None:
    if state is None or state.load_state not in {"idle", "loading"}:
        raise ShutdownUnverified("Состояние записи в ClickHouse неизвестно.")
    candidate = tracked
    if state.load_state == "loading":
        if client is None or not state.job_id:
            raise ShutdownUnverified("В ClickHouse есть незавершённая загрузка. Статус локальной записи не подтверждён.")
        candidate = Job(state.job_id, "running", state.instance_id, {})
    if candidate is None:
        return None
    if client is None:
        raise ShutdownUnverified("Активная задача принадлежит Go, которым скрипт не управляет.")
    current = local_job_status(client, candidate)
    return current if current.state == "running" else None


def stop_for_shutdown(client: GoClient, job: Job, progress, *, wait_seconds: float = 75, poll_seconds: float = 1):
    current = local_job_status(client, job)
    if current.state != "running":
        return
    accepted = client.stop(job.job_id)
    deadline = monotonic() + wait_seconds
    while monotonic() < deadline:
        progress(STOPPING if accepted else STOP_UNCONFIRMED)
        try:
            current = local_job_status(client, job)
        except GoRequestError as exc:
            if exc.missing_job:
                break
        else:
            if current.state != "running":
                return
        sleep(poll_seconds)
    raise ShutdownUnverified("Go не подтвердил завершение записи за время ожидания.")
