import argparse
import asyncio
import logging
import os
from datetime import date, datetime, timedelta, timezone
from math import isfinite
from queue import Empty, SimpleQueue
from threading import Event
from time import monotonic

from clickhouse_driver.errors import Error, ServerException
from textual import events, on, work
from textual.app import App, ComposeResult
from textual.containers import Container, Horizontal, VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import Button, Static
from textual.worker import get_current_worker

from .analysis import rebuild_analysis
from .cache import (
    CONNECTION_ERRORS, LoadingInterrupted, RefreshAccessError, ReportCancelled, State, StateChanged,
    read_confirmed_cache, refresh_analysis, wait_for_idle,
)
from .config import APP_CONFIG, read_settings
from .ingest import (
    METADATA_ERRORS, STOPPING, GoClient, GoRequestError, Job, RestartOffer, read_ingest_state, track_ingest,
)
from .kleinberg import validate_parameters
from .launcher import SHUTDOWN_EXIT_CODE
from .report import write_report
from .report_time import local_time
from .services import clickhouse_client
from .shutdown import ShutdownUnverified, active_for_shutdown, stop_for_shutdown


class Workspace(VerticalScroll, can_focus=False):
    def on_resize(self, event: events.Resize) -> None:
        self.set_class(event.size.width < 72, "narrow")
        self.set_class(event.size.width < 39, "tiny")


class ActionDialog(ModalScreen[bool | str]):
    BINDINGS = [("escape", "back", "В меню")]
    AUTO_FOCUS = "#dialog-back"

    def __init__(self, message: str, accept: str | None = None, back: str = "Отмена",
                 alternate: str | None = None, title: str = "Подтверждение"):
        super().__init__()
        self.message = message
        self.accept = accept
        self.back = back
        self.alternate = alternate
        self.title = title

    def on_resize(self, event: events.Resize) -> None:
        self.set_class(event.size.width < 72, "narrow")

    def compose(self) -> ComposeResult:
        with Container(id="dialog-card"):
            yield Static(self.title, id="dialog-title", markup=False)
            with VerticalScroll(id="dialog-body"):
                yield Static(self.message, markup=False, id="dialog-message")
            with Horizontal(id="dialog-actions"):
                if self.accept:
                    yield Button(self.accept, id="dialog-accept", classes="control primary")
                if self.alternate:
                    yield Button(self.alternate, id="dialog-alternate", classes="control")
                yield Button(self.back, id="dialog-back", classes="control quiet")

    @on(Button.Pressed)
    def close_dialog(self, event: Button.Pressed) -> None:
        event.stop()
        self.dismiss("interface" if event.button.id == "dialog-alternate" else event.button.id == "dialog-accept")

    def action_back(self) -> None:
        self.dismiss(False)


def format_time(value: datetime | None) -> str:
    if value is None:
        return "нет сведений"
    return local_time(value).strftime("%d.%m.%Y %H:%M UTC%z")


def format_elapsed(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f} с"
    return str(timedelta(seconds=round(seconds)))


def describe_report(state: State) -> str:
    lines = [f"Версия результатов — {state.analysis_data_version}",
             f"Дата расчёта — {format_time(state.analysis_completed_at)}"]
    if state.analysis_data_version == state.data_version:
        lines.append("Результаты актуальны.")
    else:
        lines += ["Результаты устарели.", f"Текущая версия данных — {state.data_version}",
                  f"Последнее обновление данных — {format_time(state.data_updated_at)}"]
    return "\n".join(lines)


class ReportApp(App):
    TITLE = "Публикации Computer Science"
    CSS_PATH = "tui.tcss"
    ENABLE_COMMAND_PALETTE = False
    preview_mode = False
    ACTION_NAMES = {
        "ingest": "Загрузка данных", "refresh": "Пересчёт", "report": "Экспорт", "exit": "Завершение",
    }
    STATUS_NAMES = {
        "working": "Выполняется", "success": "Готово", "notice": "Сообщение", "error": "Ошибка",
    }
    BINDINGS = [("q", "quit", "Выход")]

    def __init__(self, settings: dict):
        super().__init__()
        self.settings = settings
        actions = settings.get("actions", {})
        self.download_enabled = actions.get("download_data", True)
        self.refresh_enabled = actions.get("refresh_analysis", True)
        self.analysis_action: str | None = None
        self.cancel_analysis = Event()
        self.rebuilding = False
        self.ingest_running = False
        self.ingest_job: Job | None = None
        self.last_ingest_job: Job | None = None
        self.stop_requests: SimpleQueue[tuple[str, str]] = SimpleQueue()
        self.managed_go = os.environ.get("OPENALEX_MANAGED_GO") == "1"
        self.managed_clickhouse = os.environ.get("OPENALEX_MANAGED_CLICKHOUSE") == "1"
        self.shutdown_enabled = actions.get("offer_shutdown_on_exit", False) and (self.managed_go or self.managed_clickhouse)
        self.closing_services = False

    def compose(self) -> ComposeResult:
        with Workspace(id="workspace"):
            with Container(id="desk"):
                with Container(id="masthead"):
                    yield Static("OpenAlex", id="brand")
                    yield Static(self.TITLE, id="workspace-title")
                    if self.preview_mode:
                        yield Static("Предпросмотр · без подключения", id="view-mode")
                    elif not (self.download_enabled or self.refresh_enabled):
                        yield Static("Режим чтения", id="view-mode")
                with Container(id="columns"):
                    with Container(id="commands"):
                        yield Static("Действия", classes="section-title")
                        if self.download_enabled:
                            yield Button("Скачать/обновить данные", id="ingest", classes="control")
                            yield Button("Остановить загрузку данных", id="stop-ingest", classes="control stop hidden")
                        if self.refresh_enabled:
                            yield Button("Обновить результаты анализа", id="refresh", classes="control")
                        yield Button("Создать отчёт", id="report", classes="control primary")
                        yield Button("В меню", id="wait-back", classes="control hidden")
                        yield Button("Выход", id="exit", classes="control quiet")
                    with Container(id="activity"):
                        yield Static("Ход работы", classes="section-title")
                        yield Static("Ожидаю действия", id="activity-empty")
                        for action, enabled in (("ingest", self.download_enabled), ("refresh", self.refresh_enabled),
                                                ("report", True), ("exit", True)):
                            if enabled:
                                with Container(id=f"{action}-entry", classes="activity-entry hidden"):
                                    yield Static("", id=f"{action}-label", classes="activity-label", markup=False)
                                    yield Static("", id=f"{action}-status", markup=False)
        yield Static("Tab — выбор  Enter — запуск  Q — выход", id="keyboard-help")

    @on(Button.Pressed, "#ingest")
    def ingest_pressed(self) -> None:
        if self.rebuilding or self.ingest_running or self.closing_services:
            return
        self.stop_requests = SimpleQueue()
        self.ingest_running = True
        self.update_menu()
        message = "Подготовка демонстрационной загрузки…" if self.preview_mode else "Подключение к go-etl…"
        self.set_status("ingest", message)
        self.request_ingest()

    @on(Button.Pressed, "#stop-ingest")
    def stop_ingest_pressed(self) -> None:
        if self.rebuilding or self.closing_services or self.ingest_job is None:
            return
        self.stop_requests.put(self.ingest_job.identity)
        self.set_ingest_job(None)
        self.set_status("ingest", "Запрашиваем остановку загрузки…")

    @on(Button.Pressed, "#report")
    def report_pressed(self) -> None:
        self.begin_analysis_action("report")

    @on(Button.Pressed, "#refresh")
    def refresh_pressed(self) -> None:
        self.begin_analysis_action("refresh")

    @on(Button.Pressed, "#wait-back")
    def leave_wait(self) -> None:
        if not self.rebuilding:
            self.cancel_analysis.set()

    @on(Button.Pressed, "#exit")
    async def exit_pressed(self) -> None:
        await self.action_quit()

    async def action_quit(self) -> None:
        if self.rebuilding or self.closing_services:
            return
        if self.shutdown_enabled:
            if len(self.screen_stack) == 1:
                if self.analysis_action:
                    self.cancel_analysis.set()
                else:
                    self.closing_services = True
                    self.update_menu()
                    self.request_shutdown()
            return
        self.cancel_analysis.set()
        await super().action_quit()

    @work
    async def request_shutdown(self) -> None:
        try:
            choice = await self.push_screen_wait(ActionDialog(
                "Что закрыть?", "Закрыть всё", alternate="Закрыть интерфейс", title="Завершение работы",
            ))
            if choice == "interface":
                self.exit()
                return
            if choice is not True:
                return
            self.set_status("exit", "Проверяем, идёт ли запись в ClickHouse…")
            client = GoClient({"base_url": "http://go-etl:8081", "timeout_seconds": 3}) if self.managed_go else None
            if self.ingest_running and self.last_ingest_job is None:
                raise ShutdownUnverified("Статус начатой загрузки пока неизвестен.")
            state = await asyncio.to_thread(read_ingest_state, self.settings["clickhouse"], 3)
            active = await asyncio.to_thread(active_for_shutdown, state, client, self.last_ingest_job)
            if active is not None:
                confirmed = await self.push_screen_wait(ActionDialog(
                    f"Загрузка {active.job_id} ещё выполняется. Остановить её и закрыть локальные сервисы?",
                    "Остановить и закрыть", title="Активная загрузка",
                ))
                if not confirmed:
                    self.set_status("exit", "Закрытие сервисов отменено.", "notice")
                    return
                await asyncio.to_thread(
                    stop_for_shutdown, client, active,
                    lambda text: self.call_from_thread(self.set_status, "exit", text),
                )
            self.exit(return_code=SHUTDOWN_EXIT_CODE)
        except (ShutdownUnverified, GoRequestError, *METADATA_ERRORS) as exc:
            reason = str(exc) if isinstance(exc, (ShutdownUnverified, GoRequestError)) else "Нет доступа к состоянию ClickHouse."
            self.set_status("exit", f"{reason} Локальные сервисы оставлены запущенными.", "error")
        finally:
            self.closing_services = False
            self.update_menu()

    def begin_analysis_action(self, action: str) -> None:
        if self.analysis_action is None and not self.rebuilding and not self.closing_services:
            self.analysis_action = action
            self.cancel_analysis.clear()
            self.update_menu()
            self.run_analysis_action(action)

    def set_status(self, action: str, message: str, tone: str = "working") -> None:
        if self.screen_stack:
            screen = self.screen_stack[0]
            screen.query_one("#activity-empty").add_class("hidden")
            screen.query_one(f"#{action}-entry").set_classes(f"activity-entry {tone}")
            screen.query_one(f"#{action}-label", Static).update(
                f"{self.ACTION_NAMES[action]} · {self.STATUS_NAMES[tone]}"
            )
            screen.query_one(f"#{action}-status", Static).update(message)

    def update_menu(self) -> None:
        if not self.screen_stack:
            return
        for button in self.screen_stack[0].query("Button"):
            if button.id == "wait-back":
                button.set_class(self.analysis_action is None or self.rebuilding, "hidden")
                button.disabled = self.rebuilding
            elif button.id == "ingest":
                button.disabled = self.rebuilding or self.ingest_running or self.closing_services
            elif button.id == "stop-ingest":
                button.set_class(self.ingest_job is None, "hidden")
                button.disabled = self.rebuilding or self.ingest_job is None or self.closing_services
            elif button.id in {"report", "refresh"}:
                button.disabled = self.analysis_action is not None or self.closing_services
            elif button.id == "exit":
                button.disabled = self.rebuilding or self.closing_services

    def set_rebuilding(self, active: bool) -> None:
        self.rebuilding = active
        self.update_menu()

    def finish_ingest(self, message: str, tone: str = "notice") -> None:
        self.ingest_running = False
        self.ingest_job = None
        self.last_ingest_job = None
        self.set_status("ingest", message, tone)
        self.update_menu()

    def set_ingest_job(self, job: Job | None) -> None:
        self.ingest_job = job
        if job is not None:
            self.last_ingest_job = job
        self.update_menu()

    def take_stop_request(self) -> tuple[str, str] | None:
        try:
            return self.stop_requests.get_nowait()
        except Empty:
            return None

    async def confirm_ingest_restart(self, offer: RestartOffer) -> bool:
        while self.analysis_action is not None or self.closing_services:
            await asyncio.sleep(0.05)
        response = asyncio.get_running_loop().create_future()

        def dismissed(confirmed: bool | None) -> None:
            if not response.done():
                response.set_result(bool(confirmed))

        self.push_screen(ActionDialog(offer.description(), "Начать заново", title="Смена снимка"), callback=dismissed)
        return await response

    @work(thread=True)
    def request_ingest(self) -> None:
        worker = get_current_worker()
        go = self.settings["go"]
        try:
            poll_seconds = float(go.get("poll_seconds", 1.0))
            if not isfinite(poll_seconds) or poll_seconds <= 0:
                raise ValueError
        except (ValueError, TypeError):
            self.call_from_thread(self.finish_ingest, "Интервал опроса go.poll_seconds должен быть больше нуля")
            return
        message = track_ingest(
            GoClient(go),
            lambda: read_ingest_state(self.settings["clickhouse"], go["timeout_seconds"]),
            lambda text: self.call_from_thread(self.set_status, "ingest", text),
            lambda: worker.is_cancelled,
            poll_seconds,
            on_active=lambda job: self.call_from_thread(self.set_ingest_job, job),
            take_stop=self.take_stop_request,
            confirm_restart=lambda offer: self.call_from_thread(self.confirm_ingest_restart, offer),
        )
        if message is not None and not worker.is_cancelled:
            self.call_from_thread(self.finish_ingest, message)

    def loading_observer(self):
        if self.download_enabled:
            return GoClient(self.settings["go"]).loading_status
        return None

    def preflight(self, progress) -> State | None:
        with clickhouse_client(self.settings["clickhouse"], "reader") as reader:
            return wait_for_idle(reader, progress, cancelled=self.cancel_analysis.is_set,
                                 loading_status=self.loading_observer())

    def no_data_message(self) -> str:
        if self.download_enabled:
            return "Данные ещё не загружены. Выберите „Скачать/обновить данные“ в главном меню."
        return "Данные ещё не загружены."

    async def export_workflow(self, progress) -> str:
        changed = False
        while not self.cancel_analysis.is_set():
            state = await asyncio.to_thread(self.preflight, progress)
            if state is None or state.analysis_data_version == 0:
                if state is None or state.data_version == 0:
                    message = self.no_data_message()
                elif self.refresh_enabled:
                    message = ("Создать отчёт пока нельзя: нет готовых результатов анализа. "
                               "Выберите „Обновить результаты анализа“ в главном меню.")
                else:
                    message = ("Создать отчёт пока нельзя: на сервере нет готовых результатов анализа. "
                               "Попробуйте позже.")
                retry = await self.push_screen_wait(ActionDialog(
                    message, None if self.refresh_enabled else "Проверить снова", back="В меню", title="Экспорт отчёта",
                ))
                if retry:
                    continue
                return message

            message = describe_report(state)
            if changed:
                message = "Сведения изменились. Подтвердите создание отчёта заново.\n\n" + message
            if not await self.push_screen_wait(ActionDialog(
                message, f"Создать отчёт по версии {state.analysis_data_version}", title="Экспорт отчёта",
            )):
                return "Создание отчёта отменено."
            self.set_status("report", "Чтение подтверждённого комплекта…")
            try:
                cache = await asyncio.to_thread(read_confirmed_cache, self.settings["clickhouse"], state)
            except StateChanged:
                changed = True
                continue
            if self.cancel_analysis.is_set():
                break
            self.set_status("report", "Запись отчёта в results/…")
            created_at = local_time()
            try:
                path = await asyncio.to_thread(write_report, cache, created_at=created_at)
            except (OSError, ValueError) as exc:
                return f"Не удалось записать отчёт в results/: {exc}"
            return f"Отчёт создан: results/{path.name}\nВремя создания — {created_at:%d.%m.%Y %H:%M:%S UTC%z}"
        raise ReportCancelled

    async def refresh_workflow(self, progress) -> str:
        model = self.settings.get("kleinberg", {})
        s, gamma = float(model.get("s", 1.5)), float(model.get("gamma", 1.0))
        validate_parameters(s, gamma)
        started = None
        summary = None

        def set_rebuilding(active: bool) -> None:
            nonlocal started
            if active:
                started = monotonic()
            self.call_from_thread(self.set_rebuilding, active)

        def rebuild(writer, state: State) -> None:
            nonlocal summary
            summary = rebuild_analysis(writer, state, s=s, gamma=gamma)

        changed = False
        while not self.cancel_analysis.is_set():
            state = await asyncio.to_thread(self.preflight, progress)
            if state is None or state.data_version == 0:
                return self.no_data_message()
            confirmed = None
            if state.analysis_data_version == state.data_version or changed:
                if state.analysis_data_version == state.data_version:
                    message = ("Результаты анализа актуальны. Версия данных и результатов "
                               f"— {state.data_version}. Пересчитать всё равно?")
                else:
                    message = (f"Текущая версия данных — {state.data_version}. "
                               "Обновить результаты анализа?")
                if changed:
                    message = "Состояние изменилось. Подтвердите действие заново.\n\n" + message
                if not await self.push_screen_wait(ActionDialog(message, "Пересчитать", title="Пересчёт анализа")):
                    return "Пересчёт отменён."
                confirmed = state
            try:
                before, after = await asyncio.to_thread(
                    refresh_analysis, self.settings["clickhouse"], progress, rebuild,
                    confirmed=confirmed, cancelled=self.cancel_analysis.is_set,
                    loading_status=self.loading_observer(),
                    set_rebuilding=set_rebuilding,
                )
            except StateChanged:
                changed = True
                continue
            if after is None or after.data_version == 0:
                return self.no_data_message()
            if before == after:
                return f"Результаты анализа актуальны. Версия данных и результатов — {after.data_version}."
            if before.analysis_data_version == 0:
                message = f"Результаты анализа готовы для версии данных {after.data_version}."
            elif before.analysis_data_version == after.data_version:
                message = f"Результаты анализа пересчитаны для версии данных {after.data_version}."
            else:
                message = (f"Результаты анализа обновлены с версии данных {before.analysis_data_version} "
                           f"до версии {after.data_version}.")
            if started is not None:
                message += f"\nВремя пересчёта: {format_elapsed(monotonic() - started)}"
            if summary is not None:
                message += (f"\nТем и направлений проверено на всплески: {summary.series_count}"
                            f"\nВсплесков до фильтров: {summary.burst_count}")
            return message
        raise ReportCancelled

    @work
    async def run_analysis_action(self, action: str) -> None:
        message = "Подготовка предпросмотра…" if self.preview_mode else "Проверка данных в ClickHouse…"
        self.set_status(action, message)

        def progress(message: str) -> None:
            self.call_from_thread(self.set_status, action, message)

        tone = "error"
        try:
            workflow = self.export_workflow if action == "report" else self.refresh_workflow
            message = await workflow(progress)
            if message.startswith(("Отчёт создан", "Результаты анализа")):
                tone = "success"
            else:
                tone = "error" if message.startswith("Не удалось записать") else "notice"
        except ReportCancelled:
            message = "Действие отменено."
            tone = "notice"
        except LoadingInterrupted:
            message = ("Загрузка не завершена. Нажмите „Скачать/обновить данные“, чтобы продолжить."
                       if self.download_enabled else "Загрузка не завершена. Обратитесь к команде проекта.")
        except RefreshAccessError as exc:
            message = ("Недостаточно прав ClickHouse для пересчёта результатов" if exc.code == 497
                       else "ClickHouse отклонил учётные данные для пересчёта")
        except ServerException as exc:
            if exc.code in {193, 516}:
                message = "Не удалось прочитать состояние ClickHouse. Проверьте доступ для чтения. Вход отклонён."
            elif exc.code == 497:
                message = "Не удалось прочитать состояние ClickHouse. Проверьте доступ для чтения. Недостаточно прав."
            else:
                message = f"ClickHouse не выполнил запрос (код {exc.code})"
        except CONNECTION_ERRORS:
            message = "ClickHouse недоступен или соединение прервалось"
        except Error as exc:
            message = f"Не удалось прочитать данные ClickHouse ({type(exc).__name__})"
        except (TypeError, ValueError) as exc:
            message = str(exc)
        finally:
            self.analysis_action = None
            self.update_menu()
        self.set_status(action, message, tone)


class PreviewReportApp(ReportApp):
    preview_mode = True
    example = State(
        revision=3, snapshot_date=date(2026, 10, 14), data_updated_at=None,
        data_version=1, load_state="idle", analysis_data_version=1,
        analysis_completed_at=datetime(2026, 10, 15, 12, tzinfo=timezone.utc),
    )

    def __init__(self):
        super().__init__({"actions": {"download_data": True, "refresh_analysis": True}})

    @work
    async def request_ingest(self) -> None:
        for tick in range(20):
            elapsed = tick + 1
            job = Job("demo", "running", "preview", {
                "elapsed_sec": elapsed, "scan_rps": 1240, "scanned_records": elapsed * 1240,
                "matched_records": elapsed * 132, "written_records": elapsed * 118,
                "dedup_dropped": elapsed * 10, "rejected_records": elapsed * 4,
                "bytes_read": elapsed * 921600,
            })
            self.set_ingest_job(job)
            self.set_status("ingest", job.status_text())
            await asyncio.sleep(1)
            if self.take_stop_request() == job.identity:
                self.set_status("ingest", STOPPING)
                await asyncio.sleep(0.5)
                self.finish_ingest("Демонстрационная загрузка остановлена.")
                return
        self.finish_ingest("Демонстрационная загрузка завершена.", "success")

    async def refresh_workflow(self, _progress) -> str:
        message = "Результаты анализа актуальны. Версия данных и результатов — 1. Пересчитать всё равно?"
        if not await self.push_screen_wait(ActionDialog(message, "Пересчитать", title="Пересчёт анализа")):
            return "Пересчёт отменён."
        started = monotonic()
        self.set_rebuilding(True)
        try:
            for stage in ("Расчёт годовых показателей…", "Расчёт квартальных всплесков…", "Подготовка комплекта…"):
                self.set_status("refresh", stage)
                await asyncio.sleep(1.5)
        finally:
            self.set_rebuilding(False)
        return f"Результаты анализа пересчитаны для версии данных 1.\nВремя пересчёта: {format_elapsed(monotonic() - started)}"

    async def export_workflow(self, progress) -> str:
        confirmed = await self.push_screen_wait(ActionDialog(
            describe_report(self.example), "Создать отчёт по версии 1", title="Экспорт отчёта",
        ))
        return ("Предпросмотр завершён. HTML создаётся в рабочем режиме."
                if confirmed else "Создание отчёта отменено.")


def main() -> None:
    parser = argparse.ArgumentParser(description=ReportApp.TITLE)
    parser.add_argument("--preview", action="store_true", help="Посмотреть интерфейс с демонстрационными данными")
    options = parser.parse_args()
    if options.preview:
        app = PreviewReportApp()
    else:
        try:
            settings = read_settings()
        except (OSError, ValueError) as exc:
            parser.exit(2, f"Не удалось прочитать {APP_CONFIG}: {exc}\n")
        logging.getLogger("clickhouse_driver.connection").setLevel(logging.CRITICAL)
        app = ReportApp(settings)
    app.run()
    raise SystemExit(app.return_code or 0)


if __name__ == "__main__":
    main()
