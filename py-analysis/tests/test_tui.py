import asyncio
import os
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from threading import Event
from unittest.mock import patch

from textual.widgets import Button, Static

from openalex_report.__main__ import ActionDialog, PreviewReportApp, ReportApp
from openalex_report.analysis import AnalysisSummary
from openalex_report.cache import ReportCache, State, StateChanged
from openalex_report.ingest import STOPPED, STOPPING
from openalex_report.launcher import SHUTDOWN_EXIT_CODE
from test_ingest import NEW_JOB, OLD_JOB, RESTART, START, changed_snapshot, go_stub, job


SNAPSHOT = date(2026, 10, 14)
UPDATED = datetime(2026, 10, 14, tzinfo=timezone.utc)
READY = State(3, SNAPSHOT, UPDATED, 1, "idle", analysis_data_version=1,
              analysis_snapshot_date=SNAPSHOT, analysis_completed_at=UPDATED)
CURRENT_DATA = READY._replace(revision=4, data_version=2)


def app_for(*, refresh=False):
    return ReportApp({"clickhouse": {}, "actions": {"download_data": False, "refresh_analysis": refresh}})


async def dialog_ready(app, pilot, previous=None):
    for _ in range(100):
        if isinstance(app.screen, ActionDialog) and app.screen is not previous and app.screen.query("#dialog-back"):
            await pilot.pause()
            return app.screen
        await pilot.pause(0.01)
    raise AssertionError("Confirmation dialog did not appear")


class AppWorkflowTests(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_waits_for_go_terminal_state_before_signalling_launcher(self):
        running = READY._replace(load_state="loading", job_id="old", instance_id="first")
        live_status = [("GET", "/health", 200, {"instance_id": "first"}), ("GET", OLD_JOB, 200, job())]
        steps = live_status + live_status + [
            ("POST", OLD_JOB + "/stop", 200, {"stopped": True}, None),
            ("GET", "/health", 200, {"instance_id": "first"}),
            ("GET", OLD_JOB, 200, job("stopped")),
        ]
        with go_stub(steps) as endpoint, \
                patch.dict(os.environ, {"OPENALEX_MANAGED_GO": "1", "OPENALEX_MANAGED_CLICKHOUSE": "1"}), \
                patch("openalex_report.__main__.GoClient", return_value=endpoint), \
                patch("openalex_report.__main__.read_ingest_state", return_value=running):
            app = ReportApp({"clickhouse": {}, "actions": {"download_data": False, "offer_shutdown_on_exit": True}})
            async with app.run_test(size=(100, 28)) as pilot:
                await pilot.click("#exit")
                first = await dialog_ready(app, pilot)
                self.assertEqual(first.alternate, "Закрыть интерфейс")
                await pilot.click("#dialog-accept")
                second = await dialog_ready(app, pilot, previous=first)
                self.assertIn("old", second.message)
                self.assertIsNone(app.return_code)
                await pilot.click("#dialog-accept")
            self.assertEqual(app.return_code, SHUTDOWN_EXIT_CODE)

    async def test_interface_exit_skips_local_service_shutdown(self):
        with patch.dict(os.environ, {"OPENALEX_MANAGED_CLICKHOUSE": "1"}), \
                patch("openalex_report.__main__.read_ingest_state") as metadata:
            app = ReportApp({"clickhouse": {}, "actions": {"download_data": False, "offer_shutdown_on_exit": True}})
            async with app.run_test(size=(100, 28)) as pilot:
                await pilot.click("#exit")
                await dialog_ready(app, pilot)
                await pilot.click("#dialog-alternate")
            metadata.assert_not_called()
            self.assertEqual(app.return_code, 0)

    async def test_reader_only_can_retry_an_empty_package(self):
        app = app_for()
        empty = READY._replace(analysis_data_version=0, analysis_snapshot_date=None)
        with patch.object(app, "preflight", side_effect=[empty, READY]):
            async with app.run_test(size=(100, 28)) as pilot:
                self.assertEqual([button.id for button in app.query("Button") if button.display],
                                 ["report", "exit"])
                await pilot.click("#report")
                dialog = await dialog_ready(app, pilot)
                self.assertIn("на сервере нет готовых результатов", dialog.message)
                self.assertEqual(dialog.accept, "Проверить снова")
                self.assertTrue(await pilot.click("#dialog-accept"))
                dialog = await dialog_ready(app, pilot, previous=dialog)
                self.assertEqual(dialog.accept, "Создать отчёт по версии 1")
                await pilot.click("#dialog-back")
                await asyncio.wait_for(app.workers.wait_for_complete(), timeout=5)
                self.assertFalse(app.query_one("#report", Button).disabled)

    async def test_export_asks_again_if_metadata_changes_and_keeps_writer_unused(self):
        app = app_for()
        cache = ReportCache(CURRENT_DATA, [], [], [], [])
        destination = Path("/app/results/report-v1-2026-12-01_23-45-18.html")
        with patch.object(app, "preflight", side_effect=[READY, CURRENT_DATA]), \
                patch("openalex_report.__main__.read_confirmed_cache", side_effect=[
                    StateChanged, cache,
                ]) as read, patch("openalex_report.__main__.refresh_analysis") as refresh, \
                patch("openalex_report.__main__.write_report", return_value=destination) as write:
            async with app.run_test(size=(100, 28)) as pilot:
                await pilot.click("#report")
                dialog = await dialog_ready(app, pilot)
                self.assertNotIn("уже существует", dialog.message)
                self.assertTrue(await pilot.click("#dialog-accept"))
                dialog = await dialog_ready(app, pilot, previous=dialog)
                self.assertIn("Подтвердите создание отчёта заново", dialog.message)
                self.assertIn("Текущая версия данных — 2", dialog.message)
                self.assertEqual(dialog.accept, "Создать отчёт по версии 1")
                write.assert_not_called()
                await pilot.click("#dialog-accept")
                await asyncio.wait_for(app.workers.wait_for_complete(), timeout=5)
                created_at = write.call_args.kwargs["created_at"]
                self.assertEqual(str(app.query_one("#report-status", Static).content),
                                 f"Отчёт создан: results/{destination.name}\n"
                                 f"Время создания — {created_at:%d.%m.%Y %H:%M:%S UTC%z}")
            self.assertEqual([call.args[1] for call in read.call_args_list], [READY, CURRENT_DATA])
            write.assert_called_once_with(cache, created_at=created_at)
            refresh.assert_not_called()

    async def test_refresh_cancel_and_confirm_lock_exit_without_writing_html(self):
        app = app_for(refresh=True)
        started, proceed = Event(), Event()

        def refresh(_settings, _progress, rebuild, **options):
            options["set_rebuilding"](True)
            try:
                started.set()
                if not proceed.wait(5):
                    raise AssertionError("Rebuild was not released")
                rebuild(None, READY)
                return READY, READY._replace(revision=5)
            finally:
                options["set_rebuilding"](False)

        with patch.object(app, "preflight", return_value=READY), \
                patch("openalex_report.__main__.refresh_analysis", side_effect=refresh) as run, \
                patch("openalex_report.__main__.rebuild_analysis", return_value=AnalysisSummary(28, 17)), \
                patch("openalex_report.__main__.monotonic", side_effect=[100.0, 172.0]), \
                patch("openalex_report.__main__.write_report") as write:
            async with app.run_test(size=(100, 28)) as pilot:
                await pilot.click("#refresh")
                await dialog_ready(app, pilot)
                await pilot.click("#dialog-back")
                await asyncio.wait_for(app.workers.wait_for_complete(), timeout=5)
                run.assert_not_called()
                await pilot.click("#refresh")
                await dialog_ready(app, pilot)
                await pilot.click("#dialog-accept")
                try:
                    for _ in range(100):
                        if started.is_set():
                            break
                        await pilot.pause(0.01)
                    self.assertTrue(started.is_set())
                    self.assertTrue(all(button.disabled for button in app.query("Button")))
                    await pilot.press("q", "ctrl+q")
                    self.assertTrue(app.is_running)
                    self.assertFalse(app.cancel_analysis.is_set())
                finally:
                    proceed.set()
                await asyncio.wait_for(app.workers.wait_for_complete(), timeout=5)
                self.assertFalse(app.query_one("#exit", Button).disabled)
                status = str(app.query_one("#refresh-status", Static).content)
                self.assertIn("пересчитаны", status)
                self.assertIn("Время пересчёта: 0:01:12", status)
                self.assertIn("Тем и направлений проверено на всплески: 28", status)
                self.assertIn("Всплесков до фильтров: 17", status)
            write.assert_not_called()

    async def test_restart_dialog_cancels_or_confirms_real_stub_request(self):
        for confirm in (False, True):
            with self.subTest(confirm=confirm):
                steps = [("POST", START, 202, job()), ("GET", OLD_JOB, 200, changed_snapshot())]
                if confirm:
                    steps += [("POST", RESTART, 202, job(job_id="new"), {"restart_token": "offer-1"}),
                              ("GET", NEW_JOB, 200, job("completed", job_id="new"))]
                with go_stub(steps) as client, \
                        patch("openalex_report.__main__.read_ingest_state", return_value=READY):
                    app = ReportApp({"clickhouse": {}, "go": {
                        "base_url": client.base_url, "timeout_seconds": 1, "poll_seconds": 0.05,
                    }})
                    async with app.run_test(size=(100, 28)) as pilot:
                        self.assertTrue(await pilot.click("#ingest"))
                        dialog = await dialog_ready(app, pilot)
                        self.assertEqual(dialog.accept, "Начать заново")
                        self.assertIn("db.test:9440", dialog.message)
                        self.assertIn("works, dim_topics и etl_checkpoints", dialog.message)
                        self.assertNotIn("offer-1", dialog.message)
                        self.assertTrue(await pilot.click("#dialog-accept" if confirm else "#dialog-back"))
                        await asyncio.wait_for(app.workers.wait_for_complete(), timeout=5)
                        status = str(app.query_one("#ingest-status", Static).content)
                        self.assertIn("завершена" if confirm else "отменён", status)

    async def test_stop_button_tracks_real_stub_until_terminal_status(self):
        allow_running, allow_stopped = Event(), Event()

        def running():
            allow_running.wait(2)
            return job()

        def stopped():
            allow_stopped.wait(2)
            return job("stopped")

        steps = [
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, running),
            ("GET", "/health", 200, {"instance_id": "first"}),
            ("POST", OLD_JOB + "/stop", 200, {"stopped": True}, None),
            ("GET", OLD_JOB, 200, stopped),
        ]
        with go_stub(steps) as client, patch("openalex_report.__main__.read_ingest_state", return_value=READY):
            app = ReportApp({"clickhouse": {}, "go": {
                "base_url": client.base_url, "timeout_seconds": 3, "poll_seconds": 0.05,
            }})
            async with app.run_test(size=(100, 28)) as pilot:
                stop = app.query_one("#stop-ingest", Button)
                status = app.query_one("#ingest-status", Static)
                try:
                    self.assertFalse(stop.display)
                    self.assertTrue(await pilot.click("#ingest"))
                    for _ in range(100):
                        if stop.display:
                            break
                        await pilot.pause(0.01)
                    await pilot.pause()
                    self.assertTrue(await pilot.click("#stop-ingest"))
                    allow_running.set()
                    for _ in range(100):
                        if STOPPING in str(status.content):
                            break
                        await pilot.pause(0.01)
                    self.assertIn(STOPPING, str(status.content))
                    self.assertFalse(stop.display)
                finally:
                    allow_running.set()
                    allow_stopped.set()
                await asyncio.wait_for(app.workers.wait_for_complete(), timeout=5)
                self.assertIn(STOPPED, str(status.content))

    async def test_narrow_layout_keeps_status_and_dialog_keyboard_controls_available(self):
        app = app_for(refresh=True)
        async with app.run_test(size=(104, 28)) as pilot:
            commands, activity = app.query_one("#commands"), app.query_one("#activity")
            self.assertLess(commands.region.x, activity.region.x)
            self.assertEqual(commands.region.y, activity.region.y)

            await pilot.resize_terminal(42, 24)
            app.set_status("refresh", "Недостаточно прав для пересчёта. " * 8, "error")
            await pilot.pause()
            self.assertLess(commands.region.y, activity.region.y)
            self.assertIn("Ошибка", str(app.query_one("#refresh-label", Static).content))
            self.assertTrue(app.query_one("#refresh-entry").has_class("error"))
            self.assertLess(app.query_one("#refresh-label").region.y, app.query_one("#keyboard-help").region.y)

            dialog = ActionDialog(
                "Подтвердите действие. Изменения повлияют на текущий комплект. " * 12,
                "Подтвердить", alternate="Закрыть интерфейс",
            )
            await app.push_screen(dialog)
            await dialog_ready(app, pilot)
            accept, back = dialog.query_one("#dialog-accept"), dialog.query_one("#dialog-back")
            self.assertLess(accept.region.y, back.region.y)
            self.assertLessEqual(back.region.bottom, app.size.height)
            self.assertIs(app.focused, back)
            await pilot.press("shift+tab")
            self.assertEqual(app.focused.id, "dialog-alternate")
            await pilot.press("escape")
            self.assertIsNot(app.screen, dialog)

    async def test_preview_confirmed_refresh_finishes_without_using_clickhouse(self):
        app = PreviewReportApp()
        with patch("openalex_report.__main__.clickhouse_client") as connection:
            async with app.run_test(size=(100, 28)) as pilot:
                await pilot.click("#refresh")
                dialog = await dialog_ready(app, pilot)
                self.assertIn("Пересчитать всё равно?", dialog.message)
                await pilot.click("#dialog-accept")
                await asyncio.wait_for(app.workers.wait_for_complete(), timeout=8)
                self.assertIn("пересчитаны", str(app.query_one("#refresh-status", Static).content))
                self.assertTrue(app.query_one("#refresh-entry").has_class("success"))
                self.assertFalse(app.query_one("#refresh", Button).disabled)
            connection.assert_not_called()
