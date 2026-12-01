import json
import socket
import unittest
from collections import deque
from contextlib import contextmanager
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from time import monotonic
from unittest.mock import Mock

from clickhouse_driver.errors import NetworkError

from openalex_report.cache import State
from openalex_report.ingest import (
    DISK_FULL, INTERRUPTED, LOST_CONTACT, RESTART_EXPIRED, SESSION_BUSY, STOPPED, STOPPING, STOP_UNCONFIRMED,
    UNKNOWN_DATABASE, GoClient, Job, track_ingest,
)
from openalex_report.shutdown import ShutdownUnverified, stop_for_shutdown


START = "/api/v1/ingest/start"
OLD_JOB = "/api/v1/jobs/old"
NEW_JOB = "/api/v1/jobs/new"
RESTART = "/api/v1/ingest/restart"


def changed_snapshot(token="offer-1"):
    return job("failed", error_code="snapshot_changed", previous_snapshot_date="2026-10-14",
               available_snapshot_date="2026-11-13",
               target_database={"host": "db.test", "port": 9440, "database": "openalex"},
               restart_token=token)


def job(state="running", *, job_id="old", instance="first", **payload):
    return {"state": state, "job_id": job_id, "instance_id": instance, **payload}


def snapshot(version=1, *, status="idle", instance="", job_id=""):
    return State(3, date(2026, 10, 14), None, version, status, instance_id=instance, job_id=job_id,
                 analysis_data_version=1)


@contextmanager
def go_stub(steps):
    expected = deque(steps)
    errors = []

    class Handler(BaseHTTPRequestHandler):
        def respond(self):
            try:
                method, path, status, response, *body = expected.popleft()
                assert (self.command, self.path) == (method, path), (self.command, self.path, method, path)
                if method == "POST":
                    raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                    request = json.loads(raw) if raw else None
                    if raw:
                        assert self.headers["Content-Type"] == "application/json"
                    wanted = body[0] if body else {"source": "s3", "shard_total": 1, "shard_index": 0}
                    assert request == wanted, (request, wanted)
            except (AssertionError, IndexError) as exc:
                errors.append(exc)
                self.send_error(400)
                return
            if callable(response):
                response = response()
            payload = response if isinstance(response, bytes) else json.dumps(response).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = respond

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            yield GoClient({"base_url": f"http://127.0.0.1:{server.server_port}", "timeout_seconds": 1})
        finally:
            server.shutdown()
            thread.join()
            assert not errors, errors
            assert not expected, expected


class GoIngestTests(unittest.TestCase):
    def track(self, steps, metadata=None, **callbacks):
        messages = []
        deadline = monotonic() + 3
        with go_stub(steps) as client:
            result = track_ingest(client, metadata or Mock(return_value=snapshot()), messages.append,
                                  lambda: monotonic() > deadline, 0.005, **callbacks)
        return result, messages

    def test_polling_shows_progress_and_preserves_measured_zero(self):
        metadata = Mock(return_value=snapshot())
        result, messages = self.track([
            ("POST", START, 202, job(job_id="old/1")),
            ("GET", "/api/v1/jobs/old%2F1", 200, job(job_id="old/1", current_key="file.parquet",
                                                    elapsed_seconds=2, counters={"scanned_records": 20,
                                                                                 "dedup_dropped": 0})),
            ("GET", "/api/v1/jobs/old%2F1", 200, job("completed", job_id="old/1",
                started_at="2026-10-14T10:00:00.1Z", finished_at="2026-10-14T10:00:05.123456789Z")),
        ], metadata)
        self.assertIn("завершена", result)
        self.assertIn("С начала задачи, с: 5", result)
        self.assertNotIn("file.parquet", messages[1])
        self.assertIn("Средняя скорость чтения, записей/с: 10.0", messages[1])
        self.assertIn("Дубликаты: 0", messages[1])
        self.assertIn("Некорректные: недоступно", messages[1])
        metadata.assert_called_once()

    def test_progress_uses_elapsed_and_scan_rate_from_go(self):
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, job(elapsed_sec=5.123, scan_rps=234.567, current_rps=20,
                                       current_item="works/part-001.parquet")),
            ("GET", OLD_JOB, 200, job("completed", elapsed_sec=6.0, scan_rps=200)),
        ])
        self.assertIn("С начала задачи, с: 5.1", messages[1])
        self.assertIn("Средняя скорость чтения, записей/с: 234.57", messages[1])
        self.assertNotIn("Текущий элемент", messages[1])
        self.assertIn("С начала задачи, с: 6.0", result)

    def test_conflict_attaches_to_active_job(self):
        result, _ = self.track([
            ("POST", START, 409, {"job_id": "old"}),
            ("GET", OLD_JOB, 200, {"state": "completed"}),
        ], Mock(return_value=snapshot()))
        self.assertIn("завершена", result)

    def test_repeated_start_202_tracks_existing_job_and_health_supplies_identity(self):
        result, _ = self.track([
            ("POST", START, 202, job(job_id="new")),
            ("GET", NEW_JOB, 200, {"job_id": "new", "state": "completed"}),
            ("GET", "/health", 200, {"instance_id": "first"}),
        ])
        self.assertIn("Задача new: завершена", result)

    def test_stop_is_not_sent_after_go_restarts_with_the_same_job_id(self):
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", "/health", 200, {"instance_id": "second"}),
            ("GET", OLD_JOB, 200, job("completed", instance="second")),
            ("GET", "/health", 200, {"instance_id": "second"}),
        ], take_stop=lambda: ("old", "first"))
        self.assertIn("Не удалось подтвердить процесс Go", messages[0])
        self.assertIn("Исход предыдущей попытки неизвестен", result)

    def test_go_unavailable_is_a_real_failed_request(self):
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            client = GoClient({"base_url": f"http://127.0.0.1:{reserved.getsockname()[1]}", "timeout_seconds": 1})
            result = track_ingest(client, Mock(side_effect=NetworkError("offline")), lambda _: None, lambda: False, 0)
        self.assertEqual(result, "Не удалось подключиться к go-etl")

    def test_same_instance_and_old_health_without_identity_resume_polling(self):
        for health, start_job in (({"instance_id": "first"}, job()), (b"ok", {"job_id": "old", "state": "running"})):
            with self.subTest(health=health):
                metadata = Mock(return_value=snapshot())
                result, messages = self.track([
                    ("POST", START, 202, start_job),
                    ("GET", OLD_JOB, 503, {}),
                    ("GET", "/health", 503, {}),
                    ("GET", "/health", 200, health),
                    ("GET", OLD_JOB, 200, {"state": "completed"}),
                ], metadata)
                self.assertIn(LOST_CONTACT, messages)
                self.assertIn("завершена", result)
                metadata.assert_called_once()

    def test_new_instance_waits_for_clickhouse_and_detects_published_version(self):
        metadata = Mock(side_effect=[snapshot(), NetworkError("offline"), snapshot(2)])
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 404, {}),
            ("GET", "/health", 200, {"instance_id": "second"}),
            ("GET", "/health", 200, {"instance_id": "second"}),
        ], metadata)
        self.assertIn(UNKNOWN_DATABASE, messages)
        self.assertEqual(result, "Обновление уже опубликовано. Версия данных: 2.")

    def test_new_instance_follows_active_attempt_from_clickhouse(self):
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 404, {}),
            ("GET", "/health", 200, {"instance_id": "second"}),
            ("GET", NEW_JOB, 200, job(job_id="new", instance="second")),
            ("GET", NEW_JOB, 200, job("completed", job_id="new", instance="second")),
        ], Mock(side_effect=[snapshot(), snapshot(status="loading", job_id="new", instance="second")]))
        self.assertTrue(any("Задача new: выполняется" in text for text in messages))
        self.assertIn("Задача new: завершена", result)

    def test_idle_with_unchanged_version_after_restart_is_inconclusive(self):
        result, _ = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 404, {}),
            ("GET", "/health", 200, {"instance_id": "second"}),
        ], Mock(return_value=snapshot()))
        self.assertIn("Исход предыдущей попытки неизвестен", result)

    def test_new_instance_stale_attempt_and_failed_job_offer_resume(self):
        result, _ = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 404, {}),
            ("GET", "/health", 200, {"instance_id": "second"}),
        ], Mock(side_effect=[snapshot(), snapshot(status="loading", job_id="old", instance="first")]))
        self.assertEqual(result, INTERRUPTED)

        for state in ("failed", "stopped"):
            with self.subTest(state=state):
                result, _ = self.track([
                    ("POST", START, 202, job()),
                    ("GET", OLD_JOB, 200, job(state)),
                ], Mock(return_value=snapshot()))
                self.assertTrue(result.endswith(INTERRUPTED if state == "failed" else STOPPED))

    def test_legacy_missing_job_uses_clickhouse_and_report_waits_after_restart(self):
        result, _ = self.track([
            ("POST", START, 202, {"job_id": "old", "state": "running"}),
            ("GET", OLD_JOB, 404, {}),
            ("GET", "/health", 200, b"ok"),
            ("GET", OLD_JOB, 404, {}),
        ], Mock(side_effect=[snapshot(), snapshot(2)]))
        self.assertIn("Версия данных: 2", result)

        with go_stub([("GET", "/health", 200, {"instance_id": "second"})]) as client:
            message = client.loading_status(snapshot(status="loading", job_id="old", instance="first"))
        self.assertTrue(message.interrupted)
        self.assertIn(INTERRUPTED, message.message)

    def test_stop_acknowledgement_keeps_polling_until_terminal_state(self):
        take_stop = Mock(side_effect=[("old", "first"), None])
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", "/health", 200, {"instance_id": "first"}),
            ("POST", OLD_JOB + "/stop", 200, {"stopped": True}, None),
            ("GET", OLD_JOB, 200, job()),
            ("GET", OLD_JOB, 200, job("stopped")),
        ], take_stop=take_stop)
        self.assertEqual(sum(message.startswith(STOPPING) for message in messages), 2)
        self.assertTrue(result.endswith(STOPPED))

    def test_stop_rejection_preserves_tracking_and_different_instance_is_not_stopped(self):
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", "/health", 200, {"instance_id": "first"}),
            ("POST", OLD_JOB + "/stop", 200, {"stopped": False}, None),
            ("GET", OLD_JOB, 200, job("completed")),
        ], take_stop=lambda: ("old", "first"))
        self.assertIn("Не удалось подтвердить запрос на остановку", messages[0])
        self.assertIn("завершена", result)
        result, _ = self.track([
            ("POST", START, 202, job(instance="second")),
            ("GET", OLD_JOB, 200, job("completed", instance="second")),
        ], take_stop=lambda: ("old", "first"))
        self.assertIn("завершена", result)

    def test_shutdown_checks_job_after_unconfirmed_stop(self):
        running = Job("old", "running", "first", {})
        health = ("GET", "/health", 200, {"instance_id": "first"})
        for status, payload in ((200, job("completed")), (404, {})):
            with self.subTest(status=status):
                steps = [health, ("GET", OLD_JOB, 200, job()),
                         ("POST", OLD_JOB + "/stop", 200, {"stopped": False}, None),
                         health, ("GET", OLD_JOB, 200, job()), health, ("GET", OLD_JOB, status, payload)]
                messages = []
                with go_stub(steps) as client:
                    if status == 404:
                        with self.assertRaises(ShutdownUnverified):
                            stop_for_shutdown(client, running, messages.append, poll_seconds=0)
                    else:
                        stop_for_shutdown(client, running, messages.append, poll_seconds=0)
                self.assertEqual(messages, [STOP_UNCONFIRMED, STOP_UNCONFIRMED])

    def test_failed_job_explains_disk_full_and_clickhouse_access_separately(self):
        for payload, expected in (
            ({"error_code": "disk_full"}, DISK_FULL),
            ({"error_code": "clickhouse_access_denied", "error": {"message": "ClickHouse: access denied"}},
             "недостаточно прав"),
        ):
            with self.subTest(payload=payload):
                result, _ = self.track([
                    ("POST", START, 202, job()),
                    ("GET", OLD_JOB, 200, job("failed", **payload)),
                ])
                self.assertIn(expected, result)

    def test_http_and_job_errors_follow_their_respective_machine_codes(self):
        for code, expected in (
            ("manifest_unavailable", "Манифест снимка пока недоступен"),
            ("disk_full", DISK_FULL),
            ("auth_failed", "ClickHouse отклонил вход"),
            ("access_denied", "недостаточно прав"),
            ("corpus_incomplete", "Причина: Не хватает частей снимка"),
        ):
            with self.subTest(code=code):
                result, _ = self.track([
                    ("POST", START, 503, {"code": code, "message": "Не хватает частей снимка",
                                         "error_code": "snapshot_changed"}),
                ], confirm_restart=lambda _: self.fail("Unexpected restart offer"))
                self.assertIn(expected, result)
                result, _ = self.track([
                    ("POST", START, 202, job()),
                    ("GET", OLD_JOB, 200, job("failed", error_code=code, error="Не хватает частей снимка",
                                              code="snapshot_changed")),
                ], confirm_restart=lambda _: self.fail("Unexpected restart offer"))
                self.assertIn(expected, result)

    def test_unknown_or_absent_codes_keep_the_fallback_safe(self):
        for code in ("future_error", ""):
            with self.subTest(code=code):
                result, _ = self.track([
                    ("POST", START, 422, {"code": code, "message": "private-debug-detail"}),
                ])
                self.assertIn("HTTP 422", result)
                self.assertNotIn("private-debug-detail", result)
                result, _ = self.track([
                    ("POST", START, 202, job()),
                    ("GET", OLD_JOB, 200, job("running", error_code=code)),
                    ("GET", OLD_JOB, 200, job("failed", error_code=code, error="private-debug-detail")),
                ])
                self.assertTrue(result.endswith(INTERRUPTED))
                self.assertNotIn("private-debug-detail", result)

    def test_busy_session_returns_to_menu_without_repeating_mutation(self):
        result, messages = self.track([
            ("POST", START, 409, {"code": "session_busy", "message": "busy"}),
        ])
        self.assertIn("Go уже выполняет другую операцию", result)
        self.assertEqual(messages, [])

    def test_accepted_job_busy_session_rechecks_metadata(self):
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, job("failed", error_code="session_busy")),
            ("GET", NEW_JOB, 200, job("completed", job_id="new")),
        ], Mock(side_effect=[snapshot(), snapshot(status="loading", instance="first", job_id="new")]))
        self.assertEqual(messages.count(SESSION_BUSY), 1)
        self.assertIn("Задача new: завершена", result)

    def test_clickhouse_unavailable_after_acceptance_checks_published_version(self):
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 503, {"code": "clickhouse_unavailable"}),
            ("GET", "/health", 200, {"instance_id": "first"}),
            ("GET", OLD_JOB, 200, job("failed", error_code="clickhouse_unavailable")),
        ], Mock(side_effect=[snapshot(), NetworkError("offline"), snapshot(2)]))
        self.assertEqual(messages.count(UNKNOWN_DATABASE), 3)
        self.assertEqual(result, "Обновление уже опубликовано. Версия данных: 2.")

    def test_cancelled_or_invalid_restart_offer_sends_no_restart_request(self):
        confirm = Mock(return_value=False)
        result, _ = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, changed_snapshot()),
        ], confirm_restart=confirm)
        offer = confirm.call_args.args[0]
        for detail in ("14.10.2026", "13.11.2026", "db.test:9440", "openalex", "works", "dim_topics", "etl_checkpoints"):
            self.assertIn(detail, offer.description())
        self.assertNotIn("offer-1", offer.description())
        self.assertIn("отменён", result)

        malformed = changed_snapshot()
        del malformed["target_database"]
        confirm.reset_mock()
        result, _ = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, malformed),
        ], confirm_restart=confirm)
        confirm.assert_not_called()
        self.assertIn("неполное предложение", result)

    def test_confirmed_restart_sends_token_and_tracks_new_job(self):
        confirm = Mock(return_value=True)
        result, messages = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, changed_snapshot()),
            ("POST", RESTART, 202, job(job_id="new"), {"restart_token": "offer-1"}),
            ("GET", NEW_JOB, 200, job("completed", job_id="new")),
        ], confirm_restart=confirm)
        confirm.assert_called_once()
        self.assertTrue(any("Задача new: выполняется" in message for message in messages))
        self.assertIn("Задача new: завершена", result)

    def test_expired_offer_is_rechecked_and_same_token_is_not_confirmed_again(self):
        confirm = Mock(return_value=True)
        result, _ = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, changed_snapshot()),
            ("POST", RESTART, 409, {"code": "restart_offer_expired", "message": "expired"},
             {"restart_token": "offer-1"}),
            ("GET", OLD_JOB, 200, changed_snapshot()),
        ], confirm_restart=confirm)
        confirm.assert_called_once()
        self.assertEqual(result, RESTART_EXPIRED)

    def test_expired_http_offer_needs_new_confirmation_before_post(self):
        confirm = Mock(side_effect=[True, True])
        result, _ = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, changed_snapshot()),
            ("POST", RESTART, 409, {"code": "restart_offer_expired"}, {"restart_token": "offer-1"}),
            ("GET", OLD_JOB, 200, changed_snapshot("offer-2")),
            ("POST", RESTART, 202, job(job_id="new"), {"restart_token": "offer-2"}),
            ("GET", NEW_JOB, 200, job("completed", job_id="new")),
        ], confirm_restart=confirm)
        self.assertEqual([call.args[0].token for call in confirm.call_args_list], ["offer-1", "offer-2"])
        self.assertIn("Задача new: завершена", result)

    def test_expired_status_rechecks_original_and_requires_new_confirmation(self):
        confirm = Mock(side_effect=[True, False])
        result, _ = self.track([
            ("POST", START, 202, job()),
            ("GET", OLD_JOB, 200, changed_snapshot()),
            ("POST", RESTART, 202, job(job_id="new"), {"restart_token": "offer-1"}),
            ("GET", NEW_JOB, 200, job("failed", job_id="new", error_code="restart_offer_expired")),
            ("GET", OLD_JOB, 200, changed_snapshot("offer-2")),
        ], confirm_restart=confirm)
        self.assertEqual([call.args[0].token for call in confirm.call_args_list], ["offer-1", "offer-2"])
        self.assertIn("отменён", result)
