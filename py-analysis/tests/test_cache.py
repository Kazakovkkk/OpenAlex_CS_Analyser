import os
import unittest
from collections import deque
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from clickhouse_driver.errors import NetworkError, ServerException

from openalex_report.cache import (
    CACHE_TABLES, CS_TOPIC_ROWS, GEOGRAPHY_SCHEMA_QUERIES, SESSION_LIMIT, STATE_INSERT, STATE_SQL, LoadingInterrupted, LoadingStatus,
    ReportCancelled, State, StateChanged, WriterSession, read_confirmed_cache, read_state, refresh_analysis,
    wait_for_idle,
)
from openalex_report.services import clickhouse_client
from test_launcher import development_settings


SNAPSHOT = date(2026, 10, 14)
COMPLETED = datetime(2026, 10, 14, 12, 0, tzinfo=timezone.utc)
CS_TOPICS_PRESENT = ("SELECT count() " + CS_TOPIC_ROWS, [(1,)])


def state(version=1, analysis=0, revision=1, load="idle", phase=""):
    return (1, *State(
        revision, SNAPSHOT, COMPLETED, version, load, SNAPSHOT, "manifest", "instance", "job",
        analysis, SNAPSHOT if analysis else None, COMPLETED if analysis else None, phase,
    ))


class ScriptedClient:
    def __init__(self, *responses):
        self.responses = deque(responses)
        self.connection = SimpleNamespace(socket=object(), connected=True)
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.closed = True

    def execute(self, query, params=None):
        expected, result = self.responses.popleft()
        if isinstance(expected, tuple):
            expected, expected_params = expected
            assert params == expected_params, (params, expected_params)
        assert query.startswith(expected), (query, expected)
        if isinstance(result, Exception):
            raise result
        return result


def load_cache(revision, marker):
    return [
        *[(f"SELECT * FROM {table}", [(marker,)]) for table in CACHE_TABLES],
        ("SELECT max(state_revision)", [(revision,)]),
    ]


def publish(revision, version, result=None, *, data_version=1, phase=""):
    return ((STATE_INSERT, [state(version=data_version, analysis=version, revision=revision, phase=phase)]),
            result)


class CacheProtocolTests(unittest.TestCase):
    def run_refresh(self, *clients, rebuild=lambda *_: None, **kwargs):
        with patch("openalex_report.cache.clickhouse_client", side_effect=clients) as factory, \
                patch("openalex_report.cache.datetime") as clock:
            clock.now.return_value = COMPLETED
            result = refresh_analysis({}, lambda _: None, rebuild, poll_seconds=0, **kwargs)
            self.assertEqual([call.args[1] for call in factory.call_args_list],
                             ["reader"] + ["writer"] * (len(clients) - 1))
        for client in clients:
            self.assertTrue(client.closed)
            self.assertFalse(client.responses)
        return result

    def test_wait_for_loading_and_report_interruption(self):
        loading, idle = state(load="loading"), state()
        reader = ScriptedClient((STATE_SQL, [loading]), (STATE_SQL, [idle]))
        self.assertEqual(wait_for_idle(reader, lambda _: None, poll_seconds=0), State(*idle[1:]))
        reader = ScriptedClient((STATE_SQL, [loading]))
        with self.assertRaises(LoadingInterrupted):
            wait_for_idle(reader, lambda _: None, loading_status=lambda _: LoadingStatus("test", True))

    def test_waits_through_each_loading_phase_and_can_be_cancelled(self):
        phases = ("resetting", "full", "incremental")
        idle = state(revision=5)
        steps = [(STATE_SQL, [state(load="loading", phase=phase, revision=index)])
                 for index, phase in enumerate(phases, start=2)]

        reader = ScriptedClient(*steps, (STATE_SQL, [idle]))
        seen = []

        def observe(loading):
            seen.append(loading.load_phase)
            return LoadingStatus("Ожидаем публикацию")

        self.assertEqual(wait_for_idle(reader, lambda _: None, poll_seconds=0, loading_status=observe),
                         State(*idle[1:]))
        self.assertEqual(seen, list(phases))

        reader = ScriptedClient(*steps)
        messages = []
        with self.assertRaises(ReportCancelled):
            wait_for_idle(reader, messages.append, poll_seconds=0, cancelled=lambda: len(messages) == 1)
        self.assertEqual(len(reader.responses), 2)

    def test_reconfirmation_if_state_changes_before_or_during_read(self):
        approved, newer = state(analysis=1, revision=3), state(analysis=1, revision=5)
        for sequence in (((STATE_SQL, [newer]),), ((STATE_SQL, [approved]), *load_cache(5, "mixed"))):
            reader = ScriptedClient(*sequence)
            with patch("openalex_report.cache.clickhouse_client", return_value=reader) as connect:
                with self.assertRaises(StateChanged):
                    read_confirmed_cache({}, State(*approved[1:]))
                connect.assert_called_once_with({}, "reader")
            self.assertFalse(reader.responses)

    def test_busy_slot_then_reuse_other_clients_cache(self):
        reader = ScriptedClient(
            (STATE_SQL, [state()]), (STATE_SQL, [state(analysis=1, revision=3)]),
        )
        writer = ScriptedClient((STATE_SQL, ServerException("busy", code=SESSION_LIMIT)))
        before, after = self.run_refresh(reader, writer, rebuild=lambda *_: self.fail("unexpected rebuild"))
        self.assertEqual(before, after)
        self.assertEqual(after.analysis_data_version, 1)

    def test_reader_loads_previous_published_package(self):
        for version in (0, 2):
            with self.subTest(version=version):
                current = state(version=version, analysis=1, revision=6)
                reader = ScriptedClient((STATE_SQL, [current]), *load_cache(6, "previous"))
                with patch("openalex_report.cache.clickhouse_client", return_value=reader):
                    report = read_confirmed_cache({}, State(*current[1:]))
                self.assertEqual(report.state.data_version, version)
                self.assertEqual(report.state.analysis_data_version, 1)
                self.assertEqual(report.topics, [("previous",)])

    def test_rebuild_after_invalidation_and_check_lost_publication_ack(self):
        stale = state(version=2, revision=6, phase="incremental")
        ready = state(version=2, analysis=2, revision=8, phase="incremental")
        reader = ScriptedClient((STATE_SQL, [stale]), (STATE_SQL, [ready]))
        writer = ScriptedClient(
            (STATE_SQL, [stale]), CS_TOPICS_PRESENT, *((query, []) for query in GEOGRAPHY_SCHEMA_QUERIES),
            publish(7, 0, data_version=2, phase="incremental"),
            *[(f"TRUNCATE TABLE {table} SYNC", None) for table in CACHE_TABLES],
            ("INSERT INTO cache_period", None), ("INSERT INTO cache_report_topics", None),
            publish(8, 2, NetworkError("lost acknowledgement"), data_version=2, phase="incremental"),
        )
        _, result = self.run_refresh(reader, writer, rebuild=lambda session, _: session.execute("INSERT INTO cache_period"))
        self.assertEqual(result.analysis_data_version, 2)
        self.assertEqual(result.load_phase, "incremental")

    def test_failed_rebuild_never_publishes_and_next_attempt_restarts(self):
        reader = ScriptedClient((STATE_SQL, [state()]))
        writer = ScriptedClient((STATE_SQL, [state()]), CS_TOPICS_PRESENT,
                                *((query, []) for query in GEOGRAPHY_SCHEMA_QUERIES), publish(2, 0),
                                ("TRUNCATE TABLE cache_period SYNC", NetworkError("disconnected")))
        with self.assertRaises(NetworkError):
            self.run_refresh(reader, writer, rebuild=lambda *_: self.fail("unexpected rebuild"))
        self.assertTrue(writer.closed)
        self.assertFalse(writer.responses)

        reader = ScriptedClient((STATE_SQL, [state(revision=2)]))
        writer = ScriptedClient(
            (STATE_SQL, [state(revision=2)]), CS_TOPICS_PRESENT, *((query, []) for query in GEOGRAPHY_SCHEMA_QUERIES),
            publish(3, 0),
            *[(f"TRUNCATE TABLE {table} SYNC", None) for table in CACHE_TABLES],
            ("INSERT INTO cache_report_topics", None), publish(4, 1),
        )
        _, result = self.run_refresh(reader, writer)
        self.assertEqual(result.revision, 4)

    def test_missing_cs_topics_leaves_published_cache_intact(self):
        approved = state(analysis=1, revision=3)
        reader = ScriptedClient((STATE_SQL, [approved]))
        writer = ScriptedClient((STATE_SQL, [approved]), ("SELECT count() " + CS_TOPIC_ROWS, [(0,)]))
        with self.assertRaisesRegex(ValueError, "нет тем Computer Science"):
            self.run_refresh(reader, writer, confirmed=State(*approved[1:]))
        self.assertTrue(writer.closed)
        self.assertFalse(writer.responses)

    def test_old_schema_leaves_published_cache_intact(self):
        approved = state(analysis=1, revision=3)
        reader = ScriptedClient((STATE_SQL, [approved]))
        writer = ScriptedClient((STATE_SQL, [approved]), CS_TOPICS_PRESENT,
                                (GEOGRAPHY_SCHEMA_QUERIES[0], ServerException("Unknown identifier", code=47)))
        with self.assertRaisesRegex(ValueError, "схему и права ClickHouse"):
            self.run_refresh(reader, writer, confirmed=State(*approved[1:]))
        self.assertFalse(writer.responses)

    def test_no_replacement_physical_connection(self):
        client = ScriptedClient()
        writer = WriterSession(client)
        client.connection.socket = object()
        with self.assertRaises(NetworkError):
            writer.execute("TRUNCATE TABLE cache_period SYNC")

    def test_forced_refresh_stops_if_confirmed_state_changes_before_slot(self):
        approved, newer = state(analysis=1, revision=3), state(analysis=1, revision=5)
        reader = ScriptedClient((STATE_SQL, [approved]), (STATE_SQL, [newer]))
        writer = ScriptedClient((STATE_SQL, [newer]))
        with self.assertRaises(StateChanged):
            self.run_refresh(reader, writer, confirmed=State(*approved[1:]))
        self.assertFalse(reader.responses)
        self.assertFalse(writer.responses)


@unittest.skipUnless(os.environ.get("OPENALEX_TEST_CLICKHOUSE") == "1", "requires local ClickHouse")
class NativeSessionTests(unittest.TestCase):
    def test_both_passwords_share_one_idle_native_slot(self):
        python_settings = development_settings()
        go_settings = {**python_settings, "writer": {"user": "pipeline_writer", "password": "openalex-local-go"}}
        pairs = ((python_settings, python_settings), (python_settings, go_settings), (go_settings, python_settings))
        for holder, contender in pairs:
            with clickhouse_client(holder, "writer") as first:
                self.assertEqual(first.execute("SELECT 1"), [(1,)])
                with clickhouse_client(contender, "writer") as second:
                    with self.assertRaises(ServerException) as error:
                        second.execute("SELECT 1")
                    self.assertEqual(error.exception.code, SESSION_LIMIT)
            with clickhouse_client(contender, "writer") as second:
                self.assertEqual(second.execute("SELECT 1"), [(1,)])

        with clickhouse_client(go_settings, "writer") as go:
            self.assertIsNotNone(read_state(go))
            go.execute("INSERT INTO pipeline_state SELECT * FROM pipeline_state WHERE 0")
            with self.assertRaises(ServerException) as error:
                go.execute("SELECT topic_id FROM cache_report_topics LIMIT 0")
            self.assertEqual(error.exception.code, 497)  # ACCESS_DENIED

        with clickhouse_client(python_settings, "writer") as python:
            python.execute("INSERT INTO pipeline_state SELECT * FROM pipeline_state WHERE 0")
            with self.assertRaises(ServerException) as error:
                python.execute("SELECT object_key FROM etl_checkpoints LIMIT 0")
            self.assertEqual(error.exception.code, 497)

        with clickhouse_client(python_settings, "reader") as reader:
            self.assertIsNotNone(read_state(reader))
            reader.execute("SELECT topic_id FROM cache_report_topics LIMIT 0")
            with self.assertRaises(ServerException) as error:
                reader.execute("SELECT topic_id FROM dim_topics LIMIT 0")
            self.assertEqual(error.exception.code, 497)
