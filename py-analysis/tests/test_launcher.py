import json
import os
import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from openalex_report.config import COMPONENT_ROOT, read_settings, tomllib
from openalex_report.services import clickhouse_client
from openalex_report.launcher import LOCAL_ACCESS, LOCAL_SECRETS, apply_preset, plan, prepare


def development_settings():
    settings = read_settings(COMPONENT_ROOT / "config" / "presets" / "development.toml", {
        "CLICKHOUSE_REPORT_READER_PASSWORD": "openalex-local-reader",
        "CLICKHOUSE_PYTHON_WRITER_PASSWORD": "openalex-local-python",
    })["clickhouse"]
    settings["port"] = int(os.environ.get("OPENALEX_TEST_PORT", settings["port"]))
    return settings


class LauncherTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory(prefix="openalex launch ")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.config = self.root / "config"
        self.runtime = self.root / "runtime"
        self.runtime.mkdir()
        shutil.copytree(COMPONENT_ROOT / "config" / "presets", self.config / "presets")
        self.current = self.config / "app.toml"

    def override(self):
        return json.loads((self.runtime / "compose.json").read_text(encoding="utf-8"))["services"]

    def test_current_launch_preserves_settings_and_preset_replaces_single_backup(self):
        apply_preset(self.config, "local")
        original = self.current.read_bytes() + b"\n# personal note\n"
        self.current.write_bytes(original)
        plan(self.config, self.runtime, "current", str(self.root))
        self.assertEqual(self.current.read_bytes(), original)
        self.assertFalse((self.config / "app.toml.old").exists())
        apply_preset(self.config, "remote")
        self.assertEqual((self.config / "app.toml.old").read_bytes(), original)
        remote = self.current.read_bytes()
        apply_preset(self.config, "local")
        self.assertEqual((self.config / "app.toml.old").read_bytes(), remote)
        with patch("openalex_report.launcher.atomic_write", side_effect=OSError("backup failure")):
            with self.assertRaises(OSError):
                apply_preset(self.config, "remote")
        self.assertEqual(self.current.read_bytes(), (self.config / "presets/local.toml").read_bytes())

    def test_local_passwords_are_reused_and_isolated_per_service(self):
        plan(self.config, self.runtime, "local", str(self.root))
        environ = {"OPENALEX_GO_IMAGE": "team/go-etl:1.2.3"}
        prepare(self.config, self.runtime, False, environ)
        first = (self.config / LOCAL_SECRETS).read_bytes()
        stored = json.loads(first)
        self.assertEqual(len(set(stored.values())), 5)
        services = self.override()
        self.assertEqual(set(services["tui"]["environment"].values()), {stored["python"], stored["reader"]})
        self.assertEqual(set(services["go-etl"]["environment"].values()), {stored["go"], stored["etl"]})
        self.assertEqual(services["clickhouse"]["environment"], {"CLICKHOUSE_PASSWORD": stored["admin"]})
        sql = (self.config / LOCAL_ACCESS).read_text(encoding="utf-8")
        self.assertIn("sha256_hash", sql)
        self.assertTrue(all(value not in sql for value in stored.values()))
        prepare(self.config, self.runtime, True, environ)
        self.assertEqual((self.config / LOCAL_SECRETS).read_bytes(), first)
        (self.config / LOCAL_SECRETS).unlink()
        with self.assertRaisesRegex(ValueError, "резервной копии"):
            prepare(self.config, self.runtime, True, environ)
        self.assertFalse((self.config / LOCAL_SECRETS).exists())

    def test_remote_fallback_requires_exact_shipped_identity_and_respects_user_password(self):
        plan(self.config, self.runtime, "remote", str(self.root))
        original = self.current.read_text(encoding="utf-8")
        key = "CLICKHOUSE_REPORT_READER_GEO_PASSWORD"
        defaults = {"OPENALEX_DEFAULT_REMOTE_READER_PASSWORD": "private$value"}
        prepare(self.config, self.runtime, False, defaults)
        self.assertEqual(self.override(), {"tui": {"environment": {key: "private$$value"}}})
        prepare(self.config, self.runtime, False, {**defaults, key: "user-value"})
        self.assertEqual(self.override(), {"tui": {"environment": {key: "user-value"}}})

        for before, after in (
            ("168.113.253.42", "project.test"), ("port = 9440", "port = 9441"),
            ("secure = true", "secure = false"), ('database = "openalex_geo"', 'database = "another"'),
            ('reader_user = "report_reader_geo"', 'reader_user = "other"'),
        ):
            with self.subTest(field=before):
                self.current.write_text(original.replace(before, after), encoding="utf-8")
                plan(self.config, self.runtime, "current", str(self.root))
                prepare(self.config, self.runtime, False, defaults)
                self.assertEqual(self.override(), {"tui": {"environment": {}}})

        self.current.write_text(original.replace(key, "CUSTOM_READER"), encoding="utf-8")
        plan(self.config, self.runtime, "current", str(self.root))
        prepare(self.config, self.runtime, False, {**defaults, "CUSTOM_READER": "custom-value"})
        self.assertEqual(self.override(), {"tui": {"environment": {"CUSTOM_READER": "custom-value"}}})
        self.assertEqual(read_settings(self.current, {"CUSTOM_READER": "custom-value"})["clickhouse"]["reader"],
                         {"user": "report_reader_geo", "password": "custom-value", "password_env": "CUSTOM_READER"})

    def test_manual_remote_database_with_local_go_uses_only_supplied_roles(self):
        apply_preset(self.config, "local")
        self.current.write_text(self.current.read_text(encoding="utf-8")
                                .replace("start_clickhouse = true", "start_clickhouse = false")
                                .replace('"clickhouse"', '"project.test"'), encoding="utf-8")
        plan(self.config, self.runtime, "current", str(self.root))
        environ = {
            "OPENALEX_GO_IMAGE": "team/go-etl:1.0", "CLICKHOUSE_REPORT_READER_PASSWORD": "reader",
            "CLICKHOUSE_PYTHON_WRITER_PASSWORD": "analysis", "CLICKHOUSE_GO_WRITER_PASSWORD": "load",
            "CLICKHOUSE_ETL_WRITER_PASSWORD": "works",
        }
        prepare(self.config, self.runtime, False, environ)
        services = self.override()
        self.assertEqual(set(services), {"go-etl", "tui"})
        self.assertEqual(set(services["tui"]["environment"].values()), {"reader", "analysis"})
        self.assertEqual(set(services["go-etl"]["environment"].values()), {"load", "works"})
        self.assertFalse((self.config / LOCAL_SECRETS).exists())

    def test_local_passwords_follow_renamed_bindings(self):
        apply_preset(self.config, "local")
        text = self.current.read_text(encoding="utf-8")
        names = {"REPORT_READER": "CUSTOM_READER", "PYTHON_WRITER": "CUSTOM_ANALYSIS",
                 "ETL_WRITER": "CUSTOM_DATA", "GO_WRITER": "CUSTOM_MANAGEMENT"}
        for role, binding in names.items():
            text = text.replace(f"CLICKHOUSE_{role}_PASSWORD", binding)
        self.current.write_text(text, encoding="utf-8")
        plan(self.config, self.runtime, "current", str(self.root))
        self.assertTrue(set(names.values()) <= set((self.runtime / "env-names").read_text().splitlines()))
        prepare(self.config, self.runtime, False, {"OPENALEX_GO_IMAGE": "team/go-etl:1.0"})
        secrets = json.loads((self.config / LOCAL_SECRETS).read_bytes())
        services = self.override()
        self.assertEqual(services["tui"]["environment"], {
            "CUSTOM_READER": secrets["reader"], "CUSTOM_ANALYSIS": secrets["python"],
        })
        self.assertEqual(services["go-etl"]["environment"], {
            "CUSTOM_DATA": secrets["etl"], "CUSTOM_MANAGEMENT": secrets["go"],
        })

    def test_templates_share_keys_and_empty_parameters_are_normalized(self):
        profiles = [self.config / "presets" / f"{name}.toml" for name in ("local", "remote", "development")]
        example = COMPONENT_ROOT / "config" / "app.toml.example"
        self.assertEqual(example.read_bytes(), profiles[0].read_bytes())
        example_fields = tomllib.loads(example.read_text(encoding="utf-8"))
        for profile in [*profiles, example]:
            with self.subTest(profile=profile.name):
                document = tomllib.loads(profile.read_text(encoding="utf-8"))
                self.assertEqual({section: set(fields) for section, fields in document.items()},
                                 {section: set(fields) for section, fields in example_fields.items()})
                settings = read_settings(profile, {})
                clickhouse = settings["clickhouse"]
                self.assertEqual((clickhouse["timeout_seconds"], clickhouse["query_timeout_seconds"]), (3, 300))
                self.assertIsNone(clickhouse["ca_certs"])
                self.assertEqual((settings["go"]["timeout_seconds"], settings["go"]["poll_seconds"]), (3, 1.0))
                self.assertEqual(settings["kleinberg"], {"s": 1.5, "gamma": 1.0})

    def test_invalid_parameters_are_rejected_with_safe_field_names(self):
        for snippet, field in (
            ("[clickhouse]\nport = 0", "clickhouse.port"),
            ("[clickhouse]\ntimeout_seconds = true", "clickhouse.timeout_seconds"),
            ('[go_etl]\nbase_url = "http://localhost:65536"', "go_etl.base_url"),
            ("[go_etl]\npoll_seconds = nan", "go_etl.poll_seconds"),
            ('[clickhouse]\nreader_password_env = "private-value"', "clickhouse.reader_password_env"),
            ("[kleinberg]\ns = 1", "Клейнберга"),
        ):
            with self.subTest(field=field):
                self.current.write_text(snippet, encoding="utf-8")
                with self.assertRaisesRegex(ValueError, field) as error:
                    read_settings(self.current)
                self.assertNotIn("private-value", str(error.exception))

    def test_required_access_is_checked_only_when_used(self):
        self.current.write_text('[clickhouse]\nhost = ""\nport = ""\n[go_etl]\nbase_url = ""', encoding="utf-8")
        settings = read_settings(self.current, {})
        self.assertFalse(settings["actions"]["refresh_analysis"])
        self.assertEqual(settings["go"]["base_url"], "")
        with self.assertRaisesRegex(ValueError, "Имя пользователя отсутствует"):
            clickhouse_client(settings["clickhouse"], "reader")
        plan(self.config, self.runtime, "current", str(self.root))
        prepare(self.config, self.runtime, False, {})
        self.assertEqual(self.override(), {"tui": {"environment": {}}})
