import os
import re
from math import isfinite
from pathlib import Path
from urllib.parse import urlsplit

from .kleinberg import validate_parameters

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


COMPONENT_ROOT = Path(__file__).resolve().parent.parent
APP_CONFIG = COMPONENT_ROOT / "config" / "app.toml"
ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z_0-9]*")
STRING_FIELDS = {
    "clickhouse": ("host", "database", "ca_certs", "reader_user", "reader_password_env",
                   "pipeline_writer_user", "python_pipeline_writer_password_env"),
    "go_etl": ("base_url", "etl_writer_user", "etl_writer_password_env", "go_pipeline_writer_password_env"),
}
NUMBER_DEFAULTS = {
    "clickhouse": {"timeout_seconds": 3, "query_timeout_seconds": 300},
    "go_etl": {"timeout_seconds": 3, "poll_seconds": 1.0},
    "kleinberg": {"s": 1.5, "gamma": 1.0},
}


def config_number(value, field: str) -> float:
    if type(value) in (int, float):
        try:
            if isfinite(value):
                return float(value)
        except OverflowError:
            pass
    raise ValueError(f"{field} должен быть конечным числом")


def read_toml(path: Path) -> dict:
    with path.open(encoding="utf-8-sig") as config:
        document = tomllib.loads(config.read())
    for section in ("compose", "actions", "clickhouse", "go_etl", "kleinberg"):
        document.setdefault(section, {})
        if not isinstance(document[section], dict):
            raise ValueError(f"Секция [{section}] должна быть таблицей TOML")
    for section, keys in (
        ("compose", ("start_clickhouse", "start_go_etl")),
        ("actions", ("download_data", "refresh_analysis", "offer_shutdown_on_exit")),
        ("clickhouse", ("secure",)),
    ):
        for key in keys:
            value = document[section].setdefault(key, False)
            if type(value) is not bool:
                raise ValueError(f"{section}.{key} должен быть true или false")
    for section, keys in STRING_FIELDS.items():
        for key in keys:
            value = document[section].get(key, "")
            if not isinstance(value, str):
                raise ValueError(f"{section}.{key} должен быть строкой")
            if key.endswith("_password_env") and value and not password_binding(value):
                raise ValueError(f"{section}.{key} должен содержать имя переменной окружения")
            document[section][key] = value.strip()

    for section, defaults in NUMBER_DEFAULTS.items():
        for key, default in defaults.items():
            value = document[section].get(key, "")
            field = f"{section}.{key}"
            number = default if value == "" else config_number(value, field)
            if section != "kleinberg" and number <= 0:
                raise ValueError(f"{field} должен быть больше нуля")
            document[section][key] = number

    port = document["clickhouse"].get("port", "")
    if port != "" and (type(port) is not int or not 1 <= port <= 65535):
        raise ValueError("clickhouse.port должен быть целым числом от 1 до 65535")

    base_url = document["go_etl"]["base_url"]
    if base_url:
        try:
            parsed = urlsplit(base_url)
            if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.port == 0:
                raise ValueError
        except ValueError as exc:
            raise ValueError("go_etl.base_url должен содержать корректный адрес HTTP или HTTPS") from exc

    validate_parameters(document["kleinberg"]["s"], document["kleinberg"]["gamma"])
    return document


def password_binding(value) -> str:
    return value if isinstance(value, str) and ENV_NAME.fullmatch(value) else ""


def read_settings(path: Path = APP_CONFIG, environ=None) -> dict:
    document = read_toml(path)
    environ = os.environ if environ is None else environ
    clickhouse = document["clickhouse"]
    go = document["go_etl"]

    def credentials(user_key: str, binding_key: str) -> dict:
        binding = password_binding(clickhouse.get(binding_key))
        return {"user": clickhouse.get(user_key), "password": environ.get(binding) if binding else None,
                "password_env": binding}

    return {
        "compose": document["compose"],
        "actions": document["actions"],
        "clickhouse": {
            "host": clickhouse.get("host"), "port": clickhouse.get("port"),
            "database": clickhouse.get("database"), "secure": clickhouse["secure"],
            "verify": True, "ca_certs": clickhouse["ca_certs"] or None,
            "timeout_seconds": clickhouse["timeout_seconds"],
            "query_timeout_seconds": clickhouse["query_timeout_seconds"],
            "reader": credentials("reader_user", "reader_password_env"),
            "writer": credentials("pipeline_writer_user", "python_pipeline_writer_password_env"),
        },
        "go": {"base_url": go["base_url"], "timeout_seconds": go["timeout_seconds"],
               "poll_seconds": go["poll_seconds"]},
        "kleinberg": document["kleinberg"],
    }
