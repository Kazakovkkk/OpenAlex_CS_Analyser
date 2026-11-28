"""Prepare a launch inside the Python image. Docker is controlled by the host scripts."""

import argparse
import hashlib
import json
import os
import secrets
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile

from .config import password_binding, read_toml


ROOT = Path(__file__).resolve().parent.parent
CONFIG = Path("/workspace/config")
RUNTIME = Path("/workspace/runtime")
LOCAL_SECRETS = ".local-passwords.json"
LOCAL_ACCESS = ".local-access.sql"
REMOTE_DEFAULT_PASSWORD = "OPENALEX_DEFAULT_REMOTE_READER_PASSWORD"
SHUTDOWN_EXIT_CODE = 20
CONNECTION_FIELDS = ("host", "port", "secure", "database", "reader_user")
LOCAL_PASSWORDS = {
    "reader": "openalex-local-reader", "python": "openalex-local-python",
    "go": "openalex-local-go", "etl": "openalex-local-etl",
}


def atomic_write(path: Path, contents: bytes, *, replace: bool = True, mode: int | None = None) -> None:
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False) as output:
            temporary = Path(output.name)
            output.write(contents)
        if mode is not None:
            temporary.chmod(mode)
        if replace:
            temporary.replace(path)
        elif os.name == "nt":
            temporary.rename(path)
        else:
            path.hardlink_to(temporary)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def apply_preset(config_dir: Path, name: str) -> None:
    source = config_dir / "presets" / f"{name}.toml"
    read_toml(source)
    contents = source.read_bytes()
    current = config_dir / "app.toml"
    if current.exists():
        atomic_write(config_dir / "app.toml.old", current.read_bytes())
    atomic_write(current, contents, mode=0o644)


def bindings(document: dict) -> dict[str, str]:
    ch, go = document["clickhouse"], document["go_etl"]
    result = {"reader": password_binding(ch.get("reader_password_env"))}
    if document["actions"]["refresh_analysis"]:
        result["python"] = password_binding(ch.get("python_pipeline_writer_password_env"))
    if document["compose"]["start_go_etl"]:
        result["go"] = password_binding(go.get("go_pipeline_writer_password_env"))
        result["etl"] = password_binding(go.get("etl_writer_password_env"))
    chosen = [name for name in result.values() if name]
    if len(set(chosen)) != len(chosen):
        raise ValueError("Укажите разные переменные окружения для отдельных паролей ClickHouse.")
    if {"OPENALEX_GO_IMAGE", REMOTE_DEFAULT_PASSWORD, "OPENALEX_MANAGED_GO", "OPENALEX_MANAGED_CLICKHOUSE"} & set(chosen):
        raise ValueError("Имя переменной с паролем совпадает со служебной переменной запуска.")
    return result


def plan(config_dir: Path, runtime: Path, choice: str, host_root: str) -> None:
    if choice != "current":
        apply_preset(config_dir, choice)
    current = config_dir / "app.toml"
    document = read_toml(current)
    environ = sorted(set(filter(None, bindings(document).values())) | {"OPENALEX_GO_IMAGE", REMOTE_DEFAULT_PASSWORD})
    project = "openalex-" + hashlib.sha256(host_root.encode()).hexdigest()[:16]
    (runtime / "project").write_text(project + "\n", encoding="ascii")
    (runtime / "env-names").write_text("\n".join(environ) + "\n", encoding="ascii")
    (runtime / "config.sha256").write_text(hashlib.sha256(current.read_bytes()).hexdigest(), encoding="ascii")
    if document["compose"]["start_clickhouse"]:
        (runtime / "start-clickhouse").touch()
    if document["compose"]["start_go_etl"]:
        (runtime / "start-go").touch()


def local_credentials(config_dir: Path, volume_exists: bool) -> dict:
    path = config_dir / LOCAL_SECRETS
    help_text = ("Локальные пароли недоступны. Восстановите файл из резервной копии, "
                 "обратитесь к администратору ClickHouse или запустите remote.")
    keys = {*LOCAL_PASSWORDS, "admin"}
    if not path.exists():
        if volume_exists:
            raise ValueError(help_text)
        try:
            atomic_write(path, json.dumps({key: secrets.token_hex(32) for key in sorted(keys)}).encode(), replace=False)
        except FileExistsError:
            pass
    try:
        stored = json.loads(path.read_bytes())
        if not isinstance(stored, dict) or set(stored) != keys or any(
            not isinstance(value, str) or not value for value in stored.values()
        ):
            raise ValueError
    except (OSError, ValueError) as exc:
        raise ValueError(help_text) from exc
    return stored


def prepare_local_access(config_dir: Path, stored: dict) -> None:
    sql = (ROOT / "sql/local-access.sql").read_text(encoding="utf-8")
    for key, fixture in LOCAL_PASSWORDS.items():
        digest = hashlib.sha256(stored[key].encode()).hexdigest()
        sql = sql.replace(f"sha256_password BY '{fixture}'", f"sha256_hash BY '{digest}'")
    access = config_dir / LOCAL_ACCESS
    contents = sql.encode()
    if not access.exists() or access.read_bytes() != contents:
        atomic_write(access, contents, mode=0o644)


def compose_environment(values: dict) -> dict:
    return {name: value.replace("$", "$$") for name, value in values.items()}


def pinned_image(value: str) -> bool:
    if not value or any(char.isspace() for char in value):
        return False
    name = value.rsplit("/", 1)[-1]
    if "@" in name:
        digest = name.split("@", 1)[1]
        return digest.startswith("sha256:") and len(digest) == 71 and all(
            char in "0123456789abcdef" for char in digest[7:]
        )
    tag = name.rpartition(":")[2]
    return ":" in name and bool(tag) and tag.lower() != "latest"


def prepare(config_dir: Path, runtime: Path, volume_exists: bool, environ) -> None:
    current = config_dir / "app.toml"
    if hashlib.sha256(current.read_bytes()).hexdigest() != (runtime / "config.sha256").read_text(encoding="ascii"):
        raise ValueError("app.toml изменился во время подготовки. Запустите скрипт заново.")
    document = read_toml(current)
    ch, go = document["clickhouse"], document["go_etl"]
    role_bindings = bindings(document)
    stored = None
    services = {}
    if document["compose"]["start_clickhouse"]:
        stored = local_credentials(config_dir, volume_exists)
        prepare_local_access(config_dir, stored)
        services["clickhouse"] = {"environment": compose_environment({"CLICKHOUSE_PASSWORD": stored["admin"]})}

    use_local = stored is not None and (ch.get("host"), ch.get("port"), ch.get("database"), ch["secure"]) == (
        "clickhouse", 9000, "openalex", False
    )
    values = {role: (stored[role] if use_local else environ.get(name, "")) for role, name in role_bindings.items() if name}
    remote = read_toml(ROOT / "config/presets/remote.toml")["clickhouse"]
    if (role_bindings["reader"] and not values.get("reader") and remote.get("host") != "clickhouse.example.com"
            and all(ch.get(key) == remote.get(key) for key in CONNECTION_FIELDS)):
        values["reader"] = environ.get(REMOTE_DEFAULT_PASSWORD, "")
    services["tui"] = {"environment": compose_environment({
        role_bindings[role]: values[role] for role in ("reader", "python") if values.get(role)
    })}

    if document["compose"]["start_go_etl"]:
        image = environ.get("OPENALEX_GO_IMAGE", "")
        if not pinned_image(image):
            print("Go не запущен. Укажите OPENALEX_GO_IMAGE с готовым образом и фиксированным тегом.", file=sys.stderr)
        elif not all(ch.get(key) for key in ("host", "port", "database")):
            print("Go не запущен. Укажите clickhouse.host, clickhouse.port и clickhouse.database.", file=sys.stderr)
        elif not ch.get("pipeline_writer_user") or not go.get("etl_writer_user"):
            print("Go не запущен. Укажите пользователей pipeline_writer_user и etl_writer_user.", file=sys.stderr)
        elif not values.get("go") or not values.get("etl"):
            missing = [role_bindings[role] or f"привязка пароля {role}" for role in ("go", "etl") if not values.get(role)]
            print(f"Go не запущен. Отсутствуют параметры доступа: {', '.join(missing)}.", file=sys.stderr)
        else:
            fingerprint = hashlib.sha256(json.dumps(
                [image, {key: ch.get(key) for key in (*CONNECTION_FIELDS, "pipeline_writer_user")}, go],
                sort_keys=True,
            ).encode()).hexdigest()
            services["go-etl"] = {
                "image": image, "labels": {"org.openalex.go-config": fingerprint},
                "environment": compose_environment({role_bindings[role]: values[role] for role in ("go", "etl")}),
            }
            (runtime / "go-hash").write_text(fingerprint + "\n", encoding="ascii")
    atomic_write(runtime / "compose.json", json.dumps({"services": services}).encode())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("plan", "prepare"))
    parser.add_argument("value")
    args = parser.parse_args()
    try:
        if args.phase == "plan" and args.value in ("current", "local", "remote"):
            plan(CONFIG, RUNTIME, args.value, os.environ["OPENALEX_LAUNCH_ROOT"])
        elif args.phase == "prepare" and args.value in ("new", "existing"):
            prepare(CONFIG, RUNTIME, args.value == "existing", os.environ)
        else:
            parser.error("Неизвестный режим подготовки.")
    except (OSError, ValueError) as exc:
        parser.exit(1, f"Запуск не подготовлен. {exc}\n")


if __name__ == "__main__":
    main()
