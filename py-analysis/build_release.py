import argparse
import os
import shlex
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile, ZipInfo

from build_image_bundle import IMAGE_ID, IMAGE_TAG, PLATFORMS, archive_identities


ROOT = Path(__file__).resolve().parent
ROLES = ("python", "go-etl", "clickhouse")
READER_ENV = "OPENALEX_DEFAULT_REMOTE_READER_PASSWORD"

BAT = r"""@echo off
setlocal
set "OPENALEX_LAUNCH_ROOT=%~dp0."
set "OPENALEX_LAUNCH_SELF=%~f0"
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$source = [IO.File]::ReadAllText($env:OPENALEX_LAUNCH_SELF); $marker = [regex]::Match($source, '(?m)^:__OPENALEX_POWERSHELL__\r?$'); if (-not $marker.Success) { exit 2 }; & ([ScriptBlock]::Create($source.Substring($marker.Index + $marker.Length)))"
exit /b %errorlevel%
:__OPENALEX_POWERSHELL__
"""


def checked_image(directory: Path, role: str) -> tuple[Path, Path]:
    ref = directory / f"{role}.ref"
    fields = ref.read_text(encoding="ascii").split()
    if (len(fields) != 3 or not IMAGE_TAG.fullmatch(fields[0]) or fields[0].rsplit(":", 1)[1].lower() == "latest"
            or not all(IMAGE_ID.fullmatch(part) for part in fields[1].split(",")) or fields[2] != f"{role}.tar"):
        raise ValueError(f"Некорректное описание образа: {ref}")
    tag, expected, name = fields
    archive = directory / name
    actual = archive_identities(archive, tag, directory.name.replace("-", "/", 1))
    if not set(expected.split(",")) <= actual:
        raise ValueError(f"ID образа не совпадает с {ref}")
    return ref, archive


def launcher_text(password: str) -> tuple[str, str]:
    shell = (ROOT / "launch.sh").read_text(encoding="utf-8")
    powershell = (ROOT / "launch.ps1").read_text(encoding="utf-8-sig")
    if password:
        if any(char in password for char in "\r\n\0"):
            raise ValueError("Пароль чтения должен занимать одну строку.")
        shell_default = f'if [ -z "${{{READER_ENV}:-}}" ]; then\n    {READER_ENV}={shlex.quote(password)}\nfi'
        powershell_default = password.replace("'", "''")
        shell_placeholder = f': "${{{READER_ENV}:=}}"'
        powershell_placeholder = f"$env:{READER_ENV} = ''"
        if shell.count(shell_placeholder) != 1 or powershell.count(powershell_placeholder) != 1:
            raise ValueError("В лаунчерах не найдено место для штатного пароля чтения.")
        shell = shell.replace(shell_placeholder, shell_default, 1)
        powershell = powershell.replace(powershell_placeholder, f"$env:{READER_ENV} = '{powershell_default}'", 1)
    return shell, BAT + powershell


def package_readme(platforms: list[str], local_check: bool, has_reader: bool) -> str:
    note = (
        "Локальная контрольная сборка с Go из общего репозитория. Этот Go удерживает управляющую сессию "
        "ClickHouse даже в простое, поэтому при запущенном Go пересчёт Python ожидает свободный слот. "
        "Приёмка общего цикла с итоговым образом Go остаётся открытой.\n\n"
        if local_check else ""
    )
    remote = ("Штатный пароль чтения включён в лаунчеры." if has_reader else
              "Перед запуском задайте выданный пароль в CLICKHOUSE_REMOTE_REPORT_READER_PASSWORD.")
    return f"""# OpenAlex MVP

{note}Поддерживаемые платформы движка Docker — {", ".join(platforms)}. Нужны Docker Engine с Linux-контейнерами и Compose. Образы импортируются из папки images.

1. Распакуйте архив. В Windows запустите launch.bat. В Linux и macOS выполните sh ./launch.sh.
2. В меню выберите текущие настройки или профиль local либо remote. Local запускает ClickHouse и Go. Для загрузки используйте «Скачать/обновить данные». Remote позволяет экспортировать готовый отчёт с сервера. {remote}
3. В local выберите «Обновить результаты анализа». Затем выберите «Создать отчёт», подтвердите экспорт и откройте results/report.html в браузере.
4. «Закрыть интерфейс» оставляет сервисы запущенными. «Закрыть всё» завершает локальные сервисы после проверки записи. Данные и отчёт сохраняются.

При повторном запуске из той же папки используется прежний том. При смене профиля предыдущие настройки сохраняются в config/app.toml.old. Храните config/.local-passwords.json вместе с локальным томом.
"""


def build_release(destination: Path, images: Path, *, password: str, local_check: bool) -> None:
    if destination.exists():
        raise ValueError(f"Архив уже существует: {destination}")
    platform_dirs = [images / name.replace("/", "-") for name in PLATFORMS
                     if (images / name.replace("/", "-")).is_dir()]
    if not platform_dirs:
        raise ValueError(f"Нет образов поддерживаемых платформ: {images}")
    inputs = [(directory, checked_image(directory, role)) for directory in platform_dirs for role in ROLES]
    shell, bat = launcher_text(password)
    platforms = [directory.name.replace("-", "/", 1) for directory in platform_dirs]
    files = {
        "compose.yaml": ROOT / "compose.yaml",
        "schema.sql": ROOT.parent / "schema.sql",
        "config/app.toml": ROOT / "config/presets/local.toml",
        "config/presets/local.toml": ROOT / "config/presets/local.toml",
        "config/presets/remote.toml": ROOT / "config/presets/remote.toml",
    }
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent, prefix=".release-") as temporary:
        archive_path = Path(temporary) / destination.name
        with ZipFile(archive_path, "w", compression=ZIP_DEFLATED) as archive:
            exe = ZipInfo("launch.sh")
            exe.external_attr = 0o100755 << 16
            exe.create_system = 3
            archive.writestr(exe, shell)
            archive.writestr("launch.bat", bat.replace("\n", "\r\n"))
            archive.writestr("README.md", package_readme(platforms, local_check, bool(password)))
            archive.writestr("results/", b"")
            for name, path in files.items():
                archive.write(path, name)
            for directory, (ref, image) in inputs:
                archive.write(ref, f"images/{directory.name}/{ref.name}")
                archive.write(image, f"images/{directory.name}/{image.name}", compress_type=ZIP_STORED)
        archive_path.rename(destination)


def main() -> None:
    parser = argparse.ArgumentParser(description="Собрать пользовательский ZIP из готовых Docker-архивов")
    parser.add_argument("--images", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--local-check", action="store_true")
    parser.add_argument("--embed-remote-reader", action="store_true")
    args = parser.parse_args()
    password = os.environ.get(READER_ENV, "") if args.embed_remote_reader else ""
    if args.embed_remote_reader and not password:
        parser.error(f"Задайте {READER_ENV} с подтверждённым паролем только для чтения")
    try:
        build_release(args.output, args.images, password=password, local_check=args.local_check)
    except (OSError, ValueError, TypeError, KeyError, tarfile.TarError) as exc:
        parser.exit(1, f"Не удалось собрать ZIP. {exc}\n")
    print(args.output.resolve())


if __name__ == "__main__":
    main()
