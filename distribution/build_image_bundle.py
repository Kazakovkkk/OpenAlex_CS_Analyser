import argparse
import hashlib
import json
import re
import subprocess
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory


PLATFORMS = ("linux/amd64", "linux/arm64")
IDENTITY_FORMAT = "{{.Id}} {{.Os}}/{{.Architecture}}"
IMAGE_TAG = re.compile(r"[a-z0-9][a-z0-9._:/-]*:[A-Za-z0-9_][A-Za-z0-9_.-]*")
IMAGE_ID = re.compile(r"sha256:[a-f0-9]{64}")


def archive_identities(archive: Path, tag: str, platform: str) -> set[str]:
    with tarfile.open(archive, "r:") as saved:
        def read(name):
            stream = saved.extractfile(name)
            if stream is None:
                raise ValueError(f"Нет {name} в {archive}")
            return stream.read()

        entries = [item for item in json.loads(read("manifest.json")) if tag in (item.get("RepoTags") or ())]
        if len(entries) != 1:
            raise ValueError(f"В {archive} нет единственного образа {tag}")
        raw = read(entries[0]["Config"])
        config_id = f"sha256:{hashlib.sha256(raw).hexdigest()}"
        config = json.loads(raw)
        if f"{config['os']}/{config['architecture']}" != platform:
            raise ValueError(f"Платформа образа {tag} в {archive} отличается от {platform}")

        identities = {config_id}
        if "index.json" in saved.getnames():
            for descriptor in json.loads(read("index.json"))["manifests"]:
                address = descriptor.get("digest", "")
                target = descriptor.get("platform") or {}
                if target and f"{target.get('os')}/{target.get('architecture')}" != platform:
                    continue
                if not IMAGE_ID.fullmatch(address):
                    continue
                manifest = read("blobs/sha256/" + address.split(":", 1)[1])
                if (f"sha256:{hashlib.sha256(manifest).hexdigest()}" == address
                        and json.loads(manifest).get("config", {}).get("digest") == config_id):
                    identities.add(address)
        return identities


def save_images(destination: Path, platform: str, images: dict[str, str]) -> None:
    image_root = destination / "images"
    target = image_root / platform.replace("/", "-")
    if target.exists():
        raise ValueError(f"Каталог уже существует: {target}")
    image_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=image_root, prefix=".bundle-") as temporary:
        staging = Path(temporary) / target.name
        staging.mkdir()
        for role, tag in images.items():
            if not IMAGE_TAG.fullmatch(tag) or tag.rsplit(":", 1)[1].lower() == "latest":
                raise ValueError(f"Укажите закреплённый тег образа {role}: {tag}")
            inspected = subprocess.run(
                ["docker", "image", "inspect", "--platform", platform, "--format", IDENTITY_FORMAT, tag],
                check=True, capture_output=True, text=True,
            ).stdout.split()
            if len(inspected) != 2 or not IMAGE_ID.fullmatch(inspected[0]) or inspected[1] != platform:
                raise ValueError(f"Не удалось подтвердить ID и платформу {platform} образа {tag}")
            archive = staging / f"{role}.tar"
            subprocess.run(
                ["docker", "image", "save", "--platform", platform, "-o", str(archive), tag], check=True,
            )
            identities = archive_identities(archive, tag, platform)
            if inspected[0] not in identities:
                raise ValueError(f"ID сохранённого образа {tag} отличается от локального")
            (staging / f"{role}.ref").write_bytes(f"{tag} {','.join(sorted(identities))} {archive.name}\n".encode("ascii"))
        staging.rename(target)


def main() -> None:
    parser = argparse.ArgumentParser(description="Подготовить архивы Docker-образов для офлайн-поставки")
    parser.add_argument("--output", type=Path, required=True, help="корневой каталог будущей поставки")
    parser.add_argument("--platform", choices=PLATFORMS, required=True)
    parser.add_argument("--go-image", required=True)
    parser.add_argument("--python-image", default="openalex/python-report:0.1.0")
    parser.add_argument("--clickhouse-image", default="clickhouse/clickhouse-server:26.9.40.9")
    options = parser.parse_args()
    try:
        save_images(options.output, options.platform, {
            "python": options.python_image, "go-etl": options.go_image, "clickhouse": options.clickhouse_image,
        })
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or "").strip()
        parser.exit(1, f"Ошибка Docker для {options.platform}: {exc.cmd[-1]}. {detail}\n")
    except (OSError, ValueError, KeyError, tarfile.TarError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
