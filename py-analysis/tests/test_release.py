import hashlib
import io
import json
import tarfile
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from build_release import ROLES, build_release, checked_image, launcher_text


class ReleaseTests(unittest.TestCase):
    def fake_image(self, directory, role):
        raw = b'{"os":"linux","architecture":"amd64"}'
        ref = directory / f"{role}.ref"
        archive = directory / f"{role}.tar"
        tag = f"openalex/{role}:test"
        identity = hashlib.sha256(raw).hexdigest()
        ref.write_text(f"{tag} sha256:{identity} {archive.name}\n", encoding="ascii")
        manifest = json.dumps([{"Config": "config.json", "RepoTags": [tag]}]).encode()
        with tarfile.open(archive, "w") as saved:
            for name, data in (("manifest.json", manifest), ("config.json", raw)):
                info = tarfile.TarInfo(name)
                info.size = len(data)
                saved.addfile(info, io.BytesIO(data))
        return ref

    def test_zip_has_standalone_launchers_and_excludes_local_files(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            platform = root / "images/linux-amd64"
            platform.mkdir(parents=True)
            for role in ROLES:
                self.fake_image(platform, role)
            target = root / "release.zip"
            build_release(target, platform.parent, password="", local_check=True)
            with ZipFile(target) as archive:
                expected = {
                    "launch.bat", "launch.sh", "schema.sql", "compose.yaml", "README.md", "results/",
                    "config/app.toml", "config/presets/local.toml", "config/presets/remote.toml",
                    *(f"images/linux-amd64/{role}.{ext}" for role in ROLES for ext in ("ref", "tar")),
                }
                self.assertEqual(set(archive.namelist()), expected)
                self.assertIsNone(archive.testzip())
                self.assertEqual(archive.read("config/app.toml"), archive.read("config/presets/local.toml"))
                remote = archive.read("config/presets/remote.toml")
                self.assertIn(b'database = "openalex_geo"', remote)
                self.assertIn(b'reader_user = "report_reader_geo"', remote)
                self.assertIn(b"refresh_analysis = false", remote)
                self.assertIn(b"CLICKHOUSE_REPORT_READER_GEO_PASSWORD", archive.read("README.md"))
                self.assertIn(b"\r\n:__OPENALEX_POWERSHELL__\r\n", archive.read("launch.bat"))
                self.assertEqual(archive.getinfo("launch.sh").external_attr >> 16, 0o100755)

    def test_rejects_archive_whose_id_differs_from_metadata(self):
        with TemporaryDirectory() as temp:
            platform = Path(temp) / "linux-amd64"
            platform.mkdir()
            ref = self.fake_image(platform, "python")
            ref.write_text(f"openalex/python:test sha256:{'0' * 64} python.tar\n", encoding="ascii")
            with self.assertRaisesRegex(ValueError, "ID"):
                checked_image(platform, "python")

    def test_reader_password_is_quoted_in_both_launchers(self):
        shell, bat = launcher_text("example'$text")
        self.assertIn("OPENALEX_DEFAULT_REMOTE_READER_PASSWORD='example'\"'\"'$text'", shell)
        self.assertIn("$env:OPENALEX_DEFAULT_REMOTE_READER_PASSWORD = 'example''$text'", bat)
