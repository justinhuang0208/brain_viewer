"""Check metadata and the exact distribution file list before any upload."""
from pathlib import Path
from email.parser import BytesParser
import json
import tarfile
import tomllib
import zipfile

root = Path(__file__).resolve().parents[1]
project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
server = json.loads((root / "server.json").read_text())
version = project["version"]
assert project["license"] == "Apache-2.0" and project["license-files"] == ["LICENSE"]
license_text = (root / "LICENSE").read_bytes()


def check_metadata(content):
    metadata = BytesParser().parsebytes(content)
    assert metadata["License-Expression"] == "Apache-2.0"
    assert metadata.get_all("License-File") == ["LICENSE"]


assert version == server["version"]
assert server["packages"] == [dict(registryType="pypi", identifier=project["name"],
                                   version=version, transport={"type": "stdio"})]
stem = project["name"].replace("-", "_") + "-" + version
info = stem + ".dist-info/"
sources = {"brain_viewer/" + module + ".py" for module in (
    "__init__", "alpha_registry", "brain_cli", "brain_mcp", "brain_mcp_runs", "brain_worker",
    "cli_services", "entry", "job_files", "migration", "onboarding", "paths", "telegram_integration", "wq_session")}
dist = root / "dist"
assert {p.name for p in dist.iterdir()} == {stem + "-py3-none-any.whl", stem + ".tar.gz"}
with zipfile.ZipFile(dist / (stem + "-py3-none-any.whl")) as wheel:
    expected = sources | {info + name for name in ("METADATA", "RECORD", "WHEEL", "entry_points.txt", "licenses/LICENSE")}
    assert set(wheel.namelist()) == expected, set(wheel.namelist()) ^ expected
    check_metadata(wheel.read(info + "METADATA"))
    assert wheel.read(info + "licenses/LICENSE") == license_text
    assert "mcp-name: " + server["name"] in wheel.read(info + "METADATA").decode()
    for name in sources:
        assert wheel.read(name) == (root / name).read_bytes(), name
with tarfile.open(dist / (stem + ".tar.gz")) as archive:
    names = {p.name.removeprefix(stem + "/") for p in archive if p.isfile()}
    assert all(p.isfile() or p.isdir() for p in archive)
    assert names - {".gitignore"} == sources | {"PKG-INFO", "README.md", "LICENSE", "pyproject.toml"}, names
    assert archive.extractfile(stem + "/LICENSE").read() == license_text
    check_metadata(archive.extractfile(stem + "/PKG-INFO").read())
print("Distribution contents and registry metadata verified", version)
