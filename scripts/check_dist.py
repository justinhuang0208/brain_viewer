"""Check metadata and the exact distribution file list before any upload."""
from pathlib import Path
import json
import tarfile
import tomllib
import zipfile

root = Path(__file__).resolve().parents[1]
project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
server = json.loads((root / "server.json").read_text())
version = project["version"]
assert version == server["version"]
assert server["packages"] == [dict(registryType="pypi", identifier=project["name"],
                                   version=version, transport={"type": "stdio"})]
stem = project["name"].replace("-", "_") + "-" + version
info = stem + ".dist-info/"
sources = {"brain_viewer/" + module + ".py" for module in (
    "__init__", "alpha_registry", "brain_cli", "brain_mcp", "brain_mcp_runs", "brain_worker",
    "cli_services", "entry", "job_files", "migration", "paths", "telegram_integration", "wq_session")}
dist = root / "dist"
assert {p.name for p in dist.iterdir()} == {stem + "-py3-none-any.whl", stem + ".tar.gz"}
with zipfile.ZipFile(dist / (stem + "-py3-none-any.whl")) as wheel:
    expected = sources | {info + name for name in ("METADATA", "RECORD", "WHEEL", "entry_points.txt")}
    assert set(wheel.namelist()) == expected, set(wheel.namelist()) ^ expected
    assert "mcp-name: " + server["name"] in wheel.read(info + "METADATA").decode()
    for name in sources:
        assert wheel.read(name) == (root / name).read_bytes(), name
with tarfile.open(dist / (stem + ".tar.gz")) as archive:
    names = {p.name.removeprefix(stem + "/") for p in archive if p.isfile()}
    assert all(p.isfile() or p.isdir() for p in archive)
    assert names - {".gitignore"} == sources | {"PKG-INFO", "README.md", "pyproject.toml"}, names
print("Distribution contents and registry metadata verified", version)
