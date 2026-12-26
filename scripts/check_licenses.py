"""Inventory a clean wheel installation. Flag changes for manual review."""
import importlib.metadata as metadata
import re
import sys


def normalize(name):
    return re.sub(r"[-_.]+", "-", name).lower()


# Exact expressions reviewed for separately installed packages. A new combination
# needs review even when its individual licenses already appear in this list.
REVIEWED = {
    "MIT", "MIT-0", "BSD-3-Clause", "Apache-2.0", "MPL-2.0", "PSF-2.0",
    "Apache-2.0 OR BSD-3-Clause",
    "BSD-3-Clause AND 0BSD AND MIT AND Zlib AND CC0-1.0",
}
project = metadata.distribution("brain-viewer-mcp")
direct = {normalize(re.match(r"[A-Za-z0-9._-]+", req).group()) for req in project.requires or []}
found, review = set(), []
print("| Dependency | Version | Relation | Declared license |")
print("|---|---|---|---|")
for dist in sorted(metadata.distributions(), key=lambda d: normalize(d.name)):
    name = normalize(dist.name)
    if name == "brain-viewer-mcp":
        continue
    found.add(name)
    license_id = dist.metadata.get("License-Expression") or dist.metadata.get("License", "").strip()
    relation = "direct" if name in direct else "indirect"
    print(f"| {dist.name} | {dist.version} | {relation} | {license_id.splitlines()[0][:100] if license_id else 'unknown'} |")
    if license_id not in REVIEWED or (license_id == "MPL-2.0" and name != "certifi"):
        review.append(f"{name} has an unreviewed license")
    if not any(re.match(r"(?i)(licen[sc]e|copying|notice)", p.name) for p in dist.files or []):
        review.append(f"{name} has no license file in its installed manifest")
if direct - found:
    review.append("Missing direct dependencies: " + ", ".join(sorted(direct - found)))
if review:
    sys.exit("\n".join(review))
