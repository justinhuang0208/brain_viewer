# Runtime dependency review

This snapshot covers a clean installation of the 0.3.0 preview wheel on CPython 3.12
for Linux. The resolver installed five direct and 31 indirect dependencies. Versions can
vary by OS, Python and install date. Build backends and test tools are outside this list.

The [Apache-2.0 license](LICENSE) covers original project files. The wheel and source
archive declare dependencies for separate installation. The distribution checks compare
the archive members to an explicit file list. No third-party runtime packages are bundled.
For that packaging model, the declared licenses below present no identified conflict
with licensing Brain Viewer under Apache-2.0.

[certifi](https://github.com/certifi/python-certifi) uses MPL-2.0. Its source files remain
under that license. Keep them separate. Before distributing a standalone app, container,
vendored source or an environment with dependencies, review the actual binaries, preserve
required notices and provide the corresponding MPL source as required. Check bundled
native libraries separately. A package metadata scan cannot establish their complete
license obligations. See the [Mozilla FAQ](https://www.mozilla.org/en-US/MPL/2.0/FAQ/)
and the [Apache license](https://www.apache.org/licenses/LICENSE-2.0).

To repeat the check, use the Python in a clean wheel environment to run
`python scripts/check_licenses.py` from this checkout. It checks the installed manifest
and declared license expressions. CI writes each platform's inventory to the job summary.
A new expression requires review. This snapshot is neither a lockfile nor a license grant
for WorldQuant services or data.

| Dependency | Version | Relation | Declared license |
|---|---|---|---|
| annotated-types | 0.8.0 | indirect | MIT |
| anyio | 4.16.0 | indirect | MIT |
| attrs | 26.1.0 | indirect | MIT |
| certifi | 2026.11.20 | indirect | MPL-2.0 |
| cffi | 2.1.1 | indirect | MIT-0 |
| charset-normalizer | 3.5.3 | indirect | MIT |
| click | 8.5.1 | indirect | BSD-3-Clause |
| cryptography | 51.0.1 | indirect | Apache-2.0 OR BSD-3-Clause |
| h11 | 0.16.0 | indirect | MIT |
| httpcore | 1.0.9 | indirect | BSD-3-Clause |
| httpx | 0.29.0 | indirect | BSD-3-Clause |
| httpx-sse | 0.4.3 | indirect | MIT |
| idna | 3.22 | indirect | BSD-3-Clause |
| jsonschema | 4.26.0 | indirect | MIT |
| jsonschema-specifications | 2025.9.1 | indirect | MIT |
| mcp | 1.30.0 | direct | MIT |
| numpy | 2.5.5 | indirect | BSD-3-Clause AND 0BSD AND MIT AND Zlib AND CC0-1.0 |
| pandas | 3.1.2 | direct | BSD-3-Clause |
| pycparser | 3.12 | indirect | BSD-3-Clause |
| pydantic | 2.14.4 | direct | MIT |
| pydantic_core | 2.50.5 | indirect | MIT |
| pydantic-settings | 2.16.4 | indirect | MIT |
| PyJWT | 2.15.1 | indirect | MIT |
| python-dateutil | 4.0.0 | indirect | BSD-3-Clause |
| python-dotenv | 1.2.5 | direct | BSD-3-Clause |
| python-multipart | 0.0.37 | indirect | Apache-2.0 |
| referencing | 0.37.0 | indirect | MIT |
| requests | 2.34.2 | direct | Apache-2.0 |
| rpds-py | 2026.12.2 | indirect | MIT |
| sse-starlette | 4.0.3 | indirect | BSD-3-Clause |
| starlette | 1.11.2 | indirect | BSD-3-Clause |
| typing_extensions | 4.16.0 | indirect | PSF-2.0 |
| typing-inspection | 0.4.5 | indirect | MIT |
| tzdata | 2026.6 | indirect | Apache-2.0 |
| urllib3 | 2.8.1 | indirect | MIT |
| uvicorn | 0.58.0 | indirect | BSD-3-Clause |
