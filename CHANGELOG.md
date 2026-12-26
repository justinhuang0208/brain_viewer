# Changelog

## 0.3.0 (unreleased)

### Upgrading from 0.2.0

Keep your old checkout intact. Stop workers, pollers and MCP clients, then use a separate
checkout and the [upgrade instructions](README.md#local-storage-and-upgrades).
Pulling into an old checkout can delete previously tracked catalogs.

### Changes

- Honor proxy and CA bundle settings for `doctor --live` and `init --refresh` while
  keeping cookie-only authentication. Distinguish TLS, proxy and connectivity
  failures from HTTP access denials without printing private connection details.

- Add guided `brain-viewer init` with offline setup and optional login and catalog seeding.
- Add `brain-viewer doctor` for local configuration, data and stdio checks. Opt in to
  a saved-session check with `--live`. Both commands support noninteractive JSON output.
- Keep Persona progress links out of JSON login logs and restrict saved cookie deserialization.

- Package the CLI and local stdio server as `brain-viewer` and `brain-viewer-mcp`.
  Installed commands share a private data home. The checkout launchers retain their
  old default for compatibility.
- Add `migrate --from PATH --backup` for trusted local state. Verify the backup before
  rewriting job paths. Include custom CSV catalogs and reject unresolved jobs.
- Exclude platform catalogs from the source tree and packages. Use generated fixtures
  to test first use, login, refresh, simulation and restart offline.
- License original code under Apache-2.0. Add package content checks, runtime license
  review and a [security policy](SECURITY.md). API access depends on account permissions.

## 0.2.0 (source baseline)

The checkout provides Python launchers for the CLI and local stdio server.
Older revisions may contain catalogs that the current source tree excludes.
