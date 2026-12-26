# Brain Viewer | Local MCP server and Python CLI

**AI-powered alpha research, automated simulations, and backtest analysis for WorldQuant BRAIN.**

Brain Viewer (`brain_viewer`) connects coding agents such as Codex, Claude Code, and Pi Agent to WorldQuant BRAIN through a local Model Context Protocol (MCP) server. You can also run the same research workflows from the standalone Python CLI.

The CLI includes 11 command groups plus `init`, `doctor` and `migrate`, and the MCP server exposes 42 tools for exploring datasets, validating FASTEXPR formulas, running simulations, and analyzing results.

[Setup and diagnostics](#setup-and-diagnostics) · [First use](#first-run-without-an-account) · [Upgrade safely](#local-storage-and-upgrades) · [Changes](https://github.com/justinhuang0208/brain_viewer/blob/v0.3.0/CHANGELOG.md) · [Security](https://github.com/justinhuang0208/brain_viewer/blob/v0.3.0/SECURITY.md) · [Dependency licenses](https://github.com/justinhuang0208/brain_viewer/blob/v0.3.0/THIRD_PARTY.md)

## Key features

- **Alpha research:** search BRAIN datasets and FASTEXPR operators, generate candidate formulas from templates, and validate simulation settings.
- **Automated simulations:** enqueue batches, track progress, recover interrupted jobs, and avoid duplicate submissions with request IDs.
- **Backtesting and correlation analysis:** inspect performance metrics, daily PnL, and correlations against an ACTIVE alpha snapshot.
- **AI agent integration:** connect Codex, Claude Code, Pi Agent, or other local stdio MCP clients.
- **Local research tools:** maintain an alpha registry, refresh dataset caches incrementally, and receive Telegram job notifications.

## Research workflow

```mermaid
flowchart LR
    A["Codex / Claude Code / Pi Agent"] --> B["Brain Viewer MCP Server"]
    C["Python CLI"] --> D["Research Services"]
    B --> D
    D --> E["Dataset & Operator Search"]
    D --> F["Alpha Validation & Simulation"]
    D --> G["Backtest & Correlation Analysis"]
    F --> H["WorldQuant BRAIN API"]
```

## API access and responsibility

Brain Viewer is an independent project without affiliation with or endorsement by WorldQuant.
The local stdio server and CLI use your own credentials and session for remote requests.
Installing a client grants no platform access. WorldQuant enforces the permissions, feature
availability and quotas of the signed-in account. An account alone does not guarantee API access.

- Use only endpoints, automation and data access authorized for your account under the
  [BRAIN User Agreement](https://platform.worldquantbrain.com/agreements/user-agreement)
  and any applicable API, consultant or data-provider terms. Respect rate limits and access denials.
- Use your own account. Keep credentials, cookies, verification links and tokens private.
  Allow only trusted clients. Review submissions and quota-consuming jobs before approving them.
- Formula validation runs locally. Simulations, login and catalog refresh contact BRAIN.
  Tool results can reach your AI provider, and optional Telegram notifications leave the machine.
  Check what you are permitted to disclose before enabling either integration.

## License and data

The original Brain Viewer software, documentation and synthetic test fixtures are licensed
under the [Apache License 2.0](https://github.com/justinhuang0208/brain_viewer/blob/v0.3.0/LICENSE). This license grants no rights to WorldQuant services,
trademarks, third-party datasets, operator documentation, credentials or account-specific results.
Their respective agreements govern use and redistribution. Dependencies retain their own licenses.

### Before updating an older checkout

**Back up local data before pulling or switching branches.** Git can remove previously tracked
files during an update, even when the new revision ignores those paths. The safest upgrade is to
keep the old checkout intact and clone the updated branch into a different directory. Stop workers
before copying state. Copy the complete `datasets/` and `operators/` directories to a private
location outside the checkout, including any SQLite files. Check the copies before updating.
Restore them to the selected data directory only if needed. Avoid overwriting newer local files.
Never force-add caches or credentials to Git.

Fresh installs start with empty catalogs. For authorized accounts, follow the [login steps](#brain-login)
and refresh the specific catalogs you need. Offline tests generate fictional data in a temporary directory.

[CLI quick start](#cli-quick-start) · [Connect an MCP client](#connect-an-mcp-client) · [BRAIN login](#brain-login) · [CLI to MCP reference](#cli-to-mcp-reference) · [CLI reference](#cli-reference) · [Local data](#local-data)

<!-- mcp-name: io.github.justinhuang0208/brain-viewer -->

## Install Brain Viewer 0.3.0

Use Python 3.11 or later on macOS or Linux. For an existing checkout, read the
[upgrade instructions](#local-storage-and-upgrades) before initializing a data home.

The [GitHub release](https://github.com/justinhuang0208/brain_viewer/releases/tag/v0.3.0)
provides a wheel, source distribution and checksums. Install the release wheel with uv:

```bash
uv tool install https://github.com/justinhuang0208/brain_viewer/releases/download/v0.3.0/brain_viewer_mcp-0.3.0-py3-none-any.whl
```

For [PyPI](https://pypi.org/project/brain-viewer-mcp/0.3.0/), verify the project and
version before installing with `uv tool install brain-viewer-mcp==0.3.0`. Choose one
installation method. Use the installed `brain-viewer-mcp` executable for persistent
workers. Stop workers before upgrading or clearing uv caches.

### Setup and diagnostics

**Upgrading from a checkout?** [Migrate first](#local-storage-and-upgrades).
Migration needs an empty destination. For a new install use the commands below after
installing the package. In a source checkout use `.venv/bin/brain-viewer` instead of
`brain-viewer` or activate the virtual environment.

```bash
brain-viewer init
brain-viewer doctor
```

In a private terminal, `init` creates local directories and asks before contacting BRAIN.
Choose no to work offline. When signing in for the first time, you can choose to store
your email and password in plaintext in a private `credentials.json` (0600).
The password prompt hides input. Complete any Persona challenge in the browser.
Keep verification URLs private. Existing credentials and catalogs are preserved.
A successful login can update session files. The account must already have permission
to use the requested API endpoints.

| Command | Effect |
|---|---|
| `brain-viewer init --offline` | Create missing local directories without prompts or account access. Safe to repeat. |
| `brain-viewer init --login` | Request login. With JSON output or no terminal, supply credentials.json first and complete any pending Persona challenge with `brain-viewer auth login` in a private terminal. |
| `brain-viewer init --refresh` | Use saved cookies to populate missing operator metadata and a single dataset scope. Does not request a new login. |
| `brain-viewer doctor` | Check Python, dependencies, local file permissions, cache state, SQLite health and the MCP workspace. Start an isolated stdio server, initialize and list tools. |
| `brain-viewer doctor --live` | Also send one `OPTIONS /simulations` request using saved cookies. No login, redirects, worker, simulation submission or catalog refresh. |

For example, if authorized to read the following scope:

```bash
brain-viewer init --login --refresh --dataset-id pv1 --region USA --delay 1 --universe TOP3000
brain-viewer doctor --live --json
```

These are the default seed settings. A local CSV catalog or existing dataset database
prevents seeding over local data. Use the regular refresh commands to update existing
catalogs. For an unavailable scope, check account permissions before choosing another.

Both commands support `--json` without prompts. Noninteractive `init` stays local unless
`--login` or `--refresh` is explicit. Exit 0 means no errors, with optional warnings.
Exit 1 means a requested step failed. `doctor` leaves the selected home untouched.
Missing credentials and empty catalogs are expected for offline use. A database with
a WAL or rollback journal is skipped until writers close. `saved_unverified` only means
a session file exists. `accessible` confirms the simulation options endpoint alone.
Check `expired`, `denied` and `rate_limited` separately. A successful probe does not
guarantee data entitlements, submission privileges or quota. The stdio check exercises
the current Python environment independently of your client's configuration.

#### Proxies and trusted certificates

The CLI and MCP server inherit network settings from their launching process.
For `doctor --live` and `init --refresh`, configure `HTTPS_PROXY` and `NO_PROXY`
in that environment if required. Set `REQUESTS_CA_BUNDLE` to a trusted CA bundle
when your environment uses a private CA. Requests falls back to `CURL_CA_BUNDLE`
and then its default trust store. Keep certificate verification enabled. These
saved-session requests use BRAIN cookies without loading account credentials
from `.netrc` or following redirects.

A `proxy_error`, `network_error` or `timeout` indicates a transport problem.
For `ca_bundle_error`, check file location and access. For `tls_error`, check
the certificate chain and hostname. Neither error establishes whether the
account has API permission. Diagnostics omit proxy URLs and raw exceptions.

### First run without an account

From the source checkout, install the local package in a new environment. Skip this
example if you are upgrading an existing installation and follow the migration section.
The build and dependency installation need network access. The checks use an empty
temporary home and make no BRAIN requests.

```bash
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python .
(
  export BRAIN_VIEWER_HOME="$(mktemp -d)"
  .venv/bin/brain-viewer init --offline --json
  .venv/bin/brain-viewer doctor --json
  .venv/bin/brain-viewer auth login-status --json
  .venv/bin/brain-viewer datasets list --json
  .venv/bin/brain-viewer operators list --json
  .venv/bin/brain-viewer simulate validate-params --code 'rank(volume)' --json
)
```

Expect setup success, offline warnings, `not_logged_in`, two empty lists and `data.valid=true`. Missing catalogs are
normal on first use. For installed commands use the absolute path to
`.venv/bin/brain-viewer-mcp` as the stdio command with no arguments. Both installed
commands use the same home. The temporary setting above ends with the subshell.

Only if the account allows these API calls, follow [BRAIN login](#brain-login) in the
persistent home. Use `.venv/bin/brain-viewer operators refresh --metadata-only` and
`.venv/bin/brain-viewer datasets refresh --dataset-id pv1 --universes TOP3000` for
a small initial check where available. Inspect `.venv/bin/brain-viewer datasets scopes`.
Stop on access denial. Local validation neither submits a job nor checks API privileges.

### Local storage and upgrades

The installed commands use `~/.brain-viewer`. The checkout launchers below still default
to the repository root. Both honor an absolute `BRAIN_VIEWER_HOME`. To reuse trusted
v0.2 data without copying, set this variable to the old checkout in both the CLI and
MCP client. Restart clients after changing it. Use a separate `BRAIN_MCP_WORKSPACE`
for experiment inputs and exports. Keep credentials outside the workspace.
The wheel includes no account files, BRAIN catalogs or user templates. Formula validation
works offline. Operator lookup requires a populated cache. After login run
`brain-viewer operators refresh` and refresh the desired datasets, or reuse the checkout cache.

For a standard v0.2 checkout, finish or reconcile pending jobs and stop all servers,
workers and Telegram pollers. Keep the originals. Allow room for two additional copies
of private state. From the **old** checkout, run the following once with Git and either
uv or Python 3.11+. The destination must be empty. The script installs from a new clone,
creates a private backup next to the new data home and validates a formula offline.

```bash
(
  set -eu
  old="$(pwd -P)"
  new="$HOME/brain-viewer-0.3.0"
  git clone --depth 1 --branch v0.3.0 https://github.com/justinhuang0208/brain_viewer.git "$new"
  bash "$new/scripts/upgrade_local.sh" "$old"
)
```

On PASS, use the printed MCP command with no arguments. Keep the old checkout stopped.
If the script stops, inspect the message and keep all copies. Do not remove locks or
overwrite an existing data home. Check custom storage separately.

For a manual migration, use the installed CLI with an **empty** absolute
`BRAIN_VIEWER_HOME` before the first CLI or MCP startup:

```bash
brain-viewer migrate --backup --from /absolute/path/to/trusted/brain_viewer
```

Migration copies credentials, cookies, pending Persona state, .env, .brain_cli,
data, datasets, custom_datasets, operators, alphas and templates. It leaves originals intact and
rejects symlinks, active jobs and nonempty destinations. It updates local job result
paths. External workspaces, custom database overrides and paths embedded in user files
remain your responsibility. Only import trusted data because legacy sessions use pickle.
Do not run two workers against separate copies of the same queue.

The optional `--backup` saves a verified copy of the selected files before rewriting
job paths. It skips transient CLI locks. Keep the hidden backup metadata with the copy.
To restore, stop services and run `brain-viewer migrate --from /absolute/path/to/backup`
with a new, empty `BRAIN_VIEWER_HOME`. Confirm the data before changing clients.
Backups contain secrets. Protect them as described in [Security](https://github.com/justinhuang0208/brain_viewer/blob/v0.3.0/SECURITY.md).

For a fresh account, keep `credentials.json` under the selected home (mode 0600)
and use `brain-viewer auth login-status --json`. Follow the BRAIN login steps below,
substituting `brain-viewer` for `python brain_cli.py`. Telegram reads .env from the same home.

## CLI quick start

Clone the repository and create a Python 3.11 environment. The following commands run in a macOS or Linux shell.

```bash
git clone --branch v0.3.0 https://github.com/justinhuang0208/brain_viewer.git
cd brain_viewer
conda create -n brain python=3.11 pip -y
conda activate brain
python -m pip install pandas requests python-dotenv
```

Validate a formula offline, including on a new installation with empty catalogs.

```bash
python brain_cli.py simulate validate-params --code 'rank(volume)' --json
```

Check `data.valid` for the result. A local check cannot guarantee platform acceptance.

## Connect an MCP client

For an installed package, use `brain-viewer-mcp` as the stdio command with no arguments.
Use an absolute path if the client does not inherit your shell PATH. To launch the pinned
PyPI package with uvx, use the following client configuration:

```json
{
  "mcpServers": {
    "brain-viewer": {
      "command": "uvx",
      "args": ["brain-viewer-mcp@0.3.0"]
    }
  }
}
```

The following examples use the source checkout instead. Checkout launchers use the
repository root by default. Set an absolute `BRAIN_VIEWER_HOME` to share installed state.

From the repository root, with the Python environment active, install the server dependency. Capture the two absolute paths the client will use to start the server over stdio. Run the commands for your client in the same shell.

```bash
python -m pip install "mcp==1.30.0"
BRAIN_PYTHON="$(python -c 'import sys; print(sys.executable)')"
BRAIN_SERVER="$PWD/brain_mcp.py"
```

### Codex

```bash
codex mcp add brain-viewer -- "$BRAIN_PYTHON" "$BRAIN_SERVER"
codex mcp get brain-viewer
```

Open a new Codex chat. Ask it to validate `rank(volume)` locally with `brain-viewer` and skip submission.

### Claude Code

```bash
claude mcp add --transport stdio --scope user brain-viewer -- "$BRAIN_PYTHON" "$BRAIN_SERVER"
claude mcp get brain-viewer
```

Open Claude Code and run `/mcp` to check the connection. User scope makes the server available across projects. [Claude Code MCP documentation](https://code.claude.com/docs/en/mcp)

### Pi Agent

Pi 1.4.0 includes the `pi mcp` command. Register the server at user scope and check the discovered tools.

```bash
pi mcp add brain-viewer -- "$BRAIN_PYTHON" "$BRAIN_SERVER"
pi mcp list
```

In an existing Pi session, run `/reload`, then `/mcp`. To keep the registration in one trusted project, pass `--local` to `pi mcp add` from that project's directory.

### Other stdio MCP clients

Select the client's local **stdio** transport. Set the executable to the absolute path of the environment's Python and pass the absolute path of `brain_mcp.py` as its only argument. For clients that accept `mcpServers` JSON, the following command prints a configuration entry using the paths on your machine.

```bash
python - "$BRAIN_PYTHON" "$BRAIN_SERVER" <<'PYCONFIG'
import json
import sys

print(json.dumps({"mcpServers": {"brain-viewer": {
    "command": sys.argv[1],
    "args": [sys.argv[2]],
}}}, indent=2))
PYCONFIG
```

Merge the `brain-viewer` entry into the client's configuration and reload the client. To verify the connection, call `simulations_validate` with `{"code":"rank(volume)"}` and check `data.valid`.

## Using params files outside the default workspace

**Set `BRAIN_MCP_WORKSPACE` in the MCP server environment** to the absolute path of your experiment directory, then restart the stdio server. For example, with `BRAIN_MCP_WORKSPACE=/home/me/research`, this call reads two files under `/home/me/research/grid`.

```json
{"params_file":"grid/batch.json","meta_file":"grid/labels.json"}
```

Pass those arguments to `simulations_validate`, then to `simulations_submit` with `mode="enqueue"` when ready to spend quota. Paths may include subdirectories. Resolved paths must stay within an allowed root. The default workspace is `.brain_cli/mcp_files/`. Strategy files may also come from the project’s `alphas/` directory. Acceptable params formats are JSON arrays, CSV, or Python files containing a literal `DATA` list. A meta file is a JSON array of objects in input order. An inline `params` list also works.

## BRAIN login

For live API requests, create a local `credentials.json` in the data home (the repository root for checkout launchers) using your BRAIN account.

```json
{
  "email": "your_email@example.com",
  "password": "your_password"
}
```

Check your saved session first. If the status is `not_logged_in` or `expired`, run the login command and follow the Persona prompt.

```bash
python brain_cli.py auth login-status --json
python brain_cli.py auth login
```

The CLI and MCP server share the saved session in `session.pkl` and `login_time.pkl`. For MCP login, see the [authentication tools](#cli-to-mcp-reference).

- CLI and MCP login store the pending Persona session in `pending_session.pkl` and `pending_persona.json`, even when the initial challenge supplies no cookies. Completion requires a saved login cookie. If the saved session is unreadable, sign in again.
- A failed login exits with code 1. For example, `python brain_cli.py auth login --credentials missing.json --json` returns `ok=false` with the reason in `errors` when the credentials file is missing and no inquiry is pending. A successful status check can report `not_logged_in`, `expired` or `persona_pending` with exit code 0.
- `auth login-status` is a passive check: it validates saved cookies with `OPTIONS /simulations` and does not start a new Persona flow. Use `auth login` or Telegram `/refresh` when a new login is actually needed.

## CLI to MCP reference

The names in the first column identify CLI groups. Each row maps its subcommands to the MCP tool and, where needed, the argument that selects the operation.

| CLI group | CLI commands | MCP tool |
| --- | --- | --- |
| auth | login-status | `auth_status` |
| auth | login, persona-complete | `auth_login` with action `start`, `renew` or `complete` |
| datasets | list, scopes, search, show, refresh, export-fields | `datasets_list`, `datasets_scopes`, `datasets_search`, `datasets_show`, `datasets_refresh`, `datasets_export_fields` respectively |
| operators | list, search | `operators_search`; omit query to browse |
| operators | show, refresh | `operators_show`, `operators_refresh` |
| template | list, save, delete | `templates_list`, `templates_save`, `templates_delete` |
| template | show, placeholders | `templates_show` returns code and placeholder names together |
| generate | preview, file | `generate_preview`, `generate_file` |
| simulate | options, validate-params, list | `simulations_options`, `simulations_validate`, `simulations_list` |
| simulate | enqueue, run | `simulations_submit` with mode `enqueue` or `run` |
| simulate | status, results | `simulations_inspect` with view `status`, `results` or `details` |
| simulate | stop, reconcile, cleanup-stale | `simulations_manage` with action `stop`, `reconcile` or `cleanup_stale` |
| alpha | list | `alphas_list` |
| alpha | show, history | `alphas_inspect` with view `details`, `events`, `simulations` or `platform_alphas` |
| alpha | promote, reject | `alphas_review` with a decision and reason |
| alpha | pnl, correlation, corr | `alphas_pnl`, `alphas_correlation` (`corr` aliases `correlation`) |
| backtest | list, export | `backtests_list`, `backtests_export` |
| backtest | show, filter, score, diversity | `backtests_analyze` with view `summary`, `filter`, `score` or `diversity` |
| evolution | run, from-backtest, auto-run | `evolution_run` with mode `local`, `enqueue`, `from_backtest` or `auto_run` |
| evolution | list, stop | `evolution_list`, `evolution_stop` |
| evolution | status, results | `evolution_inspect` with view `status`, `results` or `details` |
| telegram | status, progress | `telegram_notify` sends the selected report |
| telegram | chat-id, run | `telegram_chat_id`, `telegram_poll` |
| worker | status, run | `worker_status`, `worker_start` |

**Research workflow.** Start with `auth_status`. Use `simulations_options({"region":"USA"})` to discover valid settings. Preview a formula with `generate_preview({"template":"rank({field})","pools":{"field":["volume"]}})`. Validate the rendered expression with `simulations_validate({"code":"rank(volume)"})` and check `data.valid`. When ready to use BRAIN quota, call `simulations_submit` with `mode="enqueue"` or `"run"`. A running worker can pick up an enqueued job immediately.

**Authentication.** If authentication is required, call `auth_login({"action":"start","send_to_telegram":true})` to receive the Persona link in the configured chat. After verification, call `auth_login({"action":"complete"})`. Use `renew` when the user reports an expired link.

**Results and files.** CLI queries retain the `ok`, `status`, `data`, `warnings` and `errors` envelope. Tools that return job summaries or operation receipts expose their fields directly. Use `next_offset` with the same query for another page (1–100 rows). For job inspection the default is a summary. Choose `details` for the complete manifest. A CLI or input error produces an MCP tool error. A validation result with `data.valid=false` contains field-level errors.

Exports and experiment input files use `.brain_cli/mcp_files/` by default. Set `BRAIN_MCP_WORKSPACE` in the server environment to select a dedicated experiment directory. Relative paths use that directory. Backtest reads also accept files from `data/`, and strategy inputs accept files from `alphas/`. BRAIN credentials, job state and caches use the server project's configuration.

**Background operations.** A long command returns an `operation_id`. Poll `operations_status` until it reports `done`, `failed`, `interrupted` or `stopped`. Keep the returned ID across client restarts. Completed JSON commands include a paged result and the full local `output_file`. A research `job_id` identifies the simulation or evolution entry used by the inspect and stop tools. `operations_stop_service` requests shutdown of an MCP-started worker or Telegram poller by its operation ID. The worker includes a Telegram poller.

### Recovery and inspection

- For a retryable submission, pass `request_id` to `simulations_submit` or `--request-id` to `simulate enqueue` or `simulate run`. Retry with the same inputs and key to retrieve the same job, including after cancellation or completion. Changing the input with the same key is an error. A new key requests another run. Without a key, the ordered list of caller-supplied item UUIDs identifies the request if every item has one. Other unkeyed submissions create new jobs.
- Jobs stay in `preparing` while the registry records the batch. If publication fails, retry with the same key. The worker only claims `pending` jobs. It moves legacy jobs with progress and invalid pending manifests to `needs_reconcile` so later jobs can run. Inspect the manifest before deciding how to recover those items.
- Run the persistent worker to enable automatic recovery of interrupted worker jobs created with this version. The worker must itself be restarted after a host reboot. Keep all executors on the same local filesystem and version. A process lease prevents competing execution or reconciliation. `simulations_inspect` reports `heartbeat_at`, `executor_alive`, `auth_waiting`, `resume_count` and `fully_successful`. A heartbeat is written every 15 seconds, including during network waits. A slow heartbeat alone never authorizes takeover.
- Pending cancellation is terminal. Manual `cleanup_stale` stops dead jobs. Worker scans can requeue interrupted jobs with saved item state. Legacy jobs and evolution-owned children are excluded from automatic takeover. Use `simulations_manage(action="reconcile", job_id=...)` to retrieve accepted work from a stopped job. Reconciliation uses only GET with an existing session and never starts new simulations.
- The worker resumes known URLs or fetches known alpha IDs. It submits items recorded as pending and retries confirmed 429 responses or connection timeouts within the saved budget. A lost response, ambiguous HTTP 5xx, missing Location or interrupted POST becomes `submit_unknown`. Inspect these manually before creating another job. A stop cannot retract a request already sent.
- Use `view="results"` for successful rows including `uuid`, zero-based `input_index`, `label`, `meta`, `settings` and `alpha_id`. A params label wins over a meta label. The CSV retains its original columns. Use `view="details"` for errors, retry state and remaining items. A job with known item failures can still finish as `done`.
- `worker_status` includes Telegram polling health, the last successful poll, errors and restart count. After three handler failures the poller saves the update ID, timestamps, attempt count and exception type in `.brain_cli/telegram/quarantine/` and advances the offset. A process crash after handling but before saving the offset can repeat an action. Three consecutive polling failures trigger a worker-managed restart. `auth_status` reports the earliest known cookie expiry as an estimate and returns null when unavailable. Follow `next_action` after Persona verification. Use `renew` on HTTP 410.

### Local research checks

- Validation warns on an estimated operator count above 64 and SQLite field coverage below 50% within the selected scope. Counts include function calls and common operators. These are heuristics. Missing cache data gives no coverage guarantee.
- `datasets_scopes` distinguishes SQLite, legacy CSV and missing data. Check `universe_details` for the most recent full and partial refresh. `datasets_refresh(incremental=true)` skips previously completed universes. Omit incremental mode to update stale data. Old caches without reliable full-refresh markers are treated as unknown.
- `alphas_correlation` defaults to `transform="diff"` for cumulative `pnl`. Pearson pairs only differences with identical start and end dates. The first observation has no difference. Other fields default to raw values. Use `transform="raw"` for the previous calculation. A constant series has undefined correlation.
- Use `alphas_correlation(action="sync_active")` to fetch a complete ACTIVE snapshot, then `alphas_list(platform_active=true)` to read it or `target_scope="active"` to compare against it, excluding the base ID. Sync is explicit. Check `fetched_at` and refresh as needed. This snapshot is independent of local promote/reject decisions and the PnL cache.
- For manually observed platform results use `alphas_correlation(action="record", identifier="Example1", kind="self", value=0.35)`. Use `kind="prod"` for production correlation. For a dash, omit value and set `result_status="unknown"`. Other states include `computing`, `rate_limited` and `failed`. Optional `retry_after` is in seconds. Read `action="history"` with the same identifier or use `action="pending"` with `targets` or `target_scope="active"`. Check `eligible` before querying. A changed active snapshot makes previous self results stale. These actions store local records only.

**Repeat the verification.** Run `python3 -m unittest discover -s scripts -v` for offline fault injection on Linux. Run `python scripts/verify_mcp.py` in the server environment. The script creates a temporary project and exercises the stdio protocol, including persistence across connections. It runs write workflows with fixture credentials and simulated HTTP responses. Add `--live` to verify the saved login and retrieve official USA simulation settings, operator metadata, and the `pv1` field catalog for TOP3000. The check uses a temporary cache, renders `rank(volume)` from the returned field, and validates it locally. The report records tool names, durations, response sizes, expected errors and the overall result in `.brain_cli/mcp_verification.json`. Use `--report PATH` to choose another location.

## CLI reference

Run commands from the repository root. Use `--json` when another program will consume the result.

#### Quick overview

```
python brain_cli.py <group> <command> [options]

Groups:
  auth       Login status, login, persona completion
  datasets   List, scopes, refresh, show, search, export-fields
  operators  List, refresh, show, search WQ Brain operators
  template   List, show, save, delete, placeholders
  generate   Preview strategies, generate file
  simulate   Options, validate-params, enqueue, run, list, status, results, stop, reconcile, cleanup-stale
  alpha      List, show, history, pnl, correlation, promote, reject registry entries
  backtest   List, show, filter, score, diversity, export
  evolution  Run, from-backtest, auto-run, status, stop, results, list
  telegram   Run Telegram bot polling and send status notifications
  worker     Run the persistent worker loop
```

#### Global flags (usable anywhere in the command line)

| Flag | Description |
|---|---|
| `--json` | Output a machine-readable envelope: `ok`, `status`, `data`, `warnings`, `errors` |
| `--credentials FILE` | Path to `credentials.json` (default: project root) |

#### Examples

```bash
# Check templates
python brain_cli.py template list --json

# Refresh and inspect WQ Brain operators
python brain_cli.py operators refresh --json
python brain_cli.py operators list
python brain_cli.py operators show ts_rank --json
python brain_cli.py operators search group --category Group --json

# Show a specific template
python brain_cli.py template show "[Default] Basic ts_rank"

# Save a custom template under a name distinct from the built-in templates
python brain_cli.py template save my_alpha --code "rank(close / open)"

# Preview generated strategies from a template + pools
python brain_cli.py generate preview \
  --template-name "[Default] Basic ts_rank" \
  --pool "field=close,open,volume" \
  --pool "window=5,10,20"

# List backtest files. A formula spanning several lines counts as one CSV record.
python brain_cli.py backtest list

# Score the top rows. Equal scores retain CSV order, including at the cutoff.
python brain_cli.py backtest score 20250417_231939.csv --top 10 --json

# Diversity-filtered top candidates
python brain_cli.py backtest diversity 20250417_231939.csv --top 20 --min-hamming 0.5

# Run a single simulation (inline code)
python brain_cli.py simulate run \
  --code "rank(ts_mean(close, 20) / close)" \
  --universe TOP3000 --region USA

# Enqueue a batch from a generated .py/.csv/.json strategy file, then run
python brain_cli.py simulate enqueue \
  --params-file alphas/my_strategies.py \
  --decay 4 --truncation 0.08 \
  --json
python brain_cli.py simulate run --job-id <job_id>

# Check job status and get results
python brain_cli.py simulate status <job_id>
python brain_cli.py simulate results <job_id> --json

# Fetch official WQ Brain simulation parameter options
python brain_cli.py simulate options
python brain_cli.py simulate options --region USA
python brain_cli.py simulate options --raw --json

# Reconcile failed items whose WQ simulation URL later completed
python brain_cli.py simulate reconcile <job_id> --json

# Inspect the local alpha registry
python brain_cli.py alpha list --json
python brain_cli.py alpha show <alpha_hash_or_platform_alpha_id> --json
python brain_cli.py alpha history <alpha_hash_or_platform_alpha_id> --json
python brain_cli.py alpha pnl <alpha_hash_or_platform_alpha_id> --format csv --json
python brain_cli.py alpha correlation <base_alpha_id> <target_alpha_id> [more_target_alpha_ids...] --json
python brain_cli.py alpha promote <alpha_hash_or_platform_alpha_id> --reason "good simulation metrics" --json
python brain_cli.py alpha reject <alpha_hash_or_platform_alpha_id> --reason "turnover too high" --json

# Run evolution to generate diverse candidates
python brain_cli.py evolution run \
  --template-name "[Default] Basic ts_rank" \
  --pool "field=close,open,volume,returns" \
  --pool "window=5,10,20,40" \
  --generations 20 --pop-size 50 --top-k 10

# Export a backtest to a required destination
python brain_cli.py backtest export 20250417_231939.csv --output results.json --format json

# Seed evolution from an existing backtest CSV
python brain_cli.py evolution from-backtest \
  --template-name "[Default] Basic ts_rank" \
  --pool "field=close,open" \
  20250417_231939.csv --top-seed 5

# Closed-loop auto evolution: evolve -> simulate -> feed results back
python brain_cli.py evolution auto-run \
  --template-name "[Default] Basic ts_rank" \
  --pool "field=close,volume" \
  --rounds 3 --generations 10 \
  --universe TOP3000 --region USA --json

# Auth check
python brain_cli.py auth login-status --json
python brain_cli.py auth login
python brain_cli.py auth persona-complete

# Start Telegram bot polling
python brain_cli.py telegram run
python brain_cli.py telegram run --log-level DEBUG

# Send running simulation job progress to Telegram
python brain_cli.py telegram progress
python brain_cli.py telegram progress --job-id <job_id>

# Discover chat IDs from recent bot updates
python brain_cli.py telegram chat-id --json

# Discover and write the latest chat ID into .env
python brain_cli.py telegram chat-id --write-env

# Start the persistent worker
python brain_cli.py worker run
python brain_cli.py worker run --log-level DEBUG

# Check worker status
python brain_cli.py worker status --json
```

#### CLI job state

CLI job state for `simulate` and `evolution` is stored under `.brain_cli/jobs/<job_id>.json`. Use `simulate list` / `evolution list` to view all jobs. Stop a running job from another terminal with `simulate stop <job_id>` or `evolution stop <job_id>`.

Each stop command accepts only its own job type. Stopping a pending evolution job immediately marks it as `stopped`. During auto-run, the active child simulation checks the parent stop request while waiting for authentication or polling results. A worker and a standalone Telegram poller share one polling lock across CLI and MCP processes in the same project.

Use `simulate validate-params` to inspect `valid` before submission. A batch must contain at least one object. Each object needs a nonempty string `code`. Text settings must be nonempty strings, `delay` and `decay` must be integers, and `truncation` must be a finite number. Omit optional settings to use their defaults. Enqueue and immediate execution reject invalid batches before creating a job.

Simulation jobs keep `completed_count`, `failed_count`, and `recovered_count` in the job summary. `status=done` means the worker has finished processing the queued items; inspect the summary counts to distinguish full success from completed jobs with failed items. During polling, each simulation item preserves `simulation_url`, `last_poll_status`, `last_progress`, `last_poll_at`, and `alpha_id` when available. Polling retries transient `500`, `502`, `503`, and `504` responses on the same simulation URL using `Retry-After` when present, otherwise capped exponential backoff.

When alpha detail fetch succeeds, the raw `/alphas/<alpha_id>` JSON payload is saved under `data/alpha_details/<alpha_id>.json`; completed job items include `alpha_details_file` when available.

Use `alpha pnl <alpha_hash_or_platform_alpha_id>` to fetch the official daily PnL recordset for one completed alpha from `/alphas/<alpha_id>/recordsets/pnl`. If the identifier is a platform alpha ID, that exact ID is used; if the identifier is a formula hash, the registry uses the formula's `canonical_alpha_id`. The command saves the full payload under `data/alpha_pnl/<alpha_id>.json` by default, or `data/alpha_pnl/<alpha_id>.csv` with `--format csv`; CLI output returns a summary unless `--include-records` is used.

Use `alpha correlation <base_alpha_id> <target_alpha_id> [more_target_alpha_ids...]` to calculate Pearson correlation between the base alpha's daily PnL and one or more target alphas. Targets can also be supplied with `--targets-file` as newline text or a JSON array. The command uses cached `data/alpha_pnl/<alpha_id>.json` files when available, fetches missing PnL from WQ Brain, and supports `--field <pnl_field>`, `--min-overlap <N>`, and `--refresh-pnl`.

When using `simulate enqueue` or `simulate run` with `--params-file` / `--params-json`, command-level simulation settings such as `--decay`, `--delay`, `--neutralization`, `--region`, `--truncation`, and `--universe` are written into each queued params item. This keeps job JSON aligned with the settings that will actually be submitted.

Use `simulate options` to fetch the official `OPTIONS /simulations` schema from WQ Brain using the saved session. The command summarizes allowed settings such as `region`, `universe`, `delay`, `decay`, `neutralization`, `truncation`, `pasteurization`, `nanHandling`, `lookback`, and `testPeriod`; add `--region <REGION>` to show dependent choices for one region, or `--raw --json` for the unmodified API schema.

Simulation jobs send one Telegram message after the job finishes, regardless of how many simulation items it contains. Telegram must be configured with `TELEGRAM_BOT_API_TOKEN` or `TELEGRAM_BOT_TOKEN`, plus `TELEGRAM_CHAT_ID`; if it is not configured, the completion notification is skipped and logged.

After an interruption, `simulate reconcile <job_id> --json` resolves legacy items against the input parameters before fetching results. It reports `still_running`, `ambiguous`, `unresolved` and `not_started` separately. Conflicting URLs, alpha IDs, expressions or settings require review. The client accepts only BRAIN HTTPS simulation URLs and rejects result redirects.

Reconciliation restores the first committed metrics for each job and item UUID from the registry. It can also backfill missing registry entries from completed manifest rows. Verified rows replace matching CSV placeholders by alpha ID. Other CSV rows remain on disk until verified. `simulate results` and MCP result pages read completed manifest rows, including genuine zero metrics. Keep manual CSV edits in a separate export.

Alpha registry state is stored in `.brain_cli/alphas.sqlite`. This registry is an index over alpha code, WQ platform alpha IDs, simulation attempts, and lifecycle events; it does not replace job JSON or result CSV files. `simulate enqueue` records candidate alphas, and completed/failed simulations update the registry with metrics, links, errors, and history events.

The registry is formula-family oriented: `alphas.alpha_hash` identifies normalized formula code, while `alpha_platform_ids.alpha_id` tracks every WQ platform alpha generated for that formula. A formula may have many platform alpha IDs because reruns and settings sweeps can create duplicate IDs. `canonical_alpha_id` is the stable representative used for formula-hash operations such as `alpha pnl <alpha_hash>`; `latest_alpha_id` and `latest_result_link` point to the newest observed platform result. `alpha show/history/promote/reject/pnl/correlation` accept either a formula hash or any known platform alpha ID.

Important authentication behavior:
- `auth login-status` only checks the current saved session. It does not call `POST /authentication` and therefore does not consume a new Persona inquiry.
- `auth login` starts or resumes a Persona flow. If a pending Persona URL already exists, it reuses that URL/session instead of generating a new one.
- `auth persona-complete` is equivalent to resuming the pending Persona flow from the CLI.
- When login succeeds, saved cookies are written to `session.pkl` and `login_time.pkl`; pending Persona files are cleared.

Telegram `/status` counts jobs directly from the JSON files in `.brain_cli/jobs/`. If an old job remains `pending`, it will be counted as pending even if no process is running. For abandoned simulation jobs with `"pid": null`, mark them `stopped` rather than deleting the file if you want to preserve history.

#### Telegram integration

Telegram support is optional and uses direct Bot API HTTP calls (no extra SDK required). Add these variables to `.env`:

```bash
TELEGRAM_BOT_API_TOKEN=your_bot_token
TELEGRAM_CHAT_ID=your_chat_id
```

After that, start the polling loop:

```bash
python brain_cli.py telegram run
```

Supported Telegram commands:
- `/refresh` / `/refresh_session`: refresh the saved WQ session, including Persona verification handoff with an inline confirmation button
- `/status` / `/stat`: send the current session state plus simulation/evolution job counts
- `/progress` / `/sim_progress [job_id]`: send progress for running simulation jobs, including processed count and active simulation item polling progress
- `/help` / `/start`: show available commands

Recommended Telegram login flow:

1. Start the bot polling loop with `python brain_cli.py telegram run`.
2. Send `/refresh` to the bot in Telegram.
3. Open the Persona URL sent by the bot and complete verification.
4. Press the inline `我已完成驗證` button in Telegram.
5. The same long-running bot process submits the Persona completion request and saves the WQ session.

This is the preferred flow when Persona quota is limited because the Persona URL and pending HTTP session stay in the same process, matching the `open_machine` pattern.

To discover `TELEGRAM_CHAT_ID`, first send a message like `/start` to your bot, then run:

```bash
python brain_cli.py telegram chat-id --json
```

If you want the tool to automatically write the newest discovered chat ID into `.env`, run:

```bash
python brain_cli.py telegram chat-id --write-env
```

If multiple chats have interacted with the bot, the tool will list them and use the most recent one when `--write-env` is set.

Dataset refreshes and simulations can notify the configured Telegram chat when the saved session expires.

#### Persistent worker behavior

`brain_cli.py worker run` starts a long-lived process that does two things at the same time:

1. Starts Telegram monitoring (if Telegram is configured)
2. Repeatedly scans `.brain_cli/jobs/` for pending simulation jobs and runs them

Foreground `worker run` enables console logging by default. You should see startup lines for the worker state, Telegram monitoring, and simulation job scans, for example:

```text
Starting persistent brain worker…
2026-05-02 10:00:00 INFO [MainThread] Brain worker state written: pid=12345 poll_interval=3s state_file=...
2026-05-02 10:00:00 INFO [MainThread] Telegram monitoring configured: chat_id_configured=yes poll_timeout=60s
2026-05-02 10:00:00 INFO [MainThread] Worker scan: total=0 pending=0 running=0 done=0 failed=0 stopped=0 next_pending=-
2026-05-02 10:01:01 INFO [brain-telegram-worker] Telegram polling active; no updates.
```

Use `--log-level DEBUG` for lower-level Telegram polling details, or `--log-level WARNING` to quiet normal heartbeat logs.

To process queued simulations, start one worker in a separate terminal and leave it running. Check its status from your main terminal.

```bash
python brain_cli.py worker run
```

```bash
python brain_cli.py worker status --json
```

MCP clients can use `worker_start` and `worker_status`. Keep the returned `operation_id` to stop that worker with `operations_stop_service`.

Simulation workers read `x-ratelimit-limit`, `x-ratelimit-remaining` and `x-ratelimit-reset` from simulation responses. When the daily quota reaches zero, the worker waits for the reset before submitting again. Telegram `/status` shows the latest quota.

## Local data

### Dataset and operator caches

`datasets refresh` discovers universes with `OPTIONS /simulations`, then queries `data-sets` and `data-fields` per universe. It stores the results in `datasets/datasets.sqlite`. If authentication expires, refresh waits for you to sign in and retries the request. It respects `Retry-After` on HTTP 429 and retries transient 500, 502, 503 and 504 responses.

`operators refresh` stores FASTEXPR metadata in `operators/operators.json` and available documentation in `operators/docs/<operator>.json`. A null `level` is valid. The BRAIN website displays some access tiers separately.

### Add a local CSV dataset

The CLI reads `*_fields_formatted.csv` files until `datasets.sqlite` contains fields or records a successful refresh. A failed first refresh keeps CSV files available. A successful refresh takes precedence even if it returns zero fields. Use a separate directory for custom CSV files if you also refresh the SQLite cache.

CSV queries apply only the scope filters you specify. For `list`, `show`, `search` and `export-fields`, a row must match every requested `Region`, `Delay` and `Universe` value. A missing column or blank value cannot satisfy that filter. An export with no matches fails before writing the destination.

Required columns (case-sensitive):
- `Field` (string, field name)
- `Description` (text description)
- `Type` (recommended categories such as Vector/Matrix/Scalar)
- `Coverage` (percentage string such as `95%`)
- `Users` (integer)
- `Alphas` (integer)

CLI refresh writes to `datasets/datasets.sqlite` and also exposes these metadata columns through `datasets show`, `datasets search`, and `datasets export-fields`:
- `Region` (simulation region, for example `USA`)
- `Delay` (simulation delay, for example `1`)
- `Universe` (simulation universe, for example `TOP3000`)

Use `datasets scopes` to see which region/delay combinations are cached. For live smoke tests, refresh a small slice first:

```bash
python brain_cli.py datasets refresh --dataset-id analyst10 --universes TOP3000,TOP1000
python brain_cli.py datasets scopes
python brain_cli.py datasets show analyst10 --region USA --delay 1
```

Minimal viable example (CSV content):

```csv
Field,Description,Type,Region,Delay,Universe,Coverage,Users,Alphas
demo_close,Daily close price,Vector,USA,1,TOP3000,95%,120,300
demo_volume,Daily volume,Vector,USA,1,TOP3000,92%,110,280
demo_return_5d,5-day return,Vector,USA,1,TOP1000,88%,90,250
demo_beta,Market beta estimate,Scalar,USA,1,TOP500,80%,60,180
demo_inst_density,Institutional density,Matrix,USA,1,TOPSP500,75%,40,120
```

Save the example as `custom_datasets/custom_demo_fields_formatted.csv` and inspect it with the CLI.

```bash
python brain_cli.py datasets --datasets-dir custom_datasets show custom_demo --json
```
