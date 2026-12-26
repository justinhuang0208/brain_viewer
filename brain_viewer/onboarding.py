"""First use and diagnostics. Avoid importing services that create state on import."""
import argparse
import asyncio
from contextlib import closing
import getpass
import importlib.metadata as metadata
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import warnings as pywarnings

DIRS = (".brain_cli", ".brain_cli/jobs", ".brain_cli/stop", ".brain_cli/mcp_files",
        "data", "data/alpha_details", "data/alpha_pnl", "datasets", "custom_datasets",
        "operators", "operators/docs", "templates", "alphas")
SECRETS = ("credentials.json", "session.pkl", "login_time.pkl", "pending_session.pkl",
           "pending_persona.json", ".env")


class SetupError(Exception):
    """Only fixed, safe guidance may be sent to the terminal or a JSON consumer."""


def data_home():
    home = Path(os.environ.get("BRAIN_VIEWER_HOME", Path.home() / ".brain-viewer")).expanduser()
    if not home.is_absolute() or home.is_symlink():
        raise SetupError("Use an absolute BRAIN_VIEWER_HOME without a final symlink.")
    return home.resolve()


def check_layout(home):
    for folder in (home, *(home / name for name in DIRS)):
        if folder.is_symlink() or (folder.exists() and not folder.is_dir()):
            raise SetupError("A data directory is a symlink or a file. Check the home layout.")
        if folder.exists() and not os.access(folder, os.R_OK | os.W_OK | os.X_OK):
            raise SetupError("Choose readable and writable private data directories.")
    for name in (*SECRETS, "datasets/datasets.sqlite", "operators/operators.json",
                 ".brain_cli/alphas.sqlite"):
        path = home / name
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise SetupError(f"Expected a regular local file at {name}.")


def credential_state(home):
    path = home / "credentials.json"
    if not path.exists():
        return "missing"
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(obj, dict) and all(isinstance(obj.get(k), str) and obj[k].strip()
                                         for k in ("email", "password")):
            return "configured"
    except (OSError, ValueError):
        pass
    return "invalid"


def ask(prompt):
    return input(prompt + " [y/N] ").strip().lower() in ("y", "yes")


def login(home, interactive):
    state = credential_state(home)
    if state == "missing" and interactive:
        if not ask("Save your BRAIN email and password locally in plaintext credentials.json (0600)?"):
            raise SetupError("Login skipped. Configure credentials.json locally before signing in.")
        email = input("BRAIN email: ").strip()
        with pywarnings.catch_warnings():
            pywarnings.simplefilter("error", getpass.GetPassWarning)
            password = getpass.getpass("BRAIN password: ")
        if not email or not password.strip():
            raise SetupError("Both fields are required. No credentials saved.")
        with open(home / "credentials.json", "x", encoding="utf-8",
                  opener=lambda name, flags: os.open(name, flags, 0o600)) as out:
            json.dump({"email": email, "password": password}, out)
    elif state != "configured":
        raise SetupError("Provide credentials.json with email and password. Existing files are never replaced.")

    if interactive:
        from .cli_services import auth_complete_from_credentials
        # The private Persona link belongs only on the user's interactive terminal.
        result = auth_complete_from_credentials(progress_cb=lambda msg: print(msg, file=sys.stderr))
        if result["status"] != "logged_in":
            raise SetupError("Login failed. Check the account and complete Persona with brain-viewer auth login.")
    else:
        from .wq_session import authenticate_with_brain, build_session_from_credentials
        if (home / "pending_persona.json").exists():
            raise SetupError("Persona pending. Run brain-viewer auth login in a private terminal.")
        _, kind, _ = authenticate_with_brain(build_session_from_credentials())
        if kind == "persona":
            raise SetupError("Persona pending. Run brain-viewer auth login in a private terminal.")
        if kind:
            raise SetupError("Login failed. Check your credentials and account access.")


def _cookies_only(request):
    # An explicit auth handler stops Requests from looking up .netrc credentials.
    request.headers.pop("Authorization", None)
    return request


def saved_session(home):
    if not (home / "session.pkl").is_file():
        raise SetupError("No saved session. Run brain-viewer auth login.")
    from .wq_session import BrainSession, _read_cookies
    try:
        cookies = _read_cookies(home / "session.pkl")
        if not cookies:
            raise ValueError()
    except Exception:
        raise SetupError("Cannot read saved cookies. Sign in again.") from None
    # Cookie-only requests. Never fall back to password auth or follow redirects.
    session = BrainSession()
    session.cookies.update(cookies)
    # Keep the same environment proxy and CA settings as the regular BRAIN client.
    session.auth = _cookies_only
    return session


def _request_failure(exc):
    """Return only a stable category. Exceptions may contain proxy secrets or paths."""
    from requests import exceptions as http
    if isinstance(exc, http.SSLError):
        return "tls_error"
    if isinstance(exc, (http.ProxyError, http.InvalidProxyURL)):
        return "proxy_error"
    if isinstance(exc, http.Timeout):
        return "timeout"
    if isinstance(exc, http.ConnectionError):
        return "network_error"
    if isinstance(exc, OSError) and not isinstance(exc, http.RequestException):
        bundle = os.getenv("REQUESTS_CA_BUNDLE") or os.getenv("CURL_CA_BUNDLE")
        if bundle and not os.access(bundle, os.R_OK):
            return "ca_bundle_error"
    return "request_failed"


_API_HINTS = {
    "tls_error": "Check the trusted CA bundle and proxy certificate chain.",
    "ca_bundle_error": "Check the configured CA bundle location and read permissions.",
    "proxy_error": "Check HTTPS_PROXY and NO_PROXY.",
    "timeout": "The API request timed out. Check network connectivity.",
    "network_error": "Check DNS and network connectivity.",
    "expired": "Sign in again with brain-viewer auth login.",
    "denied": "Check API permissions for this account.",
    "rate_limited": "Wait for the rate limit to reset.",
    "no_usable_session": "Check the saved session or use brain-viewer auth login.",
}


def http_state(response):
    return {200: "accessible", 401: "expired", 403: "denied", 429: "rate_limited"}.get(
        response.status_code, "unexpected_response")


class CatalogReader:
    """Bound the initial fetch. No automatic login, retry, Telegram or wait for workers."""
    def __init__(self, session):
        self.session = session
        self.failure = None

    def get(self, url, **kwargs):
        try:
            response = self.session.get(url, allow_redirects=False, **kwargs)
        except OSError as exc:
            self.failure = _request_failure(exc)
            raise SetupError("Catalog request failed.") from None
        if response.status_code != 200:
            self.failure = http_state(response)
            raise SetupError("Catalog request failed.")
        return response


def seed_catalogs(home, args):
    ops = home / "operators/operators.json"
    db = home / "datasets/datasets.sqlite"
    needs_data = not db.exists() and not any(db.parent.glob("*_fields_formatted.csv"))
    if ops.exists() and not needs_data:
        return "existing catalogs preserved"
    with saved_session(home) as session, tempfile.TemporaryDirectory(dir=home) as tmp:
        from . import cli_services as svc
        reader = CatalogReader(session)
        stage = Path(tmp)
        files = []
        if not ops.exists():
            result = svc.operators_refresh(operators_dir=str(stage), include_docs=False, session=reader)
            if result["status"] != "ok" or not result["total"]:
                raise SetupError("Operator metadata unavailable: " + (reader.failure or "check API access"))
            files.append(ops)
        if needs_data:
            result = svc.datasets_refresh(datasets_dir=str(stage), region=args.region, delay=args.delay,
                                          universes=[args.universe], dataset_id=args.dataset_id, session=reader)
            if result["status"] != "ok" or not result["rows"]:
                raise SetupError("Dataset unavailable: " + (reader.failure or "check scope and API access"))
            files.append(db)
        for target in files:
            source = stage / target.name
            source.chmod(0o600)
            os.link(source, target)  # Exclusive creation even if another client populated it meanwhile.
    return "created " + ", ".join(target.name for target in files)


def initialize(home, args):
    check_layout(home)
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in DIRS:
        (home / name).mkdir(mode=0o700, exist_ok=True)
    interactive = not args.json and sys.stdin.isatty() and sys.stdout.isatty() and sys.stderr.isatty()
    guided = interactive and not (args.offline or args.login or args.refresh)
    if not args.json:
        print(f"Data home: {home}")
    report = {"local": "ready", "login": "not requested", "catalogs": "unchanged"}
    if args.login or (guided and ask("Sign in to BRAIN with your own API-enabled account?")):
        login(home, interactive)
        report["login"] = "logged in"
    if args.refresh or (guided and (home / "session.pkl").exists() and ask(
            f"Fetch missing operator metadata and {args.dataset_id} ({args.region}, "
            f"delay {args.delay}, {args.universe}) from BRAIN?")):
        report["catalogs"] = seed_catalogs(home, args)
    report["next"] = ("brain-viewer doctor" if (home / "session.pkl").exists()
                      else "Offline use is ready. For API access run brain-viewer init --login.")
    return report


async def mcp_probe():
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryFile() as log:
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("BRAIN_", "TELEGRAM_", "PYTHONPATH", "PYTHONHOME"))}
        env.update(BRAIN_VIEWER_HOME=tmp, PYTHONDONTWRITEBYTECODE="1")
        params = StdioServerParameters(command=sys.executable, args=["-m", "brain_viewer.brain_mcp"],
                                      cwd=Path(__file__).resolve().parents[1], env=env)
        async with asyncio.timeout(25), stdio_client(params, errlog=log) as streams:
            async with ClientSession(*streams) as client:
                await client.initialize()
                tools = (await client.list_tools()).tools
                names = {t.name for t in tools}
                if not {"auth_status", "simulations_validate", "datasets_list"}.issubset(names):
                    raise SetupError("Incomplete MCP tool catalog.")
                return len(names)


def database(path, query):
    if path.is_symlink() or (path.exists() and not path.is_file()):
        return "invalid"
    if not path.exists():
        return "missing"
    if any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-journal")):
        return "busy"
    try:
        # A read-only WAL connection can still create sidecar files. Only inspect closed snapshots.
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
                return "invalid"
            return "ready" if db.execute(query).fetchone() else "empty"
    except (sqlite3.Error, OSError):
        return "invalid"


def operator_state(home):
    path = home / "operators/operators.json"
    if not path.exists():
        return "missing"
    try:
        items = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(items, dict):
            items = items.get("operators")
        if isinstance(items, list) and all(isinstance(x, dict) and x.get("name") for x in items):
            return "ready" if items else "empty"
    except (OSError, ValueError):
        pass
    return "invalid"


def diagnose(home, live, warnings, errors):
    result = {"python": sys.version.split()[0], "api": "not_checked"}
    if sys.version_info < (3, 11):
        errors.append("Install Python 3.11 or newer.")
    dependencies = {}
    for name in ("mcp", "pandas", "pydantic", "python-dotenv", "requests"):
        try:
            dependencies[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            dependencies[name] = "missing"
            errors.append(f"Install missing dependency: {name}.")
    result["dependencies"] = dependencies
    if dependencies["mcp"] not in ("missing", "1.30.0"):
        warnings.append("Use the supported MCP version 1.30.0.")
    check_layout(home)
    result["home"] = "present" if home.is_dir() else "missing"
    if not home.is_dir():
        warnings.append("Run brain-viewer init --offline to create the data home.")
    elif home.stat().st_mode & 0o077:
        warnings.append("Use a private data home with permissions 0700.")
    for name in SECRETS:
        path = home / name
        if path.exists() and path.stat().st_mode & 0o077:
            warnings.append(f"Restrict {name} to owner access (0600).")
    result["credentials"] = credential_state(home)
    result["session"] = ("persona_pending" if (home / "pending_persona.json").exists()
                         else "saved_unverified" if (home / "session.pkl").exists() else "missing")
    if result["credentials"] == "invalid":
        errors.append("Check the email and password fields in credentials.json.")
    if result["session"] != "saved_unverified":
        warnings.append("For online use, finish signing in with brain-viewer auth login.")
    registry = Path(os.environ.get("BRAIN_ALPHA_REGISTRY_PATH", home / ".brain_cli/alphas.sqlite"))
    result["registry"] = database(registry, "SELECT alpha_hash FROM alphas LIMIT 1")
    result["datasets"] = database(home / "datasets/datasets.sqlite",
                                  "SELECT dataset_id, field_id FROM dataset_fields LIMIT 1")
    if result["datasets"] == "missing" and any((home / "datasets").glob("*_fields_formatted.csv")):
        result["datasets"] = "legacy_csv"
    result["operators"] = operator_state(home)
    for name in ("registry", "datasets", "operators"):
        if result[name] == "invalid":
            errors.append(f"Invalid {name} storage. Back up the files before repair.")
        elif result[name] == "busy":
            warnings.append(f"Close writers and recheck {name}.")
        elif name != "registry" and result[name] in ("missing", "empty"):
            warnings.append(f"No cached {name}. After login run brain-viewer {name} refresh.")
    workspace = Path(os.environ.get("BRAIN_MCP_WORKSPACE", home / ".brain_cli/mcp_files")).expanduser().resolve()
    if home.is_relative_to(workspace) or workspace == home / ".brain_cli" or (
            workspace.exists() and not workspace.is_dir()):
        errors.append("Choose a dedicated BRAIN_MCP_WORKSPACE outside credentials and job state.")
    try:
        result["mcp_tools"] = asyncio.run(mcp_probe())
    except Exception:
        result["mcp_tools"] = None
        errors.append("MCP stdio handshake failed. Reinstall the CLI and its MCP dependencies.")
    if live:
        try:
            with saved_session(home) as session:
                from .wq_session import BRAIN_API_BASE
                response = session.options(BRAIN_API_BASE + "/simulations", timeout=10, allow_redirects=False)
                result["api"] = http_state(response)
                if response.status_code == 200:
                    body = response.json()
                    if not isinstance(body, dict) or not isinstance(body.get("actions"), dict):
                        result["api"] = "unexpected_response"
        except SetupError:
            result["api"] = "no_usable_session"
        except OSError as exc:
            result["api"] = _request_failure(exc)
        except Exception:
            result["api"] = "request_failed"
        if result["api"] != "accessible":
            hint = _API_HINTS.get(result["api"], "Check the network and API response.")
            errors.append(f"Cannot verify OPTIONS /simulations ({result['api']}). {hint}")
    return result


class SetupParser(argparse.ArgumentParser):
    def error(self, message):
        # argparse may include a mistyped secret in its default error output.
        raise SetupError(f"Invalid arguments. See {self.prog} --help.")


def run(command, argv):
    json_mode = "--json" in argv
    parser = SetupParser(prog=f"brain-viewer {command}", allow_abbrev=False)
    parser.add_argument("--json", action="store_true", help="Machine-readable output without prompts.")
    if command == "init":
        parser.description = "Create private local folders. Online steps require an opt-in."
        parser.add_argument("--offline", action="store_true", help="Skip prompts and remote access.")
        parser.add_argument("--login", action="store_true", help="Sign in using your own BRAIN account.")
        parser.add_argument("--refresh", action="store_true", help="Seed missing catalogs using saved cookies.")
        parser.add_argument("--dataset-id", default="pv1")
        parser.add_argument("--region", default="USA")
        parser.add_argument("--delay", type=int, default=1)
        parser.add_argument("--universe", default="TOP3000")
    else:
        parser.description = "Check the local installation without starting a worker or submitting jobs."
        parser.add_argument("--live", action="store_true", help="Check OPTIONS /simulations with saved cookies.")
    warnings, errors, data = [], [], {}
    try:
        args = parser.parse_args(argv)
        home = data_home()
        if command == "init":
            if args.offline and (args.login or args.refresh):
                raise SetupError("--offline cannot be combined with --login or --refresh.")
            if args.delay < 0 or not all(re.fullmatch(r"[A-Za-z0-9_.-]+", value)
                                         for value in (args.dataset_id, args.region, args.universe)):
                raise SetupError("Provide one dataset ID, region, nonnegative delay and universe.")
            data = initialize(home, args)
        else:
            data = diagnose(home, args.live, warnings, errors)
    except SetupError as exc:
        errors.append(str(exc))
    except (KeyboardInterrupt, EOFError):
        errors.append("Setup cancelled.")
    except OSError:
        errors.append("Check storage permissions, available space and network connectivity.")
    except Exception:
        errors.append("Check dependencies and the local configuration. No exception details are logged.")
    if json_mode:
        print(json.dumps(dict(ok=not errors, status="error" if errors else "ok", data=data,
                              warnings=warnings, errors=[{"message": e} for e in errors])))
    else:
        for key, value in data.items():
            print(f"{key}: {value}")
        for message in warnings:
            print("Warning:", message)
        for message in errors:
            print("Error:", message, file=sys.stderr)
    if errors:
        raise SystemExit(1)
